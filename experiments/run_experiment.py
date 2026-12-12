"""Generic experiment runner.   python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml [--extra]
For each run: apply profile overrides -> (reset) -> deploy jobs -> start replay -> warmup -> measure -> collect -> stop.
Results: results/<exp>/<run_id>.json  +  results/<exp>/summary.csv
"""
import argparse, csv, json, os, subprocess, sys, time
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]


def run_cmd(args: list[str], check: bool = True, env: dict[str, str] | None = None):
    print("$", " ".join(args), flush=True)
    merged_env = {**os.environ, **(env or {})}
    return subprocess.run(args, check=check, cwd=ROOT, env=merged_env)


def _stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def patch_profile(profile: str, spec: dict, value, out: Path, sweep_cfg: dict | None = None) -> tuple[Path, list[str], dict[str, str]]:
    p = yaml.safe_load((ROOT / f"config/resource_profiles/{profile}.yaml").read_text())
    sw = sweep_cfg or spec["sweep"]
    k = sw["param"]
    jobs = list(p["jobs"].keys())
    extra_env: dict[str, str] = {}

    if k == "executors_per_job":
        scale_jobs = sw.get("scale_jobs")
        if scale_jobs:
            for jname, jcfg in p["jobs"].items():
                jcfg["executor"]["instances"] = value if jname in scale_jobs else 1
        else:
            for jcfg in p["jobs"].values():
                jcfg["executor"]["instances"] = value
    elif k == "window":
        jobs = ["bronze", "silver", f"gold_{value}"]
        p["jobs"] = {j: p["jobs"][j] for j in jobs if j in p["jobs"]}
    elif k == "slide_minutes":
        win_len = spec.get("fixed", {}).get("window", "1h")
        dur_map = {"15m": "15 minutes", "1h": "1 hour", "24h": "24 hours"}
        jobs = ["bronze", "silver", f"gold_{win_len}"]
        p["jobs"] = {j: p["jobs"][j] for j in jobs if j in p["jobs"]}
        extra_env["PIPELINE__spark__gold__windows"] = json.dumps([
            {"len": win_len, "duration": dur_map[win_len], "slide": f"{value} minutes"}
        ])

    out.write_text(yaml.dump(p, sort_keys=False))
    return out, jobs, extra_env


def run_one(spec: dict, value, idx: int, sweep_cfg: dict | None = None):
    sw = sweep_cfg or spec["sweep"]
    param = sw["param"]
    run_id = f"{spec['name']}_{param}_{value}"
    out_dir = ROOT / "results" / spec["name"]
    out_dir.mkdir(parents=True, exist_ok=True)
    prof, jobs, extra_env = patch_profile(spec["profile"], spec, value, out_dir / f"{run_id}.profile.yaml", sweep_cfg=sw)
    rate = value if param == "replay_rate_eps" else spec.get("fixed", {}).get("replay_rate_eps", 0)
    run_env = {**os.environ, "RUN_ID": run_id, "JOBS": " ".join(jobs), "PROFILE_FILE": str(prof), **extra_env}

    if spec.get("reset_state", True):
        run_cmd(["bash", "scripts/reset_state.sh"], env=run_env)
    run_cmd([sys.executable, "scripts/check_budget.py", str(prof)], env=run_env)
    run_cmd(["bash", "scripts/deploy_streaming.sh"], env=run_env)

    replay = subprocess.Popen(
        [sys.executable, "-m", "ingestion.replay_producer", "--speedup", "1e9", "--max-rate", str(rate), "--run-id", run_id],
        cwd=ROOT,
        env=run_env,
    )
    probe = None
    if spec.get("probe_canary"):
        probe_win = str(value) if param == "window" else (
            str(spec.get("fixed", {}).get("window", "1h")) if param == "slide_minutes" else "15m"
        )
        probe = subprocess.Popen(
            [sys.executable, "-m", "observability.latency_probe",
             "--window", probe_win,
             "--duration", str(spec["warmup_s"] + spec["measure_s"])],
            cwd=ROOT,
            env=run_env,
        )
    try:
        time.sleep(spec["warmup_s"])
        t_start = time.time()
        time.sleep(spec["measure_s"])
        t_end = time.time()
    finally:
        _stop_proc(replay)
        _stop_proc(probe)

    state_job = f"gold_{value}" if param == "window" else (
        f"gold_{spec.get('fixed', {}).get('window', '1h')}" if param == "slide_minutes" else None
    )
    from observability.collect import summarize
    res = summarize(run_id, t_start, t_end, primary_job="silver", state_job=state_job)
    res.update({"run_id": run_id, "param": param, "value": value, "t_start": t_start, "t_end": t_end, "replay_rate": rate})
    (out_dir / f"{run_id}.json").write_text(json.dumps(res, indent=2, default=str))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("spec")
    ap.add_argument("--extra", action="store_true", help="Run extra_sweep defined in spec (e.g. slide_minutes)")
    a = ap.parse_args()
    spec = yaml.safe_load(Path(a.spec).read_text())
    if "scenarios" in spec:
        raise SystemExit("exp4 uses chaos/run_scenario.py")
    if a.extra:
        if "extra_sweep" not in spec:
            raise SystemExit(f"No extra_sweep defined in {a.spec}")
        sweep_cfg = spec["extra_sweep"]
        csv_name = "summary_extra.csv"
    else:
        sweep_cfg = spec["sweep"]
        csv_name = "summary.csv"

    try:
        rows = [run_one(spec, v, i, sweep_cfg=sweep_cfg) for i, v in enumerate(sweep_cfg["values"])]
    finally:
        # Clean up SparkApplications after sweep completes or aborts
        run_cmd(["kubectl", "-n", os.environ.get("NS", "gdelt"), "delete", "sparkapplication", "--all", "--ignore-not-found"], check=False)

    # Compute speedup & scaling efficiency for scale-out experiment
    if sweep_cfg["param"] == "executors_per_job" and rows:
        base_rps = rows[0].get("processed_rps") or 0.0
        base_workers = float(rows[0]["value"])
        for r in rows:
            workers = float(r["value"])
            speedup = (r.get("processed_rps", 0.0) / base_rps) if base_rps > 0 else 0.0
            r["speedup"] = round(speedup, 4)
            r["efficiency"] = round(speedup / (workers / base_workers), 4) if workers > 0 else 0.0

    csv_rows = [{k: v for k, v in r.items() if not isinstance(v, (dict, list))} for r in rows]
    keys = sorted({k for r in csv_rows for k in r})
    with open(ROOT / "results" / spec["name"] / csv_name, "w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(csv_rows)


if __name__ == "__main__":
    main()
