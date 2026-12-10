"""Generic experiment runner.   python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml
For each run: apply profile overrides -> (reset) -> deploy jobs -> start replay -> warmup -> measure -> collect -> stop.
Results: results/<exp>/<run_id>.json  +  results/<exp>/summary.csv
"""
import argparse, copy, csv, json, subprocess, time
from pathlib import Path
import yaml
from observability.collect import summarize

ROOT = Path(__file__).resolve().parents[1]


def sh(cmd: str, check=True):
    print("$", cmd, flush=True)
    return subprocess.run(cmd, shell=True, check=check, cwd=ROOT)


def patch_profile(profile: str, spec: dict, value, out: Path) -> tuple[Path, list[str], dict[str, str]]:
    p = yaml.safe_load((ROOT / f"config/resource_profiles/{profile}.yaml").read_text())
    k = spec["sweep"]["param"]
    jobs = list(p["jobs"].keys())
    extra_env: dict[str, str] = {}

    if k == "executors_per_job":
        for j in p["jobs"].values():
            j["executor"]["instances"] = value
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


def run_one(spec: dict, value, idx: int):
    param = spec["sweep"]["param"]
    run_id = f"{spec['name']}_{param}_{value}"
    out_dir = ROOT / "results" / spec["name"]
    out_dir.mkdir(parents=True, exist_ok=True)
    prof, jobs, extra_env = patch_profile(spec["profile"], spec, value, out_dir / f"{run_id}.profile.yaml")
    rate = value if param == "replay_rate_eps" else spec.get("fixed", {}).get("replay_rate_eps", 0)
    env_prefix = " ".join(f"{k}={json.dumps(v) if ' ' in str(v) or '[' in str(v) else v}"
                          for k, v in {"RUN_ID": run_id, "JOBS": " ".join(jobs), **extra_env}.items())

    if spec.get("reset_state", True):
        sh("bash scripts/reset_state.sh")
    sh(f"python3 scripts/check_budget.py {prof}")
    sh(f"{env_prefix} PROFILE_FILE={prof} bash scripts/deploy_streaming.sh")
    replay = subprocess.Popen(f"RUN_ID={run_id} python3 -m ingestion.replay_producer --speedup 1e9 --max-rate {rate}",
                              shell=True, cwd=ROOT)
    probe = subprocess.Popen(f"RUN_ID={run_id} python3 -m observability.latency_probe --duration {spec['warmup_s'] + spec['measure_s']}",
                             shell=True, cwd=ROOT) if spec.get("probe_canary") else None
    try:
        time.sleep(spec["warmup_s"])
        t_start = time.time()
        time.sleep(spec["measure_s"])
        t_end = time.time()
    finally:
        replay.terminate()
        if probe:
            probe.terminate()

    state_job = f"gold_{value}" if param == "window" else None
    res = summarize(run_id, t_start, t_end, primary_job="silver", state_job=state_job)
    res.update({"run_id": run_id, "param": param, "value": value, "t_start": t_start, "t_end": t_end, "replay_rate": rate})
    (out_dir / f"{run_id}.json").write_text(json.dumps(res, indent=2, default=str))
    return res


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("spec")
    a = ap.parse_args()
    spec = yaml.safe_load(Path(a.spec).read_text())
    if "scenarios" in spec:
        raise SystemExit("exp4 uses chaos/run_scenario.py")
    rows = [run_one(spec, v, i) for i, v in enumerate(spec["sweep"]["values"])]

    # Compute speedup & scaling efficiency for scale-out experiment
    if spec["sweep"]["param"] == "executors_per_job" and rows:
        base_rps = rows[0].get("processed_rps") or 0.0
        base_workers = float(rows[0]["value"])
        for r in rows:
            workers = float(r["value"])
            speedup = (r.get("processed_rps", 0.0) / base_rps) if base_rps > 0 else 0.0
            r["speedup"] = round(speedup, 4)
            r["efficiency"] = round(speedup / (workers / base_workers), 4) if workers > 0 else 0.0

    csv_rows = [{k: v for k, v in r.items() if not isinstance(v, (dict, list))} for r in rows]
    keys = sorted({k for r in csv_rows for k in r})
    with open(ROOT / "results" / spec["name"] / "summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(csv_rows)


if __name__ == "__main__":
    main()
