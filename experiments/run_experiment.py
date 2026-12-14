"""Generic experiment runner.   python -m experiments.run_experiment experiments/specs/exp1_throughput.yaml [--extra]
For each run: apply profile overrides -> (reset) -> deploy jobs -> start replay -> warmup -> measure -> collect -> stop.
Results: results/<exp>/<run_id>.json  +  results/<exp>/summary.csv
"""
import argparse, csv, json, os, shutil, subprocess, sys, time
from pathlib import Path
import yaml

ROOT = Path(__file__).resolve().parents[1]


def _bash_exe() -> str:
    """Resolve Git Bash on Windows so kubectl uses the Windows kubeconfig instead of WSL bash."""
    if os.name == "nt":
        for cand in (
            os.environ.get("GIT_BASH"),
            r"C:\Program Files\Git\bin\bash.exe",
            r"C:\Program Files (x86)\Git\bin\bash.exe",
        ):
            if cand and Path(cand).exists():
                return cand
    return shutil.which("bash") or "bash"


def _start_cluster_pod(ns: str, pod_name: str, image: str, cmd: list[str], run_id: str, env: dict[str, str]) -> subprocess.Popen:
    subprocess.run(["kubectl", "-n", ns, "delete", "pod", pod_name, "--ignore-not-found"], cwd=ROOT, env=env, check=False)
    overrides = json.dumps({
        "spec": {
            "restartPolicy": "Never",
            "containers": [{
                "name": pod_name,
                "image": image,
                "imagePullPolicy": "IfNotPresent",
                "command": cmd,
                "env": [
                    {"name": "PYTHONPATH", "value": "/app"},
                    {"name": "RUN_ID", "value": run_id},
                ],
                "envFrom": [{"secretRef": {"name": "gdelt-secrets"}}],
                "resources": {"requests": {"cpu": "150m", "memory": "256Mi"}},
            }],
        }
    })
    return subprocess.Popen(
        ["kubectl", "-n", ns, "run", pod_name, "--restart=Never", f"--image={image}", f"--overrides={overrides}"],
        cwd=ROOT,
        env=env,
    )


def _delete_cluster_pod(ns: str, pod_name: str, env: dict[str, str]) -> None:
    subprocess.run(["kubectl", "-n", ns, "delete", "pod", pod_name, "--ignore-not-found", "--grace-period=0", "--force"], cwd=ROOT, env=env, check=False)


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
        if spec.get("jobs"):
            jobs = [j for j in spec["jobs"] if j in p["jobs"]]
            p["jobs"] = {j: p["jobs"][j] for j in jobs}
        scale_jobs = sw.get("scale_jobs")
        if scale_jobs:
            for jname, jcfg in p["jobs"].items():
                jcfg["executor"]["instances"] = value if jname in scale_jobs else 1
        else:
            for jcfg in p["jobs"].values():
                jcfg["executor"]["instances"] = value
    elif k == "window":
        base_jobs = ["silver", f"gold_{value}"] if profile == "laptop" else ["bronze", "silver", f"gold_{value}"]
        jobs = [j for j in base_jobs if j in p["jobs"]]
        p["jobs"] = {j: p["jobs"][j] for j in jobs}
    elif k == "slide_minutes":
        win_len = spec.get("fixed", {}).get("window", "1h")
        dur_map = {"15m": "15 minutes", "1h": "1 hour", "24h": "24 hours"}
        base_jobs = ["silver", f"gold_{win_len}"] if profile == "laptop" else ["bronze", "silver", f"gold_{win_len}"]
        jobs = [j for j in base_jobs if j in p["jobs"]]
        p["jobs"] = {j: p["jobs"][j] for j in jobs}
        extra_env["PIPELINE__spark__gold__windows"] = json.dumps([
            {"len": win_len, "duration": dur_map[win_len], "slide": f"{value} minutes"}
        ])
    elif spec.get("jobs"):
        jobs = [j for j in spec["jobs"] if j in p["jobs"]]
        p["jobs"] = {j: p["jobs"][j] for j in jobs}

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
    bash = _bash_exe()
    ns = os.environ.get("NS", "gdelt")
    in_cluster_load = os.name == "nt" or os.environ.get("REPLAY_IN_CLUSTER") == "1"
    run_env = {
        **os.environ,
        "PYTHON": sys.executable,
        "RUN_ID": run_id,
        "JOBS": " ".join(jobs),
        "PROFILE_FILE": str(prof),
        **({"INIT_IN_CLUSTER": "1"} if os.name == "nt" else {}),
        **extra_env,
    }

    if spec.get("reset_state", True):
        run_cmd([bash, "scripts/reset_state.sh"], env=run_env)
    run_cmd([sys.executable, "scripts/check_budget.py", str(prof)], env=run_env)
    run_cmd([bash, "scripts/deploy_streaming.sh"], env=run_env)

    py_img = os.environ.get("PYTHON_IMAGE", "gdelt/python:dev")
    replay_pod = "gdelt-exp-replay"
    probe_pod = "gdelt-exp-probe"
    replay_args = [
        "python", "-u", "-m", "ingestion.replay_producer",
        "--speedup", "1e9", "--max-rate", str(rate), "--run-id", run_id,
    ]
    if in_cluster_load:
        replay = _start_cluster_pod(ns, replay_pod, py_img, replay_args, run_id, run_env)
    else:
        replay = subprocess.Popen([sys.executable, *replay_args[1:]], cwd=ROOT, env=run_env)

    probe = None
    if spec.get("probe_canary"):
        probe_win = str(value) if param == "window" else (
            str(spec.get("fixed", {}).get("window", "1h")) if param == "slide_minutes" else "15m"
        )
        probe_args = [
            "python", "-u", "-m", "observability.latency_probe",
            "--window", probe_win,
            "--interval", str(spec.get("probe_interval_s", 15)),
            "--timeout", str(spec.get("probe_timeout_s", 60)),
            "--duration", str(spec["warmup_s"] + spec["measure_s"]),
        ]
        if in_cluster_load:
            probe = _start_cluster_pod(ns, probe_pod, py_img, probe_args, run_id, run_env)
        else:
            probe = subprocess.Popen([sys.executable, *probe_args[1:]], cwd=ROOT, env=run_env)
    try:
        time.sleep(spec["warmup_s"])
        t_start = time.time()
        time.sleep(spec["measure_s"])
        t_end = time.time()
    finally:
        _stop_proc(replay)
        _stop_proc(probe)
        if in_cluster_load:
            _delete_cluster_pod(ns, replay_pod, run_env)
            if spec.get("probe_canary"):
                _delete_cluster_pod(ns, probe_pod, run_env)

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
