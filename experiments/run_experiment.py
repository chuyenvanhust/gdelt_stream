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


def patch_profile(profile: str, spec: dict, value, out: Path) -> Path:
    p = yaml.safe_load((ROOT / f"config/resource_profiles/{profile}.yaml").read_text())
    k = spec["sweep"]["param"]
    if k == "executors_per_job":
        for j in p["jobs"].values():
            j["executor"]["instances"] = value
    # TODO(impl): window / slide_minutes -> only deploy the chosen gold job + export PIPELINE__spark__gold__windows
    out.write_text(yaml.dump(p, sort_keys=False))
    return out


def run_one(spec: dict, value, idx: int):
    run_id = f"{spec['name']}_{spec['sweep']['param']}_{value}"
    out_dir = ROOT / "results" / spec["name"]
    out_dir.mkdir(parents=True, exist_ok=True)
    prof = patch_profile(spec["profile"], spec, value, out_dir / f"{run_id}.profile.yaml")
    rate = value if spec["sweep"]["param"] == "replay_rate_eps" else spec.get("fixed", {}).get("replay_rate_eps", 0)
    env = f"RUN_ID={run_id}"
    if spec.get("reset_state", True):
        sh("bash scripts/reset_state.sh")
    sh(f"python scripts/check_budget.py {prof}")
    sh(f"{env} PROFILE_FILE={prof} bash scripts/deploy_streaming.sh")       # TODO(impl): wait-for-ready inside script
    time.sleep(30)
    replay = subprocess.Popen(f"{env} python -m ingestion.replay_producer --speedup 1e9 --max-rate {rate}", shell=True, cwd=ROOT)
    probe = subprocess.Popen(f"{env} python -m observability.latency_probe --duration {spec['warmup_s'] + spec['measure_s']}",
                             shell=True, cwd=ROOT) if spec.get("probe_canary") else None
    t0 = time.time()
    time.sleep(spec["warmup_s"])
    t_start = time.time()
    time.sleep(spec["measure_s"])
    t_end = time.time()
    replay.terminate()
    if probe:
        probe.terminate()
    res = summarize(run_id, t_start, t_end)                                 # ClickHouse + Prometheus
    res.update({"run_id": run_id, "value": value, "t_start": t_start, "t_end": t_end, "replay_rate": rate})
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
    keys = sorted({k for r in rows for k in r})
    with open(ROOT / "results" / spec["name"] / "summary.csv", "w", newline="") as f:
        w = csv.DictWriter(f, keys)
        w.writeheader()
        w.writerows(rows)


if __name__ == "__main__":
    main()
