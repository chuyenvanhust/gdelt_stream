"""Run one scenario of exp4: start load -> inject failure at T -> measure -> verify.
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
"""
import json, os, subprocess, sys, time
from pathlib import Path
import yaml
from chaos.recovery_time import recovery_time

ROOT = Path(__file__).resolve().parents[1]


def main(spec_path, sid):
    spec = yaml.safe_load(Path(spec_path).read_text())
    sc = next(s for s in spec["scenarios"] if s["id"] == sid)
    run_id = f"{spec['name']}_{sid}"
    env = {**os.environ, "RUN_ID": run_id, "PROFILE": spec.get("profile", "small")}

    if spec.get("reset_state", True):
        subprocess.run(["bash", "scripts/reset_state.sh"], check=True, cwd=ROOT, env=env)
    subprocess.run(["bash", "scripts/deploy_streaming.sh"], check=True, cwd=ROOT, env=env)

    replay = subprocess.Popen(
        ["python3", "-m", "ingestion.replay_producer", "--speedup", "1e9", "--max-rate",
         str(spec["fixed"]["replay_rate_eps"])],
        cwd=ROOT, env=env,
    )
    try:
        time.sleep(spec["inject_at_s"])
        t_kill = time.time()
        subprocess.run(["bash", f"chaos/{sc['action']}.sh", str(sc["target"])], check=True, cwd=ROOT, env=env)
        time.sleep(max(0, spec["measure_s"] - spec["inject_at_s"]))
    finally:
        replay.terminate()

    rec = recovery_time(run_id, t_kill)
    # Prefer running consistency audit via spark-submit if available, else direct import
    try:
        out = subprocess.check_output(["spark-submit", "chaos/verify_consistency.py"], cwd=ROOT, env=env, text=True)
        ver = out.strip().splitlines()[-1]
    except Exception:
        from chaos.verify_consistency import verify
        ver = verify(run_id)

    report = {"run_id": run_id, "scenario": sc, "t_kill": t_kill, "recovery": rec, "verify": ver}
    out_dir = ROOT / "results" / spec["name"]
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{run_id}.json").write_text(json.dumps(report, indent=2, default=str))
    print("recovery:", rec)
    print("verify  :", ver)


if __name__ == "__main__":
    main(*sys.argv[1:3])
