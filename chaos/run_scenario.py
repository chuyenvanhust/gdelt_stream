"""Run one scenario of exp4: start load -> inject failure at T -> measure -> verify.
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
"""
from __future__ import annotations
import json, os, subprocess, sys, time
from pathlib import Path
import yaml
from chaos.recovery_time import recovery_time

ROOT = Path(__file__).resolve().parents[1]


def _stop_proc(proc: subprocess.Popen | None) -> None:
    if proc is None or proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=10)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


def main(spec_path, sid):
    spec = yaml.safe_load(Path(spec_path).read_text())
    sc = next(s for s in spec["scenarios"] if s["id"] == sid)
    run_id = f"{spec['name']}_{sid}"
    env = {**os.environ, "RUN_ID": run_id, "PROFILE": spec.get("profile", "small")}

    if spec.get("reset_state", True):
        subprocess.run(["bash", "scripts/reset_state.sh"], check=True, cwd=ROOT, env=env)
    subprocess.run(["bash", "scripts/deploy_streaming.sh"], check=True, cwd=ROOT, env=env)

    replay = subprocess.Popen(
        [sys.executable, "-m", "ingestion.replay_producer", "--speedup", "1e9", "--max-rate",
         str(spec["fixed"]["replay_rate_eps"]), "--run-id", run_id],
        cwd=ROOT, env=env,
    )
    try:
        time.sleep(spec["inject_at_s"])
        t_kill = time.time()
        subprocess.run(["bash", f"chaos/{sc['action']}.sh", str(sc["target"])], check=True, cwd=ROOT, env=env)
        time.sleep(max(0, spec["measure_s"] - spec["inject_at_s"]))
    finally:
        _stop_proc(replay)

    rec = recovery_time(run_id, t_kill, target_job=str(sc["target"]), action=sc["action"])
    # Prefer running consistency audit via spark-submit if available, else direct import
    try:
        out = subprocess.check_output(["spark-submit", "chaos/verify_consistency.py"], cwd=ROOT, env=env, text=True)
        ver = json.loads(out.strip().splitlines()[-1])
    except Exception:
        from chaos.verify_consistency import verify
        ver = verify(run_id)

    # Also verify streaming Gold 15m matches batch recomputation from Silver
    svb: dict | str
    try:
        proc = subprocess.run(
            ["spark-submit", "tests/correctness/verify_stream_vs_batch.py", "--window", "15m"],
            cwd=ROOT, env=env, text=True, capture_output=True,
        )
        corr_file = ROOT / "results" / "correctness_15m.json"
        if corr_file.exists():
            svb = json.loads(corr_file.read_text())
        else:
            svb = {"exit_code": proc.returncode, "stdout": proc.stdout.strip()[-400:], "stderr": proc.stderr.strip()[-400:]}
    except Exception as e:
        svb = {"error": str(e)}

    report = {
        "run_id": run_id,
        "scenario": sc,
        "t_kill": t_kill,
        "recovery": rec,
        "verify": ver,
        "stream_vs_batch_15m": svb,
    }
    out_dir = ROOT / "results" / spec["name"]
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / f"{run_id}.json").write_text(json.dumps(report, indent=2, default=str))
    print("recovery:", rec)
    print("verify  :", ver)
    print("stream_vs_batch_15m:", svb)


if __name__ == "__main__":
    main(*sys.argv[1:3])
