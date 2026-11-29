"""Run one scenario of exp4: start load -> inject failure at T -> measure -> verify.
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
"""
import subprocess, sys, time, yaml
from chaos.verify_consistency import verify
from chaos.recovery_time import recovery_time


def main(spec_path, sid):
    spec = yaml.safe_load(open(spec_path))
    sc = next(s for s in spec["scenarios"] if s["id"] == sid)
    run_id = f"{spec['name']}_{sid}"
    env = {"RUN_ID": run_id}
    # TODO(impl): reset state + deploy (same as experiments/run_experiment.py)
    replay = subprocess.Popen(["python", "-m", "ingestion.replay_producer", "--speedup", "1e9", "--max-rate",
                               str(spec["fixed"]["replay_rate_eps"])], env={**__import__("os").environ, **env})
    t0 = time.time()
    time.sleep(spec["inject_at_s"])
    t_kill = time.time()
    subprocess.run(["bash", f"chaos/{sc['action']}.sh", str(sc["target"])], check=True, env={**__import__("os").environ, **env})
    time.sleep(spec["measure_s"] - spec["inject_at_s"])
    replay.terminate()
    print("recovery:", recovery_time(run_id, t_kill))
    print("verify  :", verify(run_id))      # loss / duplicates / gold-vs-batch


if __name__ == "__main__":
    main(*sys.argv[1:3])
