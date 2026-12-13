"""Run one scenario of exp4: start load -> inject failure at T -> measure -> verify.
  python -m chaos.run_scenario experiments/specs/exp4_failure.yaml kill_executor_silver
"""
from __future__ import annotations
import json, os, shutil, subprocess, sys, time
from pathlib import Path
import yaml
from chaos.recovery_time import recovery_time

ROOT = Path(__file__).resolve().parents[1]


def _bash_exe() -> str:
    if os.name == "nt":
        for cand in (
            os.environ.get("GIT_BASH"),
            r"C:\Program Files\Git\bin\bash.exe",
            r"C:\Program Files (x86)\Git\bin\bash.exe",
        ):
            if cand and Path(cand).exists():
                return cand
    return shutil.which("bash") or "bash"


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
    bash = _bash_exe()
    ns = os.environ.get("NS", "gdelt")
    in_cluster_load = os.name == "nt" or os.environ.get("REPLAY_IN_CLUSTER") == "1"
    env = {
        **os.environ,
        "PYTHON": sys.executable,
        "RUN_ID": run_id,
        "PROFILE": spec.get("profile", "small"),
        **({"JOBS": " ".join(spec["jobs"])} if spec.get("jobs") else {}),
        **({"INIT_IN_CLUSTER": "1"} if os.name == "nt" else {}),
    }

    if spec.get("reset_state", True):
        subprocess.run([bash, "scripts/reset_state.sh"], check=True, cwd=ROOT, env=env)
    subprocess.run([bash, "scripts/deploy_streaming.sh"], check=True, cwd=ROOT, env=env)

    replay_pod = "gdelt-chaos-replay"
    py_img = os.environ.get("PYTHON_IMAGE", "gdelt/python:dev")
    replay_args = [
        "python", "-u", "-m", "ingestion.replay_producer",
        "--speedup", "1e9", "--max-rate", str(spec["fixed"]["replay_rate_eps"]), "--run-id", run_id,
    ]
    if in_cluster_load:
        subprocess.run(["kubectl", "-n", ns, "delete", "pod", replay_pod, "--ignore-not-found"], cwd=ROOT, env=env, check=False)
        overrides = json.dumps({
            "spec": {
                "restartPolicy": "Never",
                "containers": [{
                    "name": replay_pod,
                    "image": py_img,
                    "imagePullPolicy": "IfNotPresent",
                    "command": replay_args,
                    "env": [{"name": "PYTHONPATH", "value": "/app"}, {"name": "RUN_ID", "value": run_id}],
                    "envFrom": [{"secretRef": {"name": "gdelt-secrets"}}],
                    "resources": {"requests": {"cpu": "150m", "memory": "256Mi"}},
                }],
            }
        })
        replay = subprocess.Popen(
            ["kubectl", "-n", ns, "run", replay_pod, "--restart=Never", f"--image={py_img}", f"--overrides={overrides}"],
            cwd=ROOT, env=env,
        )
    else:
        replay = subprocess.Popen([sys.executable, *replay_args[1:]], cwd=ROOT, env=env)

    try:
        time.sleep(spec["inject_at_s"])
        t_kill = time.time()
        subprocess.run([bash, f"chaos/{sc['action']}.sh", str(sc["target"])], check=True, cwd=ROOT, env=env)
        time.sleep(max(0, spec["measure_s"] - spec["inject_at_s"]))
    finally:
        _stop_proc(replay)
        if in_cluster_load:
            subprocess.run(["kubectl", "-n", ns, "delete", "pod", replay_pod, "--ignore-not-found", "--grace-period=0", "--force"], cwd=ROOT, env=env, check=False)

    temp_pf: subprocess.Popen | None = None
    prev_ch_port = os.environ.get("CLICKHOUSE_PORT")
    if sc["action"] == "kill_clickhouse":
        subprocess.run(["kubectl", "-n", ns, "rollout", "status", "deployment/clickhouse", "--timeout=120s"], cwd=ROOT, env=env, check=False)
        if env.get("CLICKHOUSE_HOST", "127.0.0.1") in ("127.0.0.1", "localhost"):
            # Use an isolated local port (18123) so we never collide with a stale 8123 port-forward.
            temp_pf = subprocess.Popen(
                ["kubectl", "-n", ns, "port-forward", "svc/clickhouse", "18123:8123"],
                cwd=ROOT, env=env, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL,
            )
            os.environ["CLICKHOUSE_PORT"] = "18123"
            time.sleep(3)

    try:
        rec = recovery_time(run_id, t_kill, target_job=str(sc["target"]), action=sc["action"])
    finally:
        _stop_proc(temp_pf)
        if prev_ch_port is None:
            os.environ.pop("CLICKHOUSE_PORT", None)
        else:
            os.environ["CLICKHOUSE_PORT"] = prev_ch_port
    # Prefer running consistency audit in cluster on Windows or via spark-submit on Linux
    try:
        cmd = [bash, "scripts/run_in_cluster.sh", "verify-consistency"] if os.name == "nt" else ["spark-submit", "chaos/verify_consistency.py"]
        out = subprocess.check_output(cmd, cwd=ROOT, env=env, text=True)
        json_lines = [ln.strip() for ln in out.splitlines() if ln.strip().startswith("{") and ln.strip().endswith("}")]
        ver = json.loads(json_lines[-1]) if json_lines else {"raw": out.strip()[-400:]}
    except Exception:
        from chaos.verify_consistency import verify
        ver = verify(run_id)

    # Also verify streaming Gold 15m matches batch recomputation from Silver
    svb: dict | str
    try:
        cmd = [bash, "scripts/run_in_cluster.sh", "verify-batch", "15m"] if os.name == "nt" else ["spark-submit", "tests/correctness/verify_stream_vs_batch.py", "--window", "15m"]
        proc = subprocess.run(cmd, cwd=ROOT, env=env, text=True, capture_output=True)
        corr_file = ROOT / "results" / "correctness_15m.json"
        if corr_file.exists():
            svb = json.loads(corr_file.read_text())
        else:
            json_lines = [ln.strip() for ln in proc.stdout.splitlines() if ln.strip().startswith("{") and ln.strip().endswith("}")]
            svb = json.loads(json_lines[-1]) if json_lines else {"exit_code": proc.returncode, "stdout": proc.stdout.strip()[-400:], "stderr": proc.stderr.strip()[-400:]}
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
