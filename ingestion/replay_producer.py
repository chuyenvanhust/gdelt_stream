"""Replay historical raw files as a stream into Kafka.

  python -m ingestion.replay_producer --speedup 60 --max-rate 50000 --run-id exp1_r50k

Pacing: file i (event time t_i) is released at  t0 + (t_i - t_first)/speedup.
Optional token-bucket cap (events/s) -> used for the throughput experiment (find the rate where lag grows).
"""
import argparse, io, os, time, zipfile
from datetime import datetime, timezone
from common.config import load, env
from common.s3 import s3, list_raw, parse_utc_iso
from ingestion.kafka_common import make_producer, send_line


def _update_replay_clock(ch_state: dict, run_id: str, event_ts: datetime) -> None:
    """Best-effort update of gdelt.ops_replay_clock so probes/bursts match Kafka input event-time."""
    try:
        if ch_state["client"] is None:
            from common.clickhouse import client
            ch_state["client"] = client()
        ch_state["client"].insert(
            "ops_replay_clock",
            [[run_id, event_ts.astimezone(timezone.utc), datetime.now(timezone.utc)]],
            column_names=["run_id", "event_ts", "updated_at"],
        )
    except Exception:
        ch_state["client"] = None


class TokenBucket:
    def __init__(self, rate):
        self.rate, self.tokens, self.t = rate, rate, time.time()

    def take(self, n=1):
        if not self.rate:
            return
        now = time.time()
        self.tokens = min(self.rate, self.tokens + (now - self.t) * self.rate)
        self.t = now
        if self.tokens < n:
            time.sleep((n - self.tokens) / self.rate)
            self.tokens = 0
        else:
            self.tokens -= n


def main():
    cfg = load()
    rc = cfg["ingestion"]["replay"]
    ap = argparse.ArgumentParser()
    ap.add_argument("--speedup", type=float, default=rc["speedup"])
    ap.add_argument("--max-rate", type=float, default=rc["max_rate_eps"])
    ap.add_argument("--start", default=rc["start"])
    ap.add_argument("--end", default=rc["end"])
    ap.add_argument("--run-id", default=os.environ.get("RUN_ID", "dev"))
    ap.add_argument("--duration-s", type=float, default=0, help="stop after N seconds (experiments)")
    a = ap.parse_args()
    bucket, c, prod = env("S3_BUCKET", "gdelt"), s3(), make_producer()
    topic = cfg["kafka"]["topics"]["events"]["name"]
    files = list_raw(c, bucket, cfg["ingestion"]["raw_prefix"], parse_utc_iso(a.start), parse_utc_iso(a.end))
    tb, t_wall0, sent, t_begin = TokenBucket(a.max_rate), time.time(), 0, time.time()
    ch_state = {"client": None}
    for t, key in files:
        due = t_wall0 + (t - files[0][0]).total_seconds() / a.speedup
        if a.speedup < 1e6 and (d := due - time.time()) > 0:
            time.sleep(d)
        _update_replay_clock(ch_state, a.run_id, t)
        body = c.get_object(Bucket=bucket, Key=key)["Body"].read()
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
                tb.take()
                send_line(prod, topic, ln.rstrip("\r\n"), key)
                sent += 1
                if sent % 10000 == 0:
                    prod.poll(0)
        prod.flush()
        _update_replay_clock(ch_state, a.run_id, t)
        elapsed = max(1e-6, time.time() - t_begin)
        print(f"{key} sent_total={sent} rate={sent / elapsed:.0f}/s", flush=True)
        if a.duration_s and time.time() - t_begin > a.duration_s:
            break


if __name__ == "__main__":
    main()
