"""Replay historical raw files as a stream into Kafka.

  python -m ingestion.replay_producer --speedup 60 --max-rate 50000 --run-id exp1_r50k

Pacing: file i (event time t_i) is released at  t0 + (t_i - t_first)/speedup.
Optional token-bucket cap (events/s) -> used for the throughput experiment (find the rate where lag grows).
"""
import argparse, io, time, zipfile
from datetime import datetime, timezone
from common.config import load, env
from common.s3 import s3
from ingestion.kafka_common import make_producer, send_line


def list_raw(c, bucket, prefix, start, end):
    keys = []
    for page in c.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=prefix):
        for o in page.get("Contents", []):
            k = o["Key"]
            if k.endswith(".export.CSV.zip"):
                t = datetime.strptime(k.rsplit("/", 1)[1][:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
                if start <= t < end:
                    keys.append((t, k))
    return sorted(keys)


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
    ap.add_argument("--duration-s", type=float, default=0, help="stop after N seconds (experiments)")
    a = ap.parse_args()
    parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00"))
    bucket, c, prod = env("S3_BUCKET", "gdelt"), s3(), make_producer()
    topic = cfg["kafka"]["topics"]["events"]["name"]
    files = list_raw(c, bucket, cfg["ingestion"]["raw_prefix"], parse(a.start), parse(a.end))
    tb, t_wall0, sent, t_begin = TokenBucket(a.max_rate), time.time(), 0, time.time()
    for t, key in files:
        due = t_wall0 + (t - files[0][0]).total_seconds() / a.speedup
        if a.speedup < 1e6 and (d := due - time.time()) > 0:
            time.sleep(d)
        body = c.get_object(Bucket=bucket, Key=key)["Body"].read()
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
                tb.take()
                send_line(prod, topic, ln.rstrip("\n"), key)
                sent += 1
                if sent % 10000 == 0:
                    prod.poll(0)
        prod.flush()
        print(f"{key} sent_total={sent} rate={sent / (time.time() - t_begin):.0f}/s", flush=True)
        if a.duration_s and time.time() - t_begin > a.duration_s:
            break


if __name__ == "__main__":
    main()
