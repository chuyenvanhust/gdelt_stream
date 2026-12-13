"""Live mode: poll lastupdate.txt every N s, verify MD5, store immutable raw zip, publish lines to Kafka.
GDELT publishes a new file every 15 minutes => real live rate is LOW; use replay_producer for load tests."""
import hashlib, io, time, zipfile
from datetime import datetime, timezone
import requests
from common.config import load, env
from common.s3 import s3, exists
from ingestion.kafka_common import make_producer, send_line
from ingestion.gdelt_downloader import key_for


def poll_once(cfg: dict, c, bucket: str, prod, seen: set[str]) -> int:
    base = cfg["ingestion"]["gdelt_base_url"]
    topic = cfg["kafka"]["topics"]["events"]["name"]
    prefix = cfg["ingestion"]["raw_prefix"]
    resp = requests.get(f"{base}/lastupdate.txt", timeout=30)
    resp.raise_for_status()
    published = 0
    for line in resp.text.splitlines():
        parts = line.split()
        if len(parts) != 3:
            continue
        _size, md5, url = parts
        if not url.endswith(".export.CSV.zip") or url in seen:
            continue
        t = datetime.strptime(url.rsplit("/", 1)[1][:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        key = key_for(prefix, url, t)
        if exists(c, bucket, key):
            # Preserve immutable raw zone and avoid duplicate publishes across poller restarts
            seen.add(url)
            continue
        zresp = requests.get(url, timeout=120)
        zresp.raise_for_status()
        body = zresp.content
        if hashlib.md5(body).hexdigest() != md5:
            raise ValueError(f"MD5 mismatch for {url}")
        c.put_object(Bucket=bucket, Key=key, Body=body, Metadata={"source-url": url, "md5": md5})
        with zipfile.ZipFile(io.BytesIO(body)) as z:
            for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
                send_line(prod, topic, ln.rstrip("\r\n"), url)
                published += 1
        prod.flush()
        seen.add(url)
    return published


def main():
    cfg = load()
    interval = cfg["ingestion"]["live_poll_interval_s"]
    seen, prod, c, bucket = set(), make_producer(), s3(), env("S3_BUCKET", "gdelt")
    backoff = 0
    while True:
        try:
            poll_once(cfg, c, bucket, prod, seen)
            backoff = 0
            time.sleep(interval)
        except Exception as e:
            backoff = min(300, max(5, backoff * 2 if backoff else 5))
            print(f"live_poller error (retry in {backoff}s): {e}", flush=True)
            time.sleep(backoff)


if __name__ == "__main__":
    main()
