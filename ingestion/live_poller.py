"""Live mode: poll lastupdate.txt every N s, store raw zip, publish lines to Kafka.
GDELT publishes a new file every 15 minutes => real live rate is LOW; use replay_producer for load tests."""
import io, time, zipfile
import requests
from common.config import load, env
from common.s3 import s3
from ingestion.kafka_common import make_producer, send_line
from ingestion.gdelt_downloader import key_for
from datetime import datetime, timezone


def main():
    cfg = load()
    base, topic = cfg["ingestion"]["gdelt_base_url"], cfg["kafka"]["topics"]["events"]["name"]
    seen, prod, c, bucket = set(), make_producer(), s3(), env("S3_BUCKET", "gdelt")
    while True:
        for line in requests.get(f"{base}/lastupdate.txt", timeout=30).text.splitlines():
            size, md5, url = line.split()
            if not url.endswith(".export.CSV.zip") or url in seen:
                continue
            body = requests.get(url, timeout=120).content
            t = datetime.strptime(url.rsplit("/", 1)[1][:14], "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
            c.put_object(Bucket=bucket, Key=key_for(cfg["ingestion"]["raw_prefix"], url, t), Body=body)
            with zipfile.ZipFile(io.BytesIO(body)) as z:
                for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
                    send_line(prod, topic, ln.rstrip("\n"), url)
            prod.flush()
            seen.add(url)
        time.sleep(cfg["ingestion"]["live_poll_interval_s"])


if __name__ == "__main__":
    main()
