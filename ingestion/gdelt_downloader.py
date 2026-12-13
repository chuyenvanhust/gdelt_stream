"""Bulk downloader: GDELT masterfilelist -> immutable raw zone in MinIO/S3.
Idempotent (skips existing keys), verifies md5 from masterfilelist, writes a manifest per run.

  python -m ingestion.gdelt_downloader --start 2025-01-01 --end 2025-01-08
"""
import argparse, concurrent.futures as cf, hashlib, json, re, time
from datetime import datetime, timezone
import requests
from common.config import load, env
from common.s3 import s3, exists, ensure_bucket, parse_utc_iso

PAT = {"export": r"\.export\.CSV\.zip$", "mentions": r"\.mentions\.CSV\.zip$", "gkg": r"\.gkg\.csv\.zip$"}


def list_files(base: str, kinds, start: datetime, end: datetime):
    resp = requests.get(f"{base}/masterfilelist.txt", timeout=120)
    resp.raise_for_status()
    txt = resp.text
    for line in txt.splitlines():
        parts = line.split()
        if len(parts) != 3:
            continue
        size, md5, url = parts
        ts = re.search(r"/(\d{14})\.", url)
        if not ts:
            continue
        t = datetime.strptime(ts.group(1), "%Y%m%d%H%M%S").replace(tzinfo=timezone.utc)
        if start <= t < end and any(re.search(PAT[k], url) for k in kinds):
            yield url, md5, int(size), t


def key_for(prefix: str, url: str, t: datetime) -> str:
    return f"{prefix}/{t:%Y/%m/%d}/{url.rsplit('/', 1)[1]}"


def fetch_one(client, bucket, prefix, url, md5, size, t, retries: int = 3):
    key = key_for(prefix, url, t)
    if exists(client, bucket, key):                      # immutable: never overwrite
        return key, "skipped"
    last_err = None
    for attempt in range(retries):
        try:
            r = requests.get(url, timeout=120)
            r.raise_for_status()
            if hashlib.md5(r.content).hexdigest() != md5:  # GDELT md5 is in masterfilelist
                raise ValueError(f"md5 mismatch {url}")
            client.put_object(Bucket=bucket, Key=key, Body=r.content, Metadata={"source-url": url, "md5": md5})
            return key, "downloaded"
        except Exception as e:
            last_err = e
            if attempt + 1 < retries:
                time.sleep(2 ** attempt)
    raise last_err


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    a = ap.parse_args()
    cfg = load()["ingestion"]
    bucket, c = env("S3_BUCKET", "gdelt"), s3()
    ensure_bucket(c, bucket)
    files = list(list_files(cfg["gdelt_base_url"], cfg["kinds"], parse_utc_iso(a.start), parse_utc_iso(a.end)))
    print(f"{len(files)} files in range")
    results = {"downloaded": 0, "skipped": 0, "failed": []}
    failed_items = []
    with cf.ThreadPoolExecutor(cfg["download_workers"]) as ex:     # TODO(tune): download_workers
        futs = {ex.submit(fetch_one, c, bucket, cfg["raw_prefix"], *f): f for f in files}
        for fu in cf.as_completed(futs):
            try:
                results[fu.result()[1]] += 1
            except Exception as e:
                failed_items.append((futs[fu], str(e)))

    # Second-pass retry queue for transient failures before writing dead-letter list
    if failed_items:
        time.sleep(2)
        for item, _first_err in failed_items:
            try:
                _, status = fetch_one(c, bucket, cfg["raw_prefix"], *item, retries=2)
                results[status] += 1
            except Exception as e:
                results["failed"].append({"url": item[0], "md5": item[1], "err": str(e)})

    ts_now = int(time.time())
    if results["failed"]:
        dlq_key = f"{cfg['raw_prefix']}/_dead_letter/{ts_now}.json"
        c.put_object(
            Bucket=bucket,
            Key=dlq_key,
            Body=json.dumps({"range": [a.start, a.end], "failed": results["failed"]}, indent=2).encode(),
        )
        results["dead_letter_key"] = dlq_key

    man = f"{cfg['raw_prefix']}/_manifest/{ts_now}.json"
    c.put_object(Bucket=bucket, Key=man, Body=json.dumps({"range": [a.start, a.end], **results}).encode())
    print(results["downloaded"], "new,", results["skipped"], "skipped,", len(results["failed"]), "failed")


if __name__ == "__main__":
    main()
