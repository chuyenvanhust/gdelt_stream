"""Measure downloaded GDELT raw files in MinIO/S3 to populate docs/capacity_estimate.md.

Usage:
  python scripts/measure_dataset.py [--sample 50] [--out results/dataset_profile.json]
"""
from __future__ import annotations
import argparse, io, json, sys, zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from common.config import load, env
from common.s3 import s3


def measure(sample_limit: int = 50) -> dict:
    cfg = load()["ingestion"]
    bucket = env("S3_BUCKET", "gdelt")
    prefix = f"{cfg['raw_prefix'].rstrip('/')}/"
    c = s3()

    zip_objs = []
    paginator = c.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
        for obj in page.get("Contents", []):
            key = obj["Key"]
            if key.endswith(".zip") and "/_manifest/" not in key and "/_dead_letter/" not in key:
                zip_objs.append((key, int(obj["Size"])))

    total_files = len(zip_objs)
    total_zip_bytes = sum(sz for _, sz in zip_objs)
    if total_files == 0:
        return {"total_files": 0, "message": f"No raw .zip files found under s3://{bucket}/{prefix}"}

    step = max(1, total_files // min(sample_limit, total_files))
    sampled = zip_objs[::step][:sample_limit]

    sampled_rows = 0
    sampled_tsv_bytes = 0
    sampled_zip_bytes = 0
    malformed_rows = 0

    for key, zsize in sampled:
        body = c.get_object(Bucket=bucket, Key=key)["Body"].read()
        sampled_zip_bytes += zsize
        with zipfile.ZipFile(io.BytesIO(body)) as zf:
            for name in zf.namelist():
                raw = zf.read(name)
                sampled_tsv_bytes += len(raw)
                for line in raw.splitlines():
                    if not line:
                        continue
                    sampled_rows += 1
                    if len(line.split(b"\t")) < 58:
                        malformed_rows += 1

    avg_rows_per_file = sampled_rows / len(sampled) if sampled else 0.0
    avg_tsv_bytes_per_row = sampled_tsv_bytes / sampled_rows if sampled_rows else 0.0
    avg_zip_bytes_per_row = sampled_zip_bytes / sampled_rows if sampled_rows else 0.0
    est_total_rows = int(round(avg_rows_per_file * total_files))
    est_total_tsv_gb = (est_total_rows * avg_tsv_bytes_per_row) / 1e9
    daily_events = avg_rows_per_file * 96.0          # 96 x 15-min files/day
    yearly_events = daily_events * 365.0
    live_rate_eps = avg_rows_per_file / 900.0        # 900s per 15-min file
    malformed_pct = (100.0 * malformed_rows / sampled_rows) if sampled_rows else 0.0

    return {
        "bucket": bucket,
        "prefix": prefix,
        "total_files": total_files,
        "sampled_files": len(sampled),
        "total_zip_mb": round(total_zip_bytes / 1e6, 2),
        "est_total_tsv_gb": round(est_total_tsv_gb, 3),
        "est_total_rows": est_total_rows,
        "rows_per_15m_file": round(avg_rows_per_file, 1),
        "avg_tsv_bytes_per_row": round(avg_tsv_bytes_per_row, 1),
        "avg_zip_bytes_per_row": round(avg_zip_bytes_per_row, 1),
        "daily_events_est": int(round(daily_events)),
        "yearly_events_est": int(round(yearly_events)),
        "live_rate_eps": round(live_rate_eps, 2),
        "sampled_malformed_rows": malformed_rows,
        "sampled_malformed_pct": round(malformed_pct, 4),
    }


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--sample", type=int, default=50, help="Number of raw zip files to sample")
    ap.add_argument("--out", default="results/dataset_profile.json")
    a = ap.parse_args()
    stats = measure(sample_limit=a.sample)
    out_path = Path(a.out)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(stats, indent=2), encoding="utf-8")
    print(json.dumps(stats, indent=2))


if __name__ == "__main__":
    main()
