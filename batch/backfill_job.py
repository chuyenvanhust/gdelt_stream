"""Batch backfill: raw zips in S3 -> silver (historical period for baselines & batch-vs-stream checks).
Spark cannot read .zip natively -> binaryFiles + zipfile.
  python -m batch.backfill_job --start 2025-01-01 --end 2025-02-01
"""
import argparse, io, zipfile
from datetime import datetime, timezone
from pyspark.sql import functions as F, Row
from common.config import load, env
from common.s3 import s3
from common.spark import build_spark
from common.tables import SILVER
from common.schemas import EVENT_COLUMNS
from ingestion.replay_producer import list_raw
from streaming.transforms import parse_events


def _lines(kv):
    path, blob = kv
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
            yield Row(raw_line=ln.rstrip("\r\n"), source_file=path, produced_at_ms=None, kafka_ts=None,
                      kafka_partition=None, kafka_offset=None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    a = ap.parse_args()
    cfg = load()
    bucket = env("S3_BUCKET", "gdelt")
    parse = lambda s: datetime.fromisoformat(s.replace("Z", "+00:00")).replace(tzinfo=timezone.utc) if "T" not in s and "+" not in s and not s.endswith("Z") else datetime.fromisoformat(s.replace("Z", "+00:00"))
    files = list_raw(s3(), bucket, cfg["ingestion"]["raw_prefix"], parse(a.start), parse(a.end))
    if not files:
        print(f"No raw files found in s3://{bucket}/{cfg['ingestion']['raw_prefix']} for [{a.start}, {a.end})")
        return

    spark = build_spark("gdelt-backfill")
    paths = ",".join(f"s3a://{bucket}/{key}" for _, key in files)
    rdd = spark.sparkContext.binaryFiles(paths, minPartitions=min(64, len(files))).flatMap(_lines)
    schema = "raw_line string, source_file string, produced_at_ms long, kafka_ts timestamp, kafka_partition int, kafka_offset long"
    df = parse_events(spark.createDataFrame(rdd, schema)).where("is_valid")
    df = (df.where((F.col("event_ts") >= a.start) & (F.col("event_ts") < a.end))
            .dropDuplicates(["GLOBALEVENTID"]).withColumn("silver_ts", F.current_timestamp()))
    cols = [n for n, _ in EVENT_COLUMNS] + ["event_ts", "event_date", "produced_at_ms", "kafka_ts",
                                            "kafka_partition", "kafka_offset", "silver_ts"]
    df.select(*cols).sortWithinPartitions("event_ts").writeTo(SILVER).append()
    # NOTE: do not backfill into a time range the streaming job is also writing (avoids cross-run dups).


if __name__ == "__main__":
    main()
