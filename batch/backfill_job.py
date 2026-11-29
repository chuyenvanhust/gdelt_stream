"""Batch backfill: raw zips in S3 -> silver (historical period for baselines & batch-vs-stream checks).
Spark cannot read .zip natively -> binaryFiles + zipfile.
  python -m batch.backfill_job --start 2025-01-01 --end 2025-02-01
"""
import argparse, io, zipfile
from datetime import datetime
from pyspark.sql import functions as F, Row
from common.config import load
from common.spark import build_spark
from common.tables import SILVER
from common.schemas import EVENT_COLUMNS
from streaming.transforms import parse_events


def _lines(kv):
    path, blob = kv
    with zipfile.ZipFile(io.BytesIO(blob)) as z:
        for ln in io.TextIOWrapper(z.open(z.namelist()[0]), encoding="utf-8", errors="replace"):
            yield Row(raw_line=ln.rstrip("\n"), source_file=path, produced_at_ms=None, kafka_ts=None,
                      kafka_partition=None, kafka_offset=None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", required=True)
    ap.add_argument("--end", required=True)
    a = ap.parse_args()
    cfg = load()
    spark = build_spark("gdelt-backfill")
    # TODO(impl): list only files in [start,end) via boto3 and pass explicit paths (glob on date folders is enough)
    path = f"s3a://gdelt/{cfg['ingestion']['raw_prefix']}/*/*/*/*.export.CSV.zip"
    rdd = spark.sparkContext.binaryFiles(path, minPartitions=64).flatMap(_lines)   # TODO(tune): minPartitions
    schema = "raw_line string, source_file string, produced_at_ms long, kafka_ts timestamp, kafka_partition int, kafka_offset long"
    df = parse_events(spark.createDataFrame(rdd, schema)).where("is_valid")
    df = (df.where((F.col("event_ts") >= a.start) & (F.col("event_ts") < a.end))
            .dropDuplicates(["GLOBALEVENTID"]).withColumn("silver_ts", F.current_timestamp()))
    cols = [n for n, _ in EVENT_COLUMNS] + ["event_ts", "event_date", "produced_at_ms", "kafka_ts",
                                            "kafka_partition", "kafka_offset", "silver_ts"]
    df.select(*cols).sortWithinPartitions("event_ts").writeTo(SILVER).append()
    # NOTE: do not backfill into a time range the streaming job is also writing (dups) -> TODO(decision) separate range


if __name__ == "__main__":
    main()
