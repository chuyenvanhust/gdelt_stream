"""Streaming correctness (20% of grade): finalized gold windows (stream) == batch recompute from silver.
  spark-submit tests/correctness/verify_stream_vs_batch.py --window 15m
Only windows with window_end <= (max(event_ts) - watermark) are final; compare those.
Report: #windows compared, #mismatched, max abs diff per metric.  Save to results/correctness_<window>.json
"""
import argparse
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.tables import SILVER, GOLD
from streaming.transforms import window_agg


def main():
    ap = argparse.ArgumentParser(); ap.add_argument("--window", required=True); a = ap.parse_args()
    cfg = load(); g = cfg["spark"]["gold"]
    w = next(x for x in g["windows"] if x["len"] == a.window)
    spark = build_spark("gdelt-verify-stream")
    silver = spark.table(SILVER)
    wm_ts = silver.agg(F.max("event_ts")).first()[0]
    final_before = F.lit(wm_ts) - F.expr(f"interval {g['watermark']}")
    batch = window_agg(silver, w["duration"], w["slide"], w["len"], g["dims"]).where(F.col("window_end") <= final_before)
    stream = spark.table(GOLD).where((F.col("window_len") == w["len"]) & (F.col("window_end") <= final_before))
    keys = ["window_start", *g["dims"]]
    j = batch.alias("b").join(stream.alias("s"), keys, "full_outer")
    bad = j.where((F.coalesce("b.events", F.lit(-1)) != F.coalesce("s.events", F.lit(-1))))
    print({"compared": j.count(), "mismatched": bad.count()})
    bad.show(20, False)   # TODO(impl): persist report + compare mentions/articles; expect 0 mismatches w/o late data
    # TODO(decision): ClickHouse vs Iceberg gold consistency check (sink correctness)


if __name__ == "__main__":
    main()
