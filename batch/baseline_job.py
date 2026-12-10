"""Historical baseline per (window_len, week-slot, dims): mean/std of window counts over lookback.
Run after backfill:  python -m batch.baseline_job [--start ISO] [--end ISO]
"""
import argparse
from datetime import timedelta
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.clickhouse import client, jdbc_write
from common.tables import SILVER, BASELINE
from streaming.transforms import window_agg, slot_expr, DIMS


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--start", default="", help="Optional ISO start timestamp (overrides lookback from max event_ts)")
    ap.add_argument("--end", default="", help="Optional ISO end timestamp (defaults to max event_ts in silver)")
    a = ap.parse_args()

    cfg = load()
    spark = build_spark("gdelt-baseline")
    days = cfg["burst"]["baseline_lookback_days"]
    dims = cfg["spark"]["gold"]["dims"]

    silver_all = spark.table(SILVER)
    max_ts = silver_all.agg(F.max("event_ts")).first()[0]
    if max_ts is None:
        raise RuntimeError(f"No rows found in {SILVER}; run batch.backfill_job first.")

    if a.start:
        silver = silver_all.where(F.col("event_ts") >= F.to_timestamp(F.lit(a.start)))
    else:
        cutoff = max_ts - timedelta(days=days)
        silver = silver_all.where(F.col("event_ts") >= F.lit(cutoff))
    if a.end:
        silver = silver.where(F.col("event_ts") < F.to_timestamp(F.lit(a.end)))

    out = None
    for w in cfg["spark"]["gold"]["windows"]:
        wa = (window_agg(silver, w["duration"], w["slide"], w["len"], dims)
              .where(F.col("window_end") <= F.lit(max_ts)))  # only complete windows
        b = (wa.withColumn("slot", slot_expr("window_start", cfg["burst"]["slot_minutes"]))
               .groupBy("window_len", "slot", *dims)
               .agg(F.avg("events").alias("mean_events"), F.stddev_pop("events").alias("std_events"),
                    F.count(F.lit(1)).alias("n_obs")))
        for col in DIMS:
            if col not in dims:
                b = b.withColumn(col, F.lit(""))
        b = b.select("window_len", "slot", *DIMS, "mean_events", "std_events", "n_obs")
        out = b if out is None else out.unionByName(b)

    out.writeTo(BASELINE).using("iceberg").createOrReplace()      # small table, full rewrite
    client().command(f"TRUNCATE TABLE IF EXISTS {cfg['clickhouse']['database']}.baseline_slot")
    jdbc_write(out, "baseline_slot")


if __name__ == "__main__":
    main()
