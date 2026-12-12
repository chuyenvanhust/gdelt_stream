"""Historical baseline per (window_len, week-slot, dims): mean/std of window counts over lookback.
Run after backfill:  python -m batch.baseline_job [--start ISO] [--end ISO]
"""
import argparse
from datetime import timedelta
from pyspark.sql import functions as F
from common.config import load
from common.s3 import parse_utc_iso
from common.spark import build_spark
from common.clickhouse import client, jdbc_write
from common.tables import SILVER, BASELINE
from streaming.transforms import window_agg, slot_expr, DIMS


def _sync_clickhouse_baseline(out, db: str) -> None:
    """Atomically swap ClickHouse baseline_slot via staging table (falls back to truncate+load if unsupported)."""
    ch = client()
    staging = "baseline_slot_staging"
    try:
        ch.command(f"DROP TABLE IF EXISTS {db}.{staging}")
        ch.command(f"CREATE TABLE {db}.{staging} AS {db}.baseline_slot")
        jdbc_write(out, staging)
        ch.command(f"EXCHANGE TABLES {db}.baseline_slot AND {db}.{staging}")
        ch.command(f"DROP TABLE IF EXISTS {db}.{staging}")
    except Exception:
        ch.command(f"DROP TABLE IF EXISTS {db}.{staging}")
        ch.command(f"TRUNCATE TABLE IF EXISTS {db}.baseline_slot")
        jdbc_write(out, "baseline_slot")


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
    max_ts_raw = silver_all.agg(F.max("event_ts")).first()[0]
    if max_ts_raw is None:
        raise RuntimeError(f"No rows found in {SILVER}; run batch.backfill_job first.")

    max_ts = parse_utc_iso(max_ts_raw)
    effective_end = min(max_ts, parse_utc_iso(a.end)) if a.end else max_ts

    if a.start:
        start_ts = parse_utc_iso(a.start)
    else:
        start_ts = effective_end - timedelta(days=days)

    silver = silver_all.where(
        (F.col("event_ts") >= F.to_timestamp(F.lit(start_ts.isoformat())))
        & (F.col("event_ts") < F.to_timestamp(F.lit(effective_end.isoformat())))
    )

    out = None
    start_lit = F.to_timestamp(F.lit(start_ts.isoformat()))
    end_lit = F.to_timestamp(F.lit(effective_end.isoformat()))
    for w in cfg["spark"]["gold"]["windows"]:
        wa = (window_agg(silver, w["duration"], w["slide"], w["len"], dims)
              .where((F.col("window_start") >= start_lit) & (F.col("window_end") <= end_lit))
              .withColumn("slot", slot_expr("window_start", cfg["burst"]["slot_minutes"])))
        # Account for zero-event weeks (zero-omission bias) using total observed instances per slot:
        #   mean = sum(events) / N_slot
        #   std  = sqrt(max(0, sum(events^2) / N_slot - mean^2))
        slot_counts = (wa.select("window_start", "slot").distinct()
                         .groupBy("slot")
                         .agg(F.count(F.lit(1)).alias("slot_n_obs")))
        b = (wa.groupBy("window_len", "slot", *dims)
               .agg(F.sum("events").alias("_sum_events"),
                    F.sum(F.col("events").cast("double") * F.col("events").cast("double")).alias("_sum_sq"))
               .join(slot_counts, on="slot", how="inner")
               .withColumn("n_obs", F.col("slot_n_obs").cast("bigint"))
               .withColumn("mean_events", F.col("_sum_events").cast("double") / F.col("slot_n_obs"))
               .withColumn("std_events", F.sqrt(F.greatest(
                   F.lit(0.0),
                   (F.col("_sum_sq") / F.col("slot_n_obs")) - F.pow(F.col("mean_events"), 2),
               ))))
        for col in DIMS:
            if col not in dims:
                b = b.withColumn(col, F.lit(""))
        b = b.select("window_len", "slot", *DIMS, "mean_events", "std_events", "n_obs")
        out = b if out is None else out.unionByName(b)

    out = out.persist()
    try:
        out.writeTo(BASELINE).using("iceberg").createOrReplace()      # small table under warehouse/baseline/
        _sync_clickhouse_baseline(out, cfg["clickhouse"]["database"])
    finally:
        out.unpersist()


if __name__ == "__main__":
    main()
