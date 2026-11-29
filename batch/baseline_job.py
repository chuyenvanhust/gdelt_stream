"""Historical baseline per (window_len, week-slot, dims): mean/std of window counts over lookback.
Run after backfill:  python -m batch.baseline_job
"""
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.clickhouse import jdbc_write
from common.tables import SILVER, BASELINE
from streaming.transforms import window_agg, slot_expr, DIMS


def main():
    cfg = load()
    spark = build_spark("gdelt-baseline")
    days = cfg["burst"]["baseline_lookback_days"]
    silver = spark.table(SILVER).where(F.col("event_ts") >= F.date_sub(F.current_date(), days))
    out = None
    for w in cfg["spark"]["gold"]["windows"]:
        wa = window_agg(silver, w["duration"], w["slide"], w["len"], cfg["spark"]["gold"]["dims"])
        # TODO(decision): only full windows? (window_end <= max(event_ts)); zero-fill missing windows (mean biased up otherwise)
        b = (wa.withColumn("slot", slot_expr("window_start", cfg["burst"]["slot_minutes"]))
               .groupBy("window_len", "slot", *DIMS)
               .agg(F.avg("events").alias("mean_events"), F.stddev_pop("events").alias("std_events"),
                    F.count(F.lit(1)).alias("n_obs")))
        out = b if out is None else out.unionByName(b)
    out.writeTo(BASELINE).using("iceberg").createOrReplace()      # small table, full rewrite
    jdbc_write(out, "baseline_slot")                              # TODO(impl): truncate CH table before insert


if __name__ == "__main__":
    main()
