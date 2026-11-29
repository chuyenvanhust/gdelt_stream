"""Silver (Iceberg stream) -> sliding-window aggregates -> {Iceberg gold, ClickHouse} + burst scores.

One query per window length (15m / 1h / 24h). Deploy separately for independent resource sizing:
  python -m streaming.gold_job --window 15m
"""
import argparse
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.clickhouse import jdbc_write
from common.tables import SILVER, GOLD, BASELINE, checkpoint
from streaming.transforms import window_agg, DIMS
from streaming.burst import score_bursts
from streaming.listener import ProgressListener


def make_writer(win_label: str, merge_iceberg: bool):
    def _write(batch_df, batch_id: int):
        spark = batch_df.sparkSession
        df = (batch_df.withColumn("version", F.unix_millis(F.current_timestamp()))   # ReplacingMergeTree version
                      .persist())
        if merge_iceberg:                                    # TODO(decision): see config gold.iceberg_merge
            df.createOrReplaceTempView("_gold_batch")
            on = " AND ".join(f"t.{c}=s.{c}" for c in ["window_len", "window_start", *DIMS])
            spark.sql(f"MERGE INTO {GOLD} t USING _gold_batch s ON {on} "
                      f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")   # idempotent per batch
        # --- ClickHouse sink (idempotent: ReplacingMergeTree on window key) ---
        jdbc_write(df, "gold_event_windows")
        # --- burst scores (stream-static join, baseline re-read each batch) ---
        baseline = spark.table(BASELINE).where(F.col("window_len") == win_label)   # TODO(tune): cache/refresh interval
        jdbc_write(score_bursts(df, baseline).withColumn("version", F.unix_millis(F.current_timestamp())), "bursts")
        # --- e2e lag sample: sink time - newest producer timestamp in the window row ---
        # TODO(impl): write p50/p95/max of (now - max_produced_ms) to ops_latency (use approx_percentile)
        df.unpersist()
    return _write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", required=True, help="15m | 1h | 24h (see config spark.gold.windows)")
    a = ap.parse_args()
    cfg = load()
    g = cfg["spark"]["gold"]
    w = next(x for x in g["windows"] if x["len"] == a.window)
    spark = build_spark(f"gdelt-gold-{a.window}")
    if cfg["observability"]["listener_enabled"]:
        spark.streams.addListener(ProgressListener(f"gold_{a.window}"))

    silver = (spark.readStream.format("iceberg")
              .option("streaming-max-rows-per-micro-batch", g["max_rows_per_micro_batch"])     # TODO(tune)
              .load(SILVER)
              .withWatermark("event_ts", g["watermark"]))                                      # TODO(tune)
    agg = window_agg(silver, w["duration"], w["slide"], w["len"], g["dims"])
    (agg.writeStream.outputMode("update")
        .foreachBatch(make_writer(w["len"], g["iceberg_merge"]))
        .trigger(processingTime=g["trigger"])                                                  # TODO(tune)
        .option("checkpointLocation", checkpoint(f"gold_{a.window}"))
        .start().awaitTermination())


if __name__ == "__main__":
    main()
