"""Silver (Iceberg stream) -> sliding-window aggregates -> {Iceberg gold, ClickHouse} + burst scores.

One query per window length (15m / 1h / 24h). Deploy separately for independent resource sizing:
  python -m streaming.gold_job --window 15m
"""
from __future__ import annotations
import argparse, os, time
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.clickhouse import client, jdbc_write
from common.tables import SILVER, gold_table, BASELINE, checkpoint
from streaming.transforms import window_agg, DIMS
from streaming.burst import score_bursts
from streaming.listener import ProgressListener


def make_writer(win_label: str, merge_iceberg: bool, dims: list[str]):
    run_id = os.environ.get("RUN_ID", "dev")
    job_name = f"gold_{win_label}"
    target_gold = gold_table(win_label)
    baseline_cache = {"df": None, "refreshed_at": 0.0}
    refresh_s = 300.0  # refresh static baseline every 5 min

    def _get_baseline(spark):
        now = time.time()
        if baseline_cache["df"] is None or (now - baseline_cache["refreshed_at"]) > refresh_s:
            if baseline_cache["df"] is not None:
                baseline_cache["df"].unpersist()
            baseline_cache["df"] = spark.table(BASELINE).where(F.col("window_len") == win_label).persist()
            baseline_cache["refreshed_at"] = now
        return baseline_cache["df"]

    def _write(batch_df, batch_id: int):
        if batch_df.isEmpty():
            return
        spark = batch_df.sparkSession
        df = batch_df.withColumn("version", F.unix_millis(F.current_timestamp()))
        # Ensure fixed Iceberg/ClickHouse schema columns exist even when config.spark.gold.dims is reduced
        for col in DIMS:
            if col not in df.columns:
                df = df.withColumn(col, F.lit(""))
        df = df.select("window_len", "window_start", "window_end", *DIMS,
                       "events", "mentions", "articles", "avg_tone", "avg_goldstein",
                       "max_produced_ms", "version").persist()
        try:
            if merge_iceberg:
                df.createOrReplaceTempView("_gold_batch")
                on = " AND ".join(f"t.{c}=s.{c}" for c in ["window_len", "window_start", *DIMS])
                spark.sql(f"MERGE INTO {target_gold} t USING _gold_batch s ON {on} "
                          f"WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
            # --- ClickHouse sink (idempotent: ReplacingMergeTree on window key) ---
            jdbc_write(df, "gold_event_windows")
            # --- burst scores (stream-static join with periodically refreshed baseline) ---
            baseline = _get_baseline(spark)
            bursts_df = score_bursts(df, baseline, dims=dims).withColumn("version", F.unix_millis(F.current_timestamp()))
            jdbc_write(bursts_df, "bursts")
            # --- e2e lag sample: sink time - newest producer timestamp in each window row ---
            now_ms = int(time.time() * 1000)
            lat = (df.where(F.col("max_produced_ms") > 0)
                     .select((F.lit(now_ms) - F.col("max_produced_ms")).alias("lag_ms"))
                     .agg(F.expr("percentile_approx(lag_ms, 0.50)").alias("p50"),
                          F.expr("percentile_approx(lag_ms, 0.95)").alias("p95"),
                          F.max("lag_ms").alias("mx"))
                     .first())
            if lat and lat.p50 is not None:
                try:
                    client().insert(
                        load()["observability"]["latency_table"],
                        [[run_id, job_name, int(batch_id), float(lat.p50), float(lat.p95), float(lat.mx)]],
                        column_names=["run_id", "job", "batch_id", "e2e_p50_ms", "e2e_p95_ms", "e2e_max_ms"],
                    )
                except Exception as e:
                    print("ops_latency insert error:", e)
        finally:
            df.unpersist()
    return _write


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", required=True, help="15m | 1h | 24h (see config spark.gold.windows)")
    a = ap.parse_args()
    cfg = load()
    g = cfg["spark"]["gold"]
    w = next(x for x in g["windows"] if x["len"] == a.window)
    dims = g["dims"]
    spark = build_spark(f"gdelt-gold-{a.window}")
    if cfg["observability"]["listener_enabled"]:
        spark.streams.addListener(ProgressListener(f"gold_{a.window}"))

    silver = (spark.readStream.format("iceberg")
              .option("streaming-max-rows-per-micro-batch", g["max_rows_per_micro_batch"])
              .load(SILVER)
              .withWatermark("event_ts", g["watermark"]))
    agg = window_agg(silver, w["duration"], w["slide"], w["len"], dims)
    (agg.writeStream.outputMode("update")
        .foreachBatch(make_writer(w["len"], g["iceberg_merge"], dims))
        .trigger(processingTime=g["trigger"])
        .option("checkpointLocation", checkpoint(f"gold_{a.window}"))
        .start().awaitTermination())


if __name__ == "__main__":
    main()
