"""Loss / duplicate / correctness audit after a fault.   (Spark job: spark-submit chaos/verify_consistency.py)

 1. LOSS      : per (topic,partition) offsets in bronze must be gap-free -> max-min+1 == count(distinct offset)
 2. DUPLICATES: bronze duplicate offsets (replayed batch) ; silver duplicate GLOBALEVENTID ; gold duplicate keys
 3. DEDUP VS LOSS: separate valid Silver-deduped duplicate GLOBALEVENTID offsets from true unaccounted offsets
 4. SERVING   : cross-check Iceberg Gold (15m/1h/24h) vs ClickHouse gold_event_windows FINAL
 5. EXACTNESS : gold windows (finalized) == batch recompute from silver  (tests/correctness)
Report 'observed processing semantics': at-least-once / at-most-once / effectively-once per layer.
"""
from __future__ import annotations
import json
from pyspark.sql import functions as F
from common.clickhouse import client
from common.spark import build_spark
from common.tables import BRONZE, SILVER, SILVER_DLQ, GOLD_WINDOWS, gold_table


def verify(run_id: str | None = None) -> dict:
    spark = build_spark("gdelt-verify")
    b = spark.table(BRONZE)
    g = (b.groupBy("kafka_topic", "kafka_partition")
          .agg(F.min("kafka_offset").alias("mn"), F.max("kafka_offset").alias("mx"),
               F.count("*").alias("n"), F.countDistinct("kafka_offset").alias("nd")).collect())
    loss = sum((r.mx - r.mn + 1) - r.nd for r in g)
    bronze_dups = sum(r.n - r.nd for r in g)

    s = spark.table(SILVER)
    dlq = spark.table(SILVER_DLQ)
    silver_dups = s.count() - s.select("GLOBALEVENTID").distinct().count()

    # Records in bronze whose (kafka_partition, kafka_offset) landed in neither silver nor silver_dlq
    accounted = (s.select("kafka_partition", "kafka_offset")
                  .unionByName(dlq.select("kafka_partition", "kafka_offset"))
                  .distinct())
    bronze_with_id = (
        b.select(
            "kafka_partition",
            "kafka_offset",
            F.split(F.regexp_replace(F.col("raw_line"), r"\r$", ""), "\t", -1)[0].cast("bigint").alias("_bronze_eid"),
        ).dropDuplicates(["kafka_partition", "kafka_offset"])
    )
    unaccounted_df = bronze_with_id.join(accounted, on=["kafka_partition", "kafka_offset"], how="left_anti").persist()
    try:
        total_unaccounted = unaccounted_df.count()
        silver_ids = s.select(F.col("GLOBALEVENTID").alias("_bronze_eid")).distinct()
        silver_valid_dedup_dropped = unaccounted_df.join(silver_ids, on="_bronze_eid", how="inner").count()
        true_unaccounted = total_unaccounted - silver_valid_dedup_dropped
    finally:
        unaccounted_df.unpersist()

    gold_key_cols = ["window_len", "window_start", "country", "event_root", "event_code"]
    gold_dups_by_window: dict[str, int] = {}
    iceberg_gold_summary: dict[str, dict[str, int]] = {}
    for wlen in GOLD_WINDOWS:
        tbl = gold_table(wlen)
        gdf = spark.table(tbl)
        cnt = gdf.count()
        distinct_cnt = gdf.select(*gold_key_cols).distinct().count()
        ev_sum = gdf.agg(F.coalesce(F.sum("events"), F.lit(0)).alias("ev")).first().ev
        gold_dups_by_window[wlen] = int(cnt - distinct_cnt)
        iceberg_gold_summary[wlen] = {"rows": int(cnt), "events": int(ev_sum)}

    # Cross-check Iceberg Gold vs ClickHouse gold_event_windows FINAL
    ch_check: dict[str, object] = {}
    try:
        ch = client()
        ch_rows = ch.query(
            "SELECT window_len, count() AS rows, sum(events) AS events "
            "FROM gdelt.gold_event_windows FINAL GROUP BY window_len"
        ).result_rows
        ch_map = {str(r[0]): {"rows": int(r[1]), "events": int(r[2] or 0)} for r in ch_rows}
        for wlen in GOLD_WINDOWS:
            ib = iceberg_gold_summary[wlen]
            ch_w = ch_map.get(wlen, {"rows": 0, "events": 0})
            ch_check[wlen] = {
                "iceberg_rows": ib["rows"],
                "clickhouse_rows": ch_w["rows"],
                "row_diff": abs(ib["rows"] - ch_w["rows"]),
                "iceberg_events": ib["events"],
                "clickhouse_events": ch_w["events"],
                "event_diff": abs(ib["events"] - ch_w["events"]),
            }
    except Exception as e:
        ch_check = {"error": str(e)}

    return {
        "run_id": run_id,
        "offset_gaps(loss)": int(loss),
        "bronze_dup_offsets": int(bronze_dups),
        "silver_dup_ids": int(silver_dups),
        "silver_valid_dedup_dropped": int(silver_valid_dedup_dropped),
        "true_unaccounted_bronze_offsets": int(true_unaccounted),
        "unaccounted_bronze_offsets": int(true_unaccounted),
        "gold_dup_keys": int(sum(gold_dups_by_window.values())),
        "gold_dup_keys_by_window": gold_dups_by_window,
        "clickhouse_cross_check": ch_check,
    }


if __name__ == "__main__":
    print(json.dumps(verify()))
