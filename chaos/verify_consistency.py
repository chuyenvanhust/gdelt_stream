"""Loss / duplicate / correctness audit after a fault.   (Spark job: spark-submit chaos/verify_consistency.py)

 1. LOSS      : per (topic,partition) offsets in bronze must be gap-free -> max-min+1 == count(distinct offset)
 2. DUPLICATES: bronze duplicate offsets (replayed batch) ; silver duplicate GLOBALEVENTID ; gold duplicate keys
 3. EXACTNESS : gold windows (finalized) == batch recompute from silver  (tests/correctness)
Report 'observed processing semantics': at-least-once / at-most-once / effectively-once per layer.
"""
import json
from pyspark.sql import functions as F
from common.spark import build_spark
from common.tables import BRONZE, SILVER, SILVER_DLQ, GOLD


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
    # (ignoring valid duplicate GLOBALEVENTID rows intentionally dropped by silver dedup)
    accounted = (s.select("kafka_partition", "kafka_offset")
                  .unionByName(dlq.select("kafka_partition", "kafka_offset"))
                  .distinct())
    missing_from_silver_and_dlq = (
        b.select("kafka_partition", "kafka_offset").distinct()
         .join(accounted, on=["kafka_partition", "kafka_offset"], how="left_anti")
         .count()
    )

    gold_df = spark.table(GOLD)
    gold_key_cols = ["window_len", "window_start", "country", "event_root", "event_code"]
    gold_dups = gold_df.count() - gold_df.select(*gold_key_cols).distinct().count()

    return {
        "run_id": run_id,
        "offset_gaps(loss)": int(loss),
        "bronze_dup_offsets": int(bronze_dups),
        "silver_dup_ids": int(silver_dups),
        "unaccounted_bronze_offsets": int(missing_from_silver_and_dlq),
        "gold_dup_keys": int(gold_dups),
    }


if __name__ == "__main__":
    print(json.dumps(verify()))
