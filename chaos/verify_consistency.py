"""Loss / duplicate / correctness audit after a fault.   (Spark job: spark-submit chaos/verify_consistency.py)

 1. LOSS      : per (topic,partition) offsets in bronze must be gap-free -> max-min+1 == count(distinct offset)
 2. DUPLICATES: bronze duplicate offsets (replayed batch) ; silver duplicate GLOBALEVENTID ; gold duplicate keys
 3. EXACTNESS : gold windows (finalized) == batch recompute from silver  (tests/correctness)
Report 'observed processing semantics': at-least-once / at-most-once / effectively-once per layer.
"""
from pyspark.sql import functions as F
from common.spark import build_spark
from common.tables import BRONZE, SILVER, GOLD


def verify(run_id: str | None = None) -> dict:
    spark = build_spark("gdelt-verify")
    b = spark.table(BRONZE)
    g = (b.groupBy("kafka_topic", "kafka_partition")
          .agg(F.min("kafka_offset").alias("mn"), F.max("kafka_offset").alias("mx"),
               F.count("*").alias("n"), F.countDistinct("kafka_offset").alias("nd")).collect())
    loss = sum((r.mx - r.mn + 1) - r.nd for r in g)
    bronze_dups = sum(r.n - r.nd for r in g)
    s = spark.table(SILVER)
    silver_dups = s.count() - s.select("GLOBALEVENTID").distinct().count()
    # events present in bronze (valid) but missing in silver (excluding DLQ) -> TODO(impl) join on kafka_partition/offset
    return {"offset_gaps(loss)": loss, "bronze_dup_offsets": bronze_dups, "silver_dup_ids": silver_dups}
    # TODO(impl): + synthetic ledger: count of produced ids from producer log vs silver ids (end-to-end loss incl. producer)


if __name__ == "__main__":
    print(verify())
