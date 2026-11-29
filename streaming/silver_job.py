"""Parse + validate + dedup -> Iceberg silver (+ DLQ for invalid rows).

Processing semantics (document in docs/processing_semantics.md):
  Kafka (at-least-once, idempotent producer) -> dropDuplicatesWithinWatermark(GLOBALEVENTID)
  -> Iceberg streaming sink (commit carries queryId+epochId => replayed batch is skipped)  == effectively-once
"""
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.kafka_source import read_kafka
from common.tables import BRONZE, SILVER, SILVER_DLQ, checkpoint
from common.schemas import EVENT_COLUMNS
from streaming.transforms import parse_events
from streaming.listener import ProgressListener


def main():
    cfg = load()
    s = cfg["spark"]["silver"]
    spark = build_spark("gdelt-silver")
    if cfg["observability"]["listener_enabled"]:
        spark.streams.addListener(ProgressListener("silver"))

    if s["source"] == "kafka":
        src = read_kafka(spark, "silver")
    else:  # bronze_iceberg
        src = spark.readStream.format("iceberg").load(BRONZE)   # TODO(impl): add rate limit option, drop unused cols
    parsed = parse_events(src)

    valid = (parsed.where("is_valid")
             .withWatermark("event_ts", s["watermark"])                       # TODO(tune)
             .dropDuplicatesWithinWatermark(["GLOBALEVENTID"])
             .withColumn("silver_ts", F.current_timestamp())
             .select(*[n for n, _ in EVENT_COLUMNS], "event_ts", "event_date",
                     "produced_at_ms", "kafka_ts", "kafka_partition", "kafka_offset", "silver_ts"))
    q1 = (valid.writeStream.format("iceberg").outputMode("append")
          .trigger(processingTime=s["trigger"])                               # TODO(tune)
          .option("checkpointLocation", checkpoint("silver")).option("fanout-enabled", "true")
          .toTable(SILVER))

    dlq = (parsed.where("NOT is_valid")
           .select("raw_line", "invalid_reason", "kafka_partition", "kafka_offset", "kafka_ts"))
    q2 = (dlq.writeStream.format("iceberg").outputMode("append")
          .trigger(processingTime=s["trigger"])
          .option("checkpointLocation", checkpoint("silver_dlq")).toTable(SILVER_DLQ))
    # TODO(tune): two queries read Kafka twice; merge into one foreachBatch split if source read dominates CPU.
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
