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
        src = (spark.readStream.format("iceberg")
               .option("streaming-max-rows-per-micro-batch", s["max_offsets_per_trigger"])
               .load(BRONZE)
               .select("raw_line", "produced_at_ms", "kafka_ts", "kafka_partition", "kafka_offset"))
    parsed = parse_events(src)

    valid = (parsed.where("is_valid")
             .withWatermark("event_ts", s["watermark"])
             .dropDuplicatesWithinWatermark(["GLOBALEVENTID"])
             .withColumn("silver_ts", F.current_timestamp())
             .select(*[n for n, _ in EVENT_COLUMNS], "event_ts", "event_date",
                     "produced_at_ms", "kafka_ts", "kafka_partition", "kafka_offset", "silver_ts"))
    q1 = (valid.writeStream.queryName("silver_valid").format("iceberg").outputMode("append")
          .trigger(processingTime=s["trigger"])
          .option("checkpointLocation", checkpoint("silver")).option("fanout-enabled", "true")
          .toTable(SILVER))

    # Keep DLQ on an independent query without event_ts watermark so malformed rows (null event_ts)
    # never require falling back to wall-clock kafka_ts, which would advance replay watermarks.
    dlq = (parsed.where("NOT is_valid")
           .select("raw_line", "invalid_reason", "kafka_partition", "kafka_offset", "kafka_ts"))
    q2 = (dlq.writeStream.queryName("silver_dlq").format("iceberg").outputMode("append")
          .trigger(processingTime=s["trigger"])
          .option("checkpointLocation", checkpoint("silver_dlq")).toTable(SILVER_DLQ))
    spark.streams.awaitAnyTermination()


if __name__ == "__main__":
    main()
