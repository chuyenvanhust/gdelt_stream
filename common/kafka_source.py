from pyspark.sql import DataFrame, SparkSession, functions as F
from common.config import load


def read_kafka(spark: SparkSession, job: str, topic_key: str = "events") -> DataFrame:
    """Raw Kafka stream -> normalized columns. `job` selects spark.<job> knobs."""
    cfg = load()
    jcfg = cfg["spark"][job]
    r = (spark.readStream.format("kafka")
         .option("kafka.bootstrap.servers", cfg["kafka"]["bootstrap"])
         .option("subscribe", cfg["kafka"]["topics"][topic_key]["name"])
         .option("startingOffsets", "earliest")              # TODO(decision): earliest vs latest on first start
         .option("failOnDataLoss", "true")                   # loss must be visible in fault experiments
         .option("includeHeaders", "true")
         .option("maxOffsetsPerTrigger", jcfg["max_offsets_per_trigger"]))
    if jcfg.get("min_partitions"):
        r = r.option("minPartitions", jcfg["min_partitions"])
    df = r.load()
    hdr = lambda k: F.expr(f"cast(filter(headers, h -> h.key = '{k}')[0].value as string)")
    return df.select(
        F.col("key").cast("string").alias("event_key"),
        F.col("value").cast("string").alias("raw_line"),
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_ts"),
        hdr("produced_at_ms").cast("long").alias("produced_at_ms"),
        hdr("source_file").alias("source_file"),
    )
