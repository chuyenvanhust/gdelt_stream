"""Kafka -> Iceberg bronze (raw, append-only, with Kafka coordinates for loss/dup audits)."""
from common.config import load
from common.spark import build_spark
from common.kafka_source import read_kafka
from common.tables import BRONZE, checkpoint
from streaming.listener import ProgressListener


def main():
    cfg = load()
    spark = build_spark("gdelt-bronze")
    if cfg["observability"]["listener_enabled"]:
        spark.streams.addListener(ProgressListener("bronze"))
    q = (read_kafka(spark, "bronze").writeStream.format("iceberg").outputMode("append")
         .trigger(processingTime=cfg["spark"]["bronze"]["trigger"])           # TODO(tune)
         .option("checkpointLocation", checkpoint("bronze"))
         .option("fanout-enabled", "true")
         .toTable(BRONZE))
    q.awaitTermination()


if __name__ == "__main__":
    main()
