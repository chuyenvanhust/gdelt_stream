"""SparkSession factory shared by all jobs (Iceberg + S3A + RocksDB state + metrics)."""
from __future__ import annotations
import os
from pyspark import SparkConf
from pyspark.sql import SparkSession
from common.config import load


def build_spark(app: str, extra: dict | None = None) -> SparkSession:
    cfg = load()
    s3 = {
        "spark.hadoop.fs.s3a.endpoint": os.environ.get("S3_ENDPOINT", "http://minio.gdelt.svc:9000"),
        "spark.hadoop.fs.s3a.access.key": os.environ.get("S3_ACCESS_KEY", ""),
        "spark.hadoop.fs.s3a.secret.key": os.environ.get("S3_SECRET_KEY", ""),
        "spark.hadoop.fs.s3a.path.style.access": "true",
        "spark.hadoop.fs.s3a.connection.ssl.enabled": "false",
        "spark.hadoop.fs.s3a.fast.upload": "true",           # TODO(tune): s3a threads / buffer for checkpoint+Iceberg writes
        "spark.hadoop.fs.s3a.connection.maximum": "64",      # TODO(tune)
    }
    conf = {
        "spark.sql.session.timeZone": "UTC",                  # slot math must match ClickHouse (UTC)
        "spark.sql.extensions": "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        "spark.sql.catalog.gdelt": "org.apache.iceberg.spark.SparkCatalog",
        # Hadoop catalog on S3A is safe because each Gold window writes to its own Iceberg table
        # (gdelt.gold.event_windows_{15m,1h,24h}) -> single writer per table (ADR-0003).
        "spark.sql.catalog.gdelt.type": "hadoop",
        "spark.sql.catalog.gdelt.warehouse": cfg["storage"]["warehouse"],
        "spark.sql.streaming.metricsEnabled": "true",
        "spark.sql.streaming.stateStore.providerClass":
            "org.apache.spark.sql.execution.streaming.state.RocksDBStateStoreProvider"
            if cfg["spark"]["state_store"] == "rocksdb" else
            "org.apache.spark.sql.execution.streaming.state.HDFSBackedStateStoreProvider",
        "spark.sql.streaming.stateStore.rocksdb.changelogCheckpointing.enabled": "true",  # faster commits/recovery
        "spark.sql.streaming.minBatchesToRetain": "20",       # TODO(tune): checkpoint retention vs storage
        "spark.sql.streaming.noDataMicroBatches.enabled": "true",
        "spark.ui.prometheus.enabled": "true",
        "spark.metrics.conf.*.sink.prometheusServlet.class": "org.apache.spark.metrics.sink.PrometheusServlet",
        "spark.metrics.conf.*.sink.prometheusServlet.path": "/metrics/prometheus",
        **s3,
    }
    # Respect shuffle partitions passed via SHUFFLE_PARTITIONS env or spark-submit/SparkApplication conf
    env_shuffle = os.environ.get("SHUFFLE_PARTITIONS")
    if env_shuffle:
        conf["spark.sql.shuffle.partitions"] = str(env_shuffle)
    elif not SparkConf().contains("spark.sql.shuffle.partitions"):
        conf["spark.sql.shuffle.partitions"] = str(cfg["spark"]["shuffle_partitions"])
    if extra:
        conf.update(extra)
    b = SparkSession.builder.appName(app)
    for k, v in conf.items():
        b = b.config(k, v)
    return b.getOrCreate()
