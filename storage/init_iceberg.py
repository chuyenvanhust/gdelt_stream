"""Create Iceberg namespaces/tables (idempotent):  python -m storage.init_iceberg"""
from common.spark import build_spark
from common.schemas import EVENT_COLUMNS
from common.tables import BRONZE, SILVER, SILVER_DLQ, GOLD_WINDOWS, gold_table, BASELINE, CAT
from common.config import load, env
from common.s3 import s3, ensure_bucket

SQLT = {"string": "string", "int": "int", "long": "bigint", "double": "double"}


def main():
    ensure_bucket(s3(), env("S3_BUCKET", "gdelt"))
    spark = build_spark("gdelt-init")
    tgt = load()["storage"]["target_file_size_mb"] * 1024 * 1024
    props = (f"TBLPROPERTIES ('format-version'='2','write.target-file-size-bytes'='{tgt}',"
             "'write.parquet.compression-codec'='zstd',"                  # TODO(tune): zstd vs snappy (size vs CPU)
             "'commit.retry.num-retries'='10','history.expire.max-snapshot-age-ms'='86400000')")
    for ns in ("bronze", "silver", "gold", "baseline"):
        spark.sql(f"CREATE NAMESPACE IF NOT EXISTS {CAT}.{ns}")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {BRONZE} (
        event_key string, raw_line string, kafka_topic string, kafka_partition int, kafka_offset bigint,
        kafka_ts timestamp, produced_at_ms bigint, source_file string)
        USING iceberg PARTITIONED BY (days(kafka_ts)) {props}""")
    cols = ",\n".join(f"{n} {SQLT[t]}" for n, t in EVENT_COLUMNS)
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER} ({cols}, event_ts timestamp, event_date date,
        produced_at_ms bigint, kafka_ts timestamp, kafka_partition int, kafka_offset bigint, silver_ts timestamp)
        USING iceberg PARTITIONED BY (days(event_ts)) {props}""")
    # TODO(tune): partition spec (hours(event_ts)? bucket(ActionGeo_CountryCode)?) -> pruning vs small files; compare in storage exp
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER_DLQ} (raw_line string, invalid_reason string,
        kafka_partition int, kafka_offset bigint, kafka_ts timestamp) USING iceberg {props}""")
    for win_len in GOLD_WINDOWS:
        spark.sql(f"""CREATE TABLE IF NOT EXISTS {gold_table(win_len)} (
            window_len string, window_start timestamp, window_end timestamp, country string, event_root string,
            event_code string, events bigint, mentions bigint, articles bigint, avg_tone double, avg_goldstein double,
            max_produced_ms bigint, version bigint)
            USING iceberg PARTITIONED BY (days(window_start)) {props}""")
    spark.sql(f"""CREATE TABLE IF NOT EXISTS {BASELINE} (
        window_len string, slot int, country string, event_root string, event_code string,
        mean_events double, std_events double, n_obs bigint) USING iceberg {props}""")


if __name__ == "__main__":
    main()
