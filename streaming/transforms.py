"""Pure DataFrame transforms shared by streaming AND batch (=> correctness tests can compare them)."""
from pyspark.sql import DataFrame, functions as F
from common.schemas import EVENT_COLUMNS

DIMS = ["country", "event_root", "event_code"]


def parse_events(df: DataFrame, raw_col: str = "raw_line") -> DataFrame:
    """TSV line -> typed columns + is_valid/invalid_reason + event_ts (event time = DATEADDED, UTC)."""
    cleaned = F.regexp_replace(F.col(raw_col), r"\r$", "")
    parts = F.split(cleaned, "\t", -1)
    typed = [F.when(parts[i] == "", F.lit(None)).otherwise(parts[i]).cast(t).alias(n)
             for i, (n, t) in enumerate(EVENT_COLUMNS)]
    out = df.select("*", F.size(parts).alias("_ncols"), *typed)
    out = out.withColumn("event_ts", F.to_timestamp("DATEADDED", "yyyyMMddHHmmss"))
    reason = (F.when(F.col("_ncols") != len(EVENT_COLUMNS), F.lit("bad_column_count"))
               .when(F.col("GLOBALEVENTID").isNull(), F.lit("null_event_id"))
               .when(F.col("event_ts").isNull(), F.lit("bad_dateadded"))
               .when(F.col("EventRootCode").isNull(), F.lit("null_event_root")))
    return (out.withColumn("invalid_reason", reason)
               .withColumn("is_valid", F.col("invalid_reason").isNull())
               .withColumn("event_date", F.to_date("event_ts"))
               .drop("_ncols"))


def with_dims(df: DataFrame) -> DataFrame:
    return (df.withColumn("country", F.coalesce("ActionGeo_CountryCode", F.lit("UNK")))
              .withColumn("event_root", F.col("EventRootCode"))
              .withColumn("event_code", F.coalesce("EventCode", F.lit(""))))


def window_agg(df: DataFrame, duration: str, slide: str, label: str, dims=None) -> DataFrame:
    """Sliding-window aggregate. Same expression used in streaming job, batch baseline and verification."""
    dims = dims or DIMS
    agg = (with_dims(df).groupBy(F.window("event_ts", duration, slide), *dims).agg(
        F.count(F.lit(1)).alias("events"),
        F.coalesce(F.sum("NumMentions"), F.lit(0)).alias("mentions"),
        F.coalesce(F.sum("NumArticles"), F.lit(0)).alias("articles"),
        F.coalesce(F.avg("AvgTone"), F.lit(0.0)).alias("avg_tone"),
        F.coalesce(F.avg("GoldsteinScale"), F.lit(0.0)).alias("avg_goldstein"),
        F.coalesce(F.max("produced_at_ms"), F.lit(0)).alias("max_produced_ms"),   # for e2e lag measurement
    ))
    return agg.select(
        F.lit(label).alias("window_len"),
        F.col("window.start").alias("window_start"), F.col("window.end").alias("window_end"),
        *dims, "events", "mentions", "articles", "avg_tone", "avg_goldstein", "max_produced_ms")


def slot_expr(ts_col: str, slot_minutes: int = 15):
    """Week-position slot, Monday=0, UTC.  MUST equal ClickHouse `slot` MATERIALIZED column.
    ClickHouse: (toDayOfWeek(ts)-1)*96 + toHour(ts)*4 + intDiv(toMinute(ts),15)"""
    per_hour = 60 // slot_minutes
    return (F.pmod(F.dayofweek(ts_col) - 2, F.lit(7)) * (24 * per_hour)
            + F.hour(ts_col) * per_hour + F.floor(F.minute(ts_col) / slot_minutes)).cast("int")
