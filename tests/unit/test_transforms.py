from datetime import datetime
from pyspark.sql import functions as F
from common.schemas import EVENT_COLUMNS
from ingestion.inject_burst import synth_line
from streaming.transforms import parse_events, window_agg, slot_expr


def _df(spark, lines):
    return spark.createDataFrame([(l, 1000) for l in lines], "raw_line string, produced_at_ms long")


def test_parse_valid_and_invalid(spark):
    good = synth_line(9_000_000_000_001, "US", "190", datetime(2025, 1, 1, 10, 7, 0))
    rows = parse_events(_df(spark, [good, "garbage\tline", ""])).select("is_valid", "invalid_reason").collect()
    assert [r.is_valid for r in rows] == [True, False, False]
    assert rows[1].invalid_reason == "bad_column_count"


def test_window_counts(spark):
    ls = [synth_line(9_000_000_000_000 + i, "US", "190", datetime(2025, 1, 1, 10, 7 + i, 0)) for i in range(3)]
    df = parse_events(_df(spark, ls)).where("is_valid")
    out = window_agg(df, "15 minutes", "15 minutes", "15m").collect()
    assert sum(r.events for r in out) == 3


def test_slot_monday_zero(spark):
    r = spark.sql("select timestamp'2025-01-06 00:00:00' as t").select(slot_expr("t").alias("s")).first()  # Monday
    assert r.s == 0
    r = spark.sql("select timestamp'2025-01-12 23:45:00' as t").select(slot_expr("t").alias("s")).first()  # Sunday last slot
    assert r.s == 671   # must equal ClickHouse (toDayOfWeek-1)*96 + hour*4 + minute/15
