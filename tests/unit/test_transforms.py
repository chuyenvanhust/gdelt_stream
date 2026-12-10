from datetime import datetime
from pyspark.sql import functions as F
from common.schemas import EVENT_COLUMNS
from ingestion.inject_burst import synth_line
from streaming.burst import score_bursts
from streaming.transforms import parse_events, window_agg, slot_expr


def _df(spark, lines):
    return spark.createDataFrame([(l, 1000) for l in lines], "raw_line string, produced_at_ms long")


def test_parse_valid_and_invalid(spark):
    good = synth_line(9_000_000_000_001, "US", "190", datetime(2025, 1, 1, 10, 7, 0))
    good_crlf = good + "\r"
    bad_date = "\t".join(["9000000000002"] + [""] * 27 + ["19"] + [""] * 30 + ["notadate", ""])
    rows = parse_events(_df(spark, [good, good_crlf, "garbage\tline", "", bad_date])).select("is_valid", "invalid_reason").collect()
    assert [r.is_valid for r in rows] == [True, True, False, False, False]
    assert rows[2].invalid_reason == "bad_column_count"
    assert rows[4].invalid_reason == "bad_dateadded"


def test_window_counts(spark):
    ls = [synth_line(9_000_000_000_000 + i, "US", "190", datetime(2025, 1, 1, 10, 7 + i, 0)) for i in range(3)]
    df = parse_events(_df(spark, ls)).where("is_valid")
    out = window_agg(df, "15 minutes", "15 minutes", "15m").collect()
    assert sum(r.events for r in out) == 3
    assert all(r.max_produced_ms == 1000 for r in out)


def test_slot_monday_zero(spark):
    r = spark.sql("select timestamp'2025-01-06 00:00:00' as t").select(slot_expr("t").alias("s")).first()  # Monday
    assert r.s == 0
    r = spark.sql("select timestamp'2025-01-12 23:45:00' as t").select(slot_expr("t").alias("s")).first()  # Sunday last slot
    assert r.s == 671   # must equal ClickHouse (toDayOfWeek-1)*96 + hour*4 + minute/15


def test_score_bursts_and_cold_start(spark):
    t = datetime(2025, 1, 6, 0, 5, 0)  # Monday slot 0
    cur = spark.createDataFrame(
        [("15m", datetime(2025, 1, 6, 0, 0, 0), datetime(2025, 1, 6, 0, 15, 0), "UP", "19", "190", 50),
         ("15m", datetime(2025, 1, 6, 0, 0, 0), datetime(2025, 1, 6, 0, 15, 0), "US", "04", "040", 12)],
        "window_len string, window_start timestamp, window_end timestamp, country string, event_root string, event_code string, events long",
    )
    baseline = spark.createDataFrame(
        [("15m", 0, "US", "04", "040", 10.0, 2.0, 4)],
        "window_len string, slot int, country string, event_root string, event_code string, mean_events double, std_events double, n_obs long",
    )
    res = {r.country: r for r in score_bursts(cur, baseline).collect()}
    assert res["UP"].is_burst == 1 and res["UP"].z_score >= 3.0
    assert res["US"].is_burst == 0
