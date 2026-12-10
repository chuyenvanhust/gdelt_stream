"""Streaming correctness (20% of grade): finalized gold windows (stream) == batch recompute from silver.
  spark-submit tests/correctness/verify_stream_vs_batch.py --window 15m
Only windows with window_end <= (max(event_ts) - watermark) are final; compare those.
Report: #windows compared, #mismatched, max abs diff per metric.  Save to results/correctness_<window>.json
"""
import argparse, json
from pathlib import Path
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.tables import SILVER, GOLD
from streaming.transforms import window_agg


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", required=True)
    a = ap.parse_args()
    cfg = load()
    g = cfg["spark"]["gold"]
    w = next(x for x in g["windows"] if x["len"] == a.window)
    spark = build_spark("gdelt-verify-stream")
    silver = spark.table(SILVER)
    wm_ts = silver.agg(F.max("event_ts")).first()[0]
    if wm_ts is None:
        raise RuntimeError(f"No rows in {SILVER}")

    final_before = F.lit(wm_ts) - F.expr(f"interval {g['watermark']}")
    batch = window_agg(silver, w["duration"], w["slide"], w["len"], g["dims"]).where(F.col("window_end") <= final_before)
    stream = spark.table(GOLD).where((F.col("window_len") == w["len"]) & (F.col("window_end") <= final_before))
    keys = ["window_start", *g["dims"]]
    j = batch.alias("b").join(stream.alias("s"), keys, "full_outer")

    bad = j.where(
        (F.coalesce("b.events", F.lit(-1)) != F.coalesce("s.events", F.lit(-1)))
        | (F.coalesce("b.mentions", F.lit(-1)) != F.coalesce("s.mentions", F.lit(-1)))
        | (F.coalesce("b.articles", F.lit(-1)) != F.coalesce("s.articles", F.lit(-1)))
    )
    diffs = j.agg(
        F.max(F.abs(F.coalesce("b.events", F.lit(0)) - F.coalesce("s.events", F.lit(0)))).alias("max_events_diff"),
        F.max(F.abs(F.coalesce("b.mentions", F.lit(0)) - F.coalesce("s.mentions", F.lit(0)))).alias("max_mentions_diff"),
        F.max(F.abs(F.coalesce("b.articles", F.lit(0)) - F.coalesce("s.articles", F.lit(0)))).alias("max_articles_diff"),
    ).first()

    report = {
        "window": w["len"],
        "watermark": g["watermark"],
        "max_event_ts": str(wm_ts),
        "compared": int(j.count()),
        "mismatched": int(bad.count()),
        "max_events_diff": int(diffs.max_events_diff or 0),
        "max_mentions_diff": int(diffs.max_mentions_diff or 0),
        "max_articles_diff": int(diffs.max_articles_diff or 0),
    }
    out_path = Path("results") / f"correctness_{w['len']}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    if report["mismatched"] > 0:
        bad.show(20, False)


if __name__ == "__main__":
    main()
