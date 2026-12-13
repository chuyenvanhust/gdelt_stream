"""Streaming correctness (20% of grade): finalized gold windows (stream) == batch recompute from silver.
  spark-submit tests/correctness/verify_stream_vs_batch.py --window 15m
Only windows with window_end <= (min(max(silver.event_ts), max(gold.window_end)) - watermark) are final; compare those.
Report: #windows compared, #mismatched, max abs diff per metric.  Save to results/correctness_<window>.json
"""
import argparse, json, sys
from pathlib import Path
from pyspark.sql import functions as F
from common.config import load
from common.spark import build_spark
from common.tables import SILVER, gold_table
from streaming.transforms import window_agg

FLOAT_EPS = 1e-6


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", required=True)
    a = ap.parse_args()
    cfg = load()
    g = cfg["spark"]["gold"]
    w = next(x for x in g["windows"] if x["len"] == a.window)
    spark = build_spark("gdelt-verify-stream")
    silver = spark.table(SILVER)
    gold_tbl = gold_table(w["len"])
    gold_all = spark.table(gold_tbl)

    silver_max = silver.agg(F.max("event_ts")).first()[0]
    if silver_max is None:
        raise RuntimeError(f"No rows in {SILVER}")
    gold_max = gold_all.agg(F.max("window_end")).first()[0]
    if gold_max is None:
        raise RuntimeError(f"No rows in {gold_tbl}")

    # Anchor watermark to min(max(silver), max(gold.window_end)) so lagging Gold doesn't cause false mismatches
    wm_ts = min(silver_max, gold_max)
    final_before = F.lit(wm_ts) - F.expr(f"interval {g['watermark']}")
    batch = window_agg(silver, w["duration"], w["slide"], w["len"], g["dims"]).where(F.col("window_end") <= final_before)
    stream = gold_all.where((F.col("window_len") == w["len"]) & (F.col("window_end") <= final_before))
    keys = ["window_start", *g["dims"]]
    j = batch.alias("b").join(stream.alias("s"), keys, "full_outer")

    tone_diff = F.abs(F.coalesce("b.avg_tone", F.lit(0.0)) - F.coalesce("s.avg_tone", F.lit(0.0)))
    goldstein_diff = F.abs(F.coalesce("b.avg_goldstein", F.lit(0.0)) - F.coalesce("s.avg_goldstein", F.lit(0.0)))
    bad = j.where(
        (F.coalesce("b.events", F.lit(-1)) != F.coalesce("s.events", F.lit(-1)))
        | (F.coalesce("b.mentions", F.lit(-1)) != F.coalesce("s.mentions", F.lit(-1)))
        | (F.coalesce("b.articles", F.lit(-1)) != F.coalesce("s.articles", F.lit(-1)))
        | (tone_diff > F.lit(FLOAT_EPS))
        | (goldstein_diff > F.lit(FLOAT_EPS))
    )
    diffs = j.agg(
        F.max(F.abs(F.coalesce("b.events", F.lit(0)) - F.coalesce("s.events", F.lit(0)))).alias("max_events_diff"),
        F.max(F.abs(F.coalesce("b.mentions", F.lit(0)) - F.coalesce("s.mentions", F.lit(0)))).alias("max_mentions_diff"),
        F.max(F.abs(F.coalesce("b.articles", F.lit(0)) - F.coalesce("s.articles", F.lit(0)))).alias("max_articles_diff"),
        F.max(tone_diff).alias("max_tone_diff"),
        F.max(goldstein_diff).alias("max_goldstein_diff"),
    ).first()

    report = {
        "window": w["len"],
        "gold_table": gold_tbl,
        "watermark": g["watermark"],
        "silver_max_event_ts": str(silver_max),
        "gold_max_window_end": str(gold_max),
        "anchor_wm_ts": str(wm_ts),
        "compared": int(j.count()),
        "mismatched": int(bad.count()),
        "max_events_diff": int(diffs.max_events_diff or 0),
        "max_mentions_diff": int(diffs.max_mentions_diff or 0),
        "max_articles_diff": int(diffs.max_articles_diff or 0),
        "max_tone_diff": float(diffs.max_tone_diff or 0.0),
        "max_goldstein_diff": float(diffs.max_goldstein_diff or 0.0),
    }
    out_path = Path("results") / f"correctness_{w['len']}.json"
    out_path.parent.mkdir(parents=True, exist_ok=True)
    out_path.write_text(json.dumps(report, indent=2))
    print(json.dumps(report, indent=2))
    if report["mismatched"] > 0:
        bad.show(20, False)
        sys.exit(1)


if __name__ == "__main__":
    main()
