"""Burst detection: current window count vs historical baseline of the same week-slot."""
from pyspark.sql import DataFrame, functions as F
from common.config import load
from streaming.transforms import DIMS, slot_expr


def score_bursts(cur: DataFrame, baseline: DataFrame) -> DataFrame:
    """cur: gold rows (window_len, window_start, dims.., events). baseline: gold.baseline_slot."""
    b = load()["burst"]
    cur = cur.withColumn("slot", slot_expr("window_start", b["slot_minutes"]))
    j = cur.join(F.broadcast(baseline), on=["window_len", "slot", *DIMS], how="left")
    mean = F.coalesce("mean_events", F.lit(0.0))
    # TODO(decision): cold-start (key unseen in baseline) -> mean=0, std floor => any new key with >=min_events bursts
    # TODO(decision): std floor sqrt(mean) (Poisson) vs MAD / EWMA baseline
    std = F.greatest(F.coalesce("std_events", F.lit(0.0)), F.sqrt(mean), F.lit(1.0))
    return (j.withColumn("baseline_mean", mean).withColumn("baseline_std", std)
             .withColumn("z_score", (F.col("events") - mean) / std)
             .withColumn("ratio", (F.col("events") + 1) / (mean + 1))
             .withColumn("is_burst", (F.col("z_score") >= b["z_threshold"]) & (F.col("events") >= b["min_events"]))
             .select("window_len", "window_start", "window_end", *DIMS, "events",
                     "baseline_mean", "baseline_std", "z_score", "ratio", "is_burst"))
