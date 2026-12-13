"""Burst detection: current window count vs historical baseline of the same week-slot."""
from __future__ import annotations
from pyspark.sql import DataFrame, functions as F
from common.config import load
from streaming.transforms import DIMS, slot_expr


def score_bursts(cur: DataFrame, baseline: DataFrame, dims: list[str] | None = None) -> DataFrame:
    """cur: gold rows (window_len, window_start, dims.., events). baseline: gdelt.baseline.slot."""
    cfg = load()
    b = cfg["burst"]
    join_dims = dims or cfg["spark"]["gold"]["dims"] or DIMS
    cur = cur.withColumn("slot", slot_expr("window_start", b["slot_minutes"]))
    # If join_dims is a subset of DIMS, aggregate baseline up to join_dims first to prevent join fan-out
    if set(join_dims) != set(DIMS):
        base_sel = (baseline.groupBy("window_len", "slot", *join_dims)
                            .agg(F.sum("mean_events").alias("mean_events"),
                                 F.sqrt(F.sum(F.pow(F.coalesce("std_events", F.lit(0.0)), 2))).alias("std_events")))
    else:
        base_sel = baseline.select("window_len", "slot", *join_dims, "mean_events", "std_events")
    j = cur.join(F.broadcast(base_sel), on=["window_len", "slot", *join_dims], how="left")
    mean = F.coalesce("mean_events", F.lit(0.0))
    # Cold-start: unseen key -> mean=0, std floor max(std, sqrt(mean), 1.0) => bursts if >= min_events
    std = F.greatest(F.coalesce("std_events", F.lit(0.0)), F.sqrt(mean), F.lit(1.0))
    out = (j.withColumn("baseline_mean", mean).withColumn("baseline_std", std)
            .withColumn("z_score", (F.col("events") - mean) / std)
            .withColumn("ratio", (F.col("events") + 1) / (mean + 1))
            .withColumn("is_burst", ((F.col("z_score") >= b["z_threshold"]) & (F.col("events") >= b["min_events"])).cast("tinyint")))
    for col in DIMS:
        if col not in out.columns:
            out = out.withColumn(col, F.lit(""))
    return out.select("window_len", "window_start", "window_end", *DIMS, "events",
                      "baseline_mean", "baseline_std", "z_score", "ratio", "is_burst")
