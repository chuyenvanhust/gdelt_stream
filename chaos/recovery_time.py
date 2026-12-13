"""Recovery time metrics after fault injection (two-tier definition):
1. time_to_first_batch_s: elapsed seconds from t_kill until the affected job commits its first
   non-empty micro-batch (processed_rps > 0) — measures service resumption / checkpoint restore.
2. time_to_catch_up_s: elapsed seconds from t_kill until kafka_lag drops below 5% of post-kill
   peak lag — measures full backlog clearance back to steady state.
"""
from __future__ import annotations
import datetime as dt
from common.clickhouse import client


def recovery_time(
    run_id: str,
    t_kill: float,
    target_job: str | None = None,
    action: str | None = None,
) -> dict:
    ch = client()
    params = {"r": run_id, "t": dt.datetime.fromtimestamp(t_kill, dt.timezone.utc)}
    if action == "kill_kafka":
        job_clause = " AND job IN ('bronze', 'silver')"
        scope = "bronze,silver"
    elif action == "kill_clickhouse":
        job_clause = " AND job LIKE 'gold_%%'"
        scope = "gold_*"
    elif target_job:
        job_clause = " AND job = %(job)s"
        params["job"] = str(target_job)
        scope = str(target_job)
    else:
        job_clause = ""
        scope = "all"

    rows = ch.query(
        "SELECT toUnixTimestamp64Milli(ts)/1000, processed_rps, kafka_lag FROM gdelt.ops_stream_progress "
        f"WHERE run_id=%(r)s AND ts >= %(t)s{job_clause} ORDER BY ts",
        parameters=params,
    ).result_rows
    gap = next((r[0] - t_kill for r in rows if r[1] > 0), None)           # first successful batch after kill
    peak = max((r[2] for r in rows), default=None)
    caught_up = next(
        (r[0] - t_kill for r in rows if peak and r[2] >= 0 and r[2] < 0.05 * peak and r[0] > t_kill + (gap or 0)),
        None,
    )
    return {
        "target_scope": scope,
        "time_to_first_batch_s": gap,
        "time_to_catch_up_s": caught_up,
        "lag_peak": peak,
    }
