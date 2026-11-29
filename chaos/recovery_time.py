"""Recovery time = from kill timestamp to first progress row where processing resumes AND lag starts shrinking."""
import datetime as dt
from common.clickhouse import client


def recovery_time(run_id: str, t_kill: float) -> dict:
    ch = client()
    rows = ch.query("SELECT toUnixTimestamp64Milli(ts)/1000, processed_rps, kafka_lag FROM gdelt.ops_stream_progress "
                    "WHERE run_id=%(r)s AND ts >= %(t)s ORDER BY ts", parameters={"r": run_id, "t": dt.datetime.fromtimestamp(t_kill, dt.timezone.utc)}).result_rows
    gap = next((r[0] - t_kill for r in rows if r[1] > 0), None)           # first successful batch after kill
    peak = max((r[2] for r in rows), default=None)
    caught_up = next((r[0] - t_kill for r in rows if peak and r[2] >= 0 and r[2] < 0.05 * peak and r[0] > t_kill + (gap or 0)), None)
    # TODO(decision): define "recovered" precisely in report (first batch / lag back to baseline / e2e p95 back to normal)
    return {"time_to_first_batch_s": gap, "time_to_catch_up_s": caught_up, "lag_peak": peak}
