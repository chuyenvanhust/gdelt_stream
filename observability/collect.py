"""Collect experiment metrics for [t_start, t_end] of a run_id from ClickHouse (+ Prometheus for CPU/mem)."""
import os, datetime as dt
import requests
from common.clickhouse import client

Q_BY_JOB = """
SELECT
  job,
  avg(input_rps) AS input_rps,
  avg(processed_rps) AS processed_rps,
  max(kafka_lag) AS kafka_lag_max,
  quantile(0.95)(trigger_ms) AS trigger_ms_p95,
  max(state_rows) AS state_rows,
  max(state_bytes) AS state_bytes
FROM gdelt.ops_stream_progress
WHERE run_id = %(run)s AND ts BETWEEN %(a)s AND %(b)s AND input_rows > 0
GROUP BY job
"""


def _ts(x): return dt.datetime.fromtimestamp(x, dt.timezone.utc)


def prom_range_avg(promql: str, t0: float, t1: float) -> float | None:
    url = os.environ.get("PROMETHEUS_URL")
    if not url:
        return None
    try:
        r = requests.get(f"{url}/api/v1/query",
                         params={"query": f"avg_over_time(({promql})[{max(15, int(t1 - t0))}s:15s])", "time": t1},
                         timeout=15)
        r.raise_for_status()
        res = r.json()["data"]["result"]
        return float(res[0]["value"][1]) if res else None
    except Exception:
        return None


def lag_slope(ch, run: str, a: float, b: float, job: str = "silver") -> float:
    """Linear-regression slope of Kafka lag (records/s) for a specific Kafka-consuming job. >0 => falling behind."""
    r = ch.query(
        "SELECT simpleLinearRegression(toUnixTimestamp(ts), kafka_lag) FROM gdelt.ops_stream_progress "
        "WHERE run_id=%(run)s AND job=%(job)s AND ts BETWEEN %(a)s AND %(b)s AND kafka_lag >= 0",
        parameters={"run": run, "job": job, "a": _ts(a), "b": _ts(b)},
    )
    return float(r.result_rows[0][0][0]) if r.result_rows and r.result_rows[0][0] else 0.0


def summarize(run_id: str, t0: float, t1: float, primary_job: str = "silver", state_job: str | None = None) -> dict:
    ch = client()
    p = {"run": run_id, "a": _ts(t0), "b": _ts(t1)}
    res = ch.query(Q_BY_JOB, parameters=p)
    per_job = {r[0]: dict(zip(res.column_names[1:], r[1:])) for r in res.result_rows}

    # Headline throughput/lag come from the primary Kafka consumer (silver by default);
    # state size comes from state_job (e.g., gold_24h in exp2) or max across jobs.
    base = per_job.get(primary_job) or (next(iter(per_job.values())) if per_job else {})
    st_src = per_job.get(state_job) if state_job and state_job in per_job else None
    out = {
        "input_rps": base.get("input_rps", 0.0),
        "processed_rps": base.get("processed_rps", 0.0),
        "kafka_lag_max": base.get("kafka_lag_max", -1),
        "trigger_ms_p95": st_src.get("trigger_ms_p95", 0.0) if st_src else base.get("trigger_ms_p95", 0.0),
        "state_rows": st_src.get("state_rows", 0) if st_src else max((j.get("state_rows", 0) for j in per_job.values()), default=0),
        "state_bytes": st_src.get("state_bytes", 0) if st_src else max((j.get("state_bytes", 0) for j in per_job.values()), default=0),
        "kafka_lag_slope": lag_slope(ch, run_id, t0, t1, job=primary_job),
    }

    lat = ch.query(
        "SELECT quantile(0.5)(e2e_ms), quantile(0.95)(e2e_ms), quantile(0.99)(e2e_ms) FROM gdelt.ops_canary "
        "WHERE run_id=%(run)s AND ts BETWEEN %(a)s AND %(b)s",
        parameters=p,
    ).result_rows[0]
    out.update(e2e_p50_ms=lat[0], e2e_p95_ms=lat[1], e2e_p99_ms=lat[2])

    batch_lat = ch.query(
        "SELECT avg(e2e_p50_ms), avg(e2e_p95_ms), max(e2e_max_ms) FROM gdelt.ops_latency "
        "WHERE run_id=%(run)s AND ts BETWEEN %(a)s AND %(b)s",
        parameters=p,
    ).result_rows[0]
    out.update(sink_p50_ms=batch_lat[0], sink_p95_ms=batch_lat[1], sink_max_ms=batch_lat[2])

    out["cpu_cores"] = prom_range_avg('sum(rate(container_cpu_usage_seconds_total{namespace="gdelt"}[1m]))', t0, t1)
    out["mem_gb"] = prom_range_avg('sum(container_memory_working_set_bytes{namespace="gdelt"})/1e9', t0, t1)
    out["per_job"] = per_job
    return out
