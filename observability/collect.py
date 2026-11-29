"""Collect experiment metrics for [t_start, t_end] of a run_id from ClickHouse (+ Prometheus for CPU/mem)."""
import os, datetime as dt
import requests
from common.clickhouse import client

Q = """
SELECT
  avg(input_rps) AS input_rps, avg(processed_rps) AS processed_rps,
  max(kafka_lag) AS kafka_lag_max,
  quantile(0.95)(trigger_ms) AS trigger_ms_p95,
  max(state_rows) AS state_rows, max(state_bytes) AS state_bytes
FROM gdelt.ops_stream_progress
WHERE run_id = %(run)s AND ts BETWEEN %(a)s AND %(b)s AND input_rows > 0
"""


def _ts(x): return dt.datetime.fromtimestamp(x, dt.timezone.utc)


def prom_range_avg(promql: str, t0: float, t1: float) -> float | None:
    url = os.environ.get("PROMETHEUS_URL")
    if not url:
        return None
    r = requests.get(f"{url}/api/v1/query", params={"query": f"avg_over_time(({promql})[{int(t1 - t0)}s:15s])", "time": t1})
    res = r.json()["data"]["result"]
    return float(res[0]["value"][1]) if res else None


def lag_slope(ch, run, a, b) -> float:
    """Linear-regression slope of Kafka lag (records/s). >0 => system is falling behind."""
    r = ch.query("SELECT simpleLinearRegression(toUnixTimestamp(ts), kafka_lag) FROM gdelt.ops_stream_progress "
                 "WHERE run_id=%(run)s AND ts BETWEEN %(a)s AND %(b)s AND kafka_lag >= 0", parameters={"run": run, "a": _ts(a), "b": _ts(b)})
    return float(r.result_rows[0][0][0]) if r.result_rows and r.result_rows[0][0] else 0.0


def summarize(run_id: str, t0: float, t1: float) -> dict:
    ch = client()
    p = {"run": run_id, "a": _ts(t0), "b": _ts(t1)}
    row = ch.query(Q, parameters=p)
    out = dict(zip(row.column_names, row.result_rows[0]))
    lat = ch.query("SELECT quantile(0.5)(e2e_ms), quantile(0.95)(e2e_ms), quantile(0.99)(e2e_ms) FROM gdelt.ops_canary "
                   "WHERE run_id=%(run)s AND ts BETWEEN %(a)s AND %(b)s", parameters=p).result_rows[0]
    out.update(e2e_p50_ms=lat[0], e2e_p95_ms=lat[1], e2e_p99_ms=lat[2], kafka_lag_slope=lag_slope(ch, run_id, t0, t1))
    # TODO(impl): promQL for namespace gdelt, e.g. sum(rate(container_cpu_usage_seconds_total{namespace="gdelt"}[1m]))
    out["cpu_cores"] = prom_range_avg('sum(rate(container_cpu_usage_seconds_total{namespace="gdelt"}[1m]))', t0, t1)
    out["mem_gb"] = prom_range_avg('sum(container_memory_working_set_bytes{namespace="gdelt"})/1e9', t0, t1)
    return out
