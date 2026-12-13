"""Pure-Python unit tests (runnable without Spark/K8s: python3 -m unittest tests/unit/test_core_logic.py)."""
import ast
import json
import re
import subprocess
import sys
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]


def _ch_slot(dt: datetime, slot_minutes: int = 15) -> int:
    """Reference ClickHouse formula: (toDayOfWeek(ts)-1)*96 + toHour(ts)*4 + intDiv(toMinute(ts),15) (Mon=0)."""
    per_hour = 60 // slot_minutes
    return dt.weekday() * (24 * per_hour) + dt.hour * per_hour + (dt.minute // slot_minutes)


def _spark_slot(dt: datetime, slot_minutes: int = 15) -> int:
    """Reference Spark formula: pmod(dayofweek(ts)-2, 7)*(24*per_hour) + hour*per_hour + floor(minute/slot_minutes)."""
    # Spark dayofweek: Sun=1, Mon=2, ..., Sat=7
    spark_dow = ((dt.weekday() + 1) % 7) + 1
    per_hour = 60 // slot_minutes
    return ((spark_dow - 2) % 7) * (24 * per_hour) + dt.hour * per_hour + (dt.minute // slot_minutes)


class TestCoreLogic(unittest.TestCase):
    def test_event_and_mention_schema_counts(self):
        from common.schemas import EVENT_COLUMNS, MENTION_COLUMNS
        self.assertEqual(len(EVENT_COLUMNS), 61)
        self.assertEqual(len(MENTION_COLUMNS), 16)

    def test_slot_math_parity_spark_vs_clickhouse(self):
        samples = [
            datetime(2025, 1, 6, 0, 0, 0, tzinfo=timezone.utc),    # Monday 00:00 -> 0
            datetime(2025, 1, 6, 0, 14, 59, tzinfo=timezone.utc),  # Monday 00:14 -> 0
            datetime(2025, 1, 6, 0, 15, 0, tzinfo=timezone.utc),   # Monday 00:15 -> 1
            datetime(2025, 1, 12, 23, 45, 0, tzinfo=timezone.utc), # Sunday 23:45 -> 671
            datetime(2025, 1, 8, 13, 37, 0, tzinfo=timezone.utc),  # Wednesday afternoon
        ]
        self.assertEqual(_ch_slot(samples[0]), 0)
        self.assertEqual(_ch_slot(samples[3]), 671)
        for dt in samples:
            self.assertEqual(_ch_slot(dt), _spark_slot(dt))

    def test_parse_utc_iso(self):
        from common.s3 import parse_utc_iso
        d1 = parse_utc_iso("2025-01-06")
        d2 = parse_utc_iso("2025-01-06T00:00:00Z")
        d3 = parse_utc_iso("2025-01-06 00:00:00")
        self.assertEqual(d1, d2)
        self.assertEqual(d2, d3)
        self.assertEqual(d1.tzinfo, timezone.utc)

    def test_synthetic_burst_eid_collision_free_and_int64(self):
        from ingestion.inject_burst import generate_synthetic_eid, INT64_MAX
        from common.schemas import SYNTHETIC_ID_BASE
        now_ms = 1_767_225_600_000
        ids_a = {generate_synthetic_eid(now_ms, i) for i in range(5000)}
        ids_b = {generate_synthetic_eid(now_ms + 1, i) for i in range(5000)}
        self.assertEqual(len(ids_a), 5000)
        self.assertTrue(ids_a.isdisjoint(ids_b))
        for eid in (min(ids_a), max(ids_a), max(ids_b)):
            self.assertGreaterEqual(eid, SYNTHETIC_ID_BASE)
            self.assertLessEqual(eid, INT64_MAX)

    def test_kafka_common_has_no_typo_in_librdkafka_keys(self):
        src = (ROOT / "ingestion/kafka_common.py").read_text()
        self.assertNotIn("queue.buffering.max messages", src)
        self.assertIn("queue.buffering.max.messages", src)

    def test_spark_dockerfile_copies_config_and_bakes_jars(self):
        df = (ROOT / "infra/docker/spark.Dockerfile").read_text()
        self.assertIn("COPY config /opt/app/config", df)
        self.assertIn("/opt/spark/jars", df)
        self.assertIn("iceberg-spark-runtime", df)
        self.assertIn("clickhouse-jdbc", df)

    def test_clickhouse_schema_ttl_and_replay_clock(self):
        sql = (ROOT / "serving/clickhouse/001_schema.sql").read_text()
        self.assertIn("TTL toDateTime(sunk_at)", sql)
        self.assertNotIn("TTL toDateTime(window_start)", sql)
        self.assertIn("gdelt.ops_replay_clock", sql)
        self.assertIn("ReplacingMergeTree(updated_at)", sql)

    def test_queries_sql_blocks_weighted_avgs_and_no_double_counting(self):
        sql = (ROOT / "serving/clickhouse/queries.sql").read_text()
        blocks = re.split(r"(?m)^-- name:\s*", sql)[1:]
        by_name = {b.partition("\n")[0].strip().split()[0]: b for b in blocks}
        expected = {
            "top_rising_topics",
            "events_by_country_15m",
            "category_distribution_1h",
            "media_attention_trend",
            "active_bursts",
            "geo_concentration",
            "rolling_views",
            "country_drilldown",
        }
        self.assertTrue(expected.issubset(by_name.keys()), f"Missing queries: {expected - by_name.keys()}")
        self.assertNotIn("now()", sql, "queries.sql should anchor to max(window_start) for replay compatibility")
        self.assertNotIn("avg(avg_tone)", sql, "Must use event-weighted average for avg_tone")
        self.assertNotIn("avg(avg_goldstein)", sql, "Must use event-weighted average for avg_goldstein")
        self.assertIn("sum(avg_tone * events) / nullIf(sum(events), 0)", sql)
        self.assertIn("sum(avg_goldstein * events) / nullIf(sum(events), 0)", sql)
        self.assertIn("toMinute(window_start) = 0", by_name["category_distribution_1h"])
        self.assertIn("toMinute(window_start) = 0", by_name["country_drilldown"])
        self.assertIn("toDateTime(0)", sql)

    def test_backfill_job_does_not_import_ingestion(self):
        tree = ast.parse((ROOT / "batch/backfill_job.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    self.assertFalse(alias.name.startswith("ingestion"), f"Disallowed import: {alias.name}")
            elif isinstance(node, ast.ImportFrom) and node.module:
                self.assertFalse(node.module.startswith("ingestion"), f"Disallowed import from: {node.module}")

    def test_gold_tables_split_per_window_and_baseline_isolated(self):
        from common.tables import gold_table, GOLD_WINDOWS, BASELINE
        tbls = [gold_table(w) for w in GOLD_WINDOWS]
        self.assertEqual(len(set(tbls)), 3)
        self.assertEqual(tbls, ["gdelt.gold.event_windows_15m", "gdelt.gold.event_windows_1h", "gdelt.gold.event_windows_24h"])
        self.assertEqual(BASELINE, "gdelt.baseline.slot")

    def test_reset_state_preserves_baseline_and_sets_pythonpath(self):
        sh = (ROOT / "scripts/reset_state.sh").read_text()
        self.assertIn("warehouse/bronze/", sh)
        self.assertIn("warehouse/silver/", sh)
        self.assertIn("warehouse/gold/", sh)
        self.assertNotRegex(sh, r"--prefixes[^\n]*\bwarehouse/(?:\s|$)")
        self.assertNotRegex(sh, r"--prefixes[^\n]*warehouse/baseline")
        self.assertIn('"PYTHONPATH"', sh)

    def test_live_poller_checks_md5_and_s3_exists(self):
        src = (ROOT / "ingestion/live_poller.py").read_text()
        self.assertIn("hashlib.md5", src)
        self.assertIn("exists(", src)
        self.assertIn("raise_for_status()", src)

    def test_recovery_time_filters_by_job(self):
        src = (ROOT / "chaos/recovery_time.py").read_text()
        self.assertIn("target_job", src)
        self.assertIn("job = %(job)s", src)
        self.assertIn("job IN ('bronze', 'silver')", src)
        self.assertIn("job LIKE 'gold_%%'", src)

    def test_run_experiment_avoids_shell_true_for_popen(self):
        tree = ast.parse((ROOT / "experiments/run_experiment.py").read_text())
        for node in ast.walk(tree):
            if isinstance(node, ast.Call):
                fn = node.func
                is_popen = (isinstance(fn, ast.Attribute) and fn.attr == "Popen") or (
                    isinstance(fn, ast.Name) and fn.id == "Popen"
                )
                if is_popen:
                    for kw in node.keywords:
                        if kw.arg == "shell":
                            self.assertFalse(ast.literal_eval(kw.value), "Popen must not use shell=True")

    def test_exp3_scaleout_passes_check_budget_for_all_sweep_values(self):
        import yaml
        from experiments.run_experiment import patch_profile
        spec = yaml.safe_load((ROOT / "experiments/specs/exp3_scaleout.yaml").read_text())
        with tempfile.TemporaryDirectory() as tmp:
            for val in spec["sweep"]["values"]:
                out = Path(tmp) / f"exp3_{val}.yaml"
                patch_profile(spec["profile"], spec, val, out)
                res = subprocess.run(
                    [sys.executable, str(ROOT / "scripts/check_budget.py"), str(out)],
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                )
                self.assertEqual(res.returncode, 0, f"exp3 value={val} failed budget check:\n{res.stdout}\n{res.stderr}")

    def test_grafana_dashboards_valid_json_and_replay_safe(self):
        for name in ("news_attention.json", "stream_ops.json"):
            p = ROOT / "observability/grafana/dashboards" / name
            data = json.loads(p.read_text())
            self.assertIn("panels", data)
            self.assertGreater(len(data["panels"]), 0)
        news_data = json.loads((ROOT / "observability/grafana/dashboards/news_attention.json").read_text())
        news_raw = json.dumps(news_data)
        self.assertNotIn("now()-INTERVAL", news_raw)
        p3 = next(p for p in news_data["panels"] if p["id"] == 3)
        p5 = next(p for p in news_data["panels"] if p["id"] == 5)
        self.assertIn("toMinute(window_start)=0", p3["targets"][0]["rawSql"])
        self.assertEqual(p5["type"], "barchart")
        self.assertIn("window_start = (SELECT max(window_start)", p5["targets"][0]["rawSql"])

    def test_serving_api_manifest_has_service_and_probes(self):
        manifest = (ROOT / "infra/k8s/serving/api.yaml").read_text()
        self.assertIn("kind: Deployment", manifest)
        self.assertIn("kind: Service", manifest)
        self.assertIn("containerPort: 8000", manifest)
        self.assertIn("/health", manifest)

    def test_all_python_files_parse_cleanly(self):
        py_files = [p for p in ROOT.rglob("*.py") if ".git" not in p.parts and "node_modules" not in p.parts]
        self.assertGreater(len(py_files), 20)
        for p in py_files:
            ast.parse(p.read_text(encoding="utf-8"), filename=str(p))

    def test_serving_api_query_loader_clean_for_all_queries(self):
        import importlib
        import types
        from unittest import mock

        expected = (
            "top_rising_topics",
            "events_by_country_15m",
            "category_distribution_1h",
            "media_attention_trend",
            "active_bursts",
            "geo_concentration",
            "rolling_views",
            "country_drilldown",
        )
        fake_fastapi = types.ModuleType("fastapi")
        class _DummyApp:
            def __init__(self, *a, **kw): pass
            def get(self, *a, **kw): return lambda fn: fn
        fake_fastapi.FastAPI = _DummyApp
        fake_fastapi.Query = lambda *a, **kw: None
        fake_ch = types.ModuleType("clickhouse_connect")
        fake_ch.get_client = lambda *a, **kw: None

        patches = {}
        if "fastapi" not in sys.modules:
            patches["fastapi"] = fake_fastapi
        if "clickhouse_connect" not in sys.modules:
            patches["clickhouse_connect"] = fake_ch

        with mock.patch.dict(sys.modules, patches):
            mod = importlib.import_module("serving.api.main")
            for qname in expected:
                sql = mod._query(qname)
                self.assertTrue(sql, f"Empty SQL for {qname}")
                self.assertNotIn(";", sql, f"Trailing/embedded semicolon in _query({qname})")
                self.assertNotIn("--", sql, f"Comment leaked into _query({qname}): {sql}")
                self.assertTrue(
                    sql.startswith("WITH ") or sql.startswith("SELECT "),
                    f"Unexpected SQL prefix for {qname}: {sql[:40]}",
                )

    def test_server_ts_and_queries_sql_clickhouse_safety(self):
        server_src = (ROOT / "server.ts").read_text(encoding="utf-8")
        queries_src = (ROOT / "serving/clickhouse/queries.sql").read_text(encoding="utf-8")

        # Blocker 1: ClickHouse requires `FROM table AS alias FINAL`, never `FROM table FINAL AS alias`
        self.assertNotRegex(server_src, r"(?i)\bFINAL\s+AS\s+\w+")
        self.assertNotRegex(queries_src, r"(?i)\bFINAL\s+AS\s+\w+")

        # Blocker 3: Do not shadow physical window_start/window_end with concat(...) AS window_start
        self.assertNotRegex(server_src, r"(?i)concat\([^)]*window_start[^)]*\)\s+AS\s+window_start")
        self.assertNotRegex(server_src, r"(?i)concat\([^)]*window_end[^)]*\)\s+AS\s+window_end")

        # Blocker 2: Never shadow `events` or `avg_tone` inside a SELECT that computes sum(avg_tone * events)
        for label, src in (("queries.sql", queries_src), ("server.ts", server_src)):
            for m in re.finditer(r"(?is)SELECT\b(.*?)\bFROM\b", src):
                select_clause = m.group(1)
                if "sum(avg_tone * events)" in select_clause:
                    self.assertNotRegex(
                        select_clause, r"(?i)\bAS\s+events\b",
                        f"Cyclic alias shadowing `AS events` in {label}: {select_clause}",
                    )
                    self.assertNotRegex(
                        select_clause, r"(?i)\bAS\s+avg_tone\b",
                        f"Cyclic alias shadowing `AS avg_tone` in {label}: {select_clause}",
                    )

        # Minor 2: argMax telemetry should not self-alias
        self.assertNotIn("argMax(input_rps, ts) AS input_rps", server_src)
        self.assertNotIn("argMax(e2e_p95_ms, ts) AS e2e_p95_ms", server_src)

    def test_monitoring_podmonitor_scrapes_drivers_and_executors_path(self):
        import yaml
        vals = yaml.safe_load((ROOT / "infra/k8s/monitoring/values.yaml").read_text(encoding="utf-8"))
        pms = vals["prometheus"]["additionalPodMonitors"]
        self.assertEqual(len(pms), 1)
        exprs = pms[0]["selector"]["matchExpressions"]
        self.assertEqual(exprs[0]["values"], ["driver"])
        paths = [ep["path"] for ep in pms[0]["podMetricsEndpoints"]]
        self.assertIn("/metrics/prometheus", paths)
        self.assertIn("/metrics/executors/prometheus", paths)

    def test_chaos_kill_scripts_avoid_sigpipe_head_and_use_lf(self):
        for rel in ("chaos/kill_driver.sh", "chaos/kill_clickhouse.sh"):
            txt = (ROOT / rel).read_text(encoding="utf-8")
            self.assertNotIn("| head -1", txt, f"SIGPIPE risk via `| head -1` in {rel}")
            self.assertIn("jsonpath=", txt, f"Expected jsonpath pod lookup in {rel}")
        for sh_file in ROOT.rglob("*.sh"):
            if ".git" not in sh_file.parts and "node_modules" not in sh_file.parts:
                self.assertNotIn(b"\r\n", sh_file.read_bytes(), f"CRLF line ending found in {sh_file}")

    def test_all_yaml_files_parse_cleanly(self):
        import yaml
        yaml_files = [p for p in ROOT.rglob("*.yaml") if ".git" not in p.parts and "node_modules" not in p.parts]
        self.assertGreater(len(yaml_files), 10)
        for p in yaml_files:
            docs = list(yaml.safe_load_all(p.read_text(encoding="utf-8")))
            self.assertTrue(len(docs) >= 1, f"Empty YAML: {p}")


if __name__ == "__main__":
    unittest.main()
