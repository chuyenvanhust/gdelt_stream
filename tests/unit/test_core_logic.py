"""Pure-Python unit tests (runnable without Spark/K8s: python3 -m unittest tests/unit/test_core_logic.py)."""
import ast
import json
import re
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

    def test_clickhouse_schema_ttl_uses_sunk_at(self):
        sql = (ROOT / "serving/clickhouse/001_schema.sql").read_text()
        self.assertIn("TTL toDateTime(sunk_at)", sql)
        self.assertNotIn("TTL toDateTime(window_start)", sql)

    def test_queries_sql_blocks_parse_and_avoid_wall_clock_now(self):
        sql = (ROOT / "serving/clickhouse/queries.sql").read_text()
        blocks = re.split(r"(?m)^-- name:\s*", sql)[1:]
        names = {b.partition("\n")[0].strip().split()[0] for b in blocks}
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
        self.assertTrue(expected.issubset(names), f"Missing queries: {expected - names}")
        self.assertNotIn("now()", sql, "queries.sql should anchor to max(window_start) for replay compatibility")

    def test_grafana_dashboards_valid_json_and_replay_safe(self):
        for name in ("news_attention.json", "stream_ops.json"):
            p = ROOT / "observability/grafana/dashboards" / name
            data = json.loads(p.read_text())
            self.assertIn("panels", data)
            self.assertGreater(len(data["panels"]), 0)
        news = (ROOT / "observability/grafana/dashboards/news_attention.json").read_text()
        self.assertNotIn("now()-INTERVAL", news)

    def test_serving_api_manifest_has_service_and_probes(self):
        manifest = (ROOT / "infra/k8s/serving/api.yaml").read_text()
        self.assertIn("kind: Deployment", manifest)
        self.assertIn("kind: Service", manifest)
        self.assertIn("containerPort: 8000", manifest)
        self.assertIn("/health", manifest)

    def test_all_python_files_parse_cleanly(self):
        py_files = [p for p in ROOT.rglob("*.py") if ".git" not in p.parts]
        self.assertGreater(len(py_files), 20)
        for p in py_files:
            ast.parse(p.read_text(), filename=str(p))


if __name__ == "__main__":
    unittest.main()
