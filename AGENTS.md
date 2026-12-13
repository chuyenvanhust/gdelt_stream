# AGENTS.md — GDELT Streaming Analytics Platform (BDSP Topic 2)

This file provides essential architecture, invariants, pitfalls, and verification instructions so any AI coding agent can work on this repository safely and accurately without reintroducing fixed bugs.

---

## 1. Project Overview

A distributed streaming analytics platform on **Kubernetes** that ingests global news events from **GDELT 2.0**, detects emerging events/bursts across multi-horizon sliding windows (**15m / 1h / 24h**), serves low-latency analytical queries, and includes an interactive **Web Console** (`Mock` / `Live` modes) plus automated throughput, window-size, scale-out, and chaos fault-recovery experiments.

### End-to-End Data Flow
```
GDELT 2.0 (15m TSV zips)
  ├─► ingestion/gdelt_downloader.py ──► MinIO raw/ (immutable zips + MD5 + manifests)
  ├─► ingestion/live_poller.py ───────► MinIO raw/ + Kafka (gdelt.events.raw)
  └─► ingestion/replay_producer.py ◄── MinIO raw/ ──► Kafka (key=GLOBALEVENTID, acks=all, idempotent)
                                                        │  (+ updates ClickHouse gdelt.ops_replay_clock)
                                                        ▼
                       ┌────────────────────────────────┴────────────────────────────────┐
                       ▼                                                                 ▼
         streaming/bronze_job.py                                          streaming/silver_job.py
         (Kafka -> gdelt.bronze.events_raw)                               (parse, validate, watermark dedup
                                                                           -> gdelt.silver.events + silver.events_dlq)
                                                                                         │ (Iceberg stream read)
                                                                                         ▼
                                                                          streaming/gold_job.py ×3
                                                                          (--window 15m | 1h | 24h, update mode)
                                                                            │ foreachBatch:
                                                                            ├─ MERGE -> gdelt.gold.event_windows_{15m,1h,24h}
                                                                            ├─ JDBC  -> ClickHouse gdelt.gold_event_windows
                                                                            └─ Join gdelt.baseline.slot -> ClickHouse gdelt.bursts
                                                                                         │
         batch/backfill_job.py -> gdelt.silver.events -> batch/baseline_job.py ──────────┤
         (writes gdelt.baseline.slot + ClickHouse gdelt.baseline_slot)                   ▼
                                                                          ClickHouse (ReplacingMergeTree)
                                                                            ├─► serving/api/main.py (FastAPI :8000)
                                                                            ├─► server.ts + src/ (Web Console :3000)
                                                                            └─► Grafana (news_attention, stream_ops)
```

---

## 2. Repository Map

| Path | Responsibility |
|---|---|
| `config/pipeline.yaml` | Central config for Kafka, ingestion, Iceberg, Spark triggers/watermarks/windows, burst thresholds, ClickHouse JDBC. Overridable via `PIPELINE_OVERRIDES` or `PIPELINE__a__b=val`. |
| `config/resource_profiles/{small,medium}.yaml` | Single source of truth for cluster CPU/RAM allocation; validated by `scripts/check_budget.py` and rendered into SparkApplication CRDs by `scripts/render_spark_app.py`. |
| `common/` | Shared utilities: `config.py`, `schemas.py` (61 Event cols, 16 Mention cols, `SYNTHETIC_ID_BASE`), `s3.py` (`s3`, `exists`, `list_raw`, `parse_utc_iso`), `spark.py`, `tables.py`, `kafka_source.py`, `clickhouse.py`. |
| `ingestion/` | `gdelt_downloader.py`, `live_poller.py`, `replay_producer.py`, `inject_burst.py`, `kafka_common.py`. |
| `storage/` | `init_iceberg.py`, `maintenance.py` (compaction/expiry), `reset_storage.py` (protects `raw/` & `warehouse/baseline/`). |
| `streaming/` | `transforms.py` (shared pure DataFrame transforms), `bronze_job.py`, `silver_job.py`, `gold_job.py`, `burst.py`, `listener.py` (`StreamingQueryListener` -> `ops_stream_progress`). |
| `batch/` | `backfill_job.py` (raw zips -> Silver), `baseline_job.py` (672 weekly 15-min slot baseline -> Iceberg + ClickHouse). |
| `serving/` | `clickhouse/001_schema.sql`, `clickhouse/queries.sql` (8 named queries), `api/main.py` (FastAPI serving API). |
| `observability/` | `latency_probe.py` (E2E canary -> `ops_canary`), `collect.py` (experiment metric aggregator), `grafana/dashboards/{news_attention,stream_ops}.json`. |
| `experiments/` | `run_experiment.py` (sweep runner), `specs/exp{1..4}_*.yaml`, `analysis/plot_results.py`. |
| `chaos/` | `run_scenario.py`, `kill_{driver,executor,kafka,clickhouse}.sh`, `recovery_time.py`, `verify_consistency.py`, `log_event.py`. |
| `scripts/` | `bootstrap.sh`, `deploy_streaming.sh`, `reset_state.sh`, `check_budget.py`, `render_spark_app.py`. |
| `infra/` | `docker/{spark,python}.Dockerfile`, `k8s/` (namespace/quota, Strimzi Kafka, MinIO, Spark Operator/RBAC/maintenance CronJob, ClickHouse, kube-prometheus-stack, FastAPI Deployment). |
| `server.ts`, `src/` | Express + Vite + React + TypeScript Web Console (`:3000`) with `Mock` / `Live` switch, News Attention, Country Drilldown, Pipeline Flow, Pipeline Runner, Resource Budget, Architecture & ADRs. |
| `tests/` | `tests/unit/test_core_logic.py` (pure Python, no Spark required), `tests/unit/test_transforms.py` (PySpark), `tests/correctness/verify_stream_vs_batch.py`, `src/lib/*.test.ts`. |
| `docs/` | `architecture.md`, `data_model.md`, `processing_semantics.md`, `evaluation_checklist.md`, `capacity_estimate.md`, `experiment_plan.md`, `adr/0001..0004`. |

---

## 3. Data Model & Table Inventory

### Iceberg Tables (Catalog `gdelt`, HadoopCatalog on MinIO `s3a://gdelt/warehouse`)
Defined in `common/tables.py` and initialized by `storage/init_iceberg.py`:
- `gdelt.bronze.events_raw` — partitioned by `days(kafka_ts)` (raw TSV + Kafka offsets).
- `gdelt.silver.events` — partitioned by `days(event_ts)` (61 typed cols, deduped on `GLOBALEVENTID`).
- `gdelt.silver.events_dlq` — malformed records (isolated from valid stream watermark).
- `gdelt.gold.event_windows_15m`, `gdelt.gold.event_windows_1h`, `gdelt.gold.event_windows_24h` — accessed via `common.tables.gold_table(win_len)`, partitioned by `days(window_start)`.
- `gdelt.baseline.slot` — isolated under `warehouse/baseline/` so `scripts/reset_state.sh` never wipes it.

### ClickHouse Tables (Database `gdelt`, `serving/clickhouse/001_schema.sql`)
- `gdelt.gold_event_windows` — `ReplacingMergeTree(version)`, `TTL toDateTime(sunk_at) + INTERVAL 60 DAY`, `slot` MATERIALIZED column (`Monday=0`, 0..671). Always query with `FINAL`.
- `gdelt.baseline_slot` — `MergeTree`, `(window_len, slot, country, event_root, event_code)`.
- `gdelt.bursts` — `ReplacingMergeTree(version)`.
- `gdelt.ops_stream_progress`, `gdelt.ops_latency`, `gdelt.ops_canary`, `gdelt.ops_chaos` — experiment telemetry tagged by `run_id`.
- `gdelt.ops_replay_clock` — `ReplacingMergeTree(updated_at) ORDER BY run_id`, tracks the replay producer's current event-time at Kafka ingest.

---

## 4. Critical Invariants & Pitfalls (DO NOT BREAK)

1. **Single-Writer Iceberg Gold on HadoopCatalog (S3A)**:
   - `common/spark.py` uses `HadoopCatalog` on MinIO S3A (no atomic file rename). Never merge `15m`, `1h`, and `24h` jobs back into one shared Iceberg table unless switching to a JDBC/REST catalog. Always use `gold_table(win_len)`.
2. **Preserve `raw/` and `warehouse/baseline/` on Reset**:
   - `scripts/reset_state.sh` wipes only `checkpoints/ warehouse/bronze/ warehouse/silver/ warehouse/gold/`. `storage/reset_storage.py` explicitly refuses `raw/` and `warehouse/baseline/`.
3. **Spark Image Import Isolation**:
   - `infra/docker/spark.Dockerfile` intentionally does **not** copy `ingestion/` or install `confluent-kafka`. Never import `ingestion.*` from `batch/`, `streaming/`, `storage/`, `chaos/`, or `common/`. Shared S3 helpers (`list_raw`, `parse_utc_iso`) live in `common/s3.py`.
   - `spark.Dockerfile` runs under `/bin/sh` (`dash`): use `set -eu;` (never `set -euo pipefail`).
4. **Event-Time & Replay Clock Alignment**:
   - Event time is `DATEADDED` (UTC). Never use wall-clock `now()` in analytical ClickHouse queries (must anchor to `max(window_start)` for replay compatibility).
   - High-speed replay (`SPEEDUP=900` or `1e9`) runs hours of event-time ahead of ClickHouse outputs. `latency_probe.py` and `inject_burst.py --follow-replay` MUST read `gdelt.ops_replay_clock` first so injected canaries/bursts are not dropped by Spark's 30m watermark.
   - Synthetic `GLOBALEVENTID` bands are disjoint and fit `int64`: `inject_burst.py` uses `9.000e17+` (`SYNTHETIC_ID_BASE * 100_000 + ...`), `latency_probe.py` uses `9.000e16+` (`SYNTHETIC_ID_BASE * 10_000 + ...`).
5. **ClickHouse SQL Dialect Rules (`queries.sql` & `server.ts`)**:
   - Always place `FINAL` **after** the table alias: `FROM gdelt.gold_event_windows AS g FINAL` (NEVER `FINAL AS g`).
   - **Never shadow physical columns with `SELECT` aliases** in the same query (`sum(events) AS events` alongside `sum(avg_tone * events)` causes `ILLEGAL_AGGREGATION` / `CYCLIC_ALIASES`; `concat(...) AS window_start` breaks `WHERE`/`GROUP BY`/`ORDER BY`). Use inner CTE aliases (`total_events`, `weighted_tone`) and project in outer `SELECT`, or map in JS.
   - Always compute **event-weighted averages** (`sum(avg_tone * events) / nullIf(sum(events), 0)`), never unweighted `avg(avg_tone)`.
   - Never sum across overlapping sliding windows (`15m` slide 5m = 3×, `1h` slide 15m = 4×, `24h` slide 1h = 24×). Filter non-overlapping windows and use strict `>` on lookback bounds to avoid off-by-one extra windows.
   - In `serving/clickhouse/queries.sql`, place any comments **below** `-- name: <query_name>` so `serving/api/main.py:_query()` returns clean semicolon-free SQL.
6. **GDELT Country Codes & Topics Scope**:
   - `ActionGeo_CountryCode` uses **FIPS 10-4** (`UP`=Ukraine, `CH`=China, `GM`=Germany, `JA`=Japan, `UK`=United Kingdom), NOT ISO 3166-1. Do not wire raw FIPS codes into ISO-only map panels (Grafana Panel 5 uses `barchart`).
   - Current scope ingests GDELT `export` events; "topics" are defined as `(country, event_root, event_code)` (CAMEO). `mentions` and `gkg` are out of scope unless explicitly requested.
7. **Slot Math Parity (Spark == ClickHouse == TypeScript)**:
   - Week slot is `Monday = 0`, 15-min UTC grid (`0..671`). Must remain identical across `streaming/transforms.py:slot_expr`, ClickHouse `gold_event_windows.slot`, and `src/lib/analytics.ts:slotForUtc` (which normalizes bare ClickHouse `"YYYY-MM-DD HH:mm:ss"` timestamps as UTC).
8. **Baseline Zero-Omission & Complete Windows**:
   - `batch/baseline_job.py` filters both `window_start >= start_ts` and `window_end <= effective_end` and divides by total slot observations (`slot_n_obs`) so 0-event weeks are counted in `mean_events` and `std_events`.
9. **Spark Config & Shuffle Partitions**:
   - `common/spark.py` respects `SHUFFLE_PARTITIONS` env var and existing `SparkConf` before falling back to `config/pipeline.yaml` (`12`), so `scripts/render_spark_app.py` per-job partition sizing actually takes effect.
10. **Process Safety, Shell Portability & Windows Compatibility**:
    - All `.sh` files must keep **LF** line endings; use `PYTHON=${PYTHON:-python3}`; avoid `| head -1` under `set -euo pipefail` (use `-o jsonpath='{.items[0].metadata.name}'`).
    - `experiments/run_experiment.py` must use `subprocess.Popen` with list args (`shell=False`) so `terminate()` kills the actual Python process, not just `/bin/sh`.
    - `server.ts` loads `.env` natively, skips Windows Store `WindowsApps` stubs, executes `.cmd`/`.bat` safely via `cmd.exe /d /c`, and runs `init-clickhouse` over HTTP `8123` to avoid port `9000` conflicts with MinIO on localhost.
11. **Metrics & NaN Safety**:
    - Both `streaming/listener.py` and `observability/collect.py` sanitize `NaN`/`Inf`/`None` before inserting into ClickHouse or writing JSON/CSV.
    - `chaos/recovery_time.py` must always filter `ops_stream_progress` by the affected `job` (never across all 5 jobs).

---

## 5. Environment Variables & Port Mapping

| Variable | In-Cluster (K8s Pod) | Host Machine (via `port-forward`) |
|---|---|---|
| `CLICKHOUSE_HOST` | `clickhouse.gdelt.svc.cluster.local` | `127.0.0.1` |
| `CLICKHOUSE_PORT` | `8123` | `8123` |
| `CLICKHOUSE_NATIVE_PORT` | `9000` | `19000` (port `9000` is used by MinIO on localhost) |
| `CLICKHOUSE_USER` / `CLICKHOUSE_PASSWORD` | `default` / `gdelt_ch_pass` | `default` / `gdelt_ch_pass` |
| `S3_ENDPOINT` | `http://minio.gdelt.svc.cluster.local:9000` | `http://127.0.0.1:9000` |
| `S3_BUCKET` / `S3_ACCESS_KEY` / `S3_SECRET_KEY` | `gdelt` / `minioadmin` / `minioadmin123` | same |
| `PIPELINE__kafka__bootstrap` | `gdelt-kafka-kafka-bootstrap.gdelt.svc:9092` | `127.0.0.1:9092` |
| `PROMETHEUS_URL` | `http://monitoring-kube-prometheus-prometheus.monitoring.svc.cluster.local:9090` | optional |
| `RUN_ID` | e.g. `live-run-01` | e.g. `live-run-01` |

**Resource Budgets (`scripts/check_budget.py`)**:
- `small`: `14.25 / 16.0` usable CPU, `32.0 / 38.4` GB RAM (20% headroom on 20 CPU / 48 GB).
- `medium`: `23.50 / 25.6` usable CPU, `81.0 / 89.6` GB RAM (20% headroom on 32 CPU / 112 GB).
- `exp3_scaleout`: runs on `medium`, scaling `scale_jobs: [silver, gold_15m]` across `[1, 2, 4]` executors (`18.5..24.5 CPU`, `56.5..83.5 GB`).
- `infra/k8s/00-namespace.yaml` sets a `ResourceQuota` matching `small` (`16 CPU / 38Gi`); raise it before deploying `medium` or `exp3_scaleout`.

---

## 6. Verification Commands

Run these after making changes:
```bash
# Pure-Python unit & regression tests (23 tests, no Spark/K8s needed)
python -m unittest -v tests/unit/test_core_logic.py

# Resource budget checks
python scripts/check_budget.py small
python scripts/check_budget.py medium

# PySpark transform unit tests (requires Java + PySpark)
pytest -q tests/unit/test_transforms.py

# Web Console TypeScript typecheck & unit tests (requires npm install)
npm run lint
npm run test:ts
```

---

## 7. Remaining Project Deliverables (`TODO`s)

Code, infrastructure, and test suites are complete and hardened. Remaining items are empirical measurements to be populated after running on a real cluster (`make todos`):
- `docs/capacity_estimate.md`: fill real GDELT file/row/compression measurements.
- `docs/experiment_plan.md`, `docs/experiment_log.md`, `docs/processing_semantics.md`: record observed throughput, latency, scale-out, and chaos recovery metrics from `results/`.
- `infra/k8s/kafka/kafka.yaml`: scale `KafkaNodePool.spec.replicas` to `3` (`replication.factor=3`, `min.insync.replicas=2`) when running the `kill_kafka_broker` failover scenario in `exp4`.
