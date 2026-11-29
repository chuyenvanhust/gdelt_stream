# GDELT Streaming Analytics Platform (BDSP Topic 2)

Distributed streaming platform to detect **emerging events** in global news with low latency and correct recovery.

```
GDELT 2.0 ─► downloader/live_poller ─► MinIO raw (immutable zip)
                         │                      │ replay_producer (speedup / rate cap)
                         ▼                      ▼
                       Kafka (gdelt.events.raw, key=GLOBALEVENTID)
                         │
          ┌──────────────┴───────────────┐
          ▼                              ▼
   bronze_job (raw→Iceberg)     silver_job (parse·validate·dedup→Iceberg, DLQ)
                                         │ (Iceberg stream read)
                                         ▼
                      gold_job ×3 (15m / 1h / 24h sliding windows)
                         │ foreachBatch: MERGE Iceberg gold + burst score + JDBC ClickHouse
                         ▼
              ClickHouse (gold_event_windows, bursts) ─► FastAPI /top-rising ─► Grafana
   Prometheus + StreamingQueryListener(ops_stream_progress) + canary(ops_canary) ─► Grafana "stream_ops"
```

## Layout → grading criteria
| Folder | What | Criterion (weight) |
|---|---|---|
| `docs/`, `docs/adr/`, `config/resource_profiles/` | architecture, ADRs, capacity, HW split | Architecture & streaming design (15) |
| `ingestion/` | downloader, live poller, replay, burst injector | Ingestion pipeline (15) |
| `storage/`, `serving/clickhouse/`, `docs/data_model.md` | Iceberg bronze/silver/gold, CH schema, maintenance | Storage & data model (10) |
| `streaming/`, `tests/`, `chaos/verify_consistency.py` | windows, dedup, watermark, semantics | Streaming correctness (20) |
| `batch/`, `serving/`, `streaming/burst.py` | baseline, burst detection, top-rising function | Analytics (10) |
| `experiments/`, `observability/` | throughput / window / scale-out experiments | Throughput & scalability (15) |
| `chaos/` | failure injection, recovery time, loss/dup audit | Fault tolerance (10) |
| `observability/grafana/`, `docs/report_template.md` | dashboards, report | Dashboard/report/presentation (5) |

## Quick start
```bash
cp .env.example .env && make check-budget PROFILE=small
make bootstrap                      # kafka, minio, spark-operator, clickhouse, monitoring
make init-clickhouse init-iceberg
make download START=2025-01-01 END=2025-01-15      # raw zone
make backfill START=2025-01-01 END=2025-01-08 && make baseline   # historical baseline
make deploy-streaming PROFILE=small
make replay SPEEDUP=900             # 1 file/s;  demo: `make burst` while replay runs
```

## Open items = `make todos`
`TODO(tune)` perf knob · `TODO(decision)` architectural choice (write an ADR) · `TODO(impl)` unfinished code. See `TUNING.md`.

## Important design notes
* Real GDELT = 1 file / 15 min (low rate). High-load experiments use **replay**; canaries/injected events must use **replay event-time** (`--follow-replay`) or they advance the watermark and drop replayed data.
* Event time = `DATEADDED` (UTC). Slot math (Monday=0, 15-min grid) is identical in Spark and ClickHouse (unit-tested).
* Effectively-once = idempotent producer + `dropDuplicatesWithinWatermark` + Iceberg epoch-idempotent commit + keyed upserts to ClickHouse.
* Versions (Spark/Iceberg/clickhouse-jdbc/Strimzi) were not verified offline → `TODO(impl)` in Dockerfile/render script.

Suggested split (3 people): **A** infra+ingestion+storage · **B** streaming+correctness+chaos · **C** serving+analytics+experiments+dashboard/report.
