# ADR-0004: ClickHouse Serving Layer and Idempotent Sink
Status: accepted · Date: 2026-12-09

## Context
Gold sliding-window aggregates (`15m`, `1h`, `24h`) are emitted in Spark `update` mode—meaning open windows are re-emitted on every micro-batch as new events arrive, and micro-batches may be replayed after a driver/executor crash. Downstream Grafana dashboards and the FastAPI `/top-rising` service require sub-second analytical queries without exposing duplicate rows.

## Options (with measurable criteria)
| Option | Upsert / Idempotency | Query Latency | Ops Footprint on K8s |
|---|---|---|---|
| **ClickHouse (`ReplacingMergeTree(version)`)** | Native deduplication by `ORDER BY` key keeping highest `version` (`unix_millis`), queried with `FINAL` | Milliseconds on millions of rows, native SQL joins (`gold` × `baseline_slot`) | Single lightweight pod (`1 CPU / 4 GB` in small profile), no mandatory ZooKeeper for 1 replica |
| **Apache Druid** | Segment overwrite/compaction; poor ergonomics for frequent sliding-window updates & stream-static joins | Fast rollups | Heavy multi-service cluster (Coordinator, Overlord, Broker, Historical, MiddleManager) |
| **Apache Pinot** | Upsert requires Kafka ingestion directly (not JDBC from Spark `foreachBatch`) | Very fast | Heavy (Controller, Broker, Server, Helix/ZK) |

## Decision
Use **ClickHouse** with `ReplacingMergeTree(version)` for `gold_event_windows` and `bursts`, keyed by `(window_len, window_start, country, event_root, event_code)`. Spark writes in parallel via JDBC (`common/clickhouse.py:jdbc_write`) using monotonically increasing millisecond timestamps as `version`. All analytical queries use `FINAL` and anchor relative time windows to `max(window_start)` rather than wall-clock `now()`, while table TTL uses `sunk_at` so historical replay datasets are never evicted prematurely.

## Consequences / trade-offs / how we will verify
- **Pros**: Achieves **effectively-once** serving from an at-least-once JDBC sink; supports both live and historical replay dashboards seamlessly; also stores lightweight `ops_*` telemetry tables (`ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`).
- **Trade-offs**: `SELECT ... FINAL` adds minor read-time merge overhead on unmerged parts (acceptable at gold aggregate cardinality; tuned via `background_pool_size` and `jdbc_batch_size`).
- **Verification**: `exp4_failure` (kill driver / kill ClickHouse, replay micro-batch, confirm `FINAL` counts match Iceberg Gold & batch recompute).
