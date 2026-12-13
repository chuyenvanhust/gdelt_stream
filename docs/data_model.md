# Storage & data model (criterion: 10%)
| Layer | Table | Key / partition | Notes |
|---|---|---|---|
| Raw | `s3://gdelt/raw/events/YYYY/MM/DD/*.zip` | by date | immutable, md5 verified, manifest |
| Bronze | `gdelt.bronze.events_raw` | `days(kafka_ts)` | raw line + Kafka coordinates (audit loss/dup) |
| Silver | `gdelt.silver.events` | `days(event_ts)`; id=`GLOBALEVENTID` | typed 61 cols, deduped |
| Silver DLQ | `gdelt.silver.events_dlq` | — | `invalid_reason` |
| Gold | `gdelt.gold.event_windows_{15m,1h,24h}` | `days(window_start)`; key `(window_len, window_start, country, event_root, event_code)` | 1-writer-per-table MERGE-idempotent (`common.tables.gold_table`) |
| Baseline | `gdelt.baseline.slot` | `(window_len, slot, dims)` | mean/std per week-slot under `warehouse/baseline/` (preserved on reset) |
| Serving | ClickHouse `gold_event_windows`, `bursts`, `baseline_slot`, `ops_*` (`ops_replay_clock`, `ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`) | `ReplacingMergeTree(version)` | query with `FINAL` |

### Topic / Theme Scope Note
- **Top Themes = CAMEO Event Topics**: To keep cluster footprint compact for the lab resource budget (`small` / `medium`), ingestion focuses on the GDELT 2.0 `export` (Events, 61 columns) stream. In this data model, a "topic/theme" is represented by the tuple `(country, event_root, event_code)` using the CAMEO taxonomy (root category + fine-grained event code). Entity-level fields (`Actor1Name`, `Actor2Name`, `Actor1CountryCode`, `Actor2CountryCode`) are preserved in `gdelt.silver.events` for ad-hoc entity drilldowns. Extending to GDELT Mentions or GKG is an optional stretch stream (`common/schemas.py` defines `MENTION_COLUMNS`).

### Storage Governance Decisions
- **Partitioning (`days(...)` vs `hours(...)` vs `bucket(country)`)**:
  - `days(kafka_ts)` / `days(event_ts)` / `days(window_start)` is chosen for Bronze, Silver, and Gold. Hourly partitioning (`hours(event_ts)`) multiplies small files by 24× under streaming micro-batches (`10–15s` triggers) on MinIO S3A, while `bucket(country)` adds write fan-out without helping time-range lookbacks (`last 6h/24h/7d`). Daily partitions keep partition counts low while still enabling date pruning for backfill, baseline (`28d`), and compaction.
- **Retention & TTL Policy**:
  - **MinIO `raw/`**: Immutable, no auto-expiry (source of truth for reproducible replay & batch baseline).
  - **Iceberg snapshots**: `storage/maintenance.py` runs `rewrite_data_files` (target `128 MB`) and `expire_snapshots(retain_last => 20)` via `infra/k8s/spark/maintenance-cronjob.yaml` to bound metadata and small-file overhead.
  - **ClickHouse serving**: `gdelt.gold_event_windows` enforces `TTL toDateTime(sunk_at) + INTERVAL 60 DAY` to cap hot OLAP disk usage while Iceberg retains full historical archives.
- **Schema Evolution Policy**:
  - Iceberg v2 supports non-destructive additive schema evolution (`ALTER TABLE ... ADD COLUMN` with nullable defaults) without rewriting historical Parquet files. Malformed or schema-violating TSV lines are isolated into `gdelt.silver.events_dlq` with `invalid_reason` so bad records never stall the streaming pipeline or corrupt watermarks.
