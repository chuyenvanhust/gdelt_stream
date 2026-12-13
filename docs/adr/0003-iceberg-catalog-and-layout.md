# ADR-0003: Apache Iceberg Catalog and Medallion Storage Layout
Status: accepted · Date: 2026-12-09

## Context
The platform requires a Medallion lakehouse (`bronze`, `silver`, `silver_dlq`, `gold`, `baseline`) on S3-compatible object storage (MinIO) supporting streaming appends, epoch-idempotent commits, `MERGE INTO` upserts, time-travel/snapshots, and compaction of streaming small files.

## Options (with measurable criteria)
| Concern | Selected | Alternatives | Rationale |
|---|---|---|---|
| **Table format** | **Apache Iceberg (v2, Parquet + ZSTD)** | Delta Lake, Apache Hudi | Hidden partitioning (`days(event_ts)`), native Spark streaming source (`silver -> gold`) with rate limiting (`streaming-max-rows-per-micro-batch`), epoch-idempotent streaming sink, and built-in maintenance procedures (`rewrite_data_files`, `expire_snapshots`). |
| **Catalog** | **HadoopCatalog (1-writer-per-table)** with upgrade path to **JDBC/REST Catalog (Postgres/Nessie)** | Hive Metastore | Zero extra infrastructure for lab deployments. Because S3 lacks atomic file rename, we physically split Gold into per-window tables (`gdelt.gold.event_windows_15m`, `_1h`, `_24h`) via `common.tables.gold_table(win_len)` so each Iceberg table has **strictly one streaming writer** (eliminating multi-writer HadoopCatalog commit races without deploying Postgres/Nessie). |

## Decision
1. **Single-Writer Per-Window Gold Tables**: `gdelt.gold.event_windows_15m`, `gdelt.gold.event_windows_1h`, and `gdelt.gold.event_windows_24h` are separate Iceberg tables partitioned by `days(window_start)`. Each `gold_<w>` Spark job writes exclusively to its own Iceberg table while ClickHouse `gdelt.gold_event_windows` serves unified queries across windows.
2. **Isolated Baseline Namespace**: `gdelt.baseline.slot` lives in its own namespace (`warehouse/baseline/`) so `scripts/reset_state.sh` wipes only `checkpoints/`, `warehouse/bronze/`, `warehouse/silver/`, and `warehouse/gold/` while preserving both `raw/` and historical baselines across experiment runs.
3. **Partitioning & Compression**: `bronze` partitioned by `days(kafka_ts)`; `silver` by `days(event_ts)`; each `gold` table by `days(window_start)`. Parquet with `zstd` (`target_file_size_mb=128`), compacted hourly via `infra/k8s/spark/maintenance-cronjob.yaml` (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`).
4. **Immutable Raw Zone**: Original GDELT `.zip` files remain untouched under `s3://<bucket>/raw/events/YYYY/MM/DD/` with MD5 verification and run manifests, allowing full replay (`storage/reset_storage.py` refuses to touch `raw/`).

## Consequences / trade-offs / how we will verify
- **Pros**: Eliminates S3A multi-writer commit contention across concurrent `gold_15m/1h/24h` jobs while keeping Iceberg Gold available for `verify_stream_vs_batch.py`, clean replayability, and preserved baselines across state resets.
- **Trade-offs**: Frequent micro-batches create small files between compaction runs; cross-window SQL queries in Spark union the 3 Gold tables (whereas serving queries read unified ClickHouse `gdelt.gold_event_windows`).
- **Verification**: `storage/maintenance.py` file count before/after compaction; `chaos/verify_consistency.py` verifying zero duplicate keys in `silver` and all 3 `gold` tables.
