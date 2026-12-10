# ADR-0003: Apache Iceberg Catalog and Medallion Storage Layout
Status: accepted · Date: 2026-12-09

## Context
The platform requires a Medallion lakehouse (`bronze`, `silver`, `silver_dlq`, `gold`, `baseline_slot`) on S3-compatible object storage (MinIO) supporting streaming appends, epoch-idempotent commits, `MERGE INTO` upserts, time-travel/snapshots, and compaction of streaming small files.

## Options (with measurable criteria)
| Concern | Selected | Alternatives | Rationale |
|---|---|---|---|
| **Table format** | **Apache Iceberg (v2, Parquet + ZSTD)** | Delta Lake, Apache Hudi | Hidden partitioning (`days(event_ts)`), native Spark streaming source (`silver -> gold`) with rate limiting (`streaming-max-rows-per-micro-batch`), epoch-idempotent streaming sink, and built-in maintenance procedures (`rewrite_data_files`, `expire_snapshots`). |
| **Catalog** | **HadoopCatalog (lab default)** with upgrade path to **JDBC/REST Catalog (Postgres/Nessie)** | Hive Metastore | Zero extra infrastructure for single-writer lab deployments; however, S3 lacks atomic file rename so concurrent writers to `gold` (`gold_15m/1h/24h` + `maintenance.py`) require either `commit.retry.num-retries=10` + `gold.iceberg_merge=false` (ClickHouse-only serving) or switching `spark.sql.catalog.gdelt.type` to `rest`/`jdbc` in multi-writer production. |

## Decision
1. **Partitioning**: `bronze` partitioned by `days(kafka_ts)`; `silver` by `days(event_ts)`; `gold` by `(window_len, days(window_start))`. Daily partitions avoid excessive small files during high-frequency micro-batches while enabling partition pruning for baseline/backfill scans.
2. **Compression & Maintenance**: Parquet with `zstd` (`target_file_size_mb=128`), compacted hourly via `infra/k8s/spark/maintenance-cronjob.yaml` (`rewrite_data_files`, `rewrite_manifests`, `expire_snapshots`, `remove_orphan_files`).
3. **Immutable Raw Zone**: Original GDELT `.zip` files remain untouched under `s3://<bucket>/raw/events/YYYY/MM/DD/` with MD5 verification and run manifests, allowing full replay (`storage/reset_storage.py` refuses to touch `raw/`).

## Consequences / trade-offs / how we will verify
- **Pros**: Clean replayability, zero-duplicate Silver streaming commits on batch replay, and bounded metadata growth via scheduled compaction.
- **Trade-offs**: Frequent micro-batches create small files between compaction runs; running 3 concurrent `gold` jobs with `MERGE INTO` on HadoopCatalog over S3 increases commit contention (mitigated by `commit.retry.num-retries=10` or disabling `gold.iceberg_merge` when ClickHouse is the sole serving store).
- **Verification**: `storage/maintenance.py` file count before/after compaction; `chaos/verify_consistency.py` verifying zero duplicate keys in `silver` and `gold`.
