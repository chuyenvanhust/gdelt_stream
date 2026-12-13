# TUNING.md — where to tune what (find all knobs: `make todos`)

Target metrics: **E2E lag**, **sustainable throughput**, **recovery time**, **resource efficiency**.

## 1. Hardware split (the main lever) → `config/resource_profiles/*.yaml`
`make check-budget PROFILE=small` fails if the sum of Kafka + MinIO + ClickHouse + monitoring + every Spark job exceeds cluster − headroom.

| Component | Bottleneck symptom | First thing to try |
|---|---|---|
| Kafka | produce latency↑, lag at source | more partitions (needs topic recreate), `linger_ms`/`batch_size`, broker CPU |
| bronze | low `processed_rps`, small commits | `max_offsets_per_trigger`↑, trigger↑ (fewer snapshots) |
| silver | dedup state memory, GC | executor mem, RocksDB, shorter `watermark` |
| gold_24h | state_bytes huge | larger `slide`, fewer `dims` (drop `event_code`), mem |
| gold_15m | latency-critical | small trigger, more cores than 24h |
| ClickHouse sink | `commit/addBatch` ms↑ | `jdbc_num_partitions`, `jdbc_batch_size`, CH threads |
| MinIO | checkpoint/commit slow | s3a connection pool, disk |

Rule of thumb to start: give **gold_15m + silver** the lowest-latency share; **gold_24h** the largest memory share.

## 2. E2E lag ≈ producer linger + Kafka + trigger(silver) + Iceberg commit + trigger(gold) + sink
Measured by: canary (`observability/latency_probe.py` → `ops_canary`) and `ops_latency`. Stage-by-stage knobs:
`kafka.producer.linger_ms` → `spark.silver.trigger` → `spark.gold.trigger` → `clickhouse.jdbc_*`.
Big structural decision: `spark.silver.source` (kafka vs bronze_iceberg) and `spark.gold.iceberg_merge`.

## 3. Throughput
`max_offsets_per_trigger`, `max_rows_per_micro_batch`, `shuffle_partitions` (≈2–3× cores), Kafka partitions ≥ total cores,
`min_partitions`. Sustainable = `kafka_lag_slope <= 0` (exp1).

## 4. State / correctness trade-offs
`watermark` (late data vs finalization delay vs state size), window `slide` (state ≈ duration/slide), `dims` cardinality.

## 5. Storage
`target_file_size_mb`, partition spec, zstd vs snappy, compaction schedule (`storage/maintenance.py`).

## Tuning loop
change ONE knob → `RUN_ID=tune_xxx` → exp1 (rate sweep) → `ops_stream_progress` + canary → record in `docs/experiment_log.md`.
