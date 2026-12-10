# ADR-0002: Spark Structured Streaming vs Apache Flink
Status: accepted · Date: 2026-12-09

## Context
We must run both continuous sliding-window streaming analytics (`15m`, `1h`, `24h` windows + burst scoring) and batch workloads (historical backfill, 28-day week-slot baseline computation, Iceberg maintenance, and batch-vs-stream correctness verification) using identical transformation logic on Kubernetes.

## Options (with measurable criteria)
| Option | Unified Batch + Stream Code | Iceberg Integration | Latency Profile | State Management |
|---|---|---|---|---|
| **Spark Structured Streaming (3.5.1)** | Single DataFrame API (`streaming/transforms.py`) shared identically across streaming, backfill, baseline, and verification | Native Iceberg streaming read/write + `MERGE INTO` + maintenance procedures | Second-scale micro-batch (5–15s trigger), well within GDELT 15m granularity | RocksDB state store with changelog checkpointing on S3A |
| **Apache Flink** | Table/DataStream unified, but separate SQL/batch ergonomics and Python (PyFlink) has higher serialization overhead | Supported via Flink Iceberg sink/source, fewer turnkey compaction/MERGE utilities in Python | Sub-second continuous processing | RocksDB incremental checkpoints |

## Decision
Use **Spark Structured Streaming (PySpark 3.5.1)** deployed via the Kubeflow Spark Operator (`SparkApplication` CRDs), with **RocksDB state store + changelog checkpointing** enabled (`common/spark.py`) and independent deployments per gold window (`gold_15m`, `gold_1h`, `gold_24h`) so memory-heavy `24h` state does not starve latency-critical `15m` processing.

## Consequences / trade-offs / how we will verify
- **Pros**: Guarantees mathematical parity between streaming and batch (`tests/correctness/verify_stream_vs_batch.py` reuses `window_agg()` directly); `maxOffsetsPerTrigger` and `streaming-max-rows-per-micro-batch` provide deterministic backpressure.
- **Trade-offs**: Micro-batch trigger interval introduces a baseline latency floor (~5–15s); AQE is inactive in streaming, so `spark.sql.shuffle.partitions` must be tuned per job (`~2-3x` executor cores).
- **Verification**: `verify_stream_vs_batch.py` (`mismatched == 0`), `exp2_window_size` (RocksDB `state_bytes` & `trigger_ms_p95`), and `exp4_failure` (driver/executor kill + checkpoint recovery).
