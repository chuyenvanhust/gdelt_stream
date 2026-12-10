# ADR-0001: Apache Kafka (Strimzi KRaft) vs Redpanda / Pulsar
Status: accepted · Date: 2026-12-09

## Context
The platform ingests GDELT 2.0 events in both live mode (low rate, 1 file / 15 min) and high-rate historical replay (up to 50k+ events/s during throughput/scale-out experiments) and fans out the same event stream to independent consumers (`bronze_job` and `silver_job`). We need durable, replayable, partitioned messaging on Kubernetes with first-class Spark Structured Streaming offset management and idempotent producer semantics.

## Options (with measurable criteria)
| Option | Spark Connector Maturity | K8s Operator / Ops Overhead | Ordering & Replay | Idempotent Producer |
|---|---|---|---|---|
| **Kafka (Strimzi, KRaft)** | Native `spark-sql-kafka-0-10`, built-in `maxOffsetsPerTrigger` & exact offset tracking | Strimzi operator manages brokers & `KafkaTopic` CRDs cleanly without ZooKeeper | Strict per-partition order (`key=GLOBALEVENTID`), configurable retention | Supported (`enable.idempotence=true`, `acks=all`) |
| **Redpanda** | Kafka-compatible wire protocol | Lower JVM overhead, but stricter kernel/direct-IO requirements on lab K8s nodes (kind/k3s) | Same | Same |
| **Apache Pulsar** | Community Spark connector, less battle-tested for offset-level audits | Requires BookKeeper + Broker (+ ZK), heavier RAM footprint on small clusters | Supported | Supported |

## Decision
Use **Apache Kafka deployed via Strimzi in KRaft mode** (no ZooKeeper). Partition by `GLOBALEVENTID` (`6` partitions by default, scaling with executor cores) with `enable.idempotence=true` and `acks=all`. For single-node/small lab profiles we run 1 broker (`replication=1`); for fault-tolerance broker-kill scenarios (`exp4: kill_kafka_broker`), scale `KafkaNodePool.spec.replicas=3` with `replication.factor=3` and `min.insync.replicas=2`.

## Consequences / trade-offs / how we will verify
- **Pros**: Zero-loss replayable buffer decouples ingestion bursts from Spark micro-batches; exact `(partition, offset)` coordinates stored in Iceberg Bronze enable deterministic loss/duplicate audits.
- **Trade-offs**: Partition count cannot be decreased without recreating the topic (`scripts/reset_state.sh`); JVM heap must be budgeted explicitly (`config/resource_profiles/*.yaml`).
- **Verification**: `exp1_throughput` (`kafka_lag_slope <= 0`), `exp3_scaleout` (partition parallelism vs executors), and `exp4_failure` (`chaos/verify_consistency.py` reports `offset_gaps(loss) == 0`).
