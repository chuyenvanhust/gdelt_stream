# Processing semantics (required discussion in experiment 4)
| Hop | Guarantee | Mechanism | How to test |
|---|---|---|---|
| producer→Kafka | no dup on retry | idempotent producer, acks=all | kill broker |
| Kafka→bronze | at-least-once→effectively-once | offsets in checkpoint; Iceberg commit tagged with epochId | kill driver; audit offset gaps/dups |
| Kafka→silver | effectively-once | `dropDuplicatesWithinWatermark(GLOBALEVENTID)` | silver_dup_ids == 0 |
| silver→gold | exactly-once state via checkpoint | RocksDB state + offsets | stream vs batch compare |
| gold→ClickHouse | at-least-once + idempotent | ReplacingMergeTree(version) | replay last batch, FINAL count unchanged |
### Recovery Definition (`chaos/recovery_time.py`)
- **Service resumption (`time_to_first_batch_s`)**: elapsed seconds from `t_kill` to the first non-empty micro-batch (`processed_rps > 0`) committed by the affected job after restart/reallocation.
- **Backlog catch-up (`time_to_catch_up_s`)**: elapsed seconds from `t_kill` until `kafka_lag` drops below `5%` of the post-kill peak lag (`lag_peak`).

### Observed Semantics per Fault (measured in `results/exp4_failure/*.json`)
| Scenario (`exp4`) | `time_to_first_batch_s` | `offset_gaps (loss)` | `silver_dup_ids` | `gold_dup_keys` | `Iceberg == ClickHouse (15m)` | `stream_vs_batch_15m` | Observed semantics |
|---|---|---|---|---|---|---|---|
| `kill_executor_silver` | `43.63 s` | `0` | `0` | `0` | `10,584` rows / `31,893` events (`diff=0`) | `OK (exit 0)` | Effectively-once (executor respawn + task retry + watermark dedup) |
| `kill_executor_gold15` | `< 1 batch` | `0` | `0` | `0` | `33,573` rows / `88,854` events (`diff=0`) | `OK (exit 0)` | At-least-once + idempotent Iceberg `MERGE` & ClickHouse `ReplacingMergeTree` |
| `kill_driver_silver` | `0.40 s` | `0` | `0` | `0` | `45,300` rows / `116,247` events (`diff=0`) | `OK (exit 0)` | Checkpoint restore from MinIO S3A + effectively-once |
| `kill_clickhouse` | rollout `< 15 s` | `0` | `0` | `0` | `23,817` rows / `65,694` events (`diff=0`) | `OK (exit 0)` | Sink retry/backpressure + idempotent `ReplacingMergeTree(version)` upsert |
| `kill_kafka_broker` *(requires 3 brokers)* | — | — | — | — | — | — | Requires `KafkaNodePool.replicas=3`, `replication.factor=3`, `min.isr=2` |

Pitfalls to analyse: duplicates beyond dedup watermark; replay of last micro-batch; late data after watermark dropped (count it);
open-window update-mode partial counts.
