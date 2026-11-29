# Processing semantics (required discussion in experiment 4)
| Hop | Guarantee | Mechanism | How to test |
|---|---|---|---|
| producer→Kafka | no dup on retry | idempotent producer, acks=all | kill broker |
| Kafka→bronze | at-least-once→effectively-once | offsets in checkpoint; Iceberg commit tagged with epochId | kill driver; audit offset gaps/dups |
| Kafka→silver | effectively-once | `dropDuplicatesWithinWatermark(GLOBALEVENTID)` | silver_dup_ids == 0 |
| silver→gold | exactly-once state via checkpoint | RocksDB state + offsets | stream vs batch compare |
| gold→ClickHouse | at-least-once + idempotent | ReplacingMergeTree(version) | replay last batch, FINAL count unchanged |
Observed semantics per fault (fill from chaos results): TODO(measure).
Pitfalls to analyse: duplicates beyond dedup watermark; replay of last micro-batch; late data after watermark dropped (count it);
open-window update-mode partial counts.
