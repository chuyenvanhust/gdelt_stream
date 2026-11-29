# Architecture & streaming design (criterion: 15%)

> TODO(decision): finalize + justify each row (ADR per major item). Equivalent tech allowed if justified.

```mermaid
flowchart LR
  G[GDELT 2.0] --> D[Downloader / Live poller] --> R[(MinIO raw zip, immutable)]
  R --> P[Replay producer] --> K[[Kafka gdelt.events.raw]]
  D -. live .-> K
  K --> B[bronze job] --> IB[(Iceberg bronze)]
  K --> S[silver job: parse/validate/dedup] --> IS[(Iceberg silver)] & DLQ[(DLQ)]
  IS --> G15[gold 15m] & G1[gold 1h] & G24[gold 24h]
  G15 & G1 & G24 --> IG[(Iceberg gold)] & CH[(ClickHouse)]
  BL[batch baseline] --> CH
  CH --> API[FastAPI top-rising] --> GR[Grafana]
  CH --> GR
```

| Concern | Choice | Alternatives | Justification (fill) |
|---|---|---|---|
| Messaging | Kafka (Strimzi, KRaft) | Redpanda, Pulsar | ADR-0001 |
| Stream engine | Spark Structured Streaming | Flink (stretch compare) | ADR-0002 |
| Table format | Iceberg on MinIO | Delta, Hudi | ADR-0003 |
| Serving | ClickHouse ReplacingMergeTree | Druid, Pinot | ADR-0004 |
| Medallion | bronze raw / silver clean+dedup / gold windows | | |
| Semantics | effectively-once (see processing_semantics.md) | | |
| Deployment | Kubernetes (required) | cloud | |
| Hardware split | config/resource_profiles | | TUNING.md |

Streaming design points to defend: event time = DATEADDED; watermark; sliding windows & state size; foreachBatch idempotency;
stream-static join for baseline; why silver reads Kafka vs bronze; backpressure via `maxOffsetsPerTrigger`.
