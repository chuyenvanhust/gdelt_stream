# Architecture & streaming design (criterion: 15%)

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

| Concern | Choice | Alternatives | Justification |
|---|---|---|---|
| Messaging | Kafka (Strimzi, KRaft) | Redpanda, Pulsar | Native Spark offset tracking, strict per-key partition order, idempotent producer, ZK-less K8s operator (ADR-0001) |
| Stream engine | Spark Structured Streaming | Flink | Shared pure DataFrame transforms across streaming/batch/verification, RocksDB changelog checkpoints, native Iceberg MERGE (ADR-0002) |
| Table format | Iceberg v2 on MinIO | Delta, Hudi | Hidden partitioning, rate-limited streaming reads (`silver -> gold`), epoch-idempotent commits, built-in compaction (ADR-0003) |
| Serving | ClickHouse `ReplacingMergeTree` | Druid, Pinot | Idempotent upserts for `update`-mode sliding windows via `version` + `FINAL`, low K8s footprint, fast SQL joins (ADR-0004) |
| Medallion | bronze raw / silver clean+dedup / gold windows | — | Isolates raw audit trail (with Kafka offsets), malformed records (DLQ), typed deduped events, and multi-horizon aggregates |
| Semantics | Effectively-once end-to-end | At-least-once | Idempotent Kafka producer + `dropDuplicatesWithinWatermark` + Iceberg epoch commits + keyed ClickHouse upserts (`docs/processing_semantics.md`) |
| Deployment | Kubernetes (Spark Operator + Helm) | Cloud-managed | Reproducible cluster deployment with pinned Helm chart versions and baked Spark connector JARs |
| Hardware split | `config/resource_profiles/*.yaml` | Static manifests | Budget-checked (`scripts/check_budget.py`) allocation: lowest-latency share for `silver` + `gold_15m`, highest memory for `gold_24h` (`TUNING.md`) |

### Key Streaming Design Points
- **Event time & watermark**: Event time is `DATEADDED` (UTC); watermarks (`30 minutes` default) bound state retention for both Silver deduplication and Gold sliding windows. Synthetic canaries and burst injections use `--follow-replay` (reading `gdelt.ops_replay_clock` updated by `replay_producer`) so wall-clock timestamps never jump the watermark during historical replay.
- **Topic / theme scope**: Ingestion targets the GDELT 2.0 `export` Events feed (61 columns); "top rising topics/themes" are modeled as `(country, event_root, event_code)` CAMEO tuples rather than ingesting the much heavier GKG feed, preserving lab resource budgets.
- **Single-writer Iceberg Gold**: Each window job (`gold_15m`, `gold_1h`, `gold_24h`) merges into its own Iceberg table (`gdelt.gold.event_windows_{15m,1h,24h}`) to avoid HadoopCatalog S3A multi-writer contention while feeding the unified ClickHouse `gdelt.gold_event_windows` table.
- **Silver source (`kafka` vs `bronze_iceberg`)**: Default `kafka` minimizes E2E latency by bypassing a bronze snapshot hop; `bronze_iceberg` is supported with `streaming-max-rows-per-micro-batch` for decoupled replay.
- **DLQ isolation**: Invalid rows are routed by an independent streaming query without `event_ts` watermarking so rows with malformed/null `DATEADDED` never pollute the valid stream's watermark.
- **Backpressure**: Bounded per micro-batch via `maxOffsetsPerTrigger` (Kafka sources) and `streaming-max-rows-per-micro-batch` (Iceberg sources).
