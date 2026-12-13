# Experiment plan (criteria: throughput/scalability 15%, fault tolerance 10%)
All runs tagged `RUN_ID`; metrics in ClickHouse `ops_*`; raw outputs in `results/<exp>/`.

| Exp | Variable | Metrics | Spec | Hypothesis |
|---|---|---|---|---|
| 1 Throughput | replay rate (`500..50000` eps) | rec/s in/out, Kafka lag slope, e2e p50/p95, CPU/mem, knee point | `exp1_throughput.yaml` | `processed_rps ≈ input_rps` with `kafka_lag_slope ≈ 0` up to the knee point (limited by single-executor Silver parsing + ClickHouse JDBC flush); above the knee, lag grows linearly and canary `e2e_p95_ms` spikes sharply. |
| 2 Window size | `15m` / `1h` / `24h` (+ slide) | latency, state bytes, trigger ms, CPU/mem | `exp2_window_size.yaml` | RocksDB `state_bytes` scales roughly linearly with `duration / slide` (`15m/5m = 3x`, `1h/15m = 4x`, `24h/1h = 24x`); `gold_24h` shows highest state memory and `trigger_ms_p95`, motivating dedicated resource isolation. |
| 3 Scale-out | executors `1 / 2 / 4` (`silver`, `gold_15m`) | speedup, efficiency, lag | `exp3_scaleout.yaml` | Sub-linear speedup (Amdahl's law): scaling `1 → 2` improves throughput strongly, while `2 → 4` flattens due to Kafka partition cap (`6`), Iceberg S3A commit serialization, and ClickHouse JDBC sink contention. |
| 4 Failure | executor / driver / broker / ClickHouse kill | recovery time, lost/dup records, checkpoint restore, offsets | `exp4_failure.yaml` | Executor/driver kills recover from S3A checkpoints with `0` offset gaps, `0` Silver duplicates, and `0` stream-vs-batch Gold mismatches; ClickHouse outage triggers micro-batch retries/backpressure without data loss once restarted. |

### Protocol & Analysis Guidelines
- **Run structure**: warmup `120s` (`warmup_s`), steady-state measurement `600s` (`measure_s`), reset streaming state (`scripts/reset_state.sh`) between runs while preserving `raw/` and `warehouse/baseline/`. Repeat headline points when variance is high.
- **Root-cause analysis**: Explain *why* using Spark UI stage/trigger breakdown (`addBatch` vs `commit`), `ops_stream_progress` (`state_bytes`, `kafka_lag`), and pod CPU/memory from Prometheus — not only raw numbers.
- **Demo requirement**: Emerging event becomes visible on the dashboard during replay (`make burst` / `python -m ingestion.inject_burst --country UP --event-code 190 --n 800 --follow-replay`).
