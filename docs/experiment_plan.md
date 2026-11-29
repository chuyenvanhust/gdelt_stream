# Experiment plan (criteria: throughput/scalability 15%, fault tolerance 10%)
All runs tagged `RUN_ID`; metrics in ClickHouse `ops_*`; raw outputs in `results/<exp>/`.
| Exp | Variable | Metrics | Spec | Hypothesis (fill) |
|---|---|---|---|---|
| 1 Throughput | replay rate | rec/s in/out, Kafka lag slope, e2e p50/p95, CPU/mem, knee point | exp1_throughput.yaml | TODO |
| 2 Window size | 15m/1h/24h (+slide) | latency, state bytes, trigger ms, CPU/mem | exp2_window_size.yaml | state ∝ duration/slide |
| 3 Scale-out | executors 1/2/4 | speedup, efficiency, lag | exp3_scaleout.yaml | TODO (Amdahl: sink/Kafka partitions limit) |
| 4 Failure | executor / driver / broker / ClickHouse kill | recovery time, lost/dup records, checkpoint restore, offsets | exp4_failure.yaml | TODO |
Method: warmup 2 min, measure 10 min, ≥3 repetitions for headline numbers (TODO), reset state between runs.
Explain *why* (bottleneck analysis: Spark UI, trigger breakdown addBatch/commit, CPU per pod), not only numbers.
Demo requirement: emerging event appears on dashboard during replay (`make burst`).
