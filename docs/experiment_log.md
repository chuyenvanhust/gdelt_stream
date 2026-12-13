# Experiment / tuning log

| date | RUN_ID | change (one knob) | result | conclusion |
|---|---|---|---|---|
| 2026-12-13 | `dataset_profile` | 7d GDELT 2.0 (`2025-01-01..08`) | `671` files, `41.81 MB` zip (`0.258 GB` TSV), `953.4` rows/file, `1.06` live eps, `0%` malformed | Live rate is low; replay needed as load generator (`results/dataset_profile.json`) |
| 2026-12-13 | `exp1_throughput_replay_rate_eps_200` | `replay_rate_eps=200` (`laptop`, `silver+gold_15m`) | `input_rps=386.9`, `processed_rps=2919.6`, `trigger_p95=2846 ms`, `lag=0`, `CPU=1.39`, `RAM=3.91 GB` | Well below saturation; ~2.8s micro-batch trigger |
| 2026-12-13 | `exp1_throughput_replay_rate_eps_500` | `replay_rate_eps=500` (`laptop`) | `input_rps=941.3`, `processed_rps=6065.3`, `trigger_p95=2897 ms`, `lag=0`, `CPU=1.59`, `RAM=3.91 GB`, `state=8.0 MB` | Sustainable steady state on 8 GB laptop |
| 2026-12-13 | `exp1_throughput_replay_rate_eps_4000` | `replay_rate_eps=4000` (`laptop`) | `input_rps=3979.2`, `processed_rps=4064.5`, `trigger_p95=35253 ms` (12×), `CPU=2.02`, `RAM=4.05 GB`, `state=25.2 MB` | Knee point reached: `trigger_p95` exceeds 10s trigger interval by 3.5× |
| 2026-12-13 | `exp2_window_size_window_15m` | `window=15m` (`500` eps, `laptop`) | `input_rps=931.4`, `processed_rps=5841.2`, `state=8.0 MB` (`12.5k` rows), `trigger_p95=3495 ms`, `CPU=2.12`, `RAM=3.82 GB` | Smallest state & fastest trigger |
| 2026-12-13 | `exp2_window_size_window_1h` | `window=1h` (`500` eps, `laptop`) | `input_rps=966.2`, `processed_rps=4407.8`, `state=12.0 MB` (`45.1k` rows), `trigger_p95=38260 ms`, `CPU=1.96`, `RAM=3.94 GB` | 3.6× state rows & higher trigger latency under 4× slide overlap |
| 2026-12-13 | `exp2_window_size_window_24h` | `window=24h` (`500` eps, `laptop`) | `input_rps=932.5`, `processed_rps=5369.0`, `state=12.0 MB` (`12.4k` rows), `trigger_p95=3662 ms`, `CPU=2.14`, `RAM=3.95 GB` | Highest RAM footprint (`3.95 GB`) across tested windows |
| 2026-12-13 | `exp4_failure_kill_executor_silver` | Force-delete Silver executor (`t=60s`) | `recovery=43.6s`, `loss=0`, `dups=0`, `CH diff=0` (`10,584` rows), `stream_vs_batch_15m=OK` | Effectively-once verified under executor failure |
| 2026-12-13 | `exp4_failure_kill_executor_gold15` | Force-delete Gold 15m executor (`t=60s`) | `loss=0`, `dups=0`, `CH diff=0` (`33,573` rows), `stream_vs_batch_15m=OK` | Idempotent Iceberg MERGE + ClickHouse ReplacingMergeTree verified |
| 2026-12-13 | `exp4_failure_kill_driver_silver` | Force-delete Silver driver (`t=60s`) | `recovery=0.40s`, `loss=0`, `dups=0`, `CH diff=0` (`45,300` rows), `stream_vs_batch_15m=OK` | S3A checkpoint restoration verified with zero data loss |
| 2026-12-13 | `exp4_failure_kill_clickhouse` | Force-delete ClickHouse pod (`t=60s`) | `loss=0`, `dups=0`, `CH diff=0` (`23,817` rows), `stream_vs_batch_15m=OK` | Sink outage handled via retry/backpressure + idempotent upsert |
