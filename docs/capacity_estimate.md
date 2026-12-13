# Capacity estimate (W1–W2, measured on GDELT 2.0 `2025-01-01` → `2025-01-08`)

Measured via `python scripts/measure_dataset.py --sample 50 --out results/dataset_profile.json` and `exp1`/`exp2` runs on `laptop` profile:

| Quantity | Value | How measured |
|---|---|---|
| Raw 15-min export files (7 days) | `671` files (`41.81 MB` zip) | `results/dataset_profile.json` (`s3://gdelt/raw/events/`) |
| Rows per 15-min export file | `953.4` rows/file | Mean across 50 sampled `.export.CSV.zip` files |
| Avg bytes/row (TSV / zip) | `404.0 B` TSV / `64.3 B` zip (~6.3× compression) | `results/dataset_profile.json` |
| Est. 7-day dataset volume | `639,758` rows (`0.258 GB` raw TSV) | `rows_per_15m_file × 671` |
| Est. daily / yearly events | `91,530` events/day · `33,408,538` events/year (~`13.5 GB/yr` TSV) | `rows_per_file × 96` / `× 365` |
| Live rate (events/s) | `1.06` events/s | `953.4 / 900` |
| Malformed rows (sampled) | `0` (`0.0%`) | Column count `< 58` check across 50 sampled files |
| Replay target rates (events/s) | `200`, `500`, `1000`, `2000`, `4000` eps (`laptop`) | `experiments/specs/exp1_throughput.yaml` |
| Observed RocksDB state (`exp2`, 500 eps) | `15m`: `8.0 MB` (`12.5k` rows) · `1h`: `12.0 MB` (`45.1k` rows) · `24h`: `12.0 MB` | `results/exp2_window_size/summary.csv` (`ops_stream_progress.state_bytes`) |
| Observed cluster RAM (`laptop`, 2 Spark jobs) | `3.82 – 4.05 GB` working set (`1.39 – 2.14` CPU cores) | Prometheus `container_memory_working_set_bytes` in `exp1`/`exp2` |
| Kafka retention disk (7d @ live / 10m @ 4k eps) | `~260 MB` (7d live) / `~970 MB` (4k eps burst) | `rate × 404 B × retention` (before LZ4 ~3× compression) |

> **Note:** Live GDELT 2.0 event rate (~`1.06` events/s) is far below distributed streaming saturation; therefore historical replay (`replay_producer.py --speedup 900` / `--max-rate`) is used as a controlled high-velocity load generator (matching the Topic 2 brief: *"ingest or replay new updates as a stream"*).
