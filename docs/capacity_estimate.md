# Capacity estimate (W2)
Fill with measurements from W1 exploration (do not guess):
| Quantity | Value | How measured |
|---|---|---|
| rows per 15-min export file | TODO(measure) | count lines of sample files |
| avg bytes/row (tsv / parquet-zstd) | TODO(measure) | |
| daily / yearly events | TODO | |
| live rate (events/s) | rows_per_file/900 | |
| replay target rates (events/s) | from exp1 | |
| state size per window | ≈ keys × (duration/slide) × bytes/agg-row | compare with ops_stream_progress.state_bytes |
| Kafka retention disk | rate × bytes × retention | |
| Iceberg growth + small files/day | | |
Note: live GDELT rate is low → justify replay as load generator; brief says "ingest or replay".
