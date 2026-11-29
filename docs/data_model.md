# Storage & data model (criterion: 10%)
| Layer | Table | Key / partition | Notes |
|---|---|---|---|
| Raw | `s3://gdelt/raw/events/YYYY/MM/DD/*.zip` | by date | immutable, md5 verified, manifest |
| Bronze | `gdelt.bronze.events_raw` | days(kafka_ts) | raw line + Kafka coordinates (audit loss/dup) |
| Silver | `gdelt.silver.events` | days(event_ts); id=GLOBALEVENTID | typed 61 cols, deduped |
| Silver DLQ | `gdelt.silver.events_dlq` | | invalid_reason |
| Gold | `gdelt.gold.event_windows` | (window_len, window_start, country, event_root, event_code) | MERGE-idempotent |
| Baseline | `gdelt.gold.baseline_slot` | (window_len, slot, dims) | mean/std per week-slot |
| Serving | ClickHouse `gold_event_windows`, `bursts`, `baseline_slot`, `ops_*` | ReplacingMergeTree(version) | query with FINAL |
TODO(decision): partition spec comparison (days vs hours vs bucket(country)); retention/TTL; schema evolution policy.
TODO(impl): Mentions/GKG tables if used (schema for Mentions in common/schemas.py).
