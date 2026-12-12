# Storage & data model (criterion: 10%)
| Layer | Table | Key / partition | Notes |
|---|---|---|---|
| Raw | `s3://gdelt/raw/events/YYYY/MM/DD/*.zip` | by date | immutable, md5 verified, manifest |
| Bronze | `gdelt.bronze.events_raw` | `days(kafka_ts)` | raw line + Kafka coordinates (audit loss/dup) |
| Silver | `gdelt.silver.events` | `days(event_ts)`; id=`GLOBALEVENTID` | typed 61 cols, deduped |
| Silver DLQ | `gdelt.silver.events_dlq` | — | `invalid_reason` |
| Gold | `gdelt.gold.event_windows_{15m,1h,24h}` | `days(window_start)`; key `(window_len, window_start, country, event_root, event_code)` | 1-writer-per-table MERGE-idempotent (`common.tables.gold_table`) |
| Baseline | `gdelt.baseline.slot` | `(window_len, slot, dims)` | mean/std per week-slot under `warehouse/baseline/` (preserved on reset) |
| Serving | ClickHouse `gold_event_windows`, `bursts`, `baseline_slot`, `ops_*` (`ops_replay_clock`, `ops_stream_progress`, `ops_latency`, `ops_canary`, `ops_chaos`) | `ReplacingMergeTree(version)` | query with `FINAL` |

### Topic / Theme Scope Note
- **Top Themes = CAMEO Event Topics**: To keep cluster footprint compact for the lab resource budget (`small` / `medium`), ingestion focuses on the GDELT 2.0 `export` (Events, 61 columns) stream. In this data model, a "topic/theme" is represented by the tuple `(country, event_root, event_code)` using the CAMEO taxonomy (root category + fine-grained event code). Extending to GDELT Mentions or GKG themes is an optional future stream (`common/schemas.py` already defines `MENTION_COLUMNS`).

TODO(decision): partition spec comparison (days vs hours vs bucket(country)); retention/TTL; schema evolution policy.
TODO(impl): Mentions/GKG tables if used (schema for Mentions in common/schemas.py).
