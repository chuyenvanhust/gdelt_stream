CREATE DATABASE IF NOT EXISTS gdelt;

-- Gold sliding-window aggregates. Idempotent upserts: same key + higher version wins (ReplacingMergeTree).
-- Always query with FINAL (or argMax) until merges complete.
CREATE TABLE IF NOT EXISTS gdelt.gold_event_windows (
  window_len LowCardinality(String),
  window_start DateTime('UTC'), window_end DateTime('UTC'),
  country LowCardinality(String), event_root LowCardinality(String), event_code String,
  events UInt64, mentions UInt64, articles UInt64, avg_tone Float64, avg_goldstein Float64,
  max_produced_ms UInt64 DEFAULT 0,
  version UInt64,
  sunk_at DateTime64(3,'UTC') DEFAULT now64(3),
  slot UInt16 MATERIALIZED (toDayOfWeek(window_start)-1)*96 + toHour(window_start)*4 + intDiv(toMinute(window_start),15)
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)                         -- TODO(tune)
ORDER BY (window_len, window_start, country, event_root, event_code)
TTL toDateTime(sunk_at) + INTERVAL 60 DAY;                    -- based on ingestion time so historical replay is retained

CREATE TABLE IF NOT EXISTS gdelt.baseline_slot (
  window_len LowCardinality(String), slot UInt16, country LowCardinality(String),
  event_root LowCardinality(String), event_code String,
  mean_events Float64, std_events Float64, n_obs UInt64
) ENGINE = MergeTree ORDER BY (window_len, slot, country, event_root, event_code);

CREATE TABLE IF NOT EXISTS gdelt.bursts (
  window_len LowCardinality(String), window_start DateTime('UTC'), window_end DateTime('UTC'),
  country LowCardinality(String), event_root LowCardinality(String), event_code String,
  events UInt64, baseline_mean Float64, baseline_std Float64, z_score Float64, ratio Float64, is_burst UInt8,
  version UInt64, detected_at DateTime64(3,'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(version)
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (window_len, window_start, country, event_root, event_code);

-- ===== ops / experiment metrics (tagged by run_id) =====
CREATE TABLE IF NOT EXISTS gdelt.ops_stream_progress (
  ts DateTime64(3,'UTC') DEFAULT now64(3), run_id String, job String, query String, batch_id Int64,
  input_rows UInt64, input_rps Float64, processed_rps Float64,
  trigger_ms UInt64, add_batch_ms UInt64, commit_ms UInt64,
  state_rows UInt64, state_bytes UInt64, kafka_lag Int64
) ENGINE = MergeTree ORDER BY (run_id, job, ts) TTL toDateTime(ts) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS gdelt.ops_latency (
  ts DateTime64(3,'UTC') DEFAULT now64(3), run_id String, job String, batch_id Int64,
  e2e_p50_ms Float64, e2e_p95_ms Float64, e2e_max_ms Float64
) ENGINE = MergeTree ORDER BY (run_id, job, ts) TTL toDateTime(ts) + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS gdelt.ops_canary (        -- observability/latency_probe.py
  ts DateTime64(3,'UTC') DEFAULT now64(3), run_id String, canary_id String,
  produced_ms UInt64, visible_ms UInt64, e2e_ms UInt64
) ENGINE = MergeTree ORDER BY (run_id, ts);

CREATE TABLE IF NOT EXISTS gdelt.ops_chaos (         -- chaos/*.sh writes events here via chaos/log_event.py
  ts DateTime64(3,'UTC') DEFAULT now64(3), run_id String, action String, target String
) ENGINE = MergeTree ORDER BY (run_id, ts);

CREATE TABLE IF NOT EXISTS gdelt.ops_replay_clock (  -- ingestion/replay_producer.py latest emitted event-time
  run_id String,
  event_ts DateTime('UTC'),
  updated_at DateTime64(3,'UTC') DEFAULT now64(3)
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY run_id;
