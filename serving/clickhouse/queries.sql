-- ===== MANDATORY FUNCTION: topics with the strongest increase in the latest window vs historical =====
-- params: window_len ('15m'|'1h'|'24h'), min_events, limit
-- name: top_rising_topics
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
)
SELECT g.country, g.event_root, g.event_code, g.events,
       b.mean_events AS baseline_mean,
       (g.events - coalesce(b.mean_events, 0)) / greatest(coalesce(b.std_events, 0), sqrt(coalesce(b.mean_events, 0)), 1) AS z_score,
       (g.events + 1) / (coalesce(b.mean_events, 0) + 1) AS ratio
FROM gdelt.gold_event_windows AS g FINAL
LEFT JOIN gdelt.baseline_slot AS b
  ON b.window_len = g.window_len AND b.slot = g.slot
 AND b.country = g.country AND b.event_root = g.event_root AND b.event_code = g.event_code
WHERE g.window_len = {window_len:String} AND g.window_start = (SELECT ws FROM latest)
  AND g.events >= {min_events:UInt32}
ORDER BY z_score DESC
LIMIT {limit:UInt32};
-- TODO(decision): rank by z_score vs ratio vs absolute increase; open-window undercount bias (use last CLOSED window?)

-- name: events_by_country_15m
SELECT window_start, country, sum(events) AS events
FROM gdelt.gold_event_windows FINAL
WHERE window_len = '15m' AND window_start >= now() - INTERVAL 6 HOUR
GROUP BY window_start, country ORDER BY window_start;

-- name: category_distribution_1h
SELECT event_root, sum(events) AS events
FROM gdelt.gold_event_windows FINAL
WHERE window_len = '1h' AND window_start >= now() - INTERVAL 24 HOUR
GROUP BY event_root ORDER BY events DESC;

-- name: media_attention_trend (mentions/articles/avg tone)
SELECT window_start, sum(mentions) AS mentions, sum(articles) AS articles, avg(avg_tone) AS tone
FROM gdelt.gold_event_windows FINAL WHERE window_len = '1h' AND window_start >= now() - INTERVAL 7 DAY
GROUP BY window_start ORDER BY window_start;

-- name: active_bursts
SELECT * FROM gdelt.bursts FINAL WHERE is_burst = 1 AND window_start >= now() - INTERVAL 3 HOUR ORDER BY z_score DESC LIMIT 50;

-- TODO(impl): geographic concentration (top-k share / HHI by country), rolling views, per-country drilldown
