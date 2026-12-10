-- ===== MANDATORY FUNCTION: topics with the strongest increase in the latest window vs historical =====
-- params: window_len ('15m'|'1h'|'24h'), min_events, limit
-- name: top_rising_topics
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
)
SELECT g.country, g.event_root, g.event_code, g.events,
       b.mean_events AS baseline_mean,
       (g.events - coalesce(b.mean_events, 0)) / greatest(coalesce(b.std_events, 0), sqrt(coalesce(b.mean_events, 0)), 1) AS z_score,
       (g.events + 1) / (coalesce(b.mean_events, 0) + 1) AS ratio,
       (g.events - coalesce(b.mean_events, 0)) AS abs_increase
FROM gdelt.gold_event_windows AS g FINAL
LEFT JOIN gdelt.baseline_slot AS b
  ON b.window_len = g.window_len AND b.slot = g.slot
 AND b.country = g.country AND b.event_root = g.event_root AND b.event_code = g.event_code
WHERE g.window_len = {window_len:String} AND g.window_start = (SELECT ws FROM latest)
  AND g.events >= {min_events:UInt32}
ORDER BY z_score DESC
LIMIT {limit:UInt32};

-- name: events_by_country_15m
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '15m'
)
SELECT window_start, country, sum(events) AS events
FROM gdelt.gold_event_windows FINAL
WHERE window_len = '15m' AND window_start >= (SELECT ws FROM latest) - INTERVAL 6 HOUR
GROUP BY window_start, country
ORDER BY window_start, events DESC;

-- name: category_distribution_1h
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '1h'
)
SELECT event_root, sum(events) AS events, sum(mentions) AS mentions, avg(avg_tone) AS avg_tone
FROM gdelt.gold_event_windows FINAL
WHERE window_len = '1h' AND window_start >= (SELECT ws FROM latest) - INTERVAL 24 HOUR
GROUP BY event_root
ORDER BY events DESC;

-- name: media_attention_trend
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '1h'
)
SELECT window_start, sum(mentions) AS mentions, sum(articles) AS articles, avg(avg_tone) AS tone
FROM gdelt.gold_event_windows FINAL
WHERE window_len = '1h' AND window_start >= (SELECT ws FROM latest) - INTERVAL 7 DAY
GROUP BY window_start
ORDER BY window_start;

-- name: active_bursts
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.bursts
)
SELECT window_len, window_start, window_end, country, event_root, event_code,
       events, baseline_mean, baseline_std, z_score, ratio, is_burst
FROM gdelt.bursts FINAL
WHERE is_burst = 1 AND window_start >= (SELECT ws FROM latest) - INTERVAL 3 HOUR
ORDER BY z_score DESC
LIMIT {limit:UInt32};

-- name: geo_concentration
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
),
by_country AS (
  SELECT country, sum(events) AS events, sum(mentions) AS mentions
  FROM gdelt.gold_event_windows FINAL
  WHERE window_len = {window_len:String} AND window_start = (SELECT ws FROM latest)
  GROUP BY country
),
totals AS (
  SELECT sum(events) AS total_events,
         sum(pow(events / nullIf((SELECT sum(events) FROM by_country), 0), 2)) AS hhi
  FROM by_country
)
SELECT c.country, c.events, c.mentions,
       round(c.events / nullIf(t.total_events, 0), 4) AS event_share,
       round(t.hhi, 4) AS hhi_index
FROM by_country AS c
CROSS JOIN totals AS t
ORDER BY c.events DESC
LIMIT {limit:UInt32};

-- name: rolling_views
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
)
SELECT window_start,
       sum(events) AS events,
       sum(mentions) AS mentions,
       sum(articles) AS articles,
       avg(avg_tone) AS avg_tone,
       avg(avg_goldstein) AS avg_goldstein
FROM gdelt.gold_event_windows FINAL
WHERE window_len = {window_len:String} AND window_start >= (SELECT ws FROM latest) - INTERVAL {lookback_hours:UInt32} HOUR
GROUP BY window_start
ORDER BY window_start;

-- name: country_drilldown
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
)
SELECT event_root, event_code, sum(events) AS events, sum(mentions) AS mentions,
       avg(avg_tone) AS avg_tone, avg(avg_goldstein) AS avg_goldstein
FROM gdelt.gold_event_windows FINAL
WHERE window_len = {window_len:String}
  AND country = {country:String}
  AND window_start >= (SELECT ws FROM latest) - INTERVAL {lookback_hours:UInt32} HOUR
GROUP BY event_root, event_code
ORDER BY events DESC
LIMIT {limit:UInt32};
