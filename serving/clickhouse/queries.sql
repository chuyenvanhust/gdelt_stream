-- name: top_rising_topics
-- MANDATORY FUNCTION: topics with the strongest increase in the latest window vs historical.
-- params: window_len ('15m'|'1h'|'24h'), min_events, limit
-- Prefers the newest complete window (window_end <= max(window_start)) when multiple windows exist,
-- falling back to max(window_start) during initial warm-up.
WITH max_ws AS (
  SELECT max(window_start) AS mws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
),
latest AS (
  SELECT if(
    maxIf(window_start, window_end <= (SELECT mws FROM max_ws)) > toDateTime(0),
    maxIf(window_start, window_end <= (SELECT mws FROM max_ws)),
    max(window_start)
  ) AS ws
  FROM gdelt.gold_event_windows
  WHERE window_len = {window_len:String}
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
WHERE (SELECT ws FROM latest) > toDateTime(0)
  AND g.window_len = {window_len:String}
  AND g.window_start = (SELECT ws FROM latest)
  AND g.events >= {min_events:UInt32}
ORDER BY z_score DESC
LIMIT {limit:UInt32};

-- name: events_by_country_15m
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '15m'
),
agg AS (
  SELECT window_start, country, sum(events) AS total_events
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = '15m'
    AND window_start >= (SELECT ws FROM latest) - INTERVAL 6 HOUR
  GROUP BY window_start, country
)
SELECT window_start, country, total_events AS events
FROM agg
ORDER BY window_start, events DESC;

-- name: category_distribution_1h
-- Non-overlapping 1h windows (toMinute(window_start) = 0) avoid 4x sliding-window double counting.
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '1h'
),
agg AS (
  SELECT event_root,
         sum(events) AS total_events,
         sum(mentions) AS total_mentions,
         sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = '1h'
    AND toMinute(window_start) = 0
    AND window_start > (SELECT ws FROM latest) - INTERVAL 24 HOUR
  GROUP BY event_root
)
SELECT event_root,
       total_events AS events,
       total_mentions AS mentions,
       weighted_tone AS avg_tone
FROM agg
ORDER BY events DESC;

-- name: media_attention_trend
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = '1h'
),
agg AS (
  SELECT window_start,
         sum(mentions) AS total_mentions,
         sum(articles) AS total_articles,
         sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = '1h'
    AND window_start >= (SELECT ws FROM latest) - INTERVAL 7 DAY
  GROUP BY window_start
)
SELECT window_start,
       total_mentions AS mentions,
       total_articles AS articles,
       weighted_tone AS tone
FROM agg
ORDER BY window_start;

-- name: active_bursts
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.bursts
)
SELECT window_len, window_start, window_end, country, event_root, event_code,
       events, baseline_mean, baseline_std, z_score, ratio, is_burst
FROM gdelt.bursts FINAL
WHERE (SELECT ws FROM latest) > toDateTime(0)
  AND is_burst = 1
  AND window_start >= (SELECT ws FROM latest) - INTERVAL 3 HOUR
ORDER BY z_score DESC
LIMIT {limit:UInt32};

-- name: geo_concentration
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
),
by_country AS (
  SELECT country, sum(events) AS country_events, sum(mentions) AS country_mentions
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = {window_len:String}
    AND window_start = (SELECT ws FROM latest)
  GROUP BY country
),
totals AS (
  SELECT sum(country_events) AS total_events,
         sum(pow(country_events / nullIf((SELECT sum(country_events) FROM by_country), 0), 2)) AS hhi
  FROM by_country
)
SELECT c.country,
       c.country_events AS events,
       c.country_mentions AS mentions,
       round(c.country_events / nullIf(t.total_events, 0), 4) AS event_share,
       round(t.hhi, 4) AS hhi_index
FROM by_country AS c
CROSS JOIN totals AS t
ORDER BY c.country_events DESC
LIMIT {limit:UInt32};

-- name: rolling_views
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
),
agg AS (
  SELECT window_start,
         sum(events) AS total_events,
         sum(mentions) AS total_mentions,
         sum(articles) AS total_articles,
         sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone,
         sum(avg_goldstein * events) / nullIf(sum(events), 0) AS weighted_goldstein
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = {window_len:String}
    AND window_start >= (SELECT ws FROM latest) - INTERVAL {lookback_hours:UInt32} HOUR
  GROUP BY window_start
)
SELECT window_start,
       total_events AS events,
       total_mentions AS mentions,
       total_articles AS articles,
       weighted_tone AS avg_tone,
       weighted_goldstein AS avg_goldstein
FROM agg
ORDER BY window_start;

-- name: country_drilldown
-- Filters to non-overlapping windows per window_len to eliminate sliding-window double counting.
WITH latest AS (
  SELECT max(window_start) AS ws FROM gdelt.gold_event_windows WHERE window_len = {window_len:String}
),
agg AS (
  SELECT event_root,
         event_code,
         sum(events) AS total_events,
         sum(mentions) AS total_mentions,
         sum(avg_tone * events) / nullIf(sum(events), 0) AS weighted_tone,
         sum(avg_goldstein * events) / nullIf(sum(events), 0) AS weighted_goldstein
  FROM gdelt.gold_event_windows FINAL
  WHERE (SELECT ws FROM latest) > toDateTime(0)
    AND window_len = {window_len:String}
    AND country = {country:String}
    AND (
      (window_len = '15m' AND toMinute(window_start) % 15 = 0)
      OR (window_len = '1h' AND toMinute(window_start) = 0)
      OR (
        window_len = '24h'
        AND toHour(window_start) = toHour((SELECT ws FROM latest))
        AND toMinute(window_start) = toMinute((SELECT ws FROM latest))
      )
    )
    AND window_start > (SELECT ws FROM latest) - INTERVAL {lookback_hours:UInt32} HOUR
  GROUP BY event_root, event_code
)
SELECT event_root,
       event_code,
       total_events AS events,
       total_mentions AS mentions,
       weighted_tone AS avg_tone,
       weighted_goldstein AS avg_goldstein
FROM agg
ORDER BY events DESC
LIMIT {limit:UInt32};
