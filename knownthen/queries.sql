-- KnownThen: resolve the latest visible revision BEFORE event-window filtering.
-- All caller inputs are bound JSON values. This file is not a SQL template.
WITH
requests AS (
    SELECT json_extract(value, '$.request_id') AS request_id,
           json_extract(value, '$.entity_id') AS entity_id,
           json_extract(value, '$.decision_at') AS decision_at
    FROM json_each(:requests)
),
specs AS (
    SELECT json_extract(value, '$.name') AS spec_name,
           json_extract(value, '$.feature') AS feature,
           json_extract(value, '$.aggregation') AS aggregation,
           json_extract(value, '$.lookback_us') AS lookback_us
    FROM json_each(:specs)
),
snapshot AS (
    SELECT f.* FROM facts AS f
    JOIN json_each(:batch_ids) AS b ON f.batch_id = b.value
),
visible_versions AS (
    SELECT r.request_id, s.spec_name, r.decision_at, s.lookback_us,
           f.fact_hash, f.source, f.record_id, f.revision,
           f.event_at, f.known_at, f.value, f.op,
           row_number() OVER (
               PARTITION BY r.request_id, s.spec_name, f.source, f.record_id
               ORDER BY f.revision DESC
           ) AS revision_rank
    FROM requests AS r
    JOIN snapshot AS f ON f.entity_id = r.entity_id
    JOIN specs AS s ON s.feature = f.feature
    WHERE :mode = 'event_time' OR f.known_at <= r.decision_at
),
eligible AS (
    SELECT * FROM visible_versions
    WHERE revision_rank = 1
      AND op = 'upsert'
      AND event_at <= decision_at
      AND (lookback_us IS NULL OR event_at > decision_at - lookback_us)
),
ranked_events AS (
    SELECT *, row_number() OVER (
        PARTITION BY request_id, spec_name
        ORDER BY event_at DESC, known_at DESC, revision DESC,
                 source ASC, record_id ASC, fact_hash ASC
    ) AS event_rank
    FROM eligible
)
SELECT r.request_id, r.entity_id, r.decision_at,
       s.spec_name,
       CASE s.aggregation
           WHEN 'latest' THEN max(CASE WHEN e.event_rank = 1 THEN e.value END)
           WHEN 'sum' THEN coalesce(sum(e.value), 0)
           WHEN 'count' THEN count(e.fact_hash)
       END AS value
FROM requests AS r CROSS JOIN specs AS s
LEFT JOIN ranked_events AS e
  ON e.request_id = r.request_id AND e.spec_name = s.spec_name
GROUP BY r.request_id, r.entity_id, r.decision_at, s.spec_name, s.aggregation
ORDER BY r.request_id, s.spec_name;
