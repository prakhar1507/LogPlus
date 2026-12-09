{{
    config(
        materialized='incremental',
        unique_key=['service', 'minute_ts'],
        incremental_strategy='delete+insert'
    )
}}

/*
  Gold: service_metrics_1m (incremental)
  Aggregates cleaned Silver logs into 1-minute per-service health scorecards.
  Only processes completed minutes (< latest minute in stg_logs) so partial
  in-progress buckets never distort anomaly detection.
*/

WITH bounds AS (
    SELECT
        date_trunc('minute', max(ts)) AS latest_open_minute
    FROM {{ ref('stg_logs') }}
),

completed_logs AS (
    SELECT
        l.service,
        l.minute_ts,
        l.status,
        l.latency_ms
    FROM {{ ref('stg_logs') }} AS l
    CROSS JOIN bounds AS b
    WHERE l.minute_ts < b.latest_open_minute
    {% if is_incremental() %}
      AND l.minute_ts > (
          SELECT coalesce(max(minute_ts), TIMESTAMPTZ '1970-01-01 00:00:00+00')
          FROM {{ this }}
      )
    {% endif %}
)

SELECT
    service,
    minute_ts,
    count(*) AS request_count,
    count(*) FILTER (WHERE status >= 500) AS error_count,
    count(*) FILTER (WHERE status = 500) AS own_error_count,
    ROUND(count(*) FILTER (WHERE status >= 500) * 1.0 / count(*), 6) AS error_rate,
    ROUND(quantile_cont(latency_ms, 0.95), 2) AS p95_latency_ms,
    ROUND(avg(latency_ms), 2) AS avg_latency_ms
FROM completed_logs
GROUP BY service, minute_ts
