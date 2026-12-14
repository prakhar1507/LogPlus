{{ config(materialized='table') }}

/*
  Gold: incidents
  Groups anomalous minutes into incidents (3 consecutive mins to open, 5 quiet
  mins to close), correlates overlapping service outages (+-2 mins), and picks
  the root_service, severity, and top_fingerprint using DuckDB arg_max().
*/

WITH flagged AS (
    SELECT
        service,
        minute_ts,
        error_rate,
        own_error_count,
        p95_latency_ms,
        is_error_anomaly,
        is_latency_anomaly,
        LAG(minute_ts) OVER (PARTITION BY service ORDER BY minute_ts) AS prev_ts,
        (SELECT max(minute_ts) FROM {{ ref('anomalies') }}) AS latest_minute
    FROM {{ ref('anomalies') }}
    WHERE is_anomaly = TRUE
),

islands AS (
    SELECT
        *,
        SUM(CASE WHEN prev_ts IS NULL OR (minute_ts - prev_ts) > INTERVAL '1 minute' THEN 1 ELSE 0 END)
            OVER (PARTITION BY service ORDER BY minute_ts) AS consec_grp,
        SUM(CASE WHEN prev_ts IS NULL OR (minute_ts - prev_ts) > INTERVAL '5 minutes' THEN 1 ELSE 0 END)
            OVER (PARTITION BY service ORDER BY minute_ts) AS island_id
    FROM flagged
),

service_incidents AS (
    SELECT
        service,
        min(minute_ts) AS start_ts,
        max(minute_ts) AS end_ts,
        max(error_rate) AS peak_error_rate,
        max(p95_latency_ms) AS peak_p95_latency_ms,
        sum(own_error_count) AS total_own_errors,
        bool_or(is_error_anomaly) AS has_err,
        bool_or(is_latency_anomaly) AS has_lat,
        CASE WHEN max(latest_minute) - max(minute_ts) < INTERVAL '5 minutes' THEN 'OPEN' ELSE 'CLOSED' END AS status
    FROM (SELECT *, count(*) OVER (PARTITION BY service, consec_grp) AS consec_len FROM islands)
    GROUP BY service, island_id
    HAVING max(consec_len) >= 3
),

corr_groups AS (
    SELECT
        *,
        SUM(CASE WHEN prev_max_end IS NULL OR start_ts > prev_max_end + INTERVAL '2 minutes' THEN 1 ELSE 0 END)
            OVER (ORDER BY start_ts, service) AS corr_id
    FROM (
        SELECT
            *,
            max(end_ts) OVER (ORDER BY start_ts, service ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING) AS prev_max_end
        FROM service_incidents
    )
),

correlated AS (
    SELECT
        corr_id,
        min(start_ts) AS start_ts,
        max(end_ts) AS end_ts,
        CASE WHEN bool_or(status = 'OPEN') THEN 'OPEN' ELSE 'CLOSED' END AS status,
        -- Prefer own 500s, then deepest dependency (payments > orders > gateway)
        arg_max(
            service,
            (CASE WHEN total_own_errors > 0 THEN 1000 ELSE 0 END)
            + (CASE service WHEN 'payments' THEN 300 WHEN 'orders' THEN 200 WHEN 'gateway' THEN 100 ELSE 0 END)
            + peak_error_rate
        ) AS root_service,
        string_agg(DISTINCT service, ',' ORDER BY service) AS affected_services,
        count(DISTINCT service) AS affected_service_count,
        CASE
            WHEN bool_or(has_err) AND bool_or(has_lat) THEN 'both'
            WHEN bool_or(has_err) THEN 'error_burst'
            ELSE 'latency_spike'
        END AS anomaly_kind,
        max(peak_error_rate) AS peak_error_rate,
        max(peak_p95_latency_ms) AS peak_p95_latency_ms
    FROM corr_groups
    GROUP BY corr_id
)

SELECT
    md5(c.root_service || '|' || CAST(c.start_ts AS VARCHAR)) AS incident_id,
    c.status,
    c.root_service,
    c.affected_services,
    c.affected_service_count,
    c.anomaly_kind,
    CASE
        WHEN c.affected_service_count >= 2 AND (c.peak_error_rate >= 0.30 OR c.peak_p95_latency_ms >= 1500) THEN 'SEV-1'
        WHEN c.affected_service_count >= 2 OR c.peak_error_rate >= 0.20 OR c.peak_p95_latency_ms >= 1000 THEN 'SEV-2'
        ELSE 'SEV-3'
    END AS severity,
    c.start_ts,
    c.end_ts,
    ROUND(c.peak_error_rate, 6) AS peak_error_rate,
    ROUND(c.peak_p95_latency_ms, 2) AS peak_p95_latency_ms,
    coalesce(
        (
            SELECT arg_max(template, cnt)
            FROM (
                SELECT fp.template, count(*) AS cnt
                FROM {{ ref('error_fingerprints') }} AS fp
                WHERE fp.service = c.root_service
                  AND fp.minute_ts BETWEEN c.start_ts AND c.end_ts
                GROUP BY fp.template
            )
        ),
        'Latency spike (no error burst)'
    ) AS top_fingerprint
FROM correlated AS c
ORDER BY c.start_ts ASC
