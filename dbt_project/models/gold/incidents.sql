{{ config(materialized='table') }}

/*
  Gold: incidents
  Groups per-service anomalous minutes into incidents using a 3m-open / 5m-close
  state machine, correlates overlapping service outages into 1 incident, and
  attributes root_service, severity, and top_fingerprint.
*/

WITH latest_global AS (
    SELECT max(minute_ts) AS latest_minute
    FROM {{ ref('anomalies') }}
),

-- 1. Track consecutive anomalous minutes per service (3+ consecutive to open)
flagged_with_prev AS (
    SELECT
        service,
        minute_ts,
        error_rate,
        own_error_count,
        p95_latency_ms,
        is_error_anomaly,
        is_latency_anomaly,
        LAG(minute_ts) OVER (PARTITION BY service ORDER BY minute_ts) AS prev_flagged_ts
    FROM {{ ref('anomalies') }}
    WHERE is_anomaly = TRUE
),

-- Mark consecutive 1-minute steps vs. gaps > 1 minute
consec_groups AS (
    SELECT
        *,
        SUM(
            CASE
                WHEN prev_flagged_ts IS NULL OR (minute_ts - prev_flagged_ts) > INTERVAL '1 minute'
                THEN 1 ELSE 0
            END
        ) OVER (PARTITION BY service ORDER BY minute_ts) AS consec_grp,
        -- Gaps <= 5 minutes (< 5 quiet minutes) stay in the same incident island
        SUM(
            CASE
                WHEN prev_flagged_ts IS NULL OR (minute_ts - prev_flagged_ts) > INTERVAL '5 minutes'
                THEN 1 ELSE 0
            END
        ) OVER (PARTITION BY service ORDER BY minute_ts) AS island_id
    FROM flagged_with_prev
),

consec_lengths AS (
    SELECT
        *,
        count(*) OVER (PARTITION BY service, consec_grp) AS consec_run_len
    FROM consec_groups
),

-- 2. Keep only islands that reached at least 3 consecutive anomalous minutes
service_incidents AS (
    SELECT
        c.service,
        c.island_id,
        min(c.minute_ts) AS start_ts,
        max(c.minute_ts) AS end_ts,
        max(c.error_rate) AS peak_error_rate,
        max(c.p95_latency_ms) AS peak_p95_latency_ms,
        sum(c.own_error_count) AS total_own_errors,
        bool_or(c.is_error_anomaly) AS has_err,
        bool_or(c.is_latency_anomaly) AS has_lat,
        CASE
            WHEN (SELECT latest_minute FROM latest_global) - max(c.minute_ts) < INTERVAL '5 minutes'
            THEN 'OPEN'
            ELSE 'CLOSED'
        END AS status
    FROM consec_lengths AS c
    GROUP BY c.service, c.island_id
    HAVING max(c.consec_run_len) >= 3
),

-- 3. Correlate overlapping service incidents (within +-2 minutes) into one incident
corr_ordered AS (
    SELECT
        *,
        max(end_ts) OVER (
            ORDER BY start_ts ASC, service ASC
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS prev_max_end
    FROM service_incidents
),

corr_groups AS (
    SELECT
        *,
        SUM(
            CASE
                WHEN prev_max_end IS NULL OR start_ts > prev_max_end + INTERVAL '2 minutes'
                THEN 1 ELSE 0
            END
        ) OVER (ORDER BY start_ts ASC, service ASC) AS corr_id
    FROM corr_ordered
),

-- Rank candidate root-cause services: prefer own 500s, then deepest dependency (payments > orders > gateway)
ranked_services AS (
    SELECT
        *,
        ROW_NUMBER() OVER (
            PARTITION BY corr_id
            ORDER BY
                (CASE WHEN total_own_errors > 0 THEN 1 ELSE 0 END) DESC,
                (CASE service
                    WHEN 'payments' THEN 3
                    WHEN 'orders' THEN 2
                    WHEN 'gateway' THEN 1
                    ELSE 0
                END) DESC,
                peak_error_rate DESC,
                peak_p95_latency_ms DESC
        ) AS root_rank
    FROM corr_groups
),

aggregated AS (
    SELECT
        corr_id,
        min(start_ts) AS start_ts,
        max(end_ts) AS end_ts,
        CASE WHEN bool_or(status = 'OPEN') THEN 'OPEN' ELSE 'CLOSED' END AS status,
        max(CASE WHEN root_rank = 1 THEN service END) AS root_service,
        string_agg(DISTINCT service, ',' ORDER BY service) AS affected_services,
        count(DISTINCT service) AS affected_service_count,
        CASE
            WHEN bool_or(has_err) AND bool_or(has_lat) THEN 'both'
            WHEN bool_or(has_err) THEN 'error_burst'
            ELSE 'latency_spike'
        END AS anomaly_kind,
        max(peak_error_rate) AS peak_error_rate,
        max(peak_p95_latency_ms) AS peak_p95_latency_ms
    FROM ranked_services
    GROUP BY corr_id
),

fingerprint_ranked AS (
    SELECT
        a.corr_id,
        fp.template,
        count(*) AS cnt,
        ROW_NUMBER() OVER (PARTITION BY a.corr_id ORDER BY count(*) DESC, fp.template ASC) AS fp_rn
    FROM aggregated AS a
    JOIN {{ ref('error_fingerprints') }} AS fp
      ON fp.service = a.root_service
     AND fp.minute_ts BETWEEN a.start_ts AND a.end_ts
    GROUP BY a.corr_id, fp.template
)

SELECT
    md5(a.root_service || '|' || CAST(a.start_ts AS VARCHAR)) AS incident_id,
    a.status,
    a.root_service,
    a.affected_services,
    a.affected_service_count,
    a.anomaly_kind,
    CASE
        WHEN a.affected_service_count >= 2
             AND (a.peak_error_rate >= 0.30 OR a.peak_p95_latency_ms >= 1500)
        THEN 'SEV-1'
        WHEN a.affected_service_count >= 2
             OR a.peak_error_rate >= 0.20
             OR a.peak_p95_latency_ms >= 1000
        THEN 'SEV-2'
        ELSE 'SEV-3'
    END AS severity,
    a.start_ts,
    a.end_ts,
    ROUND(a.peak_error_rate, 6) AS peak_error_rate,
    ROUND(a.peak_p95_latency_ms, 2) AS peak_p95_latency_ms,
    coalesce(fr.template, 'Latency spike (no error burst)') AS top_fingerprint
FROM aggregated AS a
LEFT JOIN fingerprint_ranked AS fr
  ON fr.corr_id = a.corr_id
 AND fr.fp_rn = 1
ORDER BY a.start_ts ASC
