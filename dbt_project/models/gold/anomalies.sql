{{ config(materialized='table') }}

/*
  Gold: anomalies
  Two-pass 30-minute rolling baseline (mean + 3 * stddev, excluding current minute):
    Pass 1 identifies preliminary spikes against the raw 30-minute window.
    Pass 2 recomputes the baseline excluding those preliminary spike minutes so an
    ongoing outage does not poison its own rolling mean/stddev after 3 minutes.
*/

WITH pass1 AS (
    SELECT
        service,
        minute_ts,
        request_count,
        error_count,
        own_error_count,
        error_rate,
        p95_latency_ms,
        avg_latency_ms,
        count(*) OVER (
            PARTITION BY service
            ORDER BY minute_ts
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS history_count,
        avg(error_rate) OVER (
            PARTITION BY service
            ORDER BY minute_ts
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS raw_err_mean,
        stddev_samp(error_rate) OVER (
            PARTITION BY service
            ORDER BY minute_ts
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS raw_err_std,
        avg(p95_latency_ms) OVER (
            PARTITION BY service
            ORDER BY minute_ts
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS raw_lat_mean,
        stddev_samp(p95_latency_ms) OVER (
            PARTITION BY service
            ORDER BY minute_ts
            ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
        ) AS raw_lat_std
    FROM {{ ref('service_metrics_1m') }}
),

prelim AS (
    SELECT
        *,
        (
            history_count >= 10
            AND error_rate > raw_err_mean + 3.0 * greatest(coalesce(raw_err_std, 0.0), 0.01)
        ) AS prelim_err_spike,
        (
            history_count >= 10
            AND p95_latency_ms > raw_lat_mean + 3.0 * greatest(coalesce(raw_lat_std, 0.0), 20.0)
        ) AS prelim_lat_spike
    FROM pass1
),

rolling AS (
    SELECT
        service,
        minute_ts,
        request_count,
        error_count,
        own_error_count,
        error_rate,
        p95_latency_ms,
        avg_latency_ms,
        history_count,
        coalesce(
            avg(CASE WHEN NOT prelim_err_spike THEN error_rate END) OVER (
                PARTITION BY service
                ORDER BY minute_ts
                ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
            ),
            raw_err_mean
        ) AS err_mean,
        coalesce(
            stddev_samp(CASE WHEN NOT prelim_err_spike THEN error_rate END) OVER (
                PARTITION BY service
                ORDER BY minute_ts
                ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
            ),
            raw_err_std
        ) AS err_std,
        coalesce(
            avg(CASE WHEN NOT prelim_lat_spike THEN p95_latency_ms END) OVER (
                PARTITION BY service
                ORDER BY minute_ts
                ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
            ),
            raw_lat_mean
        ) AS lat_mean,
        coalesce(
            stddev_samp(CASE WHEN NOT prelim_lat_spike THEN p95_latency_ms END) OVER (
                PARTITION BY service
                ORDER BY minute_ts
                ROWS BETWEEN 30 PRECEDING AND 1 PRECEDING
            ),
            raw_lat_std
        ) AS lat_std
    FROM prelim
),

scored AS (
    SELECT
        *,
        (
            request_count >= {{ var('min_requests_per_min', 20) }}
            AND history_count >= 10
            AND error_rate > err_mean + 3.0 * greatest(coalesce(err_std, 0.0), 0.01)
        ) AS is_error_anomaly,
        (
            request_count >= {{ var('min_requests_per_min', 20) }}
            AND history_count >= 10
            AND p95_latency_ms > lat_mean + 3.0 * greatest(coalesce(lat_std, 0.0), 20.0)
        ) AS is_latency_anomaly
    FROM rolling
)

SELECT
    service,
    minute_ts,
    request_count,
    error_count,
    own_error_count,
    error_rate,
    p95_latency_ms,
    avg_latency_ms,
    ROUND(err_mean, 6) AS baseline_error_mean,
    ROUND(err_std, 6) AS baseline_error_std,
    ROUND(lat_mean, 2) AS baseline_p95_mean,
    ROUND(lat_std, 2) AS baseline_p95_std,
    is_error_anomaly,
    is_latency_anomaly,
    (is_error_anomaly OR is_latency_anomaly) AS is_anomaly,
    CASE
        WHEN is_error_anomaly AND is_latency_anomaly THEN 'both'
        WHEN is_error_anomaly THEN 'error_burst'
        WHEN is_latency_anomaly THEN 'latency_spike'
        ELSE NULL
    END AS anomaly_kind
FROM scored
