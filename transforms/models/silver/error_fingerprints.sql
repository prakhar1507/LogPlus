{{ config(materialized='table') }}

/*
  Silver: error_fingerprints
  Normalizes error/cascade messages (status >= 500) by stripping variable IDs
  and numbers so identical failure modes group into a single template.
*/

WITH error_logs AS (
    SELECT
        log_id,
        ts,
        minute_ts,
        service,
        status,
        trace_id,
        msg,
        -- Normalize common variable tokens: order IDs, user IDs, hex IDs, standalone numbers
        TRIM(
            regexp_replace(
                regexp_replace(
                    regexp_replace(msg, '\border\s+\d+\b', 'order <ID>', 'g'),
                    '\buser\s+\d+\b', 'user <ID>', 'g'
                ),
                '\b[0-9a-f]{8,}\b', '<HEX>', 'g'
            )
        ) AS template
    FROM {{ ref('stg_logs') }}
    WHERE status >= 500
)

SELECT
    md5(template) AS fingerprint_id,
    template,
    service,
    status,
    minute_ts,
    ts,
    trace_id,
    log_id
FROM error_logs
