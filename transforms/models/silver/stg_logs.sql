{{ config(materialized='table') }}

/*
  Silver: stg_logs
  Reads Bronze Hive-partitioned Parquet files, normalizes types and UTC timestamps,
  adds minute_ts for 1-minute aggregations, and deduplicates on (trace_id, service, ts).
*/

WITH raw_bronze AS (
    SELECT
        CAST(ts AS TIMESTAMPTZ) AS ts,
        date_trunc('minute', CAST(ts AS TIMESTAMPTZ)) AS minute_ts,
        TRIM(CAST(service AS VARCHAR)) AS service,
        UPPER(TRIM(CAST(level AS VARCHAR))) AS level,
        CAST(status AS INTEGER) AS status,
        CAST(latency_ms AS INTEGER) AS latency_ms,
        TRIM(CAST(trace_id AS VARCHAR)) AS trace_id,
        CAST(msg AS VARCHAR) AS msg,
        CAST(source_file AS VARCHAR) AS source_file,
        CAST(byte_offset AS BIGINT) AS byte_offset,
        CAST(ingested_at AS TIMESTAMPTZ) AS ingested_at
    FROM read_parquet('{{ var("bronze_raw_glob") }}', hive_partitioning = true)
),

deduped AS (
    SELECT
        md5(trace_id || '|' || service || '|' || CAST(ts AS VARCHAR)) AS log_id,
        *,
        ROW_NUMBER() OVER (
            PARTITION BY trace_id, service, ts
            ORDER BY ingested_at ASC, byte_offset ASC
        ) AS rn
    FROM raw_bronze
)

SELECT
    log_id,
    ts,
    minute_ts,
    service,
    level,
    status,
    latency_ms,
    trace_id,
    msg,
    source_file,
    byte_offset,
    ingested_at
FROM deduped
WHERE rn = 1
