"""LogPulse Bronze ingestion package.

Reads JSON-line log files incrementally using byte offsets, validates each
record, quarantines malformed lines into a dead-letter Parquet dataset, and
writes valid logs as date/hour-partitioned Parquet files.
"""
