"""
utils/cdc_checkpoint.py
========================
Manages CDC (Change Data Capture) checkpoints per (source_system, source_table)
pair in ``control.cdc_checkpoint``, replacing the legacy high-watermark table.

Schema of control.cdc_checkpoint:

    CREATE TABLE IF NOT EXISTS datawarehouse_poc.control.cdc_checkpoint (
        registry_id      BIGINT,
        source_system    STRING NOT NULL,
        source_table     STRING NOT NULL,
        cdc_mode         STRING,            -- 'lsn' | 'wal_lsn' | 'binlog_pos' | 'resume_token'
        last_checkpoint  STRING,            -- opaque LSN / WAL LSN / binlog pos / resume token
        updated_at       TIMESTAMP,
        updated_by       STRING             -- 'cdc' | 'full'
    ) USING DELTA
    LOCATION 'abfss://control@datawarehousepoc.dfs.core.windows.net/cdc_checkpoint';

Behavioral contract:
  - get_cdc_checkpoint() returns None if no checkpoint row exists yet for the
    (source_system, source_table) pair, signaling an initial CDC bootstrap.
  - update_cdc_checkpoint() is called for BOTH cdc and full loads (full loads
    reset the checkpoint to the latest CDC head position observed during the
    snapshot).
  - update_cdc_checkpoint() must only be called with the max checkpoint among
    rows that passed DQ and were committed to Bronze -- never advance past a
    quarantined row.
"""

from __future__ import annotations

from pyspark.sql import SparkSession

from databricks_poc.config.config import CONFIG

_DEFAULT_CDC_MODES = {
    "azuresql": "lsn",
    "postgresql": "wal_lsn",
    "mysql": "binlog_pos",
    "mongodb": "resume_token",
}


def default_cdc_mode_for_source(source_type: str) -> str:
    """Return the default CDC checkpoint mode for a given source_type."""
    if source_type not in _DEFAULT_CDC_MODES:
        raise ValueError(f"Unsupported source_type for CDC: {source_type!r}")
    return _DEFAULT_CDC_MODES[source_type]


def get_cdc_checkpoint(
    spark: SparkSession, source_system: str, source_table: str
) -> str | None:
    """Return the stored CDC checkpoint for (source_system, source_table),
    or None if no checkpoint row exists yet.
    """
    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    df = spark.sql(
        f"""
        SELECT last_checkpoint
        FROM {CONFIG['cdc_checkpoint_table']}
        WHERE source_system = '{safe_system}'
          AND source_table = '{safe_table}'
        """
    )
    row = df.collect()
    if not row or row[0]["last_checkpoint"] is None:
        return None
    return str(row[0]["last_checkpoint"])


def update_cdc_checkpoint(
    spark: SparkSession,
    source_system: str,
    source_table: str,
    new_checkpoint: str | None,
    load_type: str,
    cdc_mode: str | None = None,
) -> None:
    """Upsert the CDC checkpoint row for the (source_system, source_table) pair.

    Called after a successful write to Bronze for BOTH cdc and full loads.
    If ``new_checkpoint`` is None (empty CDC batch or all rows quarantined),
    the existing checkpoint is left untouched.
    """
    if new_checkpoint is None:
        return

    safe_system = source_system.replace("'", "''")
    safe_table = source_table.replace("'", "''")
    safe_cp = str(new_checkpoint).replace("'", "''")
    safe_load_type = load_type.replace("'", "''")
    mode_sql = (
        f"'{cdc_mode.replace(chr(39), chr(39) * 2)}'" if cdc_mode else "NULL"
    )

    spark.sql(
        f"""
        MERGE INTO {CONFIG['cdc_checkpoint_table']} AS tgt
        USING (
            SELECT
                '{safe_system}'     AS source_system,
                '{safe_table}'      AS source_table,
                {mode_sql}          AS cdc_mode,
                '{safe_cp}'         AS last_checkpoint,
                current_timestamp() AS updated_at,
                '{safe_load_type}'  AS updated_by
        ) AS src
        ON tgt.source_system = src.source_system
           AND tgt.source_table = src.source_table
        WHEN MATCHED THEN UPDATE SET
            tgt.cdc_mode        = COALESCE(src.cdc_mode, tgt.cdc_mode),
            tgt.last_checkpoint = src.last_checkpoint,
            tgt.updated_at      = src.updated_at,
            tgt.updated_by      = src.updated_by
        WHEN NOT MATCHED THEN INSERT (
            source_system, source_table, cdc_mode, last_checkpoint, updated_at, updated_by
        )
        VALUES (
            src.source_system, src.source_table, src.cdc_mode, src.last_checkpoint, src.updated_at, src.updated_by
        )
        """
    )
