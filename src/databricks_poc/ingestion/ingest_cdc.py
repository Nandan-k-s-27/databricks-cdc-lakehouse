"""
ingestion/ingest_cdc.py
========================
Change Data Capture (CDC) ingestion module, replacing the legacy
high-watermark incremental reader.

Return shape is a 3-tuple -- ``(dataframe, new_checkpoint, schema_change)`` --
where ``new_checkpoint`` is the highest ``_cdc_sequence_`` observed in the
batch (or ``None`` if no changes were captured), and ``schema_change`` is the
``(change_type, details)`` tuple returned by ``diff_and_classify()``.

Source-specific CDC mechanisms (all serverless-safe):
  - ``azuresql``: SQL Server native CDC via ``cdc.fn_cdc_get_all_changes_<instance>``
    and ``sys.fn_cdc_get_max_lsn()``, read with the GA ``sqlserver`` connector.
  - ``postgresql``: PostgreSQL logical replication change stream
    (``pg_logical_slot_peek_changes`` / WAL LSN) via pre-bundled Spark JDBC.
  - ``mysql``: Pure-Python ``mysql-connector-python`` + Pandas reading from
    ``<source_table>_cdc`` keyed by ``_cdc_sequence_`` (binlog position).
  - ``mongodb``: Pure-Python ``pymongo`` Change Streams
    (``collection.watch(resume_after=...)``) returning flattened documents with
    standardized CDC metadata columns.

Every CDC read normalizes change events to include:
  - ``_cdc_operation_``: ``'I'`` (Insert), ``'U'`` (Update), ``'D'`` (Delete)
  - ``_cdc_sequence_``: Comparable LSN / WAL LSN / binlog position / resume token
  - ``_cdc_timestamp_``: Change commit timestamp
  - ``_is_deleted_``: ``True`` when ``_cdc_operation_ == 'D'``, else ``False``
"""

from __future__ import annotations

import re
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from databricks_poc.config.config import CONFIG
from databricks_poc.utils.cdc_checkpoint import (
    default_cdc_mode_for_source,
    get_cdc_checkpoint,
)
from databricks_poc.utils.schema_registry import diff_and_classify
from databricks_poc.utils.row_filters import get_row_filter, as_mongo_filter_dict
from databricks_poc.ingestion.reader_factory import (
    get_reader,
    get_mongo_cdc_dataframe,
    get_mysql_cdc_dataframe,
    get_column_metadata,
)


def _safe_cdc_checkpoint_literal(checkpoint: str) -> str:
    """Validate a CDC checkpoint (LSN, WAL LSN, binlog position) before SQL
    interpolation. Rejects any characters outside safe hexadecimal/LSN/offset
    alphabets to prevent SQL injection from tampered control-plane rows.
    """
    text = str(checkpoint).strip()
    if not re.fullmatch(r"[0-9A-Za-z:/\-_\.]{1,128}", text):
        raise ValueError(
            f"CDC checkpoint failed safety validation for SQL interpolation: {checkpoint!r}"
        )
    return text


def _derive_capture_instance(
    source_table: str, cdc_capture_instance: str | None = None
) -> str:
    """Derive SQL Server CDC capture instance name from ``schema.table``
    (e.g. ``SalesLT.Customer`` -> ``SalesLT_Customer``) unless explicitly
    configured in ``table_registry.cdc_capture_instance``.
    """
    if cdc_capture_instance:
        if not re.fullmatch(r"[0-9A-Za-z_]{1,128}", cdc_capture_instance):
            raise ValueError(
                f"Invalid cdc_capture_instance name: {cdc_capture_instance!r}"
            )
        return cdc_capture_instance
    clean = source_table.strip().replace("[", "").replace("]", "")
    return clean.replace(".", "_")


def _normalize_cdc_envelope(df: DataFrame) -> DataFrame:
    """Ensure standardized CDC metadata columns exist on the DataFrame."""
    col_op = CONFIG["col_cdc_operation"]
    col_seq = CONFIG["col_cdc_sequence"]
    col_ts = CONFIG["col_cdc_timestamp"]
    col_del = CONFIG["col_is_deleted"]

    if col_op not in df.columns:
        df = df.withColumn(col_op, F.lit("I"))
    if col_seq not in df.columns:
        df = df.withColumn(col_seq, F.lit("0"))
    if col_ts not in df.columns:
        df = df.withColumn(col_ts, F.current_timestamp())
    if col_del not in df.columns:
        df = df.withColumn(col_del, F.col(col_op) == F.lit("D"))
    return df


def _build_azuresql_cdc_query(
    source_table: str,
    last_checkpoint: str | None,
    cdc_capture_instance: str | None = None,
    extra_where: str | None = None,
) -> str:
    """Build a T-SQL query against SQL Server CDC change tables."""
    capture_instance = _derive_capture_instance(source_table, cdc_capture_instance)
    if last_checkpoint:
        safe_lsn = _safe_cdc_checkpoint_literal(last_checkpoint)
        from_lsn_expr = (
            f"sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), '{safe_lsn}', 1))"
        )
    else:
        from_lsn_expr = f"sys.fn_cdc_get_min_lsn('{capture_instance}')"

    where_clause = f"WHERE ({extra_where})" if extra_where else ""
    col_op = CONFIG["col_cdc_operation"]
    col_seq = CONFIG["col_cdc_sequence"]
    col_ts = CONFIG["col_cdc_timestamp"]
    col_del = CONFIG["col_is_deleted"]

    return (
        "SELECT "
        "CASE __$operation "
        "WHEN 1 THEN 'D' "
        "WHEN 2 THEN 'I' "
        "ELSE 'U' END AS " + col_op + ", "
        "CONVERT(VARCHAR(66), __$start_lsn, 1) AS " + col_seq + ", "
        "sys.fn_cdc_map_lsn_to_time(__$start_lsn) AS " + col_ts + ", "
        "CAST(CASE WHEN __$operation = 1 THEN 1 ELSE 0 END AS BIT) AS " + col_del + ", "
        "* "
        f"FROM cdc.fn_cdc_get_all_changes_{capture_instance}("
        f"{from_lsn_expr}, sys.fn_cdc_get_max_lsn(), N'all') "
        f"{where_clause}"
    ).strip()


def _build_postgresql_cdc_query(
    source_table: str,
    last_checkpoint: str | None,
    extra_where: str | None = None,
) -> str:
    """Build a PostgreSQL CDC query against a logical replication change-feed."""
    slot_table = f"{source_table}_cdc"
    conditions = []
    if last_checkpoint:
        safe_lsn = _safe_cdc_checkpoint_literal(last_checkpoint)
        conditions.append(f"_cdc_sequence_ > '{safe_lsn}'::pg_lsn")
    if extra_where:
        conditions.append(f"({extra_where})")
    where_sql = (" WHERE " + " AND ".join(conditions)) if conditions else ""
    return f"SELECT * FROM {slot_table}{where_sql} ORDER BY _cdc_sequence_ ASC"


def ingest_cdc(
    spark: SparkSession,
    source_row: dict,
    source_table: str,
    cdc_mode: str | None = None,
    cdc_capture_instance: str | None = None,
):
    """Ingest CDC changes since the last stored checkpoint for
    ``(source_system, source_table)``.

    Returns ``(df, new_checkpoint, schema_change)``.
    """
    source_system = source_row["source_system"]
    source_type = source_row["source_type"]
    effective_mode = cdc_mode or default_cdc_mode_for_source(source_type)
    last_checkpoint = get_cdc_checkpoint(spark, source_system, source_table)

    row_filter = get_row_filter(spark, source_system, source_table, source_type)

    if source_type == "mongodb":
        match_filter = as_mongo_filter_dict(row_filter) if row_filter else None
        df = get_mongo_cdc_dataframe(
            spark,
            source_row,
            source_table,
            last_checkpoint=last_checkpoint,
            match_filter=match_filter,
        )

    elif source_type == "mysql":
        if row_filter and row_filter["filter_type"] != "SQL":
            raise ValueError(
                f"ingestion_rules.rule_type must be 'SQL' for mysql "
                f"source_table={source_table!r}, got {row_filter['filter_type']!r}"
            )
        extra_where = row_filter["filter_expr"] if row_filter else None
        df = get_mysql_cdc_dataframe(
            spark,
            source_row,
            source_table,
            last_checkpoint=last_checkpoint,
            extra_where=extra_where,
        )

    else:
        reader = get_reader(spark, source_row)
        if row_filter and row_filter["filter_type"] != "SQL":
            raise ValueError(
                f"ingestion_rules.rule_type must be 'SQL' for "
                f"source_type={source_type!r}, source_table={source_table!r}, "
                f"got {row_filter['filter_type']!r}"
            )
        extra_where = row_filter["filter_expr"] if row_filter else None

        if source_type == "azuresql":
            query_text = _build_azuresql_cdc_query(
                source_table,
                last_checkpoint=last_checkpoint,
                cdc_capture_instance=cdc_capture_instance,
                extra_where=extra_where,
            )
            reader = reader.option("query", query_text)
        else:
            query_text = _build_postgresql_cdc_query(
                source_table,
                last_checkpoint=last_checkpoint,
                extra_where=extra_where,
            )
            reader = reader.option("dbtable", f"({query_text}) AS cdc_src")

        df = reader.load()

    df = _normalize_cdc_envelope(df)

    # Fetch ground-truth column metadata from source catalog for schema-drift check
    column_metadata = get_column_metadata(spark, source_row, source_table)
    nullability_override = {
        name: meta["nullable"] for name, meta in column_metadata.items()
    }
    schema_change = diff_and_classify(
        spark, source_system, source_table, df.schema, nullability_override, column_metadata
    )

    col_seq = CONFIG["col_cdc_sequence"]
    new_checkpoint = df.agg(F.max(F.col(col_seq))).collect()[0][0]
    if new_checkpoint is not None:
        new_checkpoint = str(new_checkpoint)

    return df, new_checkpoint, schema_change
