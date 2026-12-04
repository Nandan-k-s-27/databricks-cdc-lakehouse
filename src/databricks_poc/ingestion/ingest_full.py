"""
ingestion/ingest_full.py
=========================
Full-load / initial snapshot reader used for Saturday full-load resyncs
or initial CDC table seeding.

Return shape is a 3-tuple -- ``(dataframe, initial_checkpoint, schema_change)`` --
matching ``ingest_cdc()``. Every full-load DataFrame is stamped with
standardized CDC envelope columns (``_cdc_operation_ = 'I'``,
``_cdc_sequence_ = '0'``, ``_cdc_timestamp_ = current_timestamp()``,
``_is_deleted_ = False``) so Bronze Delta table schemas remain identical
across ``full`` and ``cdc`` runs.
"""

from __future__ import annotations

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from databricks_poc.config.config import CONFIG
from databricks_poc.utils.schema_registry import diff_and_classify
from databricks_poc.utils.row_filters import get_row_filter, as_mongo_filter_dict
from databricks_poc.ingestion.reader_factory import (
    get_reader,
    get_mongo_dataframe,
    get_mysql_dataframe,
    get_column_metadata,
)


def ingest_full(spark: SparkSession, source_row: dict, source_table: str):
    """Read a full snapshot of ``source_table`` and attach CDC envelope
    columns so Bronze schemas stay uniform across full and CDC loads.
    """
    source_system = source_row["source_system"]
    source_type = source_row["source_type"]

    row_filter = get_row_filter(spark, source_system, source_table, source_type)

    if source_type == "mongodb":
        match_filter = as_mongo_filter_dict(row_filter) if row_filter else None
        df = get_mongo_dataframe(spark, source_row, source_table, match_filter=match_filter)

    elif source_type == "mysql":
        if row_filter and row_filter["filter_type"] != "SQL":
            raise ValueError(
                f"ingestion_rules.rule_type must be 'SQL' for mysql "
                f"source_table={source_table!r}, got {row_filter['filter_type']!r}"
            )
        extra_where = row_filter["filter_expr"] if row_filter else None
        df = get_mysql_dataframe(spark, source_row, source_table, extra_where=extra_where)

    else:
        reader = get_reader(spark, source_row)

        if row_filter:
            if row_filter["filter_type"] != "SQL":
                raise ValueError(
                    f"ingestion_rules.rule_type must be 'SQL' for "
                    f"source_type={source_type!r}, source_table={source_table!r}, "
                    f"got {row_filter['filter_type']!r}"
                )
            filtered_sql = f"SELECT * FROM {source_table} WHERE {row_filter['filter_expr']}"
            if source_type == "azuresql":
                reader = reader.option("query", filtered_sql)
            else:
                reader = reader.option("dbtable", f"({filtered_sql}) AS src")
        else:
            reader = reader.option("dbtable", source_table)

        df = reader.load()

    # Stamp standardized CDC envelope columns on full snapshot rows
    df = (
        df.withColumn(CONFIG["col_cdc_operation"], F.lit("I"))
        .withColumn(CONFIG["col_cdc_sequence"], F.lit("0"))
        .withColumn(CONFIG["col_cdc_timestamp"], F.current_timestamp())
        .withColumn(CONFIG["col_is_deleted"], F.lit(False))
    )

    column_metadata = get_column_metadata(spark, source_row, source_table)
    nullability_override = {
        name: meta["nullable"] for name, meta in column_metadata.items()
    }
    schema_change = diff_and_classify(
        spark, source_system, source_table, df.schema, nullability_override, column_metadata
    )

    initial_checkpoint = "0"
    return df, initial_checkpoint, schema_change
