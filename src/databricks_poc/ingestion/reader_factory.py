"""
databricks_poc/ingestion/reader_factory.py

Builds source connections for ingest_cdc.py / ingest_full.py,
dispatching on source_registry.source_type.

Two different calling shapes, by design:

  1. get_reader(spark, source_row) -- for "azuresql" and "postgresql".
     Returns a *configured but not yet loaded* Spark DataFrameReader.
     The caller (ingest_cdc.py / ingest_full.py) adds the "query"/"dbtable"
     option itself and calls .load() -- this mirrors the GA sqlserver
     connector's "query" option vs. generic JDBC's "dbtable" derived-table
     pattern, which only the caller knows how to pick per source_type.

  2. get_mongo_dataframe(...) / get_mongo_cdc_dataframe(...) and
     get_mysql_dataframe(...) / get_mysql_cdc_dataframe(...) -- fully bypass
     get_reader() and return a *loaded* DataFrame directly. Both mongodb
     and mysql are special-cased for the same underlying reason: Serverless
     compute does not support attaching a JVM/Maven library (cluster-scoped
     library install), so neither the Mongo Spark Connector nor the MySQL
     Connector/J JDBC driver JAR can be put on the classpath. Both read via
     a pure-Python driver (pymongo / mysql-connector-python) into pandas,
     then convert to a Spark DataFrame with spark.createDataFrame().

diff_and_classify() is intentionally NOT called anywhere in this module --
ingest_cdc.py / ingest_full.py calls it once, on df.schema, after either
branch returns. Calling it here too would run it twice.
"""

from typing import Optional

import pandas as pd
from pyspark.sql import SparkSession, DataFrame

from databricks_poc.config.config import CONFIG
from databricks_poc.config.auth import get_secret


# --------------------------------------------------------------------------
# Control-plane lookup
# --------------------------------------------------------------------------

def get_source_row(spark: SparkSession, source_system: str) -> dict:
    """Look up connection info for a given source_system from source_registry.
    Called once by main_pipeline.py; the resulting dict is threaded through
    to get_reader() / get_mongo_dataframe() / get_mysql_dataframe() so none
    of them need to re-query source_registry themselves.
    """
    rows = (
        spark.table(CONFIG["source_registry_table"])
        .filter(f"source_system = '{source_system}' AND is_active = true")
        .collect()
    )
    if not rows:
        raise ValueError(
            f"source_system={source_system!r} is not registered in source_registry "
            f"or is inactive (is_active = false)"
        )
    return rows[0].asDict()


# --------------------------------------------------------------------------
# get_reader() -- azuresql (GA sqlserver connector) / postgresql (Spark JDBC)
# --------------------------------------------------------------------------

def _build_azuresql_reader(spark: SparkSession, source_row: dict):
    host = get_secret(spark, source_row["server_secret_key"])
    database = get_secret(spark, source_row["database_secret_key"])
    user = get_secret(spark, source_row["username_secret_key"])
    password = get_secret(spark, source_row["password_secret_key"])
    port = int(source_row["port"])

    return (
        spark.read.format("sqlserver")
        .option("host", host)
        .option("port", port)
        .option("database", database)
        .option("user", user)
        .option("password", password)
    )


def _build_postgresql_reader(spark: SparkSession, source_row: dict):
    host = get_secret(spark, source_row["server_secret_key"])
    database = get_secret(spark, source_row["database_secret_key"])
    user = get_secret(spark, source_row["username_secret_key"])
    password = get_secret(spark, source_row["password_secret_key"])
    port = int(source_row["port"])
    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"

    return (
        spark.read.format("jdbc")
        .option("url", jdbc_url)
        .option("user", user)
        .option("password", password)
        .option("driver", "org.postgresql.Driver")
    )


def get_reader(spark: SparkSession, source_row: dict):
    """Returns a configured-but-unloaded DataFrameReader for azuresql or
    postgresql. Does NOT handle mysql or mongodb -- see module docstring;
    use get_mysql_dataframe() / get_mongo_dataframe() for those instead.
    """
    source_type = source_row["source_type"]
    if source_type == "azuresql":
        return _build_azuresql_reader(spark, source_row)
    elif source_type == "postgresql":
        return _build_postgresql_reader(spark, source_row)
    else:
        raise ValueError(
            f"get_reader() does not support source_type={source_type!r}. "
            f"mongodb -> get_mongo_dataframe(); mysql -> get_mysql_dataframe()."
        )


# --------------------------------------------------------------------------
# get_column_metadata() -- CHANGED (v10.7): renamed from
# get_column_nullability() and extended to also return column SIZE
# ground truth (CHARACTER_MAXIMUM_LENGTH / NUMERIC_PRECISION /
# NUMERIC_SCALE), not just nullability. One metadata query per table
# now answers both the v10.5 NOT NULL check and the v10.7 size-drift
# check, rather than issuing two separate INFORMATION_SCHEMA queries.
#
# Why this exists (nullability, v10.6): manually confirmed
# (2026-09-02, SalesLT.Product.warranty_months) that the GA "sqlserver"
# connector reports nullable=True on df.schema for a real NOT NULL
# column, on both the "dbtable" and "query" read paths.
#
# Why this was extended (size, v10.7): manually confirmed
# (2026-09-02, SalesLT.Customer.test1) that the same connector reports
# a plain StringType() with NO length at all for VARCHAR columns,
# regardless of the source's actual declared size. Same root cause,
# same fix pattern: don't trust df.schema for this, go straight to the
# source's own catalog metadata.
# --------------------------------------------------------------------------

def get_column_metadata(spark: SparkSession, source_row: dict, source_table: str) -> dict:
    """Returns {column_name: {"nullable": bool, "char_max_length": int|None,
    "numeric_precision": int|None, "numeric_scale": int|None}} from the
    source's own catalog metadata. Returns {} (meaning "unknown for
    every column") if the source_type has no meaningful column-level
    metadata concept (mongodb), or if the metadata query itself fails
    for any reason.

    IMPORTANT: callers must fail OPEN on a missing key or a None value
    within it -- a column not present in the returned dict, or present
    with e.g. char_max_length=None, means "unknown" for that signal,
    not "no constraint". Nullability fails open to True (nullable);
    size comparisons fail open to "no signal" (skip that column) when
    either side of a before/after comparison is missing. A metadata-
    lookup hiccup must never block ingestion -- it only means the
    NOT NULL / size-drift checks are temporarily unavailable for that
    column, which is a safe degradation, not a data-safety issue.
    """
    source_type = source_row["source_type"]
    schema, _, table = source_table.rpartition(".")

    try:
        if source_type == "azuresql":
            schema = schema or "dbo"
            query = (
                "SELECT COLUMN_NAME, IS_NULLABLE, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
                "NUMERIC_PRECISION, NUMERIC_SCALE FROM INFORMATION_SCHEMA.COLUMNS "
                f"WHERE TABLE_SCHEMA = '{schema}' AND TABLE_NAME = '{table}'"
            )
            rows = (
                _build_azuresql_reader(spark, source_row)
                .option("query", query)
                .load()
                .collect()
            )
            return {
                r["COLUMN_NAME"]: {
                    "nullable": r["IS_NULLABLE"] == "YES",
                    "data_type": r["DATA_TYPE"],  # CHANGED (v10.7.4): for readable alerts
                    "char_max_length": r["CHARACTER_MAXIMUM_LENGTH"],
                    "numeric_precision": r["NUMERIC_PRECISION"],
                    "numeric_scale": r["NUMERIC_SCALE"],
                }
                for r in rows
            }

        elif source_type == "postgresql":
            schema = schema or "public"
            # CHANGED (v10.7.2, bugfix): Postgres reports
            # character_maximum_length = NULL for BOTH "text" and a
            # length-less "varchar" (genuinely unbounded) AND for any
            # non-character column (not applicable -- e.g. integer,
            # timestamp). Those two NULLs mean completely different
            # things, but look identical unless distinguished here.
            # Only for data_type IN ('character varying','text') do we
            # normalize NULL to the same -1 "unbounded" sentinel SQL
            # Server uses for VARCHAR(MAX) -- reusing
            # _normalize_char_length() in schema_registry.py rather than
            # inventing a second sentinel scheme. Every other column
            # (numeric, date, etc.) is left as genuine NULL, still
            # correctly meaning "not applicable / no signal" via the
            # existing fail-open path.
            query = (
                'SELECT column_name AS "COLUMN_NAME", is_nullable AS "IS_NULLABLE", '
                'data_type AS "DATA_TYPE", '
                "CASE WHEN character_maximum_length IS NULL "
                "          AND data_type IN ('character varying', 'text') "
                '     THEN -1 ELSE character_maximum_length END AS "CHARACTER_MAXIMUM_LENGTH", '
                'numeric_precision AS "NUMERIC_PRECISION", '
                'numeric_scale AS "NUMERIC_SCALE" '
                "FROM information_schema.columns "
                f"WHERE table_schema = '{schema}' AND table_name = '{table}'"
            )
            rows = (
                _build_postgresql_reader(spark, source_row)
                .option("dbtable", f"({query}) AS meta")
                .load()
                .collect()
            )
            return {
                r["COLUMN_NAME"]: {
                    "nullable": r["IS_NULLABLE"] == "YES",
                    "data_type": r["DATA_TYPE"],  # CHANGED (v10.7.4): for readable alerts
                    "char_max_length": r["CHARACTER_MAXIMUM_LENGTH"],
                    "numeric_precision": r["NUMERIC_PRECISION"],
                    "numeric_scale": r["NUMERIC_SCALE"],
                }
                for r in rows
            }

        elif source_type == "mysql":
            import mysql.connector

            host = get_secret(spark, source_row["server_secret_key"])
            database = get_secret(spark, source_row["database_secret_key"])
            user = get_secret(spark, source_row["username_secret_key"])
            password = get_secret(spark, source_row["password_secret_key"])
            port = int(source_row["port"])

            conn = mysql.connector.connect(
                host=host, database=database, user=user, password=password, port=port,
            )
            try:
                cursor = conn.cursor()
                cursor.execute(
                    "SELECT COLUMN_NAME, IS_NULLABLE, DATA_TYPE, CHARACTER_MAXIMUM_LENGTH, "
                    "NUMERIC_PRECISION, NUMERIC_SCALE FROM INFORMATION_SCHEMA.COLUMNS "
                    "WHERE TABLE_SCHEMA = %s AND TABLE_NAME = %s",
                    (database, table),
                )
                rows = cursor.fetchall()
                return {
                    name: {
                        "nullable": is_nullable == "YES",
                        "data_type": data_type,  # CHANGED (v10.7.4): for readable alerts
                        "char_max_length": char_max_length,
                        "numeric_precision": numeric_precision,
                        "numeric_scale": numeric_scale,
                    }
                    for name, is_nullable, data_type, char_max_length, numeric_precision, numeric_scale in rows
                }
            finally:
                conn.close()

        else:
            # mongodb: schemaless, no NOT NULL / size concept -- nothing
            # to look up. Every added field stays "unknown", same as
            # pre-v10.5 for nullability and always for size.
            return {}

    except Exception:
        # Best-effort, same philosophy as _record_alert()'s try/except:
        # a metadata-lookup failure must not block ingestion. Falls back
        # to df.schema.nullable for nullability (pre-v10.5 behavior) and
        # to "no size signal" for size, for every column.
        return {}


def _mongo_json_default(value):
    """Serializer for bson/datetime types plain json.dumps can't handle."""
    from bson import ObjectId
    from datetime import datetime
    if isinstance(value, ObjectId):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    raise TypeError(f"Object of type {type(value)} is not JSON serializable")


# --------------------------------------------------------------------------
# get_mongo_dataframe() -- pymongo, unchanged pattern except for the
# document-flattening fix below (ObjectId refs + nested docs/arrays).
# --------------------------------------------------------------------------

def _flatten_mongo_document(doc: dict) -> dict:
    import json
    from bson import ObjectId

    flat = {}
    for key, value in doc.items():
        if isinstance(value, ObjectId):
            flat[key] = str(value)
        elif isinstance(value, (list, dict)):
            flat[key] = json.dumps(value, default=_mongo_json_default)
        else:
            flat[key] = value
    return flat


def get_mongo_dataframe(
    spark: SparkSession,
    source_row: dict,
    source_table: str,
    match_filter: Optional[dict] = None,
) -> DataFrame:
    """source_row's server/database/username/password_secret_key columns
    all reuse ONE secret (the full Mongo connection string) -- only fetch
    it once, and parse the database name out of it rather than treating
    database_secret_key as an independent secret.
    """
    import pymongo  # pymongo>=4.6; declared in pyproject.toml and databricks.yml

    conn_str = get_secret(spark, source_row["server_secret_key"])
    client = pymongo.MongoClient(conn_str)

    try:
        db = client.get_default_database()
    except pymongo.errors.ConfigurationError:
        db = client[CONFIG["mongo_default_database"]]

    collection = db[source_table]
    docs = list(collection.find(match_filter or {}))

    # CHANGED: flatten every document (ObjectId -> str, nested dict/list
    # -> JSON string) instead of only converting `_id`. Confirmed via a
    # live failure on Raymond_Retail_Ops.pos_transactions, whose
    # documents have storeId/customerId ObjectId reference fields and a
    # nested `items` array alongside `_id`.
    docs = [_flatten_mongo_document(d) for d in docs]

    pdf = pd.DataFrame(docs)
    return spark.createDataFrame(pdf)


# --------------------------------------------------------------------------
# get_mysql_dataframe() -- mysql-connector-python + pandas, mirrors mongo.
# See module docstring for why mysql can't go through get_reader().
# --------------------------------------------------------------------------

def get_mysql_dataframe(
    spark: SparkSession,
    source_row: dict,
    source_table: str,
    extra_where: Optional[str] = None,
) -> DataFrame:
    """Full-load MySQL reader using mysql-connector-python + pandas.

    extra_where: optional SQL boolean expression from control.ingestion_rules
    (rule_scope='ROW') via utils/row_filters.get_row_filter().
    """
    import mysql.connector

    host = get_secret(spark, source_row["server_secret_key"])
    database = get_secret(spark, source_row["database_secret_key"])
    user = get_secret(spark, source_row["username_secret_key"])
    password = get_secret(spark, source_row["password_secret_key"])
    port = int(source_row["port"])

    conn = mysql.connector.connect(
        host=host, database=database, user=user, password=password, port=port,
    )
    try:
        if extra_where:
            query_text = f"SELECT * FROM {source_table} WHERE ({extra_where})"
        else:
            query_text = f"SELECT * FROM {source_table}"
        pdf = pd.read_sql(query_text, conn)
    finally:
        conn.close()

    return spark.createDataFrame(pdf)


def get_mysql_cdc_dataframe(
    spark: SparkSession,
    source_row: dict,
    source_table: str,
    last_checkpoint: Optional[str] = None,
    extra_where: Optional[str] = None,
) -> DataFrame:
    """Read CDC change events for a MySQL table via mysql-connector-python.

    Reads from the table's CDC change-feed table (``<source_table>_cdc``)
    keyed by ``_cdc_sequence_`` (binlog_file:pos) so it runs purely in Python
    without requiring a JVM MySQL Connector/J JAR on Databricks Serverless.
    """
    import mysql.connector

    host = get_secret(spark, source_row["server_secret_key"])
    database = get_secret(spark, source_row["database_secret_key"])
    user = get_secret(spark, source_row["username_secret_key"])
    password = get_secret(spark, source_row["password_secret_key"])
    port = int(source_row["port"])

    cdc_table = f"{source_table}_cdc"
    conn = mysql.connector.connect(
        host=host, database=database, user=user, password=password, port=port,
    )
    try:
        conditions = []
        params: list = []

        if last_checkpoint is not None:
            conditions.append("_cdc_sequence_ > %s")
            params.append(last_checkpoint)
        if extra_where:
            conditions.append(f"({extra_where})")

        if conditions:
            query_text = (
                f"SELECT * FROM {cdc_table} WHERE "
                + " AND ".join(conditions)
                + " ORDER BY _cdc_sequence_ ASC"
            )
            pdf = pd.read_sql(query_text, conn, params=tuple(params) if params else None)
        else:
            pdf = pd.read_sql(f"SELECT * FROM {cdc_table} ORDER BY _cdc_sequence_ ASC", conn)
    finally:
        conn.close()

    return spark.createDataFrame(pdf)


def get_mongo_cdc_dataframe(
    spark: SparkSession,
    source_row: dict,
    source_table: str,
    last_checkpoint: Optional[str] = None,
    match_filter: Optional[dict] = None,
    batch_limit: int = 10000,
) -> DataFrame:
    """Read CDC change events for a MongoDB collection via pymongo Change Streams.

    Uses ``collection.watch(resume_after=..., full_document='updateLookup')``
    with a bounded ``try_next()`` drain so a serverless batch job reads all
    pending change events since ``last_checkpoint`` (serialized resume token)
    without blocking indefinitely.
    """
    import json
    import pymongo

    conn_str = get_secret(spark, source_row["server_secret_key"])
    client = pymongo.MongoClient(conn_str)

    try:
        db = client.get_default_database()
    except pymongo.errors.ConfigurationError:
        db = client[CONFIG["mongo_default_database"]]

    collection = db[source_table]
    op_map = {"insert": "I", "update": "U", "replace": "U", "delete": "D"}

    watch_kwargs: dict = {"full_document": "updateLookup", "max_await_time_ms": 1000}
    if last_checkpoint:
        watch_kwargs["resume_after"] = json.loads(last_checkpoint)

    pipeline = []
    if match_filter:
        pipeline.append({"$match": match_filter})

    docs = []
    with collection.watch(pipeline=pipeline, **watch_kwargs) as stream:
        for _ in range(batch_limit):
            change = stream.try_next()
            if change is None:
                break
            op_type = change.get("operationType", "update")
            cdc_op = op_map.get(op_type, "U")
            doc = dict(change.get("fullDocument") or change.get("documentKey") or {})
            doc = _flatten_mongo_document(doc)
            doc[CONFIG["col_cdc_operation"]] = cdc_op
            doc[CONFIG["col_cdc_sequence"]] = json.dumps(change["_id"], default=_mongo_json_default)
            doc[CONFIG["col_cdc_timestamp"]] = change.get("wallTime")
            doc[CONFIG["col_is_deleted"]] = cdc_op == "D"
            docs.append(doc)

    pdf = pd.DataFrame(docs)
    return spark.createDataFrame(pdf)