# Databricks notebook source
# MAGIC %md
# MAGIC # run_pipeline — Interactive / Ad-Hoc Wrapper
# MAGIC
# MAGIC Per Guidebook Section 17.1: the production execution path is the
# MAGIC packaged Python wheel (`python_wheel_task`, databricks.yml), which is
# MAGIC what actually satisfies "notebooks shall validate and standardize
# MAGIC data" is a literal-wording gap, not a functional one. This thin
# MAGIC notebook wrapper closes that wording gap without giving up any of
# MAGIC the CI/CD or testability benefits of the wheel: it simply imports the
# MAGIC package and calls straight into it.
# MAGIC
# MAGIC Use this notebook for interactive debugging or a manual one-off run
# MAGIC against a single table. It is NOT triggered by ADF — ADF always
# MAGIC invokes the `main-pipeline` Job (python_wheel_task) directly.

# COMMAND ----------

dbutils.widgets.text("run_id", "", "Run ID (leave blank to auto-generate)")
dbutils.widgets.text("source_system", "AdventureWorksLT", "Source system")
dbutils.widgets.text("source_table", "SalesLT.Customer", "Source table")
dbutils.widgets.dropdown("load_type", "cdc", ["cdc", "full"], "Load type")
dbutils.widgets.text("merge_key", "CustomerID", "Merge key")
dbutils.widgets.text("cdc_mode", "", "CDC mode (optional: lsn, wal_lsn, binlog_pos, resume_token)")

# COMMAND ----------

from datetime import datetime, timezone, timedelta

from pyspark.sql import SparkSession

from databricks_poc.pipelines import main_pipeline

# CHANGED (v10.10): run_id format changed from yyyyMMdd-HHmmss (dash,
# second precision) to a pure-digit yyyyMMddHHmm (no dash, minute
# precision) -- matches the new ADF Set Variable expression exactly, so
# pipeline_log/pipeline_alerts (now run_id BIGINT, see sql/
# migration_run_id_bigint_recreate.sql) never see a non-numeric run_id
# from either trigger path. IST = UTC+5:30, fixed offset, no DST.
IST = timezone(timedelta(hours=5, minutes=30))

def _default_run_id() -> str:
    return datetime.now(IST).strftime("%Y%m%d%H%M")

run_id = dbutils.widgets.get("run_id") or _default_run_id()
source_system = dbutils.widgets.get("source_system")
source_table = dbutils.widgets.get("source_table")
load_type = dbutils.widgets.get("load_type")
merge_key = dbutils.widgets.get("merge_key") or None
cdc_mode = dbutils.widgets.get("cdc_mode") or None

spark = SparkSession.builder.getOrCreate()

main_pipeline.run(
    spark,
    source_table=source_table,
    load_type=load_type,
    merge_key=merge_key,
    run_id=run_id,
    active_table_count=1,
    source_system=source_system,
    cdc_mode=cdc_mode,
)

print(f"Completed run_id={run_id} for {source_table} ({load_type}). Check control.pipeline_log.")