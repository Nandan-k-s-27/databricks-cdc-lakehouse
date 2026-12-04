from unittest.mock import MagicMock

import pytest

from databricks_poc.utils.cdc_checkpoint import (
    default_cdc_mode_for_source,
    get_cdc_checkpoint,
    update_cdc_checkpoint,
)


def test_default_cdc_mode_for_source():
    assert default_cdc_mode_for_source("azuresql") == "lsn"
    assert default_cdc_mode_for_source("postgresql") == "wal_lsn"
    assert default_cdc_mode_for_source("mysql") == "binlog_pos"
    assert default_cdc_mode_for_source("mongodb") == "resume_token"
    with pytest.raises(ValueError):
        default_cdc_mode_for_source("oracle")


def test_get_cdc_checkpoint_returns_none_when_missing():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = []
    assert get_cdc_checkpoint(spark, "AdventureWorksLT", "SalesLT.Customer") is None


def test_get_cdc_checkpoint_returns_stored_value():
    spark = MagicMock()
    spark.sql.return_value.collect.return_value = [{"last_checkpoint": "0x00000027000001A80004"}]
    assert (
        get_cdc_checkpoint(spark, "AdventureWorksLT", "SalesLT.Customer")
        == "0x00000027000001A80004"
    )


def test_update_cdc_checkpoint_noop_when_none():
    spark = MagicMock()
    update_cdc_checkpoint(spark, "AdventureWorksLT", "SalesLT.Customer", None, "cdc", "lsn")
    spark.sql.assert_not_called()


def test_update_cdc_checkpoint_executes_merge():
    spark = MagicMock()
    update_cdc_checkpoint(
        spark,
        "AdventureWorksLT",
        "SalesLT.Customer",
        "0x00000027000001A80004",
        "cdc",
        cdc_mode="lsn",
    )
    spark.sql.assert_called_once()
    sql_text = spark.sql.call_args[0][0]
    assert "MERGE INTO datawarehouse_poc.control.cdc_checkpoint" in sql_text
    assert "0x00000027000001A80004" in sql_text
    assert "'lsn'" in sql_text
