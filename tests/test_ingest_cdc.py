import pytest

from databricks_poc.ingestion.ingest_cdc import (
    _build_azuresql_cdc_query,
    _build_postgresql_cdc_query,
    _derive_capture_instance,
    _safe_cdc_checkpoint_literal,
)


def test_safe_cdc_checkpoint_literal_accepts_valid_offsets():
    assert _safe_cdc_checkpoint_literal("0x00000027000001A80004") == "0x00000027000001A80004"
    assert _safe_cdc_checkpoint_literal("0/16B5A30") == "0/16B5A30"
    assert _safe_cdc_checkpoint_literal("mysql-bin.000003:154") == "mysql-bin.000003:154"


@pytest.mark.parametrize(
    "malicious_input",
    [
        "0x0001'; DROP TABLE bronze.Customer; --",
        "' OR '1'='1",
        "0/16B5A30; SELECT * FROM secrets",
        "",
        "   ",
    ],
)
def test_safe_cdc_checkpoint_literal_rejects_malformed_input(malicious_input):
    with pytest.raises(ValueError):
        _safe_cdc_checkpoint_literal(malicious_input)


def test_derive_capture_instance():
    assert _derive_capture_instance("SalesLT.Customer") == "SalesLT_Customer"
    assert _derive_capture_instance("[SalesLT].[Customer]") == "SalesLT_Customer"
    assert _derive_capture_instance("SalesLT.Customer", "custom_inst") == "custom_inst"


def test_derive_capture_instance_rejects_invalid():
    with pytest.raises(ValueError):
        _derive_capture_instance("SalesLT.Customer", "bad; DROP TABLE x")


def test_build_azuresql_cdc_query_initial_and_resumed():
    initial_q = _build_azuresql_cdc_query("SalesLT.Customer", last_checkpoint=None)
    assert "cdc.fn_cdc_get_all_changes_SalesLT_Customer" in initial_q
    assert "sys.fn_cdc_get_min_lsn('SalesLT_Customer')" in initial_q
    assert "_cdc_operation_" in initial_q
    assert "_cdc_sequence_" in initial_q

    resumed_q = _build_azuresql_cdc_query(
        "SalesLT.Customer",
        last_checkpoint="0x00000027000001A80004",
        extra_where="Status = 'ACTIVE'",
    )
    assert "sys.fn_cdc_increment_lsn(CONVERT(BINARY(10), '0x00000027000001A80004', 1))" in resumed_q
    assert "WHERE (Status = 'ACTIVE')" in resumed_q


def test_build_postgresql_cdc_query():
    q = _build_postgresql_cdc_query(
        "public.orders",
        last_checkpoint="0/16B5A30",
        extra_where="status = 'PAID'",
    )
    assert "FROM public.orders_cdc" in q
    assert "_cdc_sequence_ > '0/16B5A30'::pg_lsn" in q
    assert "(status = 'PAID')" in q
