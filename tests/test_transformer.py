"""Tests for the dbt-style transformer module."""
import pytest
from src.transformer import (
    SchemaContract,
    TransformationModel,
    TransformationDAG,
    MaterializationType,
    ModelLayer,
    ModelStatus,
    build_three_layer_dag,
)


def _sample_rows():
    return [
        {"order_id": "O1", "customer_id": "C1", "amount": 100.0, "created_at": 1000},
        {"order_id": "O2", "customer_id": "C2", "amount": 200.0, "created_at": 1001},
        {"order_id": "O3", "customer_id": "C3", "amount": 150.0, "created_at": 1002},
    ]


def _customer_rows():
    return [
        {"customer_id": "C1", "name": "Alice", "email": "a@test.com"},
        {"customer_id": "C2", "name": "Bob", "email": "b@test.com"},
        {"customer_id": "C3", "name": "Carol", "email": "c@test.com"},
    ]


# --- SchemaContract ---

def test_contract_validates_clean_rows():
    contract = SchemaContract(
        columns={"id": "str", "val": "float"},
        required_columns=["id"],
        not_null_columns=["id"],
        unique_columns=["id"],
    )
    rows = [{"id": "1", "val": 1.0}, {"id": "2", "val": 2.0}]
    errors = contract.validate(rows)
    assert errors == []


def test_contract_fails_on_missing_required_column():
    contract = SchemaContract(
        columns={"id": "str"},
        required_columns=["id", "name"],
    )
    rows = [{"id": "1"}]
    errors = contract.validate(rows)
    assert any("name" in e for e in errors)


def test_contract_fails_on_nulls():
    contract = SchemaContract(
        columns={"id": "str"},
        not_null_columns=["id"],
    )
    rows = [{"id": None}, {"id": "1"}]
    errors = contract.validate(rows)
    assert any("null" in e.lower() for e in errors)


def test_contract_fails_on_duplicates():
    contract = SchemaContract(
        columns={"id": "str"},
        unique_columns=["id"],
    )
    rows = [{"id": "1"}, {"id": "1"}]
    errors = contract.validate(rows)
    assert any("duplicate" in e.lower() for e in errors)


def test_contract_empty_rows_reports_required():
    contract = SchemaContract(
        columns={},
        required_columns=["id"],
    )
    errors = contract.validate([])
    assert len(errors) > 0


# --- TransformationModel ---

def test_model_starts_pending():
    m = TransformationModel("m1", ModelLayer.STAGING, MaterializationType.VIEW)
    assert m.status == ModelStatus.PENDING


def test_model_run_succeeds_with_clean_data():
    m = TransformationModel("m1", ModelLayer.STAGING, MaterializationType.VIEW)
    rows = _sample_rows()
    result = m.run(rows)
    assert m.status == ModelStatus.SUCCESS
    assert m.rows_written == len(rows)
    assert len(result) == len(rows)


def test_model_run_fails_with_schema_errors():
    contract = SchemaContract(
        columns={"order_id": "str"},
        not_null_columns=["order_id"],
    )
    m = TransformationModel("m1", ModelLayer.STAGING, MaterializationType.VIEW, schema_contract=contract)
    rows = [{"order_id": None}]
    result = m.run(rows)
    assert m.status == ModelStatus.ERROR
    assert result == []
    assert len(m.validation_errors) > 0


def test_model_incremental_filters_by_watermark():
    m = TransformationModel("m1", ModelLayer.MART, MaterializationType.INCREMENTAL)
    # First run: process all rows, watermark set to 1002
    m.run(_sample_rows(), incremental_key="created_at")
    assert m._last_watermark == 1002

    # Second run: only rows with created_at > 1002 should be processed
    new_rows = [{"order_id": "O4", "customer_id": "C4", "amount": 50.0, "created_at": 1003}]
    result = m.run(new_rows + _sample_rows(), incremental_key="created_at")
    assert len(result) == 1
    assert result[0]["order_id"] == "O4"


def test_model_reset_clears_state():
    m = TransformationModel("m1", ModelLayer.STAGING, MaterializationType.VIEW)
    m.run(_sample_rows())
    m.reset()
    assert m.status == ModelStatus.PENDING
    assert m.rows_written == 0


def test_model_to_dict_keys():
    m = TransformationModel("m1", ModelLayer.STAGING, MaterializationType.VIEW)
    d = m.to_dict()
    assert "model_id" in d
    assert "layer" in d
    assert "materialization" in d
    assert "status" in d


# --- TransformationDAG ---

def test_dag_run_all_succeeds():
    dag = build_three_layer_dag("test_dag")
    data = {
        "stg_orders": _sample_rows(),
        "stg_customers": _customer_rows(),
        "int_order_summary": _sample_rows(),
        "mart_revenue": _sample_rows(),
    }
    results = dag.run_all(data)
    assert results["stg_orders"] == ModelStatus.SUCCESS.value
    assert results["mart_revenue"] == ModelStatus.SUCCESS.value


def test_dag_upstream_failure_cascades():
    dag = build_three_layer_dag("test_dag")
    # Provide bad data for stg_orders to trigger schema failure
    bad_rows = [{"order_id": None, "customer_id": "C1", "amount": 100.0}]
    data = {
        "stg_orders": bad_rows,
        "stg_customers": _customer_rows(),
        "int_order_summary": [],
        "mart_revenue": [],
    }
    results = dag.run_all(data)
    assert results["stg_orders"] == ModelStatus.ERROR.value
    # int_order_summary and mart_revenue depend on stg_orders → should be skipped
    assert results["int_order_summary"] == ModelStatus.SKIPPED.value


def test_dag_coverage_pct_all_success():
    dag = build_three_layer_dag("test_dag")
    data = {
        "stg_orders": _sample_rows(),
        "stg_customers": _customer_rows(),
        "int_order_summary": _sample_rows(),
        "mart_revenue": _sample_rows(),
    }
    dag.run_all(data)
    assert dag.coverage_pct() == 100.0


def test_dag_models_by_layer():
    dag = build_three_layer_dag("test_dag")
    staging = dag.models_by_layer(ModelLayer.STAGING)
    assert len(staging) == 2


def test_dag_get_model_returns_correct():
    dag = build_three_layer_dag("test_dag")
    m = dag.get_model("stg_orders")
    assert m is not None
    assert m.layer == ModelLayer.STAGING


def test_dag_summary_keys():
    dag = build_three_layer_dag("test_dag")
    s = dag.summary()
    assert "total_models" in s
    assert "coverage_pct" in s
    assert "by_status" in s


def test_dag_failed_models_empty_on_success():
    dag = build_three_layer_dag("test_dag")
    data = {
        "stg_orders": _sample_rows(),
        "stg_customers": _customer_rows(),
        "int_order_summary": _sample_rows(),
        "mart_revenue": _sample_rows(),
    }
    dag.run_all(data)
    assert dag.failed_models() == []


def test_three_layer_dag_has_four_models():
    dag = build_three_layer_dag("test")
    assert len(dag.models) == 4
