"""
dbt-style transformation engine.

Simulates idempotent, incremental, DAG-based transformation patterns
as used in dbt + Snowflake/BigQuery production deployments at YLD client sites.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class MaterializationType(str, Enum):
    TABLE = "table"
    VIEW = "view"
    INCREMENTAL = "incremental"
    EPHEMERAL = "ephemeral"


class ModelStatus(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCESS = "success"
    ERROR = "error"
    SKIPPED = "skipped"


class ModelLayer(str, Enum):
    STAGING = "staging"
    INTERMEDIATE = "intermediate"
    MART = "mart"


@dataclass
class SchemaContract:
    """Defines expected columns and their types for a model."""

    columns: Dict[str, str]  # column_name -> expected_type
    required_columns: List[str] = field(default_factory=list)
    not_null_columns: List[str] = field(default_factory=list)
    unique_columns: List[str] = field(default_factory=list)

    def validate(self, rows: List[Dict[str, Any]]) -> List[str]:
        """Returns list of validation errors (empty = passed)."""
        errors = []
        if not rows:
            for col in self.required_columns:
                errors.append(f"Required column '{col}' missing — empty dataset")
            return errors

        actual_cols = set(rows[0].keys())

        # Required column presence
        for col in self.required_columns:
            if col not in actual_cols:
                errors.append(f"Required column '{col}' missing from data")

        # Not-null assertions
        for col in self.not_null_columns:
            if col in actual_cols:
                nulls = sum(1 for row in rows if row.get(col) is None)
                if nulls > 0:
                    errors.append(f"Not-null assertion failed on '{col}': {nulls} null(s) found")

        # Unique assertions
        for col in self.unique_columns:
            if col in actual_cols:
                values = [row.get(col) for row in rows if row.get(col) is not None]
                if len(values) != len(set(values)):
                    errors.append(f"Unique assertion failed on '{col}': duplicates detected")

        return errors


@dataclass
class TransformationModel:
    """A single dbt-style transformation model."""

    model_id: str
    layer: ModelLayer
    materialization: MaterializationType
    schema_contract: Optional[SchemaContract] = None
    upstream_ids: List[str] = field(default_factory=list)
    status: ModelStatus = ModelStatus.PENDING
    rows_written: int = 0
    rows_read: int = 0
    validation_errors: List[str] = field(default_factory=list)
    _is_incremental: bool = False
    _last_watermark: Optional[Any] = None

    def run(self, input_rows: List[Dict[str, Any]], incremental_key: Optional[str] = None) -> List[Dict[str, Any]]:
        """Execute the transformation with optional incremental filtering."""
        self.status = ModelStatus.RUNNING

        # Incremental filtering: only process rows newer than watermark
        if self.materialization == MaterializationType.INCREMENTAL and incremental_key and self._last_watermark:
            input_rows = [
                r for r in input_rows
                if r.get(incremental_key, 0) > self._last_watermark
            ]
            self._is_incremental = True

        self.rows_read = len(input_rows)

        # Schema contract validation
        if self.schema_contract:
            self.validation_errors = self.schema_contract.validate(input_rows)
            if self.validation_errors:
                self.status = ModelStatus.ERROR
                return []

        # Simulate idempotent transformation: apply basic cleaning
        output = []
        for row in input_rows:
            cleaned = {k: (v.strip() if isinstance(v, str) else v) for k, v in row.items()}
            output.append(cleaned)

        self.rows_written = len(output)

        # Update watermark for next incremental run
        if incremental_key and output:
            vals = [r.get(incremental_key) for r in output if r.get(incremental_key) is not None]
            if vals:
                self._last_watermark = max(vals)

        self.status = ModelStatus.SUCCESS
        return output

    def reset(self) -> None:
        """Reset to pending state (supports idempotent re-runs)."""
        self.status = ModelStatus.PENDING
        self.rows_written = 0
        self.rows_read = 0
        self.validation_errors = []

    def to_dict(self) -> dict:
        return {
            "model_id": self.model_id,
            "layer": self.layer.value,
            "materialization": self.materialization.value,
            "status": self.status.value,
            "rows_read": self.rows_read,
            "rows_written": self.rows_written,
            "is_incremental_run": self._is_incremental,
            "validation_errors": self.validation_errors,
            "last_watermark": self._last_watermark,
        }


class TransformationDAG:
    """Orchestrates a set of models in dependency order."""

    def __init__(self, dag_id: str) -> None:
        self.dag_id = dag_id
        self._models: Dict[str, TransformationModel] = {}

    def add_model(self, model: TransformationModel) -> None:
        self._models[model.model_id] = model

    def get_model(self, model_id: str) -> Optional[TransformationModel]:
        return self._models.get(model_id)

    @property
    def models(self) -> List[TransformationModel]:
        return list(self._models.values())

    def models_by_layer(self, layer: ModelLayer) -> List[TransformationModel]:
        return [m for m in self._models.values() if m.layer == layer]

    def _upstreams_ok(self, model: TransformationModel) -> bool:
        return all(
            self._models[uid].status == ModelStatus.SUCCESS
            for uid in model.upstream_ids
            if uid in self._models
        )

    def run_all(self, data_by_model: Dict[str, List[Dict[str, Any]]]) -> Dict[str, str]:
        """Run all models in topological order. Returns {model_id: status}."""
        max_rounds = len(self._models) + 1
        for _ in range(max_rounds):
            all_settled = True
            for model_id, model in self._models.items():
                if model.status != ModelStatus.PENDING:
                    continue
                all_settled = False

                # Check for upstream failures
                if any(
                    self._models[uid].status in (ModelStatus.ERROR, ModelStatus.SKIPPED)
                    for uid in model.upstream_ids
                    if uid in self._models
                ):
                    model.status = ModelStatus.SKIPPED
                    continue

                if not self._upstreams_ok(model):
                    continue

                rows = data_by_model.get(model_id, [])
                model.run(rows)

            if all_settled:
                break

        return {mid: m.status.value for mid, m in self._models.items()}

    def coverage_pct(self) -> float:
        """Returns % of models that succeeded."""
        total = len(self._models)
        if not total:
            return 0.0
        succeeded = sum(1 for m in self._models.values() if m.status == ModelStatus.SUCCESS)
        return round(succeeded / total * 100, 1)

    def failed_models(self) -> List[str]:
        return [mid for mid, m in self._models.items() if m.status == ModelStatus.ERROR]

    def summary(self) -> dict:
        return {
            "dag_id": self.dag_id,
            "total_models": len(self._models),
            "by_status": {
                s.value: sum(1 for m in self._models.values() if m.status == s)
                for s in ModelStatus
            },
            "coverage_pct": self.coverage_pct(),
            "failed_models": self.failed_models(),
        }


def build_three_layer_dag(dag_id: str) -> TransformationDAG:
    """Build a standard staging → intermediate → mart DAG."""
    dag = TransformationDAG(dag_id=dag_id)

    stg_orders = TransformationModel(
        model_id="stg_orders",
        layer=ModelLayer.STAGING,
        materialization=MaterializationType.VIEW,
        schema_contract=SchemaContract(
            columns={"order_id": "str", "customer_id": "str", "amount": "float", "created_at": "int"},
            required_columns=["order_id", "customer_id", "amount"],
            not_null_columns=["order_id", "amount"],
            unique_columns=["order_id"],
        ),
    )

    stg_customers = TransformationModel(
        model_id="stg_customers",
        layer=ModelLayer.STAGING,
        materialization=MaterializationType.VIEW,
        schema_contract=SchemaContract(
            columns={"customer_id": "str", "name": "str", "email": "str"},
            required_columns=["customer_id", "name"],
            not_null_columns=["customer_id"],
            unique_columns=["customer_id"],
        ),
    )

    int_order_summary = TransformationModel(
        model_id="int_order_summary",
        layer=ModelLayer.INTERMEDIATE,
        materialization=MaterializationType.TABLE,
        upstream_ids=["stg_orders", "stg_customers"],
    )

    mart_revenue = TransformationModel(
        model_id="mart_revenue",
        layer=ModelLayer.MART,
        materialization=MaterializationType.INCREMENTAL,
        upstream_ids=["int_order_summary"],
    )

    dag.add_model(stg_orders)
    dag.add_model(stg_customers)
    dag.add_model(int_order_summary)
    dag.add_model(mart_revenue)
    return dag
