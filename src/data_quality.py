"""
Data quality and observability module.

Simulates data quality contracts, freshness SLOs, row-count assertions,
and anomaly alerting as used in production data platform deployments.
"""
from __future__ import annotations

import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Dict, List, Optional


class CheckStatus(str, Enum):
    PASS = "pass"
    FAIL = "fail"
    WARN = "warn"
    SKIPPED = "skipped"


class AlertSeverity(str, Enum):
    CRITICAL = "critical"
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"


class FreshnessStatus(str, Enum):
    FRESH = "fresh"
    WARN = "warn"
    ERROR = "error"
    UNKNOWN = "unknown"


# ─── Quality Checks ───────────────────────────────────────────────────────────

@dataclass
class QualityCheck:
    """A single data quality assertion."""

    check_id: str
    model_id: str
    check_type: str  # not_null, unique, row_count, freshness, custom
    description: str
    status: CheckStatus = CheckStatus.SKIPPED
    actual_value: Optional[Any] = None
    expected_value: Optional[Any] = None
    failure_reason: Optional[str] = None

    def pass_check(self, actual: Any = None) -> None:
        self.status = CheckStatus.PASS
        self.actual_value = actual

    def fail_check(self, actual: Any, reason: str) -> None:
        self.status = CheckStatus.FAIL
        self.actual_value = actual
        self.failure_reason = reason

    def warn_check(self, actual: Any, reason: str) -> None:
        self.status = CheckStatus.WARN
        self.actual_value = actual
        self.failure_reason = reason

    def to_dict(self) -> dict:
        return {
            "check_id": self.check_id,
            "model_id": self.model_id,
            "check_type": self.check_type,
            "status": self.status.value,
            "actual_value": self.actual_value,
            "expected_value": self.expected_value,
            "failure_reason": self.failure_reason,
        }


# ─── Freshness SLO ────────────────────────────────────────────────────────────

@dataclass
class FreshnessSLO:
    """Tracks data freshness against a target SLO."""

    model_id: str
    warn_after_minutes: int
    error_after_minutes: int
    last_loaded_ts: Optional[float] = None

    def update(self, loaded_at: float) -> None:
        self.last_loaded_ts = loaded_at

    def check(self) -> FreshnessStatus:
        if self.last_loaded_ts is None:
            return FreshnessStatus.UNKNOWN
        age_minutes = (time.time() - self.last_loaded_ts) / 60
        if age_minutes > self.error_after_minutes:
            return FreshnessStatus.ERROR
        if age_minutes > self.warn_after_minutes:
            return FreshnessStatus.WARN
        return FreshnessStatus.FRESH

    def age_minutes(self) -> Optional[float]:
        if self.last_loaded_ts is None:
            return None
        return round((time.time() - self.last_loaded_ts) / 60, 2)

    def to_dict(self) -> dict:
        return {
            "model_id": self.model_id,
            "warn_after_minutes": self.warn_after_minutes,
            "error_after_minutes": self.error_after_minutes,
            "freshness_status": self.check().value,
            "age_minutes": self.age_minutes(),
        }


# ─── Alert ────────────────────────────────────────────────────────────────────

@dataclass
class DataAlert:
    """An alert raised by a failed quality check or SLO breach."""

    alert_id: str
    model_id: str
    severity: AlertSeverity
    message: str
    check_id: Optional[str] = None
    raised_at: float = field(default_factory=time.time)
    resolved: bool = False

    def resolve(self) -> None:
        self.resolved = True

    def to_dict(self) -> dict:
        return {
            "alert_id": self.alert_id,
            "model_id": self.model_id,
            "severity": self.severity.value,
            "message": self.message,
            "check_id": self.check_id,
            "resolved": self.resolved,
        }


# ─── DataQualityEngine ────────────────────────────────────────────────────────

class DataQualityEngine:
    """Runs quality checks, evaluates SLOs, and raises alerts."""

    def __init__(self) -> None:
        self._checks: Dict[str, QualityCheck] = {}
        self._slos: Dict[str, FreshnessSLO] = {}
        self._alerts: List[DataAlert] = []
        self._alert_counter: int = 0

    # --- Check management ---

    def add_check(self, check: QualityCheck) -> None:
        self._checks[check.check_id] = check

    def get_check(self, check_id: str) -> Optional[QualityCheck]:
        return self._checks.get(check_id)

    def checks_for_model(self, model_id: str) -> List[QualityCheck]:
        return [c for c in self._checks.values() if c.model_id == model_id]

    # --- SLO management ---

    def register_slo(self, slo: FreshnessSLO) -> None:
        self._slos[slo.model_id] = slo

    def update_freshness(self, model_id: str, loaded_at: Optional[float] = None) -> None:
        if model_id in self._slos:
            self._slos[model_id].update(loaded_at or time.time())

    def check_freshness(self, model_id: str) -> FreshnessStatus:
        if model_id not in self._slos:
            return FreshnessStatus.UNKNOWN
        return self._slos[model_id].check()

    # --- Row count assertion ---

    def assert_row_count(self, check_id: str, model_id: str, actual: int, min_rows: int, max_rows: Optional[int] = None) -> QualityCheck:
        check = QualityCheck(
            check_id=check_id,
            model_id=model_id,
            check_type="row_count",
            description=f"Row count between {min_rows} and {max_rows or '∞'}",
            expected_value={"min": min_rows, "max": max_rows},
        )
        self.add_check(check)

        if actual < min_rows:
            check.fail_check(actual, f"Row count {actual} below minimum {min_rows}")
            self._raise_alert(model_id, AlertSeverity.HIGH, f"Row count too low: {actual} < {min_rows}", check_id)
        elif max_rows is not None and actual > max_rows:
            check.warn_check(actual, f"Row count {actual} above expected maximum {max_rows}")
        else:
            check.pass_check(actual)

        return check

    # --- Not-null assertion ---

    def assert_not_null(self, check_id: str, model_id: str, column: str, rows: List[dict]) -> QualityCheck:
        check = QualityCheck(
            check_id=check_id,
            model_id=model_id,
            check_type="not_null",
            description=f"Column '{column}' has no nulls",
            expected_value=0,
        )
        self.add_check(check)

        null_count = sum(1 for r in rows if r.get(column) is None)
        if null_count > 0:
            check.fail_check(null_count, f"{null_count} null(s) in column '{column}'")
            self._raise_alert(model_id, AlertSeverity.MEDIUM, f"Null values in {column}: {null_count}", check_id)
        else:
            check.pass_check(0)

        return check

    # --- Unique assertion ---

    def assert_unique(self, check_id: str, model_id: str, column: str, rows: List[dict]) -> QualityCheck:
        check = QualityCheck(
            check_id=check_id,
            model_id=model_id,
            check_type="unique",
            description=f"Column '{column}' has unique values",
        )
        self.add_check(check)

        values = [r.get(column) for r in rows if r.get(column) is not None]
        duplicates = len(values) - len(set(values))
        if duplicates > 0:
            check.fail_check(duplicates, f"{duplicates} duplicate(s) in column '{column}'")
            self._raise_alert(model_id, AlertSeverity.HIGH, f"Duplicates in {column}: {duplicates}", check_id)
        else:
            check.pass_check(0)

        return check

    # --- Alert management ---

    def _raise_alert(self, model_id: str, severity: AlertSeverity, message: str, check_id: Optional[str] = None) -> DataAlert:
        self._alert_counter += 1
        alert = DataAlert(
            alert_id=f"ALT-{self._alert_counter:04d}",
            model_id=model_id,
            severity=severity,
            message=message,
            check_id=check_id,
        )
        self._alerts.append(alert)
        return alert

    def open_alerts(self) -> List[DataAlert]:
        return [a for a in self._alerts if not a.resolved]

    def resolve_alert(self, alert_id: str) -> bool:
        for alert in self._alerts:
            if alert.alert_id == alert_id:
                alert.resolve()
                return True
        return False

    def critical_alert_count(self) -> int:
        return sum(1 for a in self._alerts if a.severity == AlertSeverity.CRITICAL and not a.resolved)

    # --- Summary ---

    def quality_summary(self) -> dict:
        total = len(self._checks)
        passed = sum(1 for c in self._checks.values() if c.status == CheckStatus.PASS)
        failed = sum(1 for c in self._checks.values() if c.status == CheckStatus.FAIL)
        warned = sum(1 for c in self._checks.values() if c.status == CheckStatus.WARN)
        return {
            "total_checks": total,
            "passed": passed,
            "failed": failed,
            "warned": warned,
            "pass_rate_pct": round(passed / total * 100, 1) if total else 0.0,
            "open_alerts": len(self.open_alerts()),
            "critical_alerts": self.critical_alert_count(),
            "slos_monitored": len(self._slos),
        }
