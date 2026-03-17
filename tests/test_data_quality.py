"""Tests for the data quality and observability module."""
import time
import pytest
from src.data_quality import (
    DataQualityEngine,
    FreshnessSLO,
    FreshnessStatus,
    QualityCheck,
    CheckStatus,
    AlertSeverity,
)


def _rows_with_nulls():
    return [
        {"id": "1", "value": 100},
        {"id": None, "value": 200},
    ]


def _rows_with_duplicates():
    return [
        {"id": "1", "value": 100},
        {"id": "1", "value": 200},
    ]


def _clean_rows():
    return [
        {"id": "1", "value": 100},
        {"id": "2", "value": 200},
        {"id": "3", "value": 300},
    ]


# --- FreshnessSLO ---

def test_freshness_unknown_when_never_updated():
    slo = FreshnessSLO("model_a", warn_after_minutes=30, error_after_minutes=60)
    assert slo.check() == FreshnessStatus.UNKNOWN


def test_freshness_fresh_when_recently_loaded():
    slo = FreshnessSLO("model_a", warn_after_minutes=30, error_after_minutes=60)
    slo.update(time.time())
    assert slo.check() == FreshnessStatus.FRESH


def test_freshness_warn_when_stale():
    slo = FreshnessSLO("model_a", warn_after_minutes=0, error_after_minutes=60)
    slo.update(time.time() - 120)  # 2 minutes ago
    assert slo.check() in (FreshnessStatus.WARN, FreshnessStatus.ERROR)


def test_freshness_error_when_very_stale():
    slo = FreshnessSLO("model_a", warn_after_minutes=1, error_after_minutes=2)
    slo.update(time.time() - 200)  # over 3 minutes ago
    assert slo.check() == FreshnessStatus.ERROR


def test_freshness_age_minutes_none_when_not_loaded():
    slo = FreshnessSLO("model_a", warn_after_minutes=30, error_after_minutes=60)
    assert slo.age_minutes() is None


def test_freshness_age_minutes_positive_after_update():
    slo = FreshnessSLO("model_a", warn_after_minutes=30, error_after_minutes=60)
    slo.update(time.time() - 60)
    assert slo.age_minutes() > 0


def test_freshness_to_dict_keys():
    slo = FreshnessSLO("model_a", warn_after_minutes=30, error_after_minutes=60)
    d = slo.to_dict()
    assert "model_id" in d
    assert "freshness_status" in d


# --- DataQualityEngine: row count ---

def test_row_count_passes():
    engine = DataQualityEngine()
    check = engine.assert_row_count("c1", "model_a", actual=100, min_rows=10)
    assert check.status == CheckStatus.PASS


def test_row_count_fails_below_minimum():
    engine = DataQualityEngine()
    check = engine.assert_row_count("c1", "model_a", actual=2, min_rows=10)
    assert check.status == CheckStatus.FAIL
    assert len(engine.open_alerts()) == 1


def test_row_count_warns_above_maximum():
    engine = DataQualityEngine()
    check = engine.assert_row_count("c1", "model_a", actual=1000, min_rows=0, max_rows=500)
    assert check.status == CheckStatus.WARN


# --- DataQualityEngine: not-null ---

def test_not_null_passes_on_clean_data():
    engine = DataQualityEngine()
    check = engine.assert_not_null("c2", "model_b", "id", _clean_rows())
    assert check.status == CheckStatus.PASS


def test_not_null_fails_with_nulls():
    engine = DataQualityEngine()
    check = engine.assert_not_null("c2", "model_b", "id", _rows_with_nulls())
    assert check.status == CheckStatus.FAIL
    assert len(engine.open_alerts()) > 0


# --- DataQualityEngine: unique ---

def test_unique_passes_on_clean_data():
    engine = DataQualityEngine()
    check = engine.assert_unique("c3", "model_c", "id", _clean_rows())
    assert check.status == CheckStatus.PASS


def test_unique_fails_with_duplicates():
    engine = DataQualityEngine()
    check = engine.assert_unique("c3", "model_c", "id", _rows_with_duplicates())
    assert check.status == CheckStatus.FAIL


# --- Alert management ---

def test_alerts_accumulate():
    engine = DataQualityEngine()
    engine.assert_row_count("c1", "model_a", actual=0, min_rows=10)
    engine.assert_not_null("c2", "model_b", "id", _rows_with_nulls())
    assert len(engine.open_alerts()) == 2


def test_resolve_alert():
    engine = DataQualityEngine()
    engine.assert_row_count("c1", "model_a", actual=0, min_rows=10)
    alert = engine.open_alerts()[0]
    engine.resolve_alert(alert.alert_id)
    assert len(engine.open_alerts()) == 0


def test_resolve_unknown_alert_returns_false():
    engine = DataQualityEngine()
    assert engine.resolve_alert("ALT-9999") is False


def test_critical_alert_count():
    engine = DataQualityEngine()
    engine._raise_alert("m1", AlertSeverity.CRITICAL, "critical problem")
    engine._raise_alert("m1", AlertSeverity.HIGH, "high problem")
    assert engine.critical_alert_count() == 1


# --- SLO integration ---

def test_engine_registers_and_checks_freshness():
    engine = DataQualityEngine()
    slo = FreshnessSLO("model_x", warn_after_minutes=30, error_after_minutes=60)
    engine.register_slo(slo)
    engine.update_freshness("model_x")
    assert engine.check_freshness("model_x") == FreshnessStatus.FRESH


def test_engine_unknown_slo_returns_unknown():
    engine = DataQualityEngine()
    assert engine.check_freshness("nonexistent") == FreshnessStatus.UNKNOWN


# --- Summary ---

def test_quality_summary_keys():
    engine = DataQualityEngine()
    s = engine.quality_summary()
    assert "total_checks" in s
    assert "passed" in s
    assert "failed" in s
    assert "pass_rate_pct" in s
    assert "open_alerts" in s


def test_quality_summary_pass_rate_100_with_clean_data():
    engine = DataQualityEngine()
    engine.assert_not_null("c1", "m1", "id", _clean_rows())
    engine.assert_unique("c2", "m1", "id", _clean_rows())
    s = engine.quality_summary()
    assert s["pass_rate_pct"] == 100.0
