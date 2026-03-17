"""Tests for the data governance module."""
import pytest
from src.governance import (
    CatalogueEntry,
    LineageGraph,
    AccessPolicy,
    AccessRole,
    CostOptimizer,
    GovernanceRegistry,
    SensitivityLevel,
)


def _make_entry(asset_id: str, sensitivity: SensitivityLevel = SensitivityLevel.INTERNAL) -> CatalogueEntry:
    return CatalogueEntry(
        asset_id=asset_id,
        asset_type="table",
        description=f"Test table {asset_id}",
        owner="data-team",
        sensitivity=sensitivity,
    )


# --- CatalogueEntry ---

def test_entry_not_sensitive_for_public():
    e = _make_entry("t1", SensitivityLevel.PUBLIC)
    assert not e.is_sensitive()


def test_entry_sensitive_for_restricted():
    e = _make_entry("t1", SensitivityLevel.RESTRICTED)
    assert e.is_sensitive()


def test_entry_sensitive_for_confidential():
    e = _make_entry("t1", SensitivityLevel.CONFIDENTIAL)
    assert e.is_sensitive()


def test_entry_add_column():
    e = _make_entry("t1")
    e.add_column("user_id", "Primary key")
    assert "user_id" in e.columns


def test_entry_add_tag():
    e = _make_entry("t1")
    e.add_tag("pii")
    assert "pii" in e.tags


def test_entry_add_tag_no_duplicates():
    e = _make_entry("t1")
    e.add_tag("pii")
    e.add_tag("pii")
    assert e.tags.count("pii") == 1


def test_entry_to_dict_keys():
    e = _make_entry("t1")
    d = e.to_dict()
    assert "asset_id" in d
    assert "sensitivity" in d
    assert "is_sensitive" in d


# --- LineageGraph ---

def test_lineage_upstream_of():
    g = LineageGraph()
    g.add_edge("raw_orders", "stg_orders")
    g.add_edge("stg_orders", "int_orders")
    assert "raw_orders" in g.upstream_of("stg_orders")


def test_lineage_downstream_of():
    g = LineageGraph()
    g.add_edge("stg_orders", "int_orders")
    g.add_edge("int_orders", "mart_revenue")
    assert "mart_revenue" in g.downstream_of("int_orders")


def test_lineage_full_upstream():
    g = LineageGraph()
    g.add_edge("raw", "stg")
    g.add_edge("stg", "int_model")
    g.add_edge("int_model", "mart")
    upstream = g.full_upstream("mart")
    assert "raw" in upstream
    assert "stg" in upstream


def test_lineage_full_downstream():
    g = LineageGraph()
    g.add_edge("stg", "int_model")
    g.add_edge("int_model", "mart1")
    g.add_edge("int_model", "mart2")
    downstream = g.full_downstream("stg")
    assert "mart1" in downstream
    assert "mart2" in downstream


def test_lineage_impact_analysis():
    g = LineageGraph()
    g.add_edge("stg", "int_model")
    g.add_edge("int_model", "mart")
    impact = g.impact_analysis("stg")
    assert impact["impact_count"] == 2


def test_lineage_no_upstream():
    g = LineageGraph()
    assert g.upstream_of("raw") == []


# --- AccessPolicy ---

def test_access_policy_grants():
    policy = AccessPolicy("t1", allowed_roles=[AccessRole.ENGINEER])
    assert policy.can_access(AccessRole.ENGINEER)
    assert not policy.can_access(AccessRole.ANALYST)


def test_access_policy_grant_role():
    policy = AccessPolicy("t1", allowed_roles=[AccessRole.ENGINEER])
    policy.grant(AccessRole.ANALYST)
    assert policy.can_access(AccessRole.ANALYST)


def test_access_policy_revoke_role():
    policy = AccessPolicy("t1", allowed_roles=[AccessRole.ENGINEER, AccessRole.ANALYST])
    policy.revoke(AccessRole.ANALYST)
    assert not policy.can_access(AccessRole.ANALYST)


def test_access_policy_deny_user():
    policy = AccessPolicy("t1", allowed_roles=[AccessRole.ENGINEER])
    policy.deny_user("bad_actor")
    assert not policy.can_access(AccessRole.ENGINEER, user="bad_actor")
    assert policy.can_access(AccessRole.ENGINEER, user="good_user")


# --- CostOptimizer ---

def test_cost_optimizer_records_query():
    opt = CostOptimizer(monthly_budget_usd=1000.0)
    rec = opt.record_query("model_a", "client_x", cost_usd=5.0, bytes_processed=1_000_000_000, slot_ms=5000)
    assert rec.query_id.startswith("QRY-")
    assert opt.total_cost_usd() == 5.0


def test_cost_by_client():
    opt = CostOptimizer()
    opt.record_query("m1", "acme", 10.0, 1_000_000, 1000)
    opt.record_query("m2", "globex", 20.0, 2_000_000, 2000)
    opt.record_query("m3", "acme", 5.0, 500_000, 500)
    by_client = opt.cost_by_client()
    assert by_client["acme"] == pytest.approx(15.0)
    assert by_client["globex"] == pytest.approx(20.0)


def test_cost_by_model():
    opt = CostOptimizer()
    opt.record_query("mart_revenue", "acme", 30.0, 1_000_000, 1000)
    by_model = opt.cost_by_model()
    assert "mart_revenue" in by_model


def test_budget_exceeded():
    opt = CostOptimizer(monthly_budget_usd=10.0)
    opt.record_query("m1", "acme", 15.0, 1_000_000, 1000)
    assert opt.budget_exceeded() is True


def test_budget_not_exceeded():
    opt = CostOptimizer(monthly_budget_usd=100.0)
    opt.record_query("m1", "acme", 5.0, 1_000_000, 1000)
    assert opt.budget_exceeded() is False


def test_optimisation_candidates():
    opt = CostOptimizer()
    opt.record_query("expensive_model", "acme", 200.0, 1_000_000, 1000)
    opt.record_query("cheap_model", "acme", 1.0, 100_000, 100)
    candidates = opt.optimisation_candidates(cost_threshold_usd=50.0)
    assert "expensive_model" in candidates
    assert "cheap_model" not in candidates


def test_top_expensive_models():
    opt = CostOptimizer()
    opt.record_query("m1", "a", 100.0, 1_000_000, 1000)
    opt.record_query("m2", "a", 50.0, 500_000, 500)
    opt.record_query("m3", "a", 200.0, 2_000_000, 2000)
    top = opt.top_expensive_models(n=2)
    assert len(top) == 2
    assert top[0]["model_id"] == "m3"


# --- GovernanceRegistry ---

def test_registry_register_and_get_asset():
    reg = GovernanceRegistry()
    e = _make_entry("orders_table")
    reg.register_asset(e)
    assert reg.get_asset("orders_table") is not None


def test_registry_auto_policy_public_grants_analyst():
    reg = GovernanceRegistry()
    reg.register_asset(_make_entry("pub_table", SensitivityLevel.PUBLIC))
    assert reg.check_access("pub_table", AccessRole.ANALYST)


def test_registry_sensitive_asset_denies_analyst():
    reg = GovernanceRegistry()
    reg.register_asset(_make_entry("restricted_table", SensitivityLevel.RESTRICTED))
    assert not reg.check_access("restricted_table", AccessRole.ANALYST)
    assert reg.check_access("restricted_table", AccessRole.ENGINEER)


def test_registry_sensitive_assets_list():
    reg = GovernanceRegistry()
    reg.register_asset(_make_entry("pub", SensitivityLevel.PUBLIC))
    reg.register_asset(_make_entry("pii_table", SensitivityLevel.RESTRICTED))
    sensitive = reg.sensitive_assets()
    assert len(sensitive) == 1
    assert sensitive[0].asset_id == "pii_table"


def test_registry_assets_by_tag():
    reg = GovernanceRegistry()
    e = _make_entry("tagged_table")
    e.add_tag("finance")
    reg.register_asset(e)
    reg.register_asset(_make_entry("untagged"))
    finance_assets = reg.assets_by_tag("finance")
    assert len(finance_assets) == 1


def test_registry_governance_summary_keys():
    reg = GovernanceRegistry()
    reg.register_asset(_make_entry("t1"))
    s = reg.governance_summary()
    assert "total_assets" in s
    assert "sensitive_assets" in s
    assert "lineage_edges" in s
    assert "budget_utilisation_pct" in s
