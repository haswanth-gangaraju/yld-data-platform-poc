"""
Data governance module.

Simulates data lineage tracking, cataloguing, sensitive data classification,
access control, and cost attribution as used in enterprise data platforms.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from typing import Dict, List, Optional, Set


class SensitivityLevel(str, Enum):
    PUBLIC = "public"
    INTERNAL = "internal"
    CONFIDENTIAL = "confidential"
    RESTRICTED = "restricted"  # PII / financial


class AccessRole(str, Enum):
    ANALYST = "analyst"
    ENGINEER = "engineer"
    ADMIN = "admin"
    EXTERNAL = "external"


# ─── Data Catalogue ───────────────────────────────────────────────────────────

@dataclass
class CatalogueEntry:
    """Metadata entry for a data asset in the catalogue."""

    asset_id: str
    asset_type: str  # table, view, model, source
    description: str
    owner: str
    sensitivity: SensitivityLevel
    tags: List[str] = field(default_factory=list)
    columns: Dict[str, str] = field(default_factory=dict)  # name -> description
    row_count_estimate: Optional[int] = None

    def is_sensitive(self) -> bool:
        return self.sensitivity in (SensitivityLevel.CONFIDENTIAL, SensitivityLevel.RESTRICTED)

    def add_column(self, name: str, description: str) -> None:
        self.columns[name] = description

    def add_tag(self, tag: str) -> None:
        if tag not in self.tags:
            self.tags.append(tag)

    def to_dict(self) -> dict:
        return {
            "asset_id": self.asset_id,
            "asset_type": self.asset_type,
            "description": self.description,
            "owner": self.owner,
            "sensitivity": self.sensitivity.value,
            "tags": self.tags,
            "columns": self.columns,
            "row_count_estimate": self.row_count_estimate,
            "is_sensitive": self.is_sensitive(),
        }


# ─── Lineage Tracking ─────────────────────────────────────────────────────────

@dataclass
class LineageEdge:
    """A directed dependency between two data assets."""

    source_id: str
    target_id: str
    transformation: str = "select"

    def to_dict(self) -> dict:
        return {
            "source": self.source_id,
            "target": self.target_id,
            "transformation": self.transformation,
        }


class LineageGraph:
    """Tracks upstream/downstream lineage for data assets."""

    def __init__(self) -> None:
        self._edges: List[LineageEdge] = []

    def add_edge(self, source_id: str, target_id: str, transformation: str = "select") -> None:
        self._edges.append(LineageEdge(source_id, target_id, transformation))

    def upstream_of(self, asset_id: str) -> List[str]:
        """Return all direct upstream assets."""
        return [e.source_id for e in self._edges if e.target_id == asset_id]

    def downstream_of(self, asset_id: str) -> List[str]:
        """Return all direct downstream assets."""
        return [e.target_id for e in self._edges if e.source_id == asset_id]

    def full_upstream(self, asset_id: str, visited: Optional[Set[str]] = None) -> List[str]:
        """Return all transitive upstream assets (recursive)."""
        if visited is None:
            visited = set()
        result = []
        for source in self.upstream_of(asset_id):
            if source not in visited:
                visited.add(source)
                result.append(source)
                result.extend(self.full_upstream(source, visited))
        return result

    def full_downstream(self, asset_id: str, visited: Optional[Set[str]] = None) -> List[str]:
        """Return all transitive downstream assets (recursive)."""
        if visited is None:
            visited = set()
        result = []
        for target in self.downstream_of(asset_id):
            if target not in visited:
                visited.add(target)
                result.append(target)
                result.extend(self.full_downstream(target, visited))
        return result

    def impact_analysis(self, asset_id: str) -> dict:
        """Show what breaks if this asset changes."""
        return {
            "asset_id": asset_id,
            "direct_downstream": self.downstream_of(asset_id),
            "all_downstream": self.full_downstream(asset_id),
            "impact_count": len(self.full_downstream(asset_id)),
        }

    def edges(self) -> List[dict]:
        return [e.to_dict() for e in self._edges]


# ─── Access Control ───────────────────────────────────────────────────────────

@dataclass
class AccessPolicy:
    """Defines which roles can access a data asset."""

    asset_id: str
    allowed_roles: List[AccessRole] = field(default_factory=list)
    denied_users: List[str] = field(default_factory=list)

    def can_access(self, role: AccessRole, user: str = "") -> bool:
        if user in self.denied_users:
            return False
        return role in self.allowed_roles

    def grant(self, role: AccessRole) -> None:
        if role not in self.allowed_roles:
            self.allowed_roles.append(role)

    def revoke(self, role: AccessRole) -> None:
        if role in self.allowed_roles:
            self.allowed_roles.remove(role)

    def deny_user(self, user: str) -> None:
        if user not in self.denied_users:
            self.denied_users.append(user)


# ─── Cost Attribution ─────────────────────────────────────────────────────────

@dataclass
class QueryCostRecord:
    """Records compute cost for a query or pipeline run."""

    query_id: str
    model_id: str
    client: str
    cost_usd: float
    bytes_processed: int
    slot_ms: int

    def to_dict(self) -> dict:
        return {
            "query_id": self.query_id,
            "model_id": self.model_id,
            "client": self.client,
            "cost_usd": self.cost_usd,
            "bytes_processed_gb": round(self.bytes_processed / 1e9, 4),
            "slot_ms": self.slot_ms,
        }


class CostOptimizer:
    """Tracks warehouse spend and identifies optimisation opportunities."""

    def __init__(self, monthly_budget_usd: float = 5000.0) -> None:
        self.monthly_budget_usd = monthly_budget_usd
        self._records: List[QueryCostRecord] = []
        self._record_counter: int = 0

    def record_query(self, model_id: str, client: str, cost_usd: float, bytes_processed: int, slot_ms: int) -> QueryCostRecord:
        self._record_counter += 1
        rec = QueryCostRecord(
            query_id=f"QRY-{self._record_counter:05d}",
            model_id=model_id,
            client=client,
            cost_usd=cost_usd,
            bytes_processed=bytes_processed,
            slot_ms=slot_ms,
        )
        self._records.append(rec)
        return rec

    def total_cost_usd(self) -> float:
        return round(sum(r.cost_usd for r in self._records), 4)

    def cost_by_client(self) -> Dict[str, float]:
        result: Dict[str, float] = {}
        for rec in self._records:
            result[rec.client] = round(result.get(rec.client, 0) + rec.cost_usd, 4)
        return result

    def cost_by_model(self) -> Dict[str, float]:
        result: Dict[str, float] = {}
        for rec in self._records:
            result[rec.model_id] = round(result.get(rec.model_id, 0) + rec.cost_usd, 4)
        return result

    def top_expensive_models(self, n: int = 5) -> List[dict]:
        by_model = self.cost_by_model()
        sorted_models = sorted(by_model.items(), key=lambda x: x[1], reverse=True)
        return [{"model_id": mid, "total_cost_usd": cost} for mid, cost in sorted_models[:n]]

    def budget_utilisation_pct(self) -> float:
        return round(self.total_cost_usd() / self.monthly_budget_usd * 100, 2)

    def budget_exceeded(self) -> bool:
        return self.total_cost_usd() > self.monthly_budget_usd

    def optimisation_candidates(self, cost_threshold_usd: float = 50.0) -> List[str]:
        """Models exceeding cost threshold — candidates for incremental rewrite."""
        by_model = self.cost_by_model()
        return [mid for mid, cost in by_model.items() if cost > cost_threshold_usd]


# ─── GovernanceRegistry ───────────────────────────────────────────────────────

class GovernanceRegistry:
    """Central registry combining catalogue, lineage, access control, and cost."""

    def __init__(self) -> None:
        self._catalogue: Dict[str, CatalogueEntry] = {}
        self.lineage = LineageGraph()
        self._policies: Dict[str, AccessPolicy] = {}
        self.cost = CostOptimizer()

    def register_asset(self, entry: CatalogueEntry) -> None:
        self._catalogue[entry.asset_id] = entry
        # Default policy: engineers and admins can access
        self._policies[entry.asset_id] = AccessPolicy(
            asset_id=entry.asset_id,
            allowed_roles=[AccessRole.ENGINEER, AccessRole.ADMIN],
        )
        # Analysts can access non-sensitive assets
        if not entry.is_sensitive():
            self._policies[entry.asset_id].grant(AccessRole.ANALYST)

    def get_asset(self, asset_id: str) -> Optional[CatalogueEntry]:
        return self._catalogue.get(asset_id)

    def get_policy(self, asset_id: str) -> Optional[AccessPolicy]:
        return self._policies.get(asset_id)

    def sensitive_assets(self) -> List[CatalogueEntry]:
        return [e for e in self._catalogue.values() if e.is_sensitive()]

    def assets_by_tag(self, tag: str) -> List[CatalogueEntry]:
        return [e for e in self._catalogue.values() if tag in e.tags]

    def check_access(self, asset_id: str, role: AccessRole, user: str = "") -> bool:
        policy = self._policies.get(asset_id)
        if policy is None:
            return False
        return policy.can_access(role, user)

    def governance_summary(self) -> dict:
        sensitive_count = len(self.sensitive_assets())
        total = len(self._catalogue)
        return {
            "total_assets": total,
            "sensitive_assets": sensitive_count,
            "sensitivity_pct": round(sensitive_count / total * 100, 1) if total else 0.0,
            "lineage_edges": len(self.lineage.edges()),
            "total_cost_usd": self.cost.total_cost_usd(),
            "budget_utilisation_pct": self.cost.budget_utilisation_pct(),
        }
