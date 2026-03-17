# YLD Data Platform POC

**Multi-client data platform — DAG-based pipelines, dbt-style transformations, data quality contracts, observability, and governance for consultancy-scale data engineering.**

Built as a proof-of-concept for the **Lead Data Engineer** role at **YLD** (tech consultancy, London/Remote UK).

---

## What This Demonstrates

This POC maps directly to YLD's Lead Data Engineer requirements:

| Module | YLD Requirement | What It Does |
|--------|----------------|--------------|
| `pipeline.py` | Pipeline design: batch, micro-batch, streaming | DAG-based orchestration with upstream dependency resolution, task status tracking, multi-client run management |
| `transformer.py` | Idempotent, incremental, DAG-based transformation architecture | dbt-style transformation engine with schema contracts, incremental watermark filtering, three-layer model DAG (staging → intermediate → mart) |
| `data_quality.py` | Data testing: schema contracts, assertions, observability | Row-count assertions, not-null checks, unique checks, freshness SLOs, anomaly alerting with severity routing |
| `governance.py` | Lineage, cataloguing, sensitive data classification, access control, cost optimisation | Data catalogue, transitive lineage graph, role-based access control, query cost attribution, warehouse spend optimisation |

---

## Tech Stack

- **Python 3.10+**
- **Pipeline orchestration** — DAG-based execution with dependency resolution (Airflow/Dagster concepts)
- **dbt-style transformations** — idempotent models, incremental patterns, schema contract validation
- **Data quality** — freshness SLOs, row-count assertions, not-null/unique checks, alert routing
- **Data governance** — lineage tracking, data cataloguing, sensitivity classification, RBAC, cost attribution
- **pytest** — 90 tests across all modules

---

## Running Tests

```bash
pip install -r requirements.txt
pytest -q --tb=short
```

Expected output:
```
90 passed in X.XXs
```

---

## Architecture

```
yld-data-platform-poc/
├── src/
│   ├── pipeline.py       # DAG-based pipeline orchestration (batch/micro-batch)
│   ├── transformer.py    # dbt-style transformation engine with schema contracts
│   ├── data_quality.py   # Data quality checks, freshness SLOs, alert routing
│   └── governance.py     # Lineage, catalogue, access control, cost optimisation
└── tests/
    ├── test_pipeline.py
    ├── test_transformer.py
    ├── test_data_quality.py
    └── test_governance.py
```

---

## Key Features

### Pipeline Orchestrator
- **DAG-based execution**: Resolves upstream dependencies, cascades failures, skips blocked tasks
- **Multi-client isolation**: Separate run contexts per client engagement
- **Pipeline modes**: Batch, micro-batch, streaming classification
- **`build_standard_ingestion_dag()`**: Standard 6-task ingestion DAG: extract → validate → load staging → transform → load mart → refresh observability

### Transformation Engine (dbt-style)
- **Idempotent models**: Clean reset-and-rerun semantics — same input always produces same output
- **Incremental patterns**: Watermark-based filtering processes only new rows on subsequent runs
- **Schema contracts**: Column presence, not-null, and unique assertions validated before transformation
- **Three-layer DAG**: `build_three_layer_dag()` — staging (views) → intermediate (tables) → mart (incremental)

### Data Quality Engine
- **Freshness SLOs**: Warn/error thresholds with age tracking for each model
- **Row-count assertions**: Min/max bounds with automatic alert escalation
- **Not-null and unique checks**: Column-level quality enforcement
- **Alert severity routing**: CRITICAL → HIGH → MEDIUM → LOW with resolve tracking

### Governance Registry
- **Data catalogue**: Asset registration with owner, sensitivity classification, column descriptions, tags
- **Lineage graph**: Transitive upstream/downstream tracking with impact analysis
- **Access control**: Role-based policies (ANALYST/ENGINEER/ADMIN) auto-configured per sensitivity level
- **Cost optimisation**: Per-model and per-client spend tracking, budget utilisation, optimisation candidates

---

## Relevance to YLD

YLD embeds expert engineers into client teams across media, fintech, and healthcare. The Lead Data Engineer role requires adapting to varied client contexts — legacy migrations, greenfield implementations, and multi-platform stacks (Snowflake, BigQuery, Databricks, dbt, Airflow, Dagster, Spark).

This POC demonstrates the cross-cutting platform concerns that matter in consultancy data engineering:

- **Schema contracts** enforce data quality agreements between source and transformation teams
- **Idempotent, incremental patterns** reduce warehouse cost and pipeline fragility across client stacks
- **Lineage tracking** enables impact analysis before schema changes — critical in multi-team client environments
- **Cost attribution** gives client stakeholders visibility into warehouse spend per model and team
- **Governance controls** help clients meet compliance requirements without slowing delivery

---

*Built by Haswanth Varma Gangaraju — [GitHub](https://github.com/haswanth-gangaraju)*
