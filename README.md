# Data Engineering Agent — Test Suite (`de-agent-tests`)

Standalone test repository housing centralized planner fixtures, unit tests, and FastAPI integration tests for `de-agent-backend`.

---

## Test Organization

- **`tests/conftest.py`**: Reusable `@pytest.fixture` definitions for all domain scenarios (`ecommerce_medallion_payload`, `cloud_finops_payload`, `saas_billing_payload`) and governance/graph failure scenarios (`pii_violation_payload`, `dag_cycle_payload`).
- **`tests/unit/`**:
  - `test_stage1_contract.py`: Validates Stage 1 Pydantic v2 contract rules (`row_count >= 0`, strict Medallion layer prefixes, SCD Type-2 metadata, mandatory PII classification).
  - `test_stage2_dbt_agent.py`: Enforces `agent/` zero-FastAPI import boundary via AST inspection, Kahn's DAG sort, cycle detection, DRY grain validation, Blast Radius `_v2`, GoF Strategy routing, YAML builder, `ProjectScaffolder`, and `dbt parse` end-to-end validation.
- **`tests/integration/`**:
  - `test_api_endpoints.py`: Exercises FastAPI routes (`/health`, `/api/dbt/init`, `/api/dbt/runtime`, `/api/stages/run-to-stage-2`, `/api/stages/executions/*`, `/api/stages/workspace-files`) and asserts zero host disk `.duckdb` creation.

---

## Setup & Execution

```bash
cp .env.example .env
pip install -r requirements.txt
pytest -v
```

Run only unit or integration tests:

```bash
pytest tests/unit -v
pytest tests/integration -v
```
