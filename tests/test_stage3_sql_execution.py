from __future__ import annotations
import copy
from pathlib import Path
from fastapi.testclient import TestClient

from agent import SqlGenerator, SqlLinter
from backend.contracts.planner_schema import PlannerContract
from backend.main import app
from backend.pipeline.orchestrator import PipelineOrchestrator

client = TestClient(app)


def _canonical_medallion_stage3_blueprint() -> dict:
    """Full 4-layer Medallion + Kimball blueprint with unit tests tailored for Stage 3 DuckDB execution."""
    return {
        "project_name": "medallion_stage3_dw",
        "warehouse": "duckdb",
        "domain": "retail",
        "sources": [
            {
                "name": "raw_pos",
                "schema_name": "raw_pos",
                "database": "sandbox",
                "tables": [
                    {
                        "name": "orders",
                        "columns": [
                            {"name": "order_id", "data_type": "integer"},
                            {"name": "customer_id", "data_type": "integer"},
                            {"name": "amount_cents", "data_type": "integer"},
                            {"name": "order_ts", "data_type": "timestamp"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "brz_pos_orders",
                "layer": "bronze",
                "kimball_type": "source_mirror",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "dependencies": ["source('raw_pos', 'orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "natural_key"},
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "amount_cents", "data_type": "integer", "column_role": "measure"},
                    {"name": "order_ts", "data_type": "timestamp", "column_role": "audit_timestamp"},
                ],
            },
            {
                "name": "stg_pos_orders",
                "layer": "silver",
                "kimball_type": "staging",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "dependencies": ["ref('brz_pos_orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "natural_key"},
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "amount_usd", "data_type": "numeric", "column_role": "measure"},
                    {"name": "order_ts", "data_type": "timestamp", "column_role": "audit_timestamp"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_stg_pos_orders_dedup_and_cents",
                        "description": "Deduplicates grain on latest order_ts and converts cents to USD",
                        "given": [
                            {
                                "input": "ref('brz_pos_orders')",
                                "rows": [
                                    {
                                        "order_id": 101,
                                        "customer_id": 7,
                                        "amount_cents": 4500,
                                        "order_ts": "2026-01-01 10:00:00",
                                    },
                                    {
                                        "order_id": 101,
                                        "customer_id": 7,
                                        "amount_cents": 5000,
                                        "order_ts": "2026-01-01 12:00:00",
                                    },
                                ],
                            }
                        ],
                        "expect": {
                            "rows": [
                                {
                                    "order_id": 101,
                                    "customer_id": 7,
                                    "amount_usd": 50.0,
                                    "order_ts": "2026-01-01 12:00:00",
                                }
                            ]
                        },
                    }
                ],
            },
            {
                "name": "dim_customers",
                "layer": "gold",
                "kimball_type": "dimension",
                "scd_type": "type_2",
                "domain": "retail",
                "estimated_row_count": 20000,
                "grain": ["customer_id"],
                "dependencies": ["ref('stg_pos_orders')"],
                "columns": [
                    {"name": "customer_sk", "data_type": "varchar", "column_role": "primary_key"},
                    {"name": "customer_id", "data_type": "integer", "column_role": "natural_key"},
                    {"name": "valid_from", "data_type": "timestamp", "column_role": "audit_timestamp"},
                    {"name": "valid_to", "data_type": "timestamp", "column_role": "audit_timestamp"},
                    {"name": "is_current", "data_type": "boolean", "column_role": "attribute"},
                ],
            },
            {
                "name": "fct_pos_orders",
                "layer": "gold",
                "kimball_type": "fact",
                "domain": "retail",
                "estimated_row_count": 50000,
                "is_time_series": True,
                "grain": ["order_id"],
                "dependencies": ["ref('stg_pos_orders')", "ref('dim_customers')"],
                "columns": [
                    {"name": "order_sk", "data_type": "varchar", "column_role": "primary_key"},
                    {"name": "order_id", "data_type": "integer", "column_role": "natural_key"},
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "amount_usd", "data_type": "numeric", "column_role": "measure"},
                    {"name": "order_ts", "data_type": "timestamp", "column_role": "audit_timestamp"},
                ],
            },
            {
                "name": "agg_daily_sales",
                "layer": "platinum",
                "kimball_type": "aggregate",
                "domain": "retail",
                "estimated_row_count": 5000,
                "grain": ["customer_id"],
                "dependencies": ["ref('fct_pos_orders')"],
                "columns": [
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "amount_usd", "data_type": "numeric", "column_role": "measure"},
                    {"name": "order_count", "data_type": "bigint", "column_role": "measure"},
                ],
            },
        ],
    }


def test_sql_generator_four_cte_structure_and_kimball_patterns():
    planner = PlannerContract.model_validate(_canonical_medallion_stage3_blueprint())
    generator = SqlGenerator()
    sql_map = generator.generate_project_sql(planner)

    assert set(sql_map.keys()) == {
        "brz_pos_orders",
        "stg_pos_orders",
        "dim_customers",
        "fct_pos_orders",
        "agg_daily_sales",
    }

    for model_name, sql in sql_map.items():
        lowered = sql.lower()
        assert "with import_sources as (" in lowered, f"Missing import_sources CTE in {model_name}"
        assert "cleansed_and_typed as (" in lowered, f"Missing cleansed_and_typed CTE in {model_name}"
        assert "business_logic_and_joins as (" in lowered, f"Missing business_logic_and_joins CTE in {model_name}"
        assert "final_select as (" in lowered, f"Missing final_select CTE in {model_name}"
        assert "select *" not in lowered, f"Unexpected SELECT * stub in {model_name}"

    assert "row_number() over (partition by order_id" in sql_map["stg_pos_orders"].lower()
    assert "where base._grain_rn = 1" in sql_map["stg_pos_orders"].lower()
    assert "md5(" in sql_map["dim_customers"].lower()
    assert "valid_from" in sql_map["dim_customers"].lower()
    assert "is_current" in sql_map["dim_customers"].lower()
    assert "group by" in sql_map["agg_daily_sales"].lower()
    assert "sum(coalesce(base.amount_usd, 0))" in sql_map["agg_daily_sales"].lower()
    assert "count(*) as order_count" in sql_map["agg_daily_sales"].lower()


def test_sql_linter_rejects_select_star_and_invalid_syntax_across_dialects():
    planner = PlannerContract.model_validate(_canonical_medallion_stage3_blueprint())
    generated = SqlGenerator().generate_project_sql(planner)
    layer_map = {m.name: m.layer.value for m in planner.models}
    linter = SqlLinter()

    for dialect in ("duckdb", "bigquery", "snowflake"):
        report = linter.lint_models(generated, layer_map, target_dialect=dialect)
        assert report.passed is True, f"Lint failed for dialect {dialect}: {report.violations}"
        assert report.models_checked == 5
        assert len(report.transpiled_sql) == 5

    # Reject SELECT * in gold & platinum
    bad_models = {
        "fct_orders": "WITH cte AS (SELECT * FROM {{ ref('stg_orders') }}) SELECT * FROM cte",
        "agg_sales": "SELECT t.* FROM {{ ref('fct_orders') }} AS t",
    }
    bad_report = linter.lint_models(
        bad_models,
        {"fct_orders": "gold", "agg_sales": "platinum"},
        target_dialect="duckdb",
    )
    assert bad_report.passed is False
    assert any(v.rule == "NO_SELECT_STAR" and v.model_name == "fct_orders" for v in bad_report.violations)
    assert any(v.rule == "NO_SELECT_STAR" and v.model_name == "agg_sales" for v in bad_report.violations)

    # Allow COUNT(*) in platinum aggregate without flagging SELECT *
    count_star_report = linter.lint_models(
        {"agg_sales": "SELECT customer_id, COUNT(*) AS order_count FROM __ref_fct GROUP BY customer_id"},
        {"agg_sales": "platinum"},
        target_dialect="snowflake",
    )
    assert count_star_report.passed is True

    # Reject syntax errors
    syntax_report = linter.lint_models(
        {"stg_broken": "SELECT FROM WHERE ???"},
        {"stg_broken": "silver"},
        target_dialect="bigquery",
    )
    assert syntax_report.passed is False
    assert any(v.rule == "SYNTAX_ERROR" for v in syntax_report.violations)


def test_stage3_orchestrator_executes_dbt_unit_tests_and_cleans_duckdb(
    saas_billing_payload,
    cloud_finops_payload,
    tmp_path,
):
    orchestrator = PipelineOrchestrator()

    for payload in (_canonical_medallion_stage3_blueprint(), saas_billing_payload, cloud_finops_payload):
        report = orchestrator.run_to_stage_3(raw_planner=payload)
        assert report.success is True, f"Pipeline failed for {payload['project_name']}: {report.gate_3}"
        assert len(report.stages) == 3
        assert report.gate_3 is not None
        assert report.gate_3.status == "PASSED"
        assert report.gate_3.details["lint_passed"] is True
        assert report.gate_3.details["compile_success"] is True

        ut = report.gate_3.details["unit_tests"]
        assert ut["total"] >= 1
        assert ut["passed"] == ut["total"]
        assert ut["failed"] == 0
        assert ut["error"] == 0

    # Zero leftover .duckdb / .wal files in workspace or repo roots
    backend_root = Path(__file__).resolve().parents[2] / "de-agent-backend"
    tests_root = Path(__file__).resolve().parents[1]
    for root in (backend_root, tests_root, tmp_path):
        leftovers = [
            p for p in root.rglob("*.duckdb*")
            if "venv" not in p.parts and ".git" not in p.parts
        ]
        assert leftovers == [], f"Unexpected leftover DuckDB files on disk: {leftovers}"


def test_stage3_reports_failing_unit_test_cleanly(saas_billing_payload):
    broken_ut_payload = copy.deepcopy(saas_billing_payload)
    broken_ut_payload["models"][0]["tdd_fixtures"][0]["expect"]["rows"][0]["amount_usd"] = 999.99

    orchestrator = PipelineOrchestrator()
    report = orchestrator.run_to_stage_3(raw_planner=broken_ut_payload)

    assert report.success is False
    assert report.short_circuited is True
    assert len(report.stages) == 3
    assert report.stages[0].status == "PASSED"
    assert report.stages[1].status == "PASSED"
    assert report.gate_3 is not None
    assert report.gate_3.status == "FAILED"
    assert report.gate_3.details["unit_tests"]["failed"] >= 1
    assert len(report.gate_3.errors) >= 1


def test_stage3_api_endpoint_and_stage2_compatibility(saas_billing_payload):
    health_resp = client.get("/health")
    assert health_resp.status_code == 200
    health_data = health_resp.json()
    assert health_data["stage_max"] == "Stage 3"
    assert any("Stage 3:" in s for s in health_data["stages"])

    # Stage 1 -> 3 endpoint returns 3 stages + gate_3 + 4-CTE SQL artifacts
    res_s3 = client.post("/api/stages/run-to-stage-3", json={"planner": saas_billing_payload})
    assert res_s3.status_code == 200
    body = res_s3.json()
    assert body["success"] is True
    assert len(body["stages"]) == 3
    assert body["gate_3"]["status"] == "PASSED"
    assert body["gate_3"]["details"]["lint_passed"] is True
    assert body["gate_3"]["details"]["unit_tests"]["passed"] == 1

    artifacts_res = client.get(f"/api/stages/executions/{body['execution_id']}/artifacts")
    assert artifacts_res.status_code == 200
    sql_artifacts = [a for a in artifacts_res.json()["artifacts"] if a["path"].endswith(".sql")]
    assert len(sql_artifacts) >= 2
    assert any("import_sources" in a["content"] and "final_select" in a["content"] for a in sql_artifacts)

    # Legacy Stage 1 -> 2 endpoint still returns strictly 2 stages
    res_s2 = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    assert res_s2.status_code == 200
    assert len(res_s2.json()["stages"]) == 2
