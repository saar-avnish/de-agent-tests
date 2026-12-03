from pathlib import Path
import ast
import pytest
import yaml

from backend.contracts.planner_schema import PlannerContract
from backend.dbt_runtime.dbt_adapter import DbtAdapter
from backend.pipeline.gate_chain import GateChainPipeline
from agent import (
    DagSorter,
    CycleDetectedError,
    BlastRadiusAnalyzer,
    BreakingChangeError,
    DryGrainChecker,
    DuplicateGrainError,
    MaterializationRouter,
    ViewStrategy,
    TableStrategy,
    IncrementalMergeStrategy,
    YamlBuilder,
    ProjectScaffolder,
)


def test_agent_tier_zero_forbidden_imports():
    """Enforces 3-tier isolation: agent/ must have zero imports from fastapi, starlette, backend.api, or backend.storage."""
    import agent
    agent_dir = Path(agent.__file__).resolve().parent
    forbidden_prefixes = ("fastapi", "starlette", "backend.api", "backend.storage")

    for py_file in agent_dir.rglob("*.py"):
        tree = ast.parse(py_file.read_text(encoding="utf-8"), filename=str(py_file))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert not alias.name.startswith(forbidden_prefixes), (
                        f"Forbidden import '{alias.name}' in {py_file}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module:
                assert not node.module.startswith(forbidden_prefixes), (
                    f"Forbidden import '{node.module}' in {py_file}"
                )


def test_dag_sorter_topological_order(ecommerce_medallion_payload):
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    sorter = DagSorter()
    ordered_names = sorter.sort(planner.models, sources=planner.sources)
    assert ordered_names.index("stg_orders") < ordered_names.index("int_orders_enriched")
    assert ordered_names.index("int_orders_enriched") < ordered_names.index("fct_orders")
    assert ordered_names.index("stg_orders") < ordered_names.index("dim_customers")


def test_dag_sorter_detects_cycles(dag_cycle_payload):
    planner = PlannerContract.model_validate(dag_cycle_payload)
    sorter = DagSorter()
    with pytest.raises(CycleDetectedError) as exc:
        sorter.sort(planner.models)
    assert "cycle" in str(exc.value).lower()


def test_dry_grain_checker_detects_duplicate_grain(ecommerce_medallion_payload):
    duplicate_fact = {
        "name": "fct_orders_duplicate",
        "layer": "mart",
        "domain": "sales",
        "estimated_row_count": 10000,
        "is_time_series": False,
        "grain": ["order_id"],
        "dependencies": ["ref('stg_orders')"],
        "columns": [{"name": "order_id", "data_type": "integer"}],
        "tdd_fixtures": [],
    }
    ecommerce_medallion_payload["models"].append(duplicate_fact)
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    checker = DryGrainChecker()
    with pytest.raises(DuplicateGrainError) as exc:
        checker.validate(planner.models)
    assert "order_id" in str(exc.value)


def test_blast_radius_analyzer_flags_breaking_change_without_v2(ecommerce_medallion_payload):
    manifest_models = {
        "stg_orders": {
            "columns": {
                "order_id": {"data_type": "integer"},
                "customer_id": {"data_type": "integer"},
                "amount": {"data_type": "numeric"},
                "legacy_column": {"data_type": "varchar"},
            }
        }
    }
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    analyzer = BlastRadiusAnalyzer()

    with pytest.raises(BreakingChangeError) as exc:
        analyzer.evaluate(planner.models, manifest_models)
    assert "legacy_column" in str(exc.value)
    assert "_v2" in str(exc.value)


def test_blast_radius_analyzer_passes_when_v2_applied(ecommerce_medallion_payload):
    ecommerce_medallion_payload["models"][0]["name"] = "stg_orders_v2"
    manifest_models = {
        "stg_orders": {
            "columns": {
                "order_id": {"data_type": "integer"},
                "legacy_column": {"data_type": "varchar"},
            }
        }
    }
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    analyzer = BlastRadiusAnalyzer()
    report = analyzer.evaluate(planner.models, manifest_models)
    assert report.is_breaking is True
    assert report.is_permitted_with_v2 is True


def test_materialization_strategy_routing(ecommerce_medallion_payload):
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    router = MaterializationRouter()

    strat_stg = router.resolve_strategy(planner.models[0])
    assert isinstance(strat_stg, ViewStrategy)
    assert strat_stg.materialization_name == "view"

    strat_int = router.resolve_strategy(planner.models[1])
    assert isinstance(strat_int, TableStrategy)
    assert strat_int.materialization_name == "table"

    strat_fct = router.resolve_strategy(planner.models[2])
    assert isinstance(strat_fct, IncrementalMergeStrategy)
    assert strat_fct.materialization_name == "incremental"
    cfg = strat_fct.get_config(planner.models[2])
    assert cfg["incremental_strategy"] == "merge"
    assert cfg["unique_key"] == ["order_id"]


def test_gof_yaml_builder_and_unit_tests_synthesis(ecommerce_medallion_payload):
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    builder = YamlBuilder()

    sources_yaml = builder.build_sources_yaml(planner.sources)
    sources_dict = yaml.safe_load(sources_yaml)
    assert sources_dict["version"] == 2
    assert sources_dict["sources"][0]["name"] == "raw_crm"

    model_props_yaml = builder.build_model_properties_yaml(planner.models[0])
    props_dict = yaml.safe_load(model_props_yaml)
    assert props_dict["version"] == 2
    assert props_dict["models"][0]["name"] == "stg_orders"
    assert "unit_tests" in props_dict
    assert props_dict["unit_tests"][0]["name"] == "test_stg_orders_sanitization"
    assert props_dict["unit_tests"][0]["model"] == "stg_orders"
    assert props_dict["unit_tests"][0]["given"][0]["input"] == "source('raw_crm', 'orders')"


def test_scaffolder_and_dbt_adapter_validation(ecommerce_medallion_payload, tmp_path):
    planner = PlannerContract.model_validate(ecommerce_medallion_payload)
    workspace_dir = tmp_path / "test_dbt_workspace"
    scaffolder = ProjectScaffolder(workspace_dir=workspace_dir)
    scaffolder.scaffold(planner)

    assert (workspace_dir / "dbt_project.yml").exists()
    assert (workspace_dir / "profiles.yml").exists()

    profiles_dict = yaml.safe_load((workspace_dir / "profiles.yml").read_text(encoding="utf-8"))
    duckdb_path = profiles_dict[planner.project_name]["outputs"]["dev"]["path"]
    assert duckdb_path == (workspace_dir.resolve() / "sandbox.duckdb").as_posix()
    assert "\\" not in duckdb_path
    assert ":memory:" not in duckdb_path

    stg_yaml = workspace_dir / "models" / "staging" / "_stg_orders_properties.yml"
    assert stg_yaml.exists()
    stg_content = yaml.safe_load(stg_yaml.read_text())
    assert stg_content["models"][0]["name"] == "stg_orders"

    adapter = DbtAdapter(project_dir=workspace_dir, profiles_dir=workspace_dir)
    parse_result = adapter.parse()
    assert parse_result.exit_code == 0
    assert parse_result.success is True

    db_info = adapter.inspect_duckdb()
    assert db_info["catalog"] == "sandbox"


def test_verify_runtime_releases_sandbox_duckdb_lock():
    """Verifies DbtAdapter.verify_runtime uses temporary sandbox.duckdb and cleans up without PermissionError."""
    res = DbtAdapter.verify_runtime(warehouse="duckdb", project_name="sandbox_verify_dw")
    assert res.exit_code == 0
    assert res.success is True


def test_dotted_dependency_resolves_to_source_in_sql_stub(cloud_finops_payload, tmp_path):
    planner = PlannerContract.model_validate(cloud_finops_payload)
    scaffolder = ProjectScaffolder(workspace_dir=tmp_path)
    scaffolder.scaffold(planner)

    stg_sql = tmp_path / "models" / "staging" / "stg_aws_cur.sql"
    assert stg_sql.exists()
    content = stg_sql.read_text(encoding="utf-8")
    assert "{{ source('raw_aws_cur', 'line_items') }}" in content
    assert "ref('raw_aws_cur.line_items')" not in content

    adapter = DbtAdapter(project_dir=tmp_path, profiles_dir=tmp_path)
    parse_result = adapter.parse()
    assert parse_result.exit_code == 0
    assert parse_result.success is True


@pytest.mark.parametrize(
    "fixture_name",
    ["ecommerce_medallion_payload", "cloud_finops_payload", "saas_billing_payload"],
)
def test_domain_pipelines_end_to_end(fixture_name, request, tmp_path):
    payload = request.getfixturevalue(fixture_name)
    planner = PlannerContract.model_validate(payload)
    chain = GateChainPipeline(workspace_dir=tmp_path / fixture_name)
    report = chain.run(planner=planner)

    assert report.success is True
    assert report.short_circuited is False
    assert len(report.stages) == 2
    assert report.stages[0].stage_name == "Stage 1: Pydantic v2 Contract & PII Gate"
    assert report.stages[0].status == "PASSED"
    assert report.stages[1].stage_name == "Stage 2: Graph, Strategy & dbt Synthesis Gate"
    assert report.stages[1].status == "PASSED"


def test_canonical_bronze_to_platinum_pipeline_end_to_end(tmp_path):
    payload = {
        "project_name": "medallion_retail_dw",
        "warehouse": "duckdb",
        "domain": "retail",
        "sources": [
            {
                "name": "raw_pos",
                "schema_name": "raw_pos",
                "tables": [
                    {
                        "name": "orders",
                        "columns": [
                            {"name": "order_id", "data_type": "integer", "column_role": "primary_key", "data_tests": ["unique", "not_null"]},
                            {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                            {"name": "gross_amount", "data_type": "numeric", "column_role": "measure"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "brz_pos_orders",
                "layer": "bronze",
                "sub_layer": "raw_ingestion",
                "kimball_type": "source_mirror",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "dependencies": ["raw_pos.orders"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "gross_amount", "data_type": "numeric", "column_role": "measure"},
                ],
                "tdd_fixtures": [],
            },
            {
                "name": "stg_pos_orders",
                "layer": "silver",
                "sub_layer": "cleansed_staging",
                "kimball_type": "staging",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "dependencies": ["ref('brz_pos_orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "net_amount", "data_type": "numeric", "column_role": "measure"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_stg_pos_orders_normalization",
                        "given": [
                            {
                                "input": "ref('brz_pos_orders')",
                                "rows": [{"order_id": 101, "customer_id": 7, "gross_amount": 120.0}],
                            }
                        ],
                        "expect": {
                            "rows": [{"order_id": 101, "customer_id": 7, "net_amount": 120.0}],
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
                "estimated_row_count": 25000,
                "grain": ["customer_id"],
                "dependencies": ["ref('stg_pos_orders')"],
                "columns": [
                    {"name": "customer_id", "data_type": "integer", "column_role": "primary_key", "data_tests": ["unique", "not_null"]}
                ],
                "tdd_fixtures": [],
            },
            {
                "name": "fct_retail_orders",
                "layer": "gold",
                "kimball_type": "fact",
                "domain": "retail",
                "estimated_row_count": 1500000,
                "is_time_series": True,
                "grain": ["order_id"],
                "dependencies": ["ref('stg_pos_orders')", "ref('dim_customers')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key", "data_tests": ["unique", "not_null"]},
                    {"name": "order_date", "data_type": "date", "column_role": "audit_timestamp"},
                    {"name": "net_amount", "data_type": "numeric", "column_role": "measure"},
                ],
                "tdd_fixtures": [],
            },
            {
                "name": "agg_daily_retail_sales",
                "layer": "platinum",
                "kimball_type": "aggregate",
                "domain": "retail",
                "estimated_row_count": 120000,
                "grain": ["order_date"],
                "dependencies": ["ref('fct_retail_orders')"],
                "columns": [
                    {"name": "order_date", "data_type": "date", "column_role": "primary_key", "data_tests": ["unique", "not_null"]},
                    {"name": "total_revenue", "data_type": "numeric", "column_role": "measure"},
                ],
                "tdd_fixtures": [],
            },
        ],
    }

    planner = PlannerContract.model_validate(payload)
    ws = tmp_path / "medallion_ws"
    chain = GateChainPipeline(workspace_dir=ws)
    report = chain.run(planner=planner)

    assert report.success is True
    assert report.short_circuited is False
    assert len(report.stages) == 2
    assert report.stages[0].status == "PASSED"
    assert report.stages[1].status == "PASSED"
    assert (ws / "models" / "bronze" / "brz_pos_orders.sql").exists()
    assert (ws / "models" / "silver" / "stg_pos_orders.sql").exists()
    assert (ws / "models" / "gold" / "fct_retail_orders.sql").exists()
    assert (ws / "models" / "platinum" / "agg_daily_retail_sales.sql").exists()
