from pathlib import Path
import pytest
from starlette.testclient import TestClient
from backend.main import app
from backend.api import routes

client = TestClient(app)


@pytest.fixture(autouse=True)
def isolate_workspace(tmp_path):
    """Isolates the dbt workspace in a temporary folder during API tests to preserve zero-disk hygiene."""
    ws = tmp_path / "api_test_workspace"
    ws.mkdir(parents=True, exist_ok=True)
    routes.set_workspace_dir(ws)
    yield ws
    routes.reset_workspace_dir()


def test_health_endpoint():
    resp = client.get("/health")
    assert resp.status_code == 200
    data = resp.json()
    assert data["status"] == "HEALTHY"
    assert "Stage 1: Pydantic v2 Contract & PII Gate" in data["stages"]


def test_dbt_init_endpoint():
    resp = client.post("/api/dbt/init", json={
        "project_name": "test_init_dw",
        "warehouse": "duckdb",
    })
    assert resp.status_code == 200
    assert resp.json()["status"] == "INITIALIZED"
    assert resp.json()["warehouse"] == "duckdb"


def test_get_runtime_configuration():
    resp = client.get("/api/dbt/runtime")
    assert resp.status_code == 200
    data = resp.json()
    assert "warehouse" in data
    assert "status" in data


@pytest.mark.parametrize(
    "fixture_name",
    ["ecommerce_medallion_payload", "cloud_finops_payload", "saas_billing_payload"],
)
def test_run_stages_endpoint_domain_scenarios_success(fixture_name, request):
    planner_payload = request.getfixturevalue(fixture_name)
    resp = client.post("/api/stages/run-to-stage-2", json={"planner": planner_payload})
    assert resp.status_code == 200
    report = resp.json()
    assert report["success"] is True
    assert report["short_circuited"] is False
    assert len(report["stages"]) == 2
    assert report["stages"][0]["status"] == "PASSED"
    assert report["stages"][0]["stage_name"] == "Stage 1: Pydantic v2 Contract & PII Gate"
    assert report["stages"][1]["status"] == "PASSED"
    assert report["stages"][1]["stage_name"] == "Stage 2: Graph, Strategy & dbt Synthesis Gate"


def test_run_stages_endpoint_short_circuits_on_pii_violation(pii_violation_payload):
    resp = client.post("/api/stages/run-to-stage-2", json={"planner": pii_violation_payload})
    assert resp.status_code == 200
    report = resp.json()
    assert report["success"] is False
    assert report["short_circuited"] is True
    assert len(report["stages"]) == 1
    assert report["stages"][0]["status"] == "FAILED"


def test_run_stages_endpoint_short_circuits_on_dag_cycle(dag_cycle_payload):
    resp = client.post("/api/stages/run-to-stage-2", json={"planner": dag_cycle_payload})
    assert resp.status_code == 200
    report = resp.json()
    assert report["success"] is False
    assert report["short_circuited"] is True
    assert len(report["stages"]) == 2
    assert report["stages"][0]["status"] == "PASSED"
    assert report["stages"][1]["status"] == "FAILED"
    assert any("cycle" in err.lower() for err in report["stages"][1]["errors"])


def test_run_stages_endpoint_short_circuits_on_invalid_prefix(saas_billing_payload):
    saas_billing_payload["models"][0]["name"] = "bad_prefix_charges"
    resp = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    assert resp.status_code == 200
    report = resp.json()
    assert report["success"] is False
    assert report["short_circuited"] is True
    assert len(report["stages"]) == 1
    assert report["stages"][0]["status"] == "FAILED"


def test_get_latest_execution(saas_billing_payload):
    run_resp = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    assert run_resp.status_code == 200
    exec_id = run_resp.json()["execution_id"]

    resp = client.get("/api/stages/executions/latest")
    assert resp.status_code == 200
    data = resp.json()
    assert data["execution_id"] == exec_id


def test_get_execution_by_id(saas_billing_payload):
    run_resp = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    exec_id = run_resp.json()["execution_id"]

    resp = client.get(f"/api/stages/executions/{exec_id}")
    assert resp.status_code == 200
    assert resp.json()["execution_id"] == exec_id


def test_get_execution_artifacts(saas_billing_payload):
    run_resp = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    exec_id = run_resp.json()["execution_id"]

    resp = client.get(f"/api/stages/executions/{exec_id}/artifacts")
    assert resp.status_code == 200
    data = resp.json()
    assert data["execution_id"] == exec_id
    assert "artifacts" in data
    assert len(data["artifacts"]) > 0


def test_workspace_files_filtering(isolate_workspace):
    (isolate_workspace / "models" / "staging").mkdir(parents=True, exist_ok=True)
    (isolate_workspace / "models" / "staging" / "stg_test.sql").write_text("SELECT 1", encoding="utf-8")
    (isolate_workspace / "models" / "staging" / "_properties.yml").write_text("version: 2", encoding="utf-8")
    (isolate_workspace / "dev.duckdb").write_bytes(b"\x00\x01\x02binary")
    (isolate_workspace / ".user.yml").write_text("internal", encoding="utf-8")

    resp = client.get("/api/stages/workspace-files")
    assert resp.status_code == 200
    files = resp.json()["files"]
    file_names = [f["name"] for f in files]

    assert "stg_test.sql" in file_names
    assert "_properties.yml" in file_names
    assert "dev.duckdb" not in file_names
    assert ".user.yml" not in file_names


def test_zero_disk_ephemeral_execution(saas_billing_payload):
    """Verifies that running without an isolated workspace directory leaves zero .duckdb or .wal files on host disk."""
    import backend
    routes.reset_workspace_dir()
    resp = client.post("/api/stages/run-to-stage-2", json={"planner": saas_billing_payload})
    assert resp.status_code == 200
    assert resp.json()["success"] is True

    tests_root = Path(__file__).resolve().parents[2]
    backend_root = Path(backend.__file__).resolve().parents[1]
    for check_root in (tests_root, backend_root, tests_root.parent):
        assert not (check_root / "dbt_workspace").exists()
        assert not (check_root / "dev.duckdb").exists()
        leftover_duckdb = list(check_root.glob("*.duckdb*")) + list(check_root.glob("*.wal"))
        assert leftover_duckdb == []
