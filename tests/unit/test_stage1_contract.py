import pytest
from pydantic import ValidationError
from backend.contracts.planner_schema import (
    PlannerContract,
    ColumnSpec,
    ModelLayer,
    ScdType,
)


def sample_valid_planner_dict():
    return {
        "project_name": "enterprise_dw",
        "warehouse": "duckdb",
        "domain": "sales",
        "sources": [
            {
                "name": "raw_crm",
                "schema_name": "crm_source",
                "database": "analytics",
                "tables": [
                    {
                        "name": "crm_orders",
                        "columns": [
                            {"name": "id", "data_type": "integer"},
                            {"name": "customer_id", "data_type": "integer"},
                            {"name": "order_date", "data_type": "date"},
                            {"name": "amount", "data_type": "numeric"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "stg_crm_orders",
                "layer": "staging",
                "domain": "sales",
                "estimated_row_count": 50000,
                "is_time_series": False,
                "grain": ["order_id"],
                "dependencies": ["source('raw_crm', 'crm_orders')"],
                "columns": [
                    {
                        "name": "order_id",
                        "data_type": "integer",
                        "description": "Primary key for staging orders",
                        "data_tests": ["unique", "not_null"],
                    },
                    {
                        "name": "customer_id",
                        "data_type": "integer",
                        "description": "Customer foreign key",
                        "data_tests": ["not_null"],
                    },
                    {
                        "name": "amount",
                        "data_type": "numeric",
                        "description": "Order transaction amount",
                    },
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_stg_crm_orders_cleaning",
                        "description": "Ensure null IDs are rejected and columns normalized",
                        "given": [
                            {
                                "input": "source('raw_crm', 'crm_orders')",
                                "rows": [
                                    {"id": 1, "customer_id": 101, "order_date": "2026-01-01", "amount": 150.50}
                                ],
                            }
                        ],
                        "expect": {
                            "rows": [
                                {"order_id": 1, "customer_id": 101, "amount": 150.50}
                            ]
                        },
                    }
                ],
            },
            {
                "name": "fct_orders",
                "layer": "mart",
                "domain": "sales",
                "estimated_row_count": 1200000,
                "is_time_series": True,
                "grain": ["order_id"],
                "dependencies": ["ref('stg_crm_orders')"],
                "columns": [
                    {
                        "name": "order_id",
                        "data_type": "integer",
                        "description": "Fact order surrogate/natural key",
                        "data_tests": ["unique", "not_null"],
                    },
                    {
                        "name": "customer_id",
                        "data_type": "integer",
                        "description": "Customer dimension key",
                    },
                    {
                        "name": "total_amount",
                        "data_type": "numeric",
                        "description": "Order value in base currency",
                    },
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_fct_orders_calculation",
                        "given": [
                            {
                                "input": "ref('stg_crm_orders')",
                                "rows": [
                                    {"order_id": 1, "customer_id": 101, "amount": 150.50}
                                ],
                            }
                        ],
                        "expect": {
                            "rows": [
                                {"order_id": 1, "customer_id": 101, "total_amount": 150.50}
                            ]
                        },
                    }
                ],
            },
        ],
    }


def test_valid_planner_schema_parses_successfully():
    data = sample_valid_planner_dict()
    contract = PlannerContract.model_validate(data)
    assert contract.project_name == "enterprise_dw"
    assert len(contract.models) == 2
    assert contract.models[0].name == "stg_crm_orders"
    assert contract.models[1].layer == ModelLayer.MART


def test_domain_scenario_contracts_parse_successfully(
    ecommerce_medallion_payload, cloud_finops_payload, saas_billing_payload
):
    for payload in (ecommerce_medallion_payload, cloud_finops_payload, saas_billing_payload):
        contract = PlannerContract.model_validate(payload)
        assert contract.project_name == payload["project_name"]
        assert len(contract.models) >= 2


def test_model_prefix_enforcement():
    data = sample_valid_planner_dict()
    data["models"][0]["name"] = "crm_orders_bad_prefix"
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert "prefix" in str(exc.value).lower()


def test_dim_fct_layer_prefix_enforcement():
    data = sample_valid_planner_dict()
    data["models"][1]["name"] = "orders_mart"
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert "dim_" in str(exc.value) or "fct_" in str(exc.value)


def test_negative_row_count_rejected():
    data = sample_valid_planner_dict()
    # Test negative estimated_row_count fails with greater_than_equal
    data["models"][0]["estimated_row_count"] = -100
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert "greater_than_equal" in str(exc.value)

    # Test negative row_count fails with greater_than_equal
    data_rc = sample_valid_planner_dict()
    data_rc["models"][0]["row_count"] = -500
    with pytest.raises(ValidationError) as exc_rc:
        PlannerContract.model_validate(data_rc)
    assert "greater_than_equal" in str(exc_rc.value)


def test_dim_prefix_in_intermediate_layer_rejected():
    data = sample_valid_planner_dict()
    data["models"][0]["name"] = "dim_customer_orders"
    data["models"][0]["layer"] = "intermediate"
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    err_str = str(exc.value)
    assert "dim_customer_orders" in err_str
    assert "intermediate" in err_str
    assert "int_" in err_str


def test_empty_grain_rejected():
    data = sample_valid_planner_dict()
    data["models"][0]["grain"] = []
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert "grain" in str(exc.value).lower()


def test_scd_type_2_metadata_validation():
    data = sample_valid_planner_dict()
    dim_customer = {
        "name": "dim_customers",
        "layer": "mart",
        "domain": "sales",
        "estimated_row_count": 25000,
        "is_time_series": False,
        "grain": ["customer_id"],
        "scd_type": "type_2",
        "dependencies": ["ref('stg_crm_orders')"],
        "columns": [
            {"name": "customer_id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
            {"name": "valid_from", "data_type": "timestamp"},
            {"name": "valid_to", "data_type": "timestamp"},
            {"name": "is_current", "data_type": "boolean"},
        ],
        "tdd_fixtures": [],
    }
    data["models"].append(dim_customer)
    contract = PlannerContract.model_validate(data)
    dim_model = next(m for m in contract.models if m.name == "dim_customers")
    assert dim_model.scd_type == ScdType.TYPE_2
    assert "valid_from" in [c.name for c in dim_model.columns]


def test_pii_flag_and_classification():
    col = ColumnSpec(
        name="customer_ssn",
        data_type="varchar",
        is_pii=True,
        pii_type="SSN",
        description="Encrypted social security number",
    )
    assert col.is_pii is True
    assert col.pii_type == "SSN"


def test_pii_governance_missing_type_rejected():
    with pytest.raises(ValidationError) as exc:
        ColumnSpec(
            name="customer_ssn",
            data_type="varchar",
            is_pii=True,
            pii_type=None,
        )
    assert "pii_type" in str(exc.value).lower()


def test_pii_violation_fixture_rejected(pii_violation_payload):
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(pii_violation_payload)
    assert "pii_type" in str(exc.value).lower()


def test_canonical_medallion_four_layers_and_kimball_fields():
    payload = {
        "project_name": "medallion_retail_dw",
        "warehouse": "duckdb",
        "domain": "retail",
        "sources": [],
        "models": [
            {
                "name": "brz_pos_orders",
                "layer": "bronze",
                "sub_layer": "raw_ingestion",
                "kimball_type": "source_mirror",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key"}
                ],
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
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key"}
                ],
            },
            {
                "name": "int_pos_orders_enriched",
                "layer": "silver",
                "kimball_type": "intermediate",
                "domain": "retail",
                "estimated_row_count": 50000,
                "grain": ["order_id"],
                "dependencies": ["ref('stg_pos_orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key"}
                ],
            },
            {
                "name": "dim_customers",
                "layer": "gold",
                "kimball_type": "dimension",
                "scd_type": "type_2",
                "domain": "retail",
                "estimated_row_count": 10000,
                "grain": ["customer_id"],
                "dependencies": ["ref('int_pos_orders_enriched')"],
                "columns": [
                    {"name": "customer_id", "data_type": "integer", "column_role": "natural_key"}
                ],
            },
            {
                "name": "brg_customer_segments",
                "layer": "gold",
                "kimball_type": "bridge",
                "domain": "retail",
                "estimated_row_count": 12000,
                "grain": ["customer_id", "segment_id"],
                "dependencies": ["ref('dim_customers')"],
                "columns": [
                    {"name": "customer_id", "data_type": "integer", "column_role": "foreign_key"},
                    {"name": "segment_id", "data_type": "integer", "column_role": "foreign_key"},
                ],
            },
            {
                "name": "fct_retail_orders",
                "layer": "gold",
                "kimball_type": "fact",
                "domain": "retail",
                "estimated_row_count": 1500000,
                "is_time_series": True,
                "grain": ["order_id"],
                "dependencies": ["ref('int_pos_orders_enriched')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "primary_key"},
                    {"name": "net_amount", "data_type": "numeric", "column_role": "measure"},
                ],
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
                    {"name": "order_date", "data_type": "date", "column_role": "audit_timestamp"},
                    {"name": "total_revenue", "data_type": "numeric", "column_role": "measure"},
                ],
            },
            {
                "name": "obt_retail_analytics",
                "layer": "platinum",
                "kimball_type": "obt",
                "domain": "retail",
                "estimated_row_count": 1500000,
                "grain": ["order_id"],
                "dependencies": ["ref('fct_retail_orders')", "ref('dim_customers')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "column_role": "attribute"}
                ],
            },
        ],
    }
    contract = PlannerContract.model_validate(payload)
    assert len(contract.models) == 8
    dim = next(m for m in contract.models if m.name == "dim_customers")
    assert dim.kimball_type.value == "dimension"
    assert "valid_from" in [c.name for c in dim.columns]


@pytest.mark.parametrize(
    "layer,bad_name",
    [
        ("bronze", "stg_orders"),
        ("silver", "brz_orders"),
        ("gold", "agg_orders"),
        ("platinum", "dim_customers"),
    ],
)
def test_canonical_medallion_prefix_mismatch_rejected(layer, bad_name):
    data = sample_valid_planner_dict()
    data["models"][0]["layer"] = layer
    data["models"][0]["name"] = bad_name
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert layer in str(exc.value).lower()


def test_dimension_without_scd_type_rejected():
    data = sample_valid_planner_dict()
    dim_missing_scd = {
        "name": "dim_products",
        "layer": "gold",
        "kimball_type": "dimension",
        "domain": "sales",
        "estimated_row_count": 5000,
        "grain": ["product_id"],
        "columns": [{"name": "product_id", "data_type": "integer", "column_role": "primary_key"}],
    }
    data["models"] = [dim_missing_scd]
    with pytest.raises(ValidationError) as exc:
        PlannerContract.model_validate(data)
    assert "scd_type" in str(exc.value)
