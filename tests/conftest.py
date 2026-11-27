import copy
import pytest


@pytest.fixture
def ecommerce_medallion_payload():
    """Full Kimball & Medallion e-commerce scenario (staging, intermediate, fact, SCD2 dimension)."""
    return copy.deepcopy({
        "project_name": "enterprise_dw",
        "warehouse": "duckdb",
        "domain": "sales",
        "sources": [
            {
                "name": "raw_crm",
                "schema_name": "raw_crm",
                "database": "analytics",
                "description": "Core CRM transactional system",
                "tables": [
                    {
                        "name": "orders",
                        "description": "Raw inbound order items",
                        "columns": [
                            {"name": "id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
                            {"name": "customer_id", "data_type": "integer", "data_tests": ["not_null"]},
                            {"name": "order_date", "data_type": "date"},
                            {"name": "amount", "data_type": "numeric"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "stg_orders",
                "layer": "staging",
                "domain": "sales",
                "estimated_row_count": 45000,
                "is_time_series": False,
                "grain": ["order_id"],
                "dependencies": ["source('raw_crm', 'orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "integer", "data_tests": ["not_null"]},
                    {"name": "amount", "data_type": "numeric"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_stg_orders_sanitization",
                        "description": "Ensure raw staging orders map cleanly to integer surrogate IDs",
                        "given": [
                            {
                                "input": "source('raw_crm', 'orders')",
                                "rows": [{"id": 1, "customer_id": 10, "order_date": "2026-01-01", "amount": 99.99}],
                            }
                        ],
                        "expect": {
                            "rows": [{"order_id": 1, "customer_id": 10, "amount": 99.99}],
                        },
                    }
                ],
            },
            {
                "name": "int_orders_enriched",
                "layer": "intermediate",
                "domain": "sales",
                "estimated_row_count": 150000,
                "is_time_series": False,
                "grain": ["order_id"],
                "dependencies": ["ref('stg_orders')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "integer"},
                    {"name": "order_value_tier", "data_type": "varchar"},
                ],
                "tdd_fixtures": [],
            },
            {
                "name": "fct_orders",
                "layer": "mart",
                "domain": "sales",
                "estimated_row_count": 2500000,
                "is_time_series": True,
                "grain": ["order_id"],
                "dependencies": ["ref('int_orders_enriched')"],
                "columns": [
                    {"name": "order_id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "integer"},
                    {"name": "net_sales", "data_type": "numeric"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_fct_orders_calculation",
                        "description": "Validate net sales calculation and tier aggregation",
                        "given": [
                            {
                                "input": "ref('int_orders_enriched')",
                                "rows": [{"order_id": 1, "customer_id": 10, "order_value_tier": "HIGH"}],
                            }
                        ],
                        "expect": {
                            "rows": [{"order_id": 1, "customer_id": 10, "net_sales": 100.0}],
                        },
                    }
                ],
            },
            {
                "name": "dim_customers",
                "layer": "mart",
                "domain": "sales",
                "estimated_row_count": 35000,
                "is_time_series": False,
                "grain": ["customer_id"],
                "scd_type": "type_2",
                "dependencies": ["ref('stg_orders')"],
                "columns": [
                    {"name": "customer_id", "data_type": "integer", "data_tests": ["unique", "not_null"]},
                    {"name": "valid_from", "data_type": "timestamp"},
                    {"name": "valid_to", "data_type": "timestamp"},
                    {"name": "is_current", "data_type": "boolean"},
                ],
                "tdd_fixtures": [],
            },
        ],
    })


@pytest.fixture
def cloud_finops_payload():
    """Cloud FinOps AWS CUR scenario testing dotted source notation (`raw_aws_cur.line_items`)."""
    return copy.deepcopy({
        "project_name": "cloud_finops_dw",
        "warehouse": "duckdb",
        "domain": "finops",
        "sources": [
            {
                "name": "raw_aws_cur",
                "schema_name": "raw_aws_cur",
                "database": "analytics",
                "description": "AWS Cost and Usage Report raw ingestion",
                "tables": [
                    {
                        "name": "line_items",
                        "description": "Raw billing line items",
                        "columns": [
                            {"name": "identity_line_item_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                            {"name": "bill_payer_account_id", "data_type": "varchar", "data_tests": ["not_null"]},
                            {"name": "line_item_usage_start_date", "data_type": "timestamp"},
                            {"name": "line_item_unblended_cost", "data_type": "numeric"},
                            {"name": "product_product_name", "data_type": "varchar"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "stg_aws_cur",
                "layer": "staging",
                "domain": "finops",
                "estimated_row_count": 50000,
                "is_time_series": False,
                "grain": ["identity_line_item_id"],
                "dependencies": ["raw_aws_cur.line_items"],
                "columns": [
                    {"name": "identity_line_item_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                    {"name": "bill_payer_account_id", "data_type": "varchar", "data_tests": ["not_null"]},
                    {"name": "line_item_unblended_cost", "data_type": "numeric"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_stg_aws_cur_filtering",
                        "description": "Validate cost mapping and row ingestion",
                        "given": [
                            {
                                "input": "source('raw_aws_cur', 'line_items')",
                                "rows": [
                                    {
                                        "identity_line_item_id": "item_1",
                                        "bill_payer_account_id": "123456789012",
                                        "line_item_unblended_cost": 15.5,
                                    }
                                ],
                            }
                        ],
                        "expect": {
                            "rows": [
                                {
                                    "identity_line_item_id": "item_1",
                                    "bill_payer_account_id": "123456789012",
                                    "line_item_unblended_cost": 15.5,
                                }
                            ]
                        },
                    }
                ],
            },
            {
                "name": "int_aws_cur_daily",
                "layer": "intermediate",
                "domain": "finops",
                "estimated_row_count": 120000,
                "is_time_series": False,
                "grain": ["identity_line_item_id"],
                "dependencies": ["stg_aws_cur"],
                "columns": [
                    {"name": "identity_line_item_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                    {"name": "bill_payer_account_id", "data_type": "varchar"},
                    {"name": "line_item_unblended_cost", "data_type": "numeric"},
                ],
                "tdd_fixtures": [],
            },
            {
                "name": "fct_cloud_costs",
                "layer": "mart",
                "domain": "finops",
                "estimated_row_count": 2000000,
                "is_time_series": True,
                "grain": ["identity_line_item_id"],
                "dependencies": ["int_aws_cur_daily"],
                "columns": [
                    {"name": "identity_line_item_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                    {"name": "bill_payer_account_id", "data_type": "varchar"},
                    {"name": "line_item_unblended_cost", "data_type": "numeric"},
                ],
                "tdd_fixtures": [],
            },
        ],
    })


@pytest.fixture
def saas_billing_payload():
    """SaaS Billing Stripe MRR scenario testing ViewStrategy + IncrementalMergeStrategy."""
    return copy.deepcopy({
        "project_name": "saas_analytics",
        "warehouse": "duckdb",
        "domain": "finance",
        "sources": [
            {
                "name": "stripe_raw",
                "tables": [
                    {
                        "name": "charges",
                        "columns": [
                            {"name": "charge_id", "data_type": "varchar"},
                            {"name": "customer_id", "data_type": "varchar"},
                            {"name": "amount_cents", "data_type": "integer"},
                            {"name": "created_at", "data_type": "timestamp"},
                        ],
                    }
                ],
            }
        ],
        "models": [
            {
                "name": "stg_stripe_charges",
                "layer": "staging",
                "domain": "finance",
                "estimated_row_count": 85000,
                "is_time_series": False,
                "grain": ["charge_id"],
                "dependencies": ["source('stripe_raw', 'charges')"],
                "columns": [
                    {"name": "charge_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                    {"name": "customer_id", "data_type": "varchar", "data_tests": ["not_null"]},
                    {"name": "amount_usd", "data_type": "numeric"},
                ],
                "tdd_fixtures": [
                    {
                        "test_name": "test_cents_to_usd_conversion",
                        "given": [
                            {
                                "input": "source('stripe_raw', 'charges')",
                                "rows": [{"charge_id": "ch_1", "customer_id": "cus_1", "amount_cents": 2900}],
                            }
                        ],
                        "expect": {
                            "rows": [{"charge_id": "ch_1", "customer_id": "cus_1", "amount_usd": 29.0}],
                        },
                    }
                ],
            },
            {
                "name": "fct_mrr_movements",
                "layer": "mart",
                "domain": "finance",
                "estimated_row_count": 1200000,
                "is_time_series": True,
                "grain": ["charge_id"],
                "dependencies": ["ref('stg_stripe_charges')"],
                "columns": [
                    {"name": "charge_id", "data_type": "varchar", "data_tests": ["unique", "not_null"]},
                    {"name": "mrr_delta", "data_type": "numeric"},
                ],
                "tdd_fixtures": [],
            },
        ],
    })


@pytest.fixture
def pii_violation_payload():
    """Governance failure scenario: PII column flagged without mandatory pii_type classification."""
    return copy.deepcopy({
        "project_name": "enterprise_dw",
        "warehouse": "duckdb",
        "domain": "sales",
        "sources": [],
        "models": [
            {
                "name": "stg_customer_sensitive",
                "layer": "staging",
                "domain": "sales",
                "estimated_row_count": 15000,
                "is_time_series": False,
                "grain": ["customer_id"],
                "dependencies": [],
                "columns": [
                    {"name": "customer_id", "data_type": "integer"},
                    {"name": "social_security_num", "data_type": "varchar", "is_pii": True, "pii_type": ""},
                ],
                "tdd_fixtures": [],
            }
        ],
    })


@pytest.fixture
def dag_cycle_payload():
    """Graph failure scenario: Cyclical dependency stg_orders <-> fct_orders."""
    return copy.deepcopy({
        "project_name": "cyclical_pipeline",
        "warehouse": "duckdb",
        "domain": "sales",
        "sources": [],
        "models": [
            {
                "name": "stg_orders",
                "layer": "staging",
                "domain": "sales",
                "estimated_row_count": 10000,
                "is_time_series": False,
                "grain": ["id"],
                "dependencies": ["ref('fct_orders')"],
                "columns": [{"name": "id", "data_type": "integer"}],
                "tdd_fixtures": [],
            },
            {
                "name": "fct_orders",
                "layer": "mart",
                "domain": "sales",
                "estimated_row_count": 10000,
                "is_time_series": False,
                "grain": ["id"],
                "dependencies": ["ref('stg_orders')"],
                "columns": [{"name": "id", "data_type": "integer"}],
                "tdd_fixtures": [],
            },
        ],
    })
