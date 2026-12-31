import pytest

from maven_market.config import Names, load_config
from maven_market.jobs.apply_tags import build_statements, untagged_tables


@pytest.fixture(scope="module")
def config(project):
    return load_config(project / "config" / "pipeline_config.json")


def test_tag_statements_use_the_right_object_type(config):
    kinds = {("gold", "fact_sales"): "MATERIALIZED_VIEW", ("silver", "customers"): "STREAMING_TABLE"}
    statements = build_statements(Names(config, "cat"), kinds, set())
    assert any(s.startswith("ALTER MATERIALIZED VIEW cat.gold.fact_sales SET TAGS") for s in statements)
    assert any(s.startswith("ALTER STREAMING TABLE cat.silver.customers ALTER COLUMN first_name") for s in statements)
    assert any(s.startswith("ALTER TABLE cat.bronze.customers_raw") for s in statements)


def test_existing_tags_are_not_set_again(config):
    names = Names(config, "cat", "me_")
    existing = {("me_gold", "dim_date", "", "owner_team", "data_engineering"),
                ("me_gold", "dim_date", "", "data_sensitivity", "low"),
                ("me_gold", "dim_date", "", "classification", "Public"),
                ("me_gold", "dim_store", "", "owner_team", "data_engineering"),
                ("me_gold", "dim_product", "product_cost", "classification", "Financial")}
    statements = build_statements(names, {}, existing)
    assert not any("dim_date" in s or "product_cost" in s for s in statements)
    assert any("me_gold.dim_store SET TAGS" in s for s in statements)  # one of its tags is still missing


def test_untagged_gold_table_is_found():
    tags = [("a", "owner_team"), ("a", "data_sensitivity"), ("b", "owner_team")]
    tables = ["a", "b", "c", "__materialization_mat_94605cd7_dim_store_1"]
    assert untagged_tables(tables, tags, ["owner_team", "data_sensitivity"]) == ["b", "c"]
