import pytest

from maven_market.config import Names, load_config


@pytest.fixture(scope="module")
def config(project):
    return load_config(project / "config" / "pipeline_config.json")


def test_names_come_from_the_config(config):
    assert Names(config, "cat").gold("fact_sales") == "cat.gold.fact_sales"
    assert Names(config, "cat").bronze("transactions") == "cat.bronze.transactions_raw"


def test_schema_prefix_separates_developers(config):
    assert Names(config, "cat", "test_").silver("sales") == "cat.test_silver.sales"


def test_all_developers_share_the_central_log(config):
    names = [Names(config, "cat", prefix) for prefix in ("bhavesh_", "roshan_", "venisha_", "")]
    assert {name.audit("audit_logs") for name in names} == {"cat.audit.audit_logs"}
    assert {name.audit("pipeline_metrics") for name in names} == {"cat.audit.pipeline_metrics"}
    assert names[0].audit("pipeline_event_log") == "cat.bhavesh_audit.pipeline_event_log"


def test_unknown_table_is_an_error(config):
    with pytest.raises(KeyError):
        Names(config, "cat").gold("does_not_exist")


def test_every_table_in_the_config_is_known(config):
    tables = config["tables"]
    topics = config["kafka"]["topics"].values()
    for item in [*config["landing"]["datasets"], *config["mongo"]["collections"], *topics]:
        assert item["table"] in tables["bronze"]
    for item in config["governance"]["column_tags"]:
        assert item["table"] in tables[item["layer"]]
    assert set(config["governance"]["gold_table_tags"]) - {"default"} <= set(tables["gold"])


def test_tags_use_allowed_values(config):
    allowed = config["governance"]["governed_tags"]
    used = [item["tags"] for item in config["governance"]["column_tags"]]
    used += list(config["governance"]["gold_table_tags"].values())
    for tags in used:
        for key, value in tags.items():
            assert value in allowed[key]
