import json
import re
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from maven_market.config import Names, load_config
from maven_market.jobs.apply_governance import apply_cluster_policy, governed_tag_statements, policy_inputs
from maven_market.sql_files import load_statements


@pytest.fixture(scope="module")
def config(project):
    return load_config(project / "config" / "pipeline_config.json")


def policy_sql(project, names):
    values, lists = policy_inputs(names, "owner@example.com")
    files = sorted((project / "sql" / "governance").glob("*.sql"))
    return [s for path in files for s in load_statements(path, names, values, lists)]


def test_no_placeholder_is_left(project, config):
    statements = policy_sql(project, Names(config, "cat"))
    assert statements and not any("{{" in s for s in statements)


def test_prod_has_one_masking_policy_bound_to_the_tag(project, config):
    masks = [s for s in policy_sql(project, Names(config, "cat")) if "COLUMN MASK" in s]
    assert len(masks) == 1
    assert "ON CATALOG cat" in masks[0] and "has_tag_value('classification', 'PII')" in masks[0]
    assert not re.search(r"birthdate|acct", masks[0], re.IGNORECASE)


def test_developer_policies_stay_in_their_own_schemas(project, config):
    policies = [s for s in policy_sql(project, Names(config, "cat", "me_")) if "CREATE OR REPLACE POLICY" in s]
    assert policies and all("ON SCHEMA cat.me_" in s for s in policies)


def test_every_policy_exempts_the_pipeline_owner(project, config):
    policies = [s for s in policy_sql(project, Names(config, "cat")) if "CREATE OR REPLACE POLICY" in s]
    assert all("`owner@example.com`" in s.split("EXCEPT")[1] for s in policies)


def test_mask_function_hides_pii(spark, project, config):
    path = project / "sql" / "governance" / "01_functions.sql"
    statement = load_statements(path, Names(config, "cat"), {"all_regions_value": "ALL"})[0]
    body = statement.split("\nRETURN ", 1)[1]
    rows = spark.sql(f"SELECT value, {body} AS masked FROM VALUES ('1961-08-26'), "
                     "('87462024688'), ('Sheri'), (NULL) AS t(value)").collect()
    assert [r.masked for r in rows] == ["1961-**-**", "*******4688", "****", None]


def test_region_function_only_allows_mapped_regions(spark, project, config):
    path = project / "sql" / "governance" / "01_functions.sql"
    statement = load_statements(path, Names(config, "cat"), {"all_regions_value": "ALL"})[1]
    query = statement.split("\nRETURN ", 1)[1].replace("cat.audit.user_region_mapping", "mapping")
    query = query.replace("lower(session_user())", "'{user}'").replace("row_region", "'{region}'")
    spark.sql("CREATE OR REPLACE TEMP VIEW mapping AS SELECT * FROM VALUES ('eu@x.com', 'EU'), ('boss@x.com', 'ALL') "
              "AS t(user_email, data_region)")

    def allowed(user, region):
        return spark.sql("SELECT " + query.format(user=user, region=region) + " AS ok").first().ok

    assert allowed("eu@x.com", "EU") and not allowed("eu@x.com", "NA")
    assert allowed("boss@x.com", "NA") and not allowed("stranger@x.com", "NA")


def test_governed_tags_come_from_the_config():
    statements = governed_tag_statements({"data_region": ["EU", "NA"]})
    assert statements == ["CREATE GOVERNED TAG data_region VALUES ('EU', 'NA')"]


def test_cluster_policy_limits(project):
    policy = json.loads((project / "governance" / "cluster_policy.json").read_text())
    assert policy["num_workers"]["maxValue"] == 2 and policy["autoscale.max_workers"]["maxValue"] == 2
    assert policy["autotermination_minutes"]["maxValue"] == 30 and policy["autotermination_minutes"]["minValue"] > 0
    assert policy["custom_tags.project"] == {"type": "fixed", "value": "maven_market"}


def test_cluster_policy_is_updated_not_duplicated():
    pytest.importorskip("databricks.sdk")
    client = MagicMock()
    client.cluster_policies.list.return_value = [SimpleNamespace(name="p", policy_id="1")]
    assert apply_cluster_policy(client, "p", "{}", "team") == "1"
    client.cluster_policies.create.assert_not_called()
