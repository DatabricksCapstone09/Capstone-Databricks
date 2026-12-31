import pytest

from maven_market.config import Names, load_config
from maven_market.sql_files import render, split_statements


@pytest.fixture(scope="module")
def config(project):
    return load_config(project / "config" / "pipeline_config.json")


def test_split_ignores_semicolons_in_text_comments_and_yaml():
    text = "-- a; b\nSELECT ';' ;\nCREATE VIEW v AS $$ x; y $$;"
    assert split_statements(text) == ["SELECT ';'", "CREATE VIEW v AS $$ x; y $$"]


def test_unknown_placeholder_is_an_error(config):
    with pytest.raises(KeyError):
        render("{{gold.typo}}", Names(config, "cat"), {})
