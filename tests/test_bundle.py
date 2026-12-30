"""Check that the bundle files, the package and the code fit together."""
import tomllib

import pytest
import yaml


@pytest.fixture(scope="module")
def resources(project):
    merged = {}
    for path in sorted((project / "resources").glob("*.yml")):
        for kind, items in yaml.safe_load(path.read_text())["resources"].items():
            merged.setdefault(kind, {}).update(items)
    return merged


def test_job_tasks_use_existing_entry_points(project, resources):
    scripts = tomllib.loads((project / "pyproject.toml").read_text())["project"]["scripts"]
    used = {t["python_wheel_task"]["entry_point"] for job in resources["jobs"].values()
            for t in job["tasks"] if "python_wheel_task" in t}
    assert used <= set(scripts)


def test_dashboard_files_exist_and_hide_credentials(project, resources):
    for dashboard in resources.get("dashboards", {}).values():
        assert (project / "resources" / dashboard["file_path"]).is_file()
        assert dashboard["embed_credentials"] is False


def test_pipeline_code_has_no_hardcoded_locations(project):
    for path in (project / "src/maven_market_etl/transformations").glob("*.py"):
        text = path.read_text()
        assert "maven_market_uc" not in text and "maven_market_dev" not in text and "quantity >" not in text
