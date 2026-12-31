"""The main job refreshes every dashboard of the bundle."""
import yaml


def test_every_dashboard_is_refreshed_by_the_job(project):
    resources = project / "resources"
    job = yaml.safe_load((resources / "maven_market.job.yml").read_text())["resources"]["jobs"]["maven_market_job"]
    refreshed = {task["dashboard_task"]["dashboard_id"] for task in job["tasks"] if "dashboard_task" in task}
    keys = [path.name.removesuffix(".dashboard.yml") for path in resources.glob("*.dashboard.yml")]
    assert refreshed == {f"${{resources.dashboards.{key}.id}}" for key in keys}
