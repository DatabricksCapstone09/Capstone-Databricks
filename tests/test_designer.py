"""The Lakeflow Designer workflow runs in every environment: no fixed catalog, schema or user folder."""
import csv

import yaml


def test_the_job_sends_every_parameter_of_the_workflow(project):
    job = yaml.safe_load((project / "resources" / "maven_market.job.yml").read_text())
    tasks = {task["task_key"]: task for task in job["resources"]["jobs"]["maven_market_job"]["tasks"]}
    notebook = tasks["store_targets"]["notebook_task"]
    workflow = (project / "resources" / notebook["notebook_path"]).read_text(encoding="utf-8")
    missing = [name for name in notebook["base_parameters"] if f":{name}" not in workflow]
    assert not missing, f"The Designer file does not use these parameters: {missing}"


def test_targets_file_has_every_store_and_month(project):
    with open(project / "src" / "designer" / "store_targets.csv", encoding="utf-8") as file:
        rows = list(csv.DictReader(file))
    assert len({(row["store_id"], row["month_start"]) for row in rows}) == len(rows) == 24 * 12
