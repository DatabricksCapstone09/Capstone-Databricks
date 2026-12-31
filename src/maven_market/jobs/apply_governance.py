"""Governance job: governed tags, ABAC policies, grants and the cluster policy.

Needs a workspace admin and the groups from the config. Safe to run again.
"""
from maven_market.jobs.common import start
from maven_market.sql_files import run_folder


def governed_tag_statements(taxonomy):
    return [
        f"CREATE GOVERNED TAG {key} VALUES ({', '.join(repr(value) for value in values)})"
        for key, values in taxonomy.items()
    ]


def policy_inputs(names, run_as):
    """Values and lists for the SQL files in sql/governance.

    The test and prod catalogs get one policy on the catalog. A developer copy (with a schema prefix)
    gets the same policies on its own schemas, so it never touches a teammate's tables.
    """
    governance = names.config["governance"]
    if names.schema_prefix:
        scopes = [f"SCHEMA {names.schema(layer)}" for layer in ("bronze", "silver", "gold", "semantic")]
    else:
        scopes = [f"CATALOG {names.catalog}"]
    values = {key: value for key, value in governance.items() if isinstance(value, str)}
    values["run_as"] = run_as
    first, second = governance["required_gold_tags"]
    values.update(required_tag_1=first, required_tag_2=second)
    return values, {"scope": scopes, "region": governance["governed_tags"]["data_region"]}


def apply_cluster_policy(client, name, definition, group):
    existing = [policy for policy in client.cluster_policies.list() if policy.name == name]
    if existing:
        policy_id = existing[0].policy_id
        client.cluster_policies.edit(policy_id=policy_id, name=name, definition=definition)
    else:
        policy_id = client.cluster_policies.create(name=name, definition=definition).policy_id

    from databricks.sdk.service.iam import AccessControlRequest, PermissionLevel

    client.permissions.update(
        request_object_type="cluster-policies",
        request_object_id=policy_id,
        access_control_list=[AccessControlRequest(group_name=group, permission_level=PermissionLevel.CAN_USE)],
    )
    return policy_id


def main():
    job = start("apply_governance", "run-as")
    governance = job.config["governance"]
    with job.audit as audit:
        with audit.stage("governed_tags") as stage:
            created = 0
            for statement in governed_tag_statements(governance["governed_tags"]):
                try:
                    job.spark.sql(statement)
                    created += 1
                except Exception as error:
                    if "ALREADY_EXISTS" not in str(error).upper().replace(" ", "_"):
                        raise
            stage.records = created
        values, lists = policy_inputs(job.names, job.args.run_as)
        run_folder(job.spark, job.project / "sql" / "governance", job.names, audit, values, lists)
        with audit.stage("cluster_policy") as stage:
            from databricks.sdk import WorkspaceClient

            definition = (job.project / "governance" / "cluster_policy.json").read_text(encoding="utf-8")
            stage.message = apply_cluster_policy(
                WorkspaceClient(), governance["cluster_policy_name"], definition, governance["engineering_group"]
            )


if __name__ == "__main__":
    main()
