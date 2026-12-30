"""Job task: set missing tags from the config, then enforce the Gold tag rule.

Tags stay on a table, so a normal run changes nothing. The task still runs every time,
because a new or rebuilt table starts without tags, and the check must catch that.
"""
from maven_market.jobs.common import start

INTERNAL_PREFIX = "__"  # Databricks keeps hidden tables like __materialization_mat_... behind each materialized view
ALTER = {"MATERIALIZED_VIEW": "MATERIALIZED VIEW", "STREAMING_TABLE": "STREAMING TABLE"}


def _tag_list(tags):
    return ", ".join(f"'{key}' = '{value}'" for key, value in tags.items())


def wanted_tags(names):
    """Every (layer, table key, column, tags) from the config. The column is empty for a table tag."""
    governance = names.config["governance"]
    table_tags = governance["gold_table_tags"]
    for key in names.config["tables"]["gold"]:
        yield "gold", key, "", table_tags.get(key, table_tags["default"])
    for item in governance["column_tags"]:
        for column in item["columns"]:
            yield item["layer"], item["table"], column, item["tags"]


def build_statements(names, kinds, existing):
    """ALTER statements for tags that are not set yet.

    kinds maps (layer, table name) to the Unity Catalog table type.
    existing holds (schema, table, column, tag, value) for every tag already in the catalog.
    """
    statements = []
    for layer, key, column, tags in wanted_tags(names):
        table = names.config["tables"][layer][key]
        location = (names.schema_name(layer), table, column)
        if all((*location, tag, value) in existing for tag, value in tags.items()):
            continue
        kind = ALTER.get(kinds.get((layer, table)), "TABLE")
        target = f"ALTER COLUMN {column} " if column else ""
        statements.append(f"ALTER {kind} {names.table(layer, key)} {target}SET TAGS ({_tag_list(tags)})")
    return statements


def existing_tags(spark, names):
    rows = spark.sql(
        f"SELECT schema_name, table_name, '' AS column_name, tag_name, tag_value "
        f"FROM {names.catalog}.information_schema.table_tags UNION ALL "
        f"SELECT schema_name, table_name, column_name, tag_name, tag_value "
        f"FROM {names.catalog}.information_schema.column_tags"
    ).collect()
    return {tuple(row) for row in rows}


def table_kinds(spark, names):
    layers = {names.schema_name(layer): layer for layer in names.config["schemas"]}
    rows = spark.sql(
        f"SELECT table_schema, table_name, table_type FROM {names.catalog}.information_schema.tables"
    ).collect()
    return {(layers[r.table_schema], r.table_name): r.table_type for r in rows if r.table_schema in layers}


def untagged_tables(tables, tags, required):
    """Tables that miss at least one required tag. tags is a list of (table, tag name)."""
    present = set(tags)
    own_tables = [table for table in tables if not table.startswith(INTERNAL_PREFIX)]
    return sorted(table for table in own_tables if any((table, tag) not in present for tag in required))


def main():
    job = start("apply_tags")
    names, spark = job.names, job.spark
    with job.audit as audit:
        kinds = table_kinds(spark, names)
        with audit.stage("apply_tags") as stage:
            statements = build_statements(names, kinds, existing_tags(spark, names))
            for statement in statements:
                spark.sql(statement)
            stage.records = len(statements)
            stage.message = f"{len(statements)} new or changed tags"
        with audit.stage("check_gold_tags") as stage:
            tags = [(row[1], row[3]) for row in existing_tags(spark, names) if row[0] == names.schema_name("gold")]
            tables = [t for (layer, t) in kinds if layer == "gold" and not t.startswith(INTERNAL_PREFIX)]
            required = job.config["governance"]["required_gold_tags"]
            missing = untagged_tables(tables, tags, required)
            stage.records = len(tables)
            if missing:
                raise ValueError(f"Gold tables without the tags {required}: {missing}")


if __name__ == "__main__":
    main()
