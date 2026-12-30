"""Create the platinum views on local Spark, to test every KPI formula and dashboard query.

Open-source Spark knows metric views, but only an older YAML version without joins.
So the joins are run first, into one view with a struct per joined table (source, store, product, ...).
The formulas like SUM(source.revenue) or store.store_name then work unchanged.
"""
import re

import yaml

from maven_market.sql_files import load_statements


def create_views(spark, project, names, folders=("semantic", "platform")):
    for folder in folders:
        for path in sorted((project / "sql" / folder).glob("*.sql")):
            for statement in load_statements(path, names):
                if "WITH METRICS" in statement:
                    _create_metric_view(spark, statement)
                else:
                    spark.sql(statement)


def _create_metric_view(spark, statement):
    view = re.search(r"VIEW\s+(\S+)", statement).group(1)
    # BaseLoader keeps "on" as text, YAML 1.1 would read it as true
    spec = yaml.load(statement.split("$$")[1], Loader=yaml.BaseLoader)
    columns, tables = ["struct(source.*) AS source"], [f"{spec['source']} AS source"]
    for join in spec["joins"]:
        columns.append(f"struct({join['name']}.*) AS {join['name']}")
        tables.append(f"LEFT JOIN {join['source']} AS {join['name']} ON {join['on']}")
    spark.sql(f"CREATE OR REPLACE VIEW {view}_joined AS SELECT {', '.join(columns)} FROM {' '.join(tables)}")
    local = {
        "version": "0.1",
        "source": f"{view}_joined",
        "dimensions": [{"name": d["name"], "expr": d["expr"]} for d in spec["dimensions"]],
        "measures": [{"name": m["name"], "expr": m["expr"]} for m in spec["measures"]],
    }
    body = yaml.safe_dump(local, sort_keys=False)
    spark.sql(f"DROP VIEW IF EXISTS {view}")  # local Spark cannot replace a metric view
    spark.sql(f"CREATE VIEW {view} WITH METRICS LANGUAGE YAML AS $$\n{body}$$")
