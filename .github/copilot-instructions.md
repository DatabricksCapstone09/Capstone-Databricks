# Context for Copilot

Maven Market lakehouse on Azure Databricks. Read `README.md` and `docs/architecture.md` first.

Rules

- Never hardcode table names, paths, topics or quality rules. Add them to `config/pipeline_config.json` and use `Names`.
- Logic goes in `src/maven_market/transforms/` as functions that take and return DataFrames, with a test. Files in `transformations/` only declare tables with `from pyspark import pipelines as dp`.
- Expectations are decorators on `dp.table` and `dp.materialized_view`. Only `dp.create_streaming_table` takes them as arguments.
- Pipelines cannot use JVM libraries, so MongoDB is read in `jobs/load_mongo.py`.
- Secrets only through `dbutils.secrets`. Never commit `.env`.
- Wrap job steps in `audit.stage(...)`.
- A new Gold table needs tags in `governance.gold_table_tags`, or the default ones apply. If it has a `data_region` column, add it to `column_tags`.
- Python 3.12, flake8 with 120 characters. Run `uv run flake8` and `uv run pytest` before a commit.
- Ask before renaming tables, columns or config keys.
