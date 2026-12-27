# Maven Market lakehouse

Retail analytics on Azure Databricks: Bronze, Silver, Gold, metric views and dashboards, deployed with a Declarative Automation Bundle.

- `databricks.yml`: the bundle with the environments dev, test and prod
- `config/`: tables, paths, topics, quality rules, tags and groups
- `src/maven_market/`: shared Python package

One branch per feature, a pull request to `dev`, one review. Nobody pushes to `dev` or `main` directly.
