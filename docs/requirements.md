# Requirements map

Section of the brief, and where it is covered.

## Built in this repository

- 4B Cluster policy: `governance/cluster_policy.json`, applied by the governance job
- 4C Batch: `bronze_batch.py`. NoSQL: `jobs/load_mongo.py`. Kafka: `bronze_kafka.py`. Metadata: `transforms/bronze.py`
- 4D Bronze, Silver, Gold: `src/maven_market_etl/transformations/`. SCD Type 2: `silver_dimensions.py`. Rules, paths and tables: `config/pipeline_config.json`
- 4F Logging: `src/maven_market/audit.py`, central table `audit.audit_logs` for all developers
- 4G Tags, masking, row filter, Gold rule: `config/pipeline_config.json`, `sql/governance/`, `jobs/apply_tags.py`, `jobs/apply_governance.py`
- 4H Bundle: `databricks.yml`, `resources/`. CI/CD: `.github/workflows/deploy.yml`
- 5 Dashboards: `src/dashboards/`
- 7 Tests: `tests/`. ABAC proof: `sql/verification/abac_checks.sql`. Diagrams: `docs/architecture.md`. Rationale: `docs/well_architected.md`

## Needs your workspace

- 4A Setup document: `docs/setup_guide.md` has the steps, screenshots are missing
- 4E Lakeflow Designer: build it on the canvas with the steps in `docs/lakeflow_designer.md`
- POC 1 to 6: steps are in `docs/`, results come from your runs
- Cost report with 1 and 3 year TCO: not included. Base it on the real usage in `system.billing.usage` after a few runs

## To confirm with the mentor

- Customers come from MongoDB (section 1), but section 4C lists them as CSV.
- The brief names stores in Europe and Asia, the data has none. So EU and APAC stay empty.
- The extra schema `semantic` for the platinum layer.
- Unity Catalog cannot block an untagged table at creation. The project hides it and fails the job instead.
- There is no promotions data in the files.
- The files have no email or credit card, so masking uses the personal columns that exist: name, address, account number and birth date.
