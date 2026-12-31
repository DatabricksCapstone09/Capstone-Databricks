# Well-Architected rationale

How the design answers the 7 pillars, and what is still open.

## Data and AI governance

- One Unity Catalog hierarchy per environment, with five governed tags defined in the config.
- One masking policy for all PII columns, driven by a tag. New tagged columns are covered without new code.
- Lineage from Bronze to the dashboards comes from Unity Catalog, because every step runs inside it.
- Open: classification tags are assigned from the config by hand. Automatic data classification could suggest them.

## Interoperability and usability

- Open formats: Delta tables, CSV, JSON and Kafka.
- Metric views define each KPI once. Dashboards and Genie use the same definition.
- Analysts prepare data themselves in Lakeflow Designer.

## Operational excellence

- Bundle, GitHub Actions and one config file. No manual changes in production.
- Developers get their own schemas in dev.
- Every job step writes its duration, records and errors to `audit_logs`.

## Security, compliance and privacy

- Credentials only in Key Vault. Storage access through a managed identity.
- Masks and row filters are evaluated for the person who runs the query, also through metric views and dashboards.
- Names, address, account number and birth date are masked for everyone outside Admin and Data_Compliance.
- Open: in Silver the birth date is a date column, which the text mask does not cover. Only data engineers can read Silver.
- The shared environments are deployed by a service principal, so no personal account owns production.

## Reliability

- Streaming checkpoints and append-only Bronze, so Silver and Gold can be rebuilt.
- Bad Kafka messages go to a quarantine table instead of stopping the pipeline.
- The MongoDB task retries once, and metrics are collected even when the pipeline fails.
- Open: Kafka keeps messages for a limited time. If the pipeline stops for longer than the topic retention, messages are lost.

## Performance efficiency

- Serverless compute scales with the load.
- Facts are clustered by date and store, the usual filters.
- Small dimensions are broadcast in joins.

## Cost optimization

- Triggered runs instead of an always-on stream.
- Cluster policy for engineers: at most 2 workers, at most 30 minutes idle, D and F series only, tag `project: maven_market`.
- The pipeline and the jobs carry the same tag, so their cost can be reported from `system.billing.usage`.
