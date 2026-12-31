# Setup guide (POC 5: infrastructure, POC 1: external users)

Add a screenshot after each step. The names in this guide match the config.

## Azure

1. Resource group in Central US.
2. Azure Databricks workspace, Premium tier.
3. Storage account with hierarchical namespace on (ADLS Gen2) and a container `landing-dev`.
4. Key Vault.
5. Access Connector for Azure Databricks. Give its managed identity the role Storage Blob Data Contributor on the storage account.
6. Network: note whether the storage account and Key Vault allow public access or only selected networks, and which networks.

## Unity Catalog

1. In the account console, check that the workspace is attached to a metastore in Central US. New workspaces usually are.
2. In the workspace, create a storage credential from the Access Connector, then an external location for `abfss://landing-dev@<account>.dfs.core.windows.net/`.
3. Create the catalogs once, as an admin. Add `MANAGED LOCATION 'abfss://...'` if Databricks asks for one:

        CREATE CATALOG IF NOT EXISTS maven_market_dev;
        CREATE CATALOG IF NOT EXISTS maven_market_test;
        CREATE CATALOG IF NOT EXISTS maven_market_uc;

   The setup task creates the schemas bronze, silver, gold, semantic and audit.

## Central log

All developers write to the same log tables, `audit_logs` and `pipeline_metrics` in `maven_market_dev.audit`. Create the schema once and let the team write to it:

        CREATE SCHEMA IF NOT EXISTS maven_market_dev.audit;
        GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA maven_market_dev.audit TO `Data_Engineering`;

The tables are append only, so log rows cannot be changed or deleted. Test and prod have their own `audit` schema.

This log knows the job runs. Other activity, such as queries and permission changes, is in the Databricks table `system.access.audit`. An account admin gives access to it, then run `sql/verification/team_activity.sql`:

        GRANT USE CATALOG ON CATALOG system TO `Data_Engineering`;
        GRANT USE SCHEMA ON SCHEMA system.access TO `Data_Engineering`;
        GRANT SELECT ON TABLE system.access.audit TO `Data_Engineering`;

## Landing folders

One folder per dataset in the container `landing-dev`:

- `transactions/`: MavenMarket_Transactions_1997.csv and MavenMarket_Transactions_1998.csv
- `returns/`: MavenMarket_Returns_1997-1998.csv
- `stores/`: MavenMarket_Stores.csv
- `region/`: MavenMarket_Regions.csv
- `calendar/`: MavenMarket_Calendar.csv

A missing or empty folder makes the pipeline fail. Check with `LIST 'abfss://landing-dev@<account>.dfs.core.windows.net/returns/'`.

## Secrets

1. Add four secrets to the Key Vault: `mongodb-connection-string`, `kafka-bootstrap-server`, `kafka-api-key`, `kafka-api-secret`.
2. In the Key Vault, open Access control (IAM). Give yourself Key Vault Administrator, and give the application AzureDatabricks the role Key Vault Secrets User. Without the second role, Databricks gets error 403 when it reads a secret.
3. Create a Key Vault-backed scope called `maven-kv` at `https://<workspace-url>#secrets/createScope`. If you already have a scope, change `secret_scope` in `databricks.yml`.
4. Check it: `databricks secrets list-secrets maven-kv`.
5. In MongoDB Atlas, open Network Access. Serverless compute has no fixed IP address by default, so allow the Databricks serverless ranges or, for a short demo only, 0.0.0.0/0. Remove that entry afterwards.

## Groups

Create these account groups and add their members: `Admin`, `Data_Compliance`, `Regional_Managers`, `Data_Engineering`. The names are in `config/pipeline_config.json`. The governance job fails if a group is missing.

Map each regional manager to a region (EU, NA, APAC or ALL) in `config/user_region_mapping.csv`, then deploy and run the main job.

## POC 1: external user

1. Microsoft Entra ID: Users, Invite external user, enter the consultant's email. They accept the invitation.
2. Databricks account console: User management, add the user, or let automatic identity management or SCIM sync them.
3. Add the user to `Regional_Managers`.
4. Account console: Workspaces, your workspace, Permissions, assign the group as User.
5. Workspace settings, Identity and access: give the group Workspace access or Consumer access only. Do not give unrestricted cluster creation.
6. Add the email to `config/user_region_mapping.csv`, deploy and run the main job.
7. Evidence: sign in as that user, open the Regional Sales dashboard, run `sql/verification/abac_checks.sql`.

## Service principal and GitHub

The shared environments belong to a service principal, not to one person.

1. Databricks workspace settings, Identity and access, Service principals: add one called `sp-maven-market`.
2. Create an OAuth secret for it and copy the client id and the secret.
3. Add it to the group `Data_Engineering` and make it a workspace admin, because the governance job creates tags and policies.
4. Give it access:

        GRANT ALL PRIVILEGES, MANAGE ON CATALOG maven_market_test TO `<client id>`;
        GRANT ALL PRIVILEGES, MANAGE ON CATALOG maven_market_uc TO `<client id>`;
        GRANT READ FILES ON EXTERNAL LOCATION ext_maven_landing_dev TO `<client id>`;

   Then: `databricks secrets put-acl maven-kv <client id> READ`. On the SQL warehouse, give it Can use.
5. GitHub repository settings, Secrets and variables, Actions: add `DATABRICKS_CLIENT_ID` and `DATABRICKS_CLIENT_SECRET`.
6. GitHub branch protection for `dev` and `main`: require a pull request, one approval and the check `test`.
