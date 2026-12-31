-- Access by group. Nobody except the pipeline owner can create tables in Gold.

GRANT USE CATALOG ON CATALOG {{catalog}} TO `{{regional_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{gold}} TO `{{regional_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{semantic}} TO `{{regional_group}}`;

GRANT USE CATALOG ON CATALOG {{catalog}} TO `{{compliance_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{gold}} TO `{{compliance_group}}`;

GRANT USE CATALOG ON CATALOG {{catalog}} TO `{{engineering_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{bronze}} TO `{{engineering_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{silver}} TO `{{engineering_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{gold}} TO `{{engineering_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{semantic}} TO `{{engineering_group}}`;
GRANT USE SCHEMA, SELECT ON SCHEMA {{audit}} TO `{{engineering_group}}`;
