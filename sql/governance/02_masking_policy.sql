-- @foreach scope
-- One tag-based policy: any column tagged classification = PII is masked. No column names here.
-- The pipeline's own identity is exempt, otherwise it would store masked data in Gold.

CREATE OR REPLACE POLICY mask_pii_columns
ON {{scope}}
COMMENT 'Mask columns tagged classification = PII'
COLUMN MASK {{audit}}.mask_pii
TO `{{all_users_group}}`
EXCEPT `{{admin_group}}`, `{{compliance_group}}`, `{{run_as}}`
FOR TABLES
MATCH COLUMNS has_tag_value('classification', 'PII') AS pii_column
ON COLUMN pii_column;
