-- @foreach scope, region
-- Tables or schemas that belong to one region: the data_region tag itself decides who sees them.
-- Do not put this tag on a table that already has an rls_key column: two row filters on one table fail.

CREATE OR REPLACE POLICY filter_tables_tagged_{{region}}
ON {{scope}}
COMMENT 'Tables tagged data_region = {{region}} are visible to managers of {{region}} only'
ROW FILTER {{audit}}.region_allowed
TO `{{regional_group}}`
EXCEPT `{{admin_group}}`, `{{run_as}}`
FOR TABLES
WHEN has_tag_value('data_region', '{{region}}')
USING COLUMNS ('{{region}}');
