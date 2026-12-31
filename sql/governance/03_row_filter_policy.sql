-- @foreach scope
-- Tables that hold several regions: filter each row by its data_region column (tagged rls_key = data_region).

CREATE OR REPLACE POLICY filter_rows_by_region
ON {{scope}}
COMMENT 'Regional managers only see rows of their mapped region'
ROW FILTER {{audit}}.region_allowed
TO `{{regional_group}}`
EXCEPT `{{admin_group}}`, `{{run_as}}`
FOR TABLES
MATCH COLUMNS has_tag_value('rls_key', 'data_region') AS region_column
USING COLUMNS (region_column);
