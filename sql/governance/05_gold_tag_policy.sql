-- Structural rule for Gold. Unity Catalog cannot reject CREATE TABLE because of a missing tag,
-- so a table without both tags returns no rows, and the apply_tags task fails the job.

CREATE OR REPLACE POLICY hide_untagged_gold_tables
ON SCHEMA {{gold}}
COMMENT 'Gold tables need {{required_tag_1}} and {{required_tag_2}}. Until then they return no rows'
ROW FILTER {{audit}}.deny_all
TO `{{all_users_group}}`
EXCEPT `{{admin_group}}`, `{{run_as}}`
FOR TABLES
WHEN NOT (has_tag('{{required_tag_1}}') AND has_tag('{{required_tag_2}}'));
