-- Functions used by the ABAC policies

CREATE OR REPLACE FUNCTION {{audit}}.mask_pii(value STRING)
RETURNS STRING
COMMENT 'A birth date keeps its year, an account number keeps its last 4 digits, other text is hidden'
RETURN CASE
  WHEN value IS NULL THEN NULL
  WHEN value RLIKE '^[0-9]{4}-[0-9]{2}-[0-9]{2}$' THEN concat(left(value, 4), '-**-**')
  WHEN value RLIKE '^[0-9]{8,}$' THEN concat('*******', right(value, 4))
  ELSE '****'
END;

CREATE OR REPLACE FUNCTION {{audit}}.region_allowed(row_region STRING)
RETURNS BOOLEAN
COMMENT 'True when the current user is mapped to this region in user_region_mapping'
RETURN EXISTS (
  SELECT 1
  FROM {{audit.user_region_mapping}} AS m
  WHERE m.user_email = lower(session_user())
    AND (m.data_region = row_region OR m.data_region = '{{all_regions_value}}')
);

CREATE OR REPLACE FUNCTION {{audit}}.deny_all()
RETURNS BOOLEAN
COMMENT 'Hides every row'
RETURN FALSE;
