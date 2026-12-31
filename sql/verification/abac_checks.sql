-- POC 3: proof that tags drive masking and row filtering.
-- Run in the SQL editor, first as a member of Admin, then as a member of Regional_Managers. Compare the results.
-- For test, replace the catalog with maven_market_test.

USE CATALOG maven_market_uc;

-- 1. Who am I, and which regions am I mapped to?
SELECT session_user() AS me, is_account_group_member('Admin') AS is_admin,
       is_account_group_member('Regional_Managers') AS is_regional_manager;
SELECT * FROM audit.user_region_mapping; -- admins and data engineers only

-- 2. Masking. Admin: real values. Others: ****, *******4688 and 1961-**-**
SELECT customer_id, first_name, customer_address, customer_acct_num, birthdate FROM gold.dim_customer ORDER BY customer_id LIMIT 5;

-- 3. Row filter. A manager mapped to NA sees every store, one mapped to EU sees none (all stores are in NA today)
SELECT data_region, count(*) AS rows, sum(revenue) AS revenue FROM gold.fact_sales GROUP BY data_region;

-- 4. The same filter works through the platinum layer
SELECT store_country, MEASURE(total_revenue) AS revenue FROM semantic.sales_metrics GROUP BY store_country;

-- 5. Which policies and tags are active? (admin)
SHOW EFFECTIVE POLICIES ON TABLE gold.dim_customer;
SELECT schema_name, table_name, tag_name, tag_value FROM information_schema.table_tags ORDER BY ALL;
SELECT schema_name, table_name, column_name, tag_name, tag_value FROM information_schema.column_tags ORDER BY ALL;

-- 6. Structural rule: an untagged Gold table returns no rows to normal users (run the CREATE as admin)
CREATE TABLE gold.tag_rule_test AS SELECT 1 AS id;
SELECT count(*) FROM gold.tag_rule_test; -- admin: 1, everyone else: 0
ALTER TABLE gold.tag_rule_test SET TAGS ('owner_team' = 'data_engineering', 'data_sensitivity' = 'low');
SELECT count(*) FROM gold.tag_rule_test; -- everyone with SELECT: 1

-- 7. Region tag on a whole table: only managers mapped to EU see this one
ALTER TABLE gold.tag_rule_test SET TAGS ('data_region' = 'EU');
SELECT count(*) FROM gold.tag_rule_test; -- manager mapped to NA: 0
DROP TABLE gold.tag_rule_test;
