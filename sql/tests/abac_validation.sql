-- Databricks notebook source
-- ABAC VALIDATION: run ALL cells once per test user (analyst1, rm_central, rm_mexico, compliance1), logged in as
-- that user, and screenshot cells 1 to 4. The same queries give different answers, because Unity Catalog applies
-- the policies per user. The pipeline owner is exempt from every policy, so running this as yourself proves nothing.
USE CATALOG maven_market_uc_dev

-- COMMAND ----------

-- 1. WHO AM I?
SELECT session_user() AS logged_in_as,
       is_account_group_member('analysts')          AS analyst,
       is_account_group_member('regional_managers') AS regional_manager,
       is_account_group_member('Data_Compliance')   AS compliance,
       is_account_group_member('Admin')             AS admin

-- COMMAND ----------

-- 2. COLUMN MASK. analyst / managers: *** and NULL birthdate. compliance: real values.
SELECT customer_id, full_name, customer_acct_num, customer_address, birthdate, customer_city, member_card
FROM gold.dim_customer_current ORDER BY customer_id LIMIT 5

-- COMMAND ----------

-- 3. ROW FILTER. Expected (historical sales, checked against the source CSVs):
--    analyst / compliance: 7 regions, 269,720 rows, 1,764,546.44
--    rm_central:           Central West only, 2,766 rows, 9,324.94
--    rm_mexico:            3 Mexico regions, 72,806 rows, 478,915.66
SELECT coalesce(sales_region, '== TOTAL ==') AS sales_region, count(*) AS sales_rows, round(sum(revenue), 2) AS revenue
FROM gold.fact_sales WHERE sales_source = 'historical'
GROUP BY ROLLUP (sales_region) ORDER BY sales_region

-- COMMAND ----------

-- 4. AUTOMATIC PASS / FAIL for the logged-in user
WITH me AS (
  SELECT is_account_group_member('Admin') OR is_account_group_member('Data_Compliance') AS sees_pii,
         is_account_group_member('Admin') OR is_account_group_member('Data_Compliance')
           OR is_account_group_member('mm_engineers') OR is_account_group_member('analysts') AS sees_all_regions
),
seen AS (
  SELECT (SELECT count(*) FROM gold.dim_customer_current)                                         AS customers,
         (SELECT count_if(first_name = '***') FROM gold.dim_customer_current)                     AS masked_names,
         (SELECT count_if(birthdate IS NULL) FROM gold.dim_customer_current)                      AS masked_birthdates,
         (SELECT count(DISTINCT sales_region) FROM gold.fact_sales WHERE sales_source = 'historical') AS fact_regions,
         (SELECT count(DISTINCT sales_region) FROM gold.dim_store)                                AS store_regions,
         (SELECT count(DISTINCT sales_region) FROM gold.agg_sales_region_month)                   AS agg_regions
)
SELECT 'names masked' AS check, if(sees_pii, 0, customers) AS expected, masked_names AS actual,
       if(masked_names = if(sees_pii, 0, customers), 'PASS', 'FAIL') AS result FROM me, seen
UNION ALL
SELECT 'birthdates masked', if(sees_pii, 0, customers), masked_birthdates,
       if(masked_birthdates = if(sees_pii, 0, customers), 'PASS', 'FAIL') FROM me, seen
UNION ALL
SELECT 'regions seen in fact_sales (managers: 1 to 6, others: 7)', if(sees_all_regions, 7, NULL), fact_regions,
       if(if(sees_all_regions, fact_regions = 7, fact_regions BETWEEN 1 AND 6), 'PASS', 'FAIL') FROM me, seen
UNION ALL
SELECT 'dim_store and the aggregate show the same regions', fact_regions, store_regions,
       if(store_regions = fact_regions AND agg_regions = fact_regions, 'PASS', 'FAIL') FROM me, seen

-- COMMAND ----------

-- 5. STRUCTURAL RULE. Only while the demo table exists (job structural_rule_demo, action=create).
--    Untagged: 0 rows for the analyst, although the table holds 3. After action=tag: 3 rows.
--    Managers get PERMISSION_DENIED here: they have no grant on this table.
SELECT count(*) AS rows_i_can_read FROM gold.zz_untagged_demo

-- COMMAND ----------

-- 6. GRANTS. For analysts and managers this MUST fail with a permission error: they only have access to gold.
SELECT * FROM silver.customers LIMIT 1
