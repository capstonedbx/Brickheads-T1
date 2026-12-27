-- Run once after the first successful Designer run (dev). Until then the structural rule from P6 hides every row of
-- the new table from non-admins, because it has no owner_team and data_sensitivity tags.
USE CATALOG maven_market_uc_dev;

ALTER TABLE gold.store_sales_vs_target
  SET TAGS ('owner_team' = 'analytics', 'data_sensitivity' = 'confidential', 'classification' = 'Financial');

-- The region row filter reads this column, so regional managers would only see their own stores.
ALTER TABLE gold.store_sales_vs_target ALTER COLUMN sales_region SET TAGS ('data_region' = 'NA');

COMMENT ON TABLE gold.store_sales_vs_target IS
  'Lakeflow Designer output: 1998 store revenue vs simulated targets (external CSV)';

SELECT tag_name, tag_value FROM information_schema.table_tags
WHERE schema_name = 'gold' AND table_name = 'store_sales_vs_target' ORDER BY tag_name;
