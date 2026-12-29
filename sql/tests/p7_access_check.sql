-- Read-only check before P7: can this login read every table the dashboards need? Expect 6 rows, none with 0.
SELECT 'gold.fact_sales' AS table_name, count(*) AS row_count FROM maven_market_uc_dev.gold.fact_sales
UNION ALL SELECT 'gold.inventory_current', count(*) FROM maven_market_uc_dev.gold.inventory_current
UNION ALL SELECT 'silver.orders', count(*) FROM maven_market_uc_dev.silver.orders
UNION ALL SELECT 'silver.kafka_quarantine', count(*) FROM maven_market_uc_dev.silver.kafka_quarantine
UNION ALL SELECT 'audit.audit_logs', count(*) FROM maven_market_uc_dev.audit.audit_logs
UNION ALL SELECT 'audit.pipeline_event_log', count(*) FROM maven_market_uc_dev.audit.pipeline_event_log;
