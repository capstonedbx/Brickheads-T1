-- Read-only check after the first prod run. Every row must say PASS.
WITH sales AS (
  SELECT count(*) AS row_count, round(sum(revenue), 2) AS revenue
  FROM maven_market_uc.gold.fact_sales WHERE sales_source = 'historical'
), owners AS (
  SELECT count(*) AS tables, count_if(table_owner <> '07a7b451-c441-4199-8a29-508e7d6d0420') AS other_owner
  FROM maven_market_uc.information_schema.tables
  WHERE table_schema = 'gold' AND table_name NOT LIKE '\\_\\_%'
), last_run AS (
  SELECT count(*) AS steps, count_if(status <> 'SUCCESS') AS not_success
  FROM maven_market_uc.audit.audit_logs
  WHERE job = 'mm_medallion' AND run_id = (SELECT max_by(run_id, start_ts) FROM maven_market_uc.audit.audit_logs
                                           WHERE job = 'mm_medallion')
)
SELECT 'historical sales rows' AS check_name, '269720' AS expected, CAST(row_count AS STRING) AS actual,
       if(row_count = 269720, 'PASS', 'FAIL') AS result FROM sales
UNION ALL SELECT 'historical revenue', '1764546.44', CAST(revenue AS STRING),
       if(abs(revenue - 1764546.44) <= 0.05, 'PASS', 'FAIL') FROM sales
UNION ALL SELECT 'gold tables', '11', CAST(tables AS STRING), if(tables = 11, 'PASS', 'FAIL') FROM owners
UNION ALL SELECT 'gold tables not owned by sp-mm-cicd', '0', CAST(other_owner AS STRING),
       if(other_owner = 0, 'PASS', 'FAIL') FROM owners
UNION ALL SELECT 'pipeline steps logged', 'more than 0', CAST(steps AS STRING), if(steps > 0, 'PASS', 'FAIL') FROM last_run
UNION ALL SELECT 'pipeline steps without SUCCESS', '0', CAST(not_success AS STRING),
       if(not_success = 0, 'PASS', 'FAIL') FROM last_run;
