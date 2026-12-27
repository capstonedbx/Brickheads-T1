-- Reference answer for the Genie Code step. Use it to check the generated SQL, or paste it into a SQL operator.
-- join_targets is the name of the operator before this one.
WITH by_store AS (
  SELECT store_id, store_name, store_country, sales_region,
         max(revenue_target) AS revenue_target,
         sum(CASE WHEN year(transaction_date) = 1997 THEN daily_revenue END) AS revenue_1997,
         sum(CASE WHEN year(transaction_date) = 1998 THEN daily_revenue END) AS revenue_1998
  FROM join_targets
  GROUP BY store_id, store_name, store_country, sales_region
)
SELECT store_id, store_name, store_country, sales_region, revenue_1997, revenue_1998,
       round((revenue_1998 / revenue_1997 - 1) * 100, 1) AS yoy_growth_pct,
       revenue_target,
       revenue_1998 - revenue_target AS target_gap,
       CASE WHEN revenue_1998 >= revenue_target THEN 'Above target' ELSE 'Below target' END AS target_status,
       rank() OVER (PARTITION BY sales_region ORDER BY revenue_1998 DESC) AS region_rank
FROM by_store
