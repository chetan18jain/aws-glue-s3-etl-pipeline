-- Example Athena queries over the curated Parquet table.
-- Assumes a Glue Data Catalog table `sales_curated` pointing at the
-- curated bucket prefix written by the Glue job.

-- 1) Daily revenue (partition pruning on year/month keeps scans small)
SELECT sale_date,
       SUM(amount) AS revenue,
       COUNT(*)    AS orders
FROM sales_curated
WHERE year = 2026 AND month = 1
GROUP BY sale_date
ORDER BY sale_date;

-- 2) Revenue by region and channel for a date range
SELECT region,
       channel,
       SUM(amount) AS revenue,
       SUM(quantity) AS units
FROM sales_curated
WHERE year = 2026 AND month IN (1, 2)
GROUP BY region, channel
ORDER BY revenue DESC;

-- 3) Top customers by spend
SELECT customer_id,
       COUNT(*) AS orders,
       SUM(amount) AS total_spend
FROM sales_curated
WHERE year = 2026
GROUP BY customer_id
ORDER BY total_spend DESC
LIMIT 20;

-- 4) Data-volume check per partition (spot unpartitioned or empty days)
SELECT year, month, day, COUNT(*) AS rows_in_partition
FROM sales_curated
GROUP BY year, month, day
ORDER BY year, month, day;
