-- Replace training, retail_lab and learner01 throughout. Run one statement at a time.
SHOW CATALOGS;
SHOW SCHEMAS IN `training`;
SHOW TABLES IN `training`.`retail_lab`;

CREATE TABLE `training`.`retail_lab`.`store_sales_learner01`
USING DELTA AS
SELECT * FROM VALUES
  ('S01', 'East', 12500),
  ('S02', 'East', 7500),
  ('S03', 'West', 18000)
AS sales(store_id, region, sales_cents);

DESCRIBE TABLE EXTENDED `training`.`retail_lab`.`store_sales_learner01`;

SELECT * FROM `training`.`retail_lab`.`store_sales_learner01` ORDER BY store_id;

SELECT region, COUNT(*) AS stores, SUM(sales_cents) AS total_cents
FROM `training`.`retail_lab`.`store_sales_learner01`
GROUP BY region ORDER BY region;
