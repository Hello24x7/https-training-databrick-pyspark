[Download the notebook](files/08-regional-sales.ipynb) | [customers.csv](files/customers.csv) | [sales.csv](files/sales.csv)

# Lab 8 · Rank customers and track regional sales

**Suggested time** 35 minutes · Beginner

## Description

Match transactions to customers, reconcile regional revenue and use two windows to answer different management questions.

## Learning objectives

- Compare left, anti and inner joins
- Aggregate at customer and region level
- Use dense_rank and a cumulative sum with deterministic ordering

## Prerequisites

Use a Unity Catalog workspace with Python notebook access and serverless or UC-enabled classic compute (Databricks Runtime 14.3 LTS or newer). Start with a fresh notebook. No prior lab is required.

## Business scenario

A sales manager needs the highest-spending customers in each region, including ties, and a transaction-by-transaction revenue tracker. Unknown customers must appear in a separate exception report.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **08-regional-sales**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Load both extracts

The two CSV files are embedded below. customers maps one customer_id to a region. Each sale_id identifies one transaction. day_no is the trading day within the reporting period and cents is the amount. Check that the lookup key is unique before joining.

```python
from pyspark.sql import functions as F, Window
customers = spark.createDataFrame([
    ('C1', 'East'),
    ('C2', 'East'),
    ('C3', 'West'),
    ('C4', 'East'),
], "customer_id STRING, region STRING")
sales = spark.createDataFrame([
    ('S1', 'C1', 1, 1000),
    ('S2', 'C2', 1, 3000),
    ('S3', 'C1', 2, 2000),
    ('S4', 'C3', 1, 4000),
    ('S5', 'C4', 3, 1000),
    ('S6', 'C9', 3, 500),
], "sale_id STRING, customer_id STRING, day_no INT, cents LONG")
customers.show()
sales.orderBy("sale_id").show()
assert customers.count() == customers.select("customer_id").distinct().count() == 4
```

**Checkpoint** There are four customers and six transactions. C1 made two purchases. Duplicate lookup keys could multiply sales during a join.

## Step 3 · Identify missing customers

Join from sales using a left join to preserve every transaction. Then use left_anti to isolate keys with no lookup match. A missing region alone could also indicate an incomplete customer record.

```python
audit = sales.join(customers, "customer_id", "left")
audit.orderBy("sale_id").show()
unknown = sales.join(customers, "customer_id", "left_anti")
unknown.show()
assert audit.count() == 6 and unknown.count() == 1
```

**Checkpoint** S6 belongs to C9 and contributes 500 cents. Send it for review outside the regional report.

## Step 4 · Calculate regional revenue

Use an inner join to keep matches. Group by region and customer first, then sum those totals by region. Compare the reported amount with the raw sales total.

```python
matched = sales.join(customers, "customer_id", "inner")
spend = matched.groupBy("region","customer_id").agg(F.sum("cents").alias("total"))
regions = spend.groupBy("region").agg(F.sum("total").alias("revenue"))
regions.orderBy("region").show()
assert {r.region:r.revenue for r in regions.collect()} == {"East":7000, "West":4000}
assert sales.agg(F.sum("cents")).first()[0] == 11000 + 500
```

**Checkpoint** Five transactions contribute 11,000 cents. The excluded 500 cents accounts for the gap to 11,500.

## Step 5 · Keep tied leaders

Partition by region so rankings restart in each territory. Order only by descending customer spend inside the window. Use the identifier for display sorting outside the window to preserve ties.

```python
ranking = Window.partitionBy("region").orderBy(F.desc("total"))
ranked = spend.withColumn("position", F.dense_rank().over(ranking))
ranked.orderBy("region","position","customer_id").show()
leaders = ranked.filter("position = 1")
assert {r.customer_id for r in leaders.collect()} == {"C1","C2","C3"}
```

**Checkpoint** C1 and C2 share first place with 3,000 cents each. C4 ranks second. C3 leads West.

## Step 6 · Track cumulative sales

Return to transaction detail. Sort by day and then sale_id to break same-day ties consistently. The row frame includes all prior rows and the current transaction in that region.

```python
timeline = (Window.partitionBy("region").orderBy("day_no","sale_id")
            .rowsBetween(Window.unboundedPreceding, Window.currentRow))
running = matched.withColumn("running_cents", F.sum("cents").over(timeline))
running.orderBy("region","day_no","sale_id").show()
east = running.filter("region = 'East'").orderBy("day_no","sale_id")
assert [r.running_cents for r in east.collect()] == [1000,4000,6000,7000]
```

**Checkpoint** East closes at 7,000 and West starts its own sequence at 4,000. Compare the last value per region with Step 4.

## Independent practice

Replace dense_rank with rank in a copy of Step 5. C4 now has position 3 because two customers occupy first place. Explain which behavior suits the sales manager.

## Troubleshooting

If S6 disappears during the audit, verify that sales is the left input. If the two leaders receive different ranks, remove customer_id from the ranking window. Keep the sale_id tie-breaker in the running window.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
