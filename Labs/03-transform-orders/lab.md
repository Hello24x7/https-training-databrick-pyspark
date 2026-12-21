[Download the notebook](files/03-transform-orders.ipynb) | [Sample orders CSV](files/orders.csv) (same records as the embedded data)

# Lab 3 · Transform orders and calculate regional sales

**Suggested time** 25 minutes · Beginner

## Description

Build a PySpark pipeline that excludes cancelled orders and summarizes paid revenue.

## Learning objectives

- Distinguish transformations from actions
- Filter, derive and select columns
- Aggregate and reconcile regional totals

## Prerequisites

Use a Databricks workspace with permission to create notebooks and use Python notebook compute. No previous lab, uploaded file, table privileges or package installation is needed.

## Business scenario

Finance wants a paid-sales report for two regions. Each row is one order. Cancelled orders contribute no sales and all monetary calculations use cents.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **03-transform-orders**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Create the order data

Load this complete extract and preview all six rows. Identify the cancelled order before writing the filter.

```python
from pyspark.sql import functions as F
orders = spark.createDataFrame([
    (1, "East", "Paid",      2, 1250),
    (2, "West", "Paid",      1, 3000),
    (3, "East", "Cancelled", 5, 1000),
    (4, "West", "Paid",      3,  500),
    (5, "East", "Paid",      1, 1250),
    (6, "East", "Paid",      2,  750)
], "id INT, region STRING, status STRING, qty INT, price_cents INT")
orders.orderBy("id").show()
```

**Checkpoint** Order 3 would add 5,000 cents if included by mistake.

## Step 3 · Build the paid-order detail

Use col to reference a column. Multiply quantity by unit price before selecting the reporting fields. These transformations return new DataFrames.

```python
paid = (orders.filter(F.col("status") == "Paid")
        .withColumn("sales_cents", F.col("qty") * F.col("price_cents"))
        .select("id", "region", "sales_cents"))
```

**Checkpoint** No rows need to be displayed yet. The original orders DataFrame still includes order 3.

## Step 4 · Trigger actions

Run show for a preview and count for the number of matching rows.

```python
paid.orderBy("id").show()
print(paid.count())
```

**Checkpoint** Expect five rows. Order 1 contributes 2,500 cents. Order 3 is absent.

## Step 5 · Group and verify

Group by region, count orders and sum line amounts. Sort by region. Collect only the two-row summary for the Python check.

```python
report = (paid.groupBy("region")
          .agg(F.count("*").alias("orders"),
               F.sum("sales_cents").alias("total_cents"))
          .orderBy("region"))
report.show()
assert [tuple(r) for r in report.collect()] == [("East", 3, 5250), ("West", 2, 4500)]
```

**Checkpoint** East contributes 5,250 cents and West 4,500 cents. Combined sales are $97.50. Avoid collecting large datasets into Python.

## Independent practice

Filter paid to sales_cents >= 1500 and repeat the aggregation. Expect East with two orders totaling 4,000 cents and West with two totaling 4,500 cents.

## Troubleshooting

If status cannot be resolved, filter orders before selecting the three output columns. If F is undefined, rerun Step 2.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
