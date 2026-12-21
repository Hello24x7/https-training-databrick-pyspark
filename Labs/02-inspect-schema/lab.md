[Download the notebook](files/02-inspect-schema.ipynb) | [Sample orders CSV](files/orders.csv) (same records as the embedded data)

# Lab 2 · Load sample orders and inspect the schema

**Suggested time** 20 minutes · Beginner

## Description

Load five embedded order records into a DataFrame and compare the declared schema with the actual values.

## Learning objectives

- Load records using an explicit schema
- Interpret names, types and nullability
- Check missing values and preserve leading zeros

## Prerequisites

Use a Databricks workspace with permission to create notebooks and use Python notebook compute. No previous lab, uploaded file, table privileges or package installation is needed.

## Business scenario

A retailer receives order IDs with leading zeros. The reporting team needs to know whether region is always present and how prices are represented.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **02-inspect-schema**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Load the sample extract

Each tuple represents one order. Match the tuple position to the schema position. Prices are whole cents. Python None marks an unknown region.

```python
records = [
    ("001", "East", 2, 1250),
    ("002", "West", 1, 3000),
    ("003", None,   3,  500),
    ("004", "East", 1, 1250),
    ("005", "West", 2,  750)
]
schema = "order_id STRING, region STRING, quantity INT, unit_cents INT"
orders = spark.createDataFrame(records, schema)
orders.orderBy("order_id").show(truncate=False)
```

**Checkpoint** Find 001 with both leading zeros and 003 with a null region. Sorting makes the preview repeatable.

## Step 3 · Read the schema tree

Compare the printed tree with the compact list of field types. Inspect the region field programmatically.

```python
orders.printSchema()
print(orders.dtypes)
print("Region allows nulls", orders.schema["region"].nullable)
```

**Checkpoint** order_id and region are strings. quantity and unit_cents are integers. The four fields permit nulls. Nullable means a missing value is allowed. It does not measure missing values.

## Step 4 · Measure completeness

Filter for missing regions and compare the result with the total size.

```python
missing = orders.filter(orders.region.isNull())
missing.show()
assert orders.count() == 5
assert missing.count() == 1
```

**Checkpoint** One of five orders lacks a region, or 20%. Report the affected identifier and the two numeric fields.

## Independent practice

Use orders.filter(orders.quantity > 1).orderBy("order_id").show() to identify multi-unit orders. Expect 001, 003 and 005. Explain why converting IDs to integers would lose information.

## Troubleshooting

If type validation fails, check tuple order and remove quotes around integer values. Use None without quotes for a missing value. Use isNull() for the test.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
