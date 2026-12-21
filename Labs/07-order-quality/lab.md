[Download the notebook](files/07-order-quality.ipynb) | [orders.csv](files/orders.csv)

# Lab 7 · Clean order records and isolate schema mismatches

**Suggested time** 35 minutes · Beginner

## Description

Apply an explicit landing schema, convert numeric fields safely and keep an audit trail for rejected rows.

## Learning objectives

- Define a StructType
- Distinguish failed conversions from invalid business values
- Normalize, deduplicate and reconcile records

## Prerequisites

Use a Unity Catalog workspace with Python notebook access and serverless or UC-enabled classic compute (Databricks Runtime 14.3 LTS or newer). Start with a fresh notebook. No prior lab is required.

## Business scenario

A supplier has sent duplicate orders, inconsistent regions and invalid quantities. Finance accepts only positive quantities, nonnegative unit prices in cents and populated regions. Keep original values for review.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **07-order-quality**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Declare the landing schema

The supplied orders.csv is reproduced in Step 3 so you can run without uploading it. Read the four fields in file order. Capture numeric inputs as text first so invalid tokens survive validation.

```python
from pyspark.sql import functions as F, types as T
landing = T.StructType([
    T.StructField(name, T.StringType(), True)
    for name in ["order_id", "region", "qty_raw", "price_raw"]
])
print(landing.simpleString())
```

**Checkpoint** All fields start as strings. order_id identifies an order and region is the sales territory. qty_raw is units and price_raw is cents per unit.

## Step 3 · Inspect the original batch

Create the DataFrame using the declared schema. Look for repeated IDs, whitespace and nonnumeric tokens before editing anything.

```python
raw = spark.createDataFrame([
    ('A01', ' east ', '2', '1250'),
    ('A01', ' east ', '2', '1250'),
    ('A02', 'west', 'three', '500'),
    ('A03', ' ', '1', '900'),
    ('A04', 'East', '0', '400'),
    ('A05', 'WEST', '3', '700'),
    ('A06', 'East', '1', 'bad'),
], landing)
raw.printSchema()
raw.orderBy("order_id").show(truncate=False)
assert raw.count() == 7
```

**Checkpoint** A01 appears twice. A02 contains three and A06 contains bad. An integer-only input schema could lose the offending tokens or stop the load.

## Step 4 · Normalize and convert

Remove exact duplicate rows only. Keep raw columns and add the cleaned territory plus two typed columns. try_cast returns null for malformed integers even under ANSI mode.

```python
typed = (raw.dropDuplicates()
         .withColumn("territory", F.upper(F.trim("region")))
         .withColumn("qty", F.expr("try_cast(qty_raw AS INT)"))
         .withColumn("unit_cents", F.expr("try_cast(price_raw AS INT)")))
typed.printSchema()
typed.orderBy("order_id").show()
```

**Checkpoint** Six rows remain. A02 and A06 each have a failed conversion. A04 converts successfully but has zero units.

## Step 5 · Assign the first rejection reason

Evaluate rules in priority order. A row that passes every condition gets a null reason. Keep the raw values for a supplier correction report.

```python
checked = typed.withColumn("reason",
    F.when(F.coalesce(F.col("territory"), F.lit("")) == "", "Missing region")
     .when(F.col("qty").isNull(), "Invalid quantity")
     .when(F.col("qty") <= 0, "Nonpositive quantity")
     .when(F.col("unit_cents").isNull() | (F.col("unit_cents") < 0), "Invalid price"))
rejects = checked.filter("reason IS NOT NULL")
rejects.select(*raw.columns, "reason").orderBy("order_id").show(truncate=False)
```

**Checkpoint** A02 has invalid quantity, A03 missing region, A04 nonpositive quantity and A06 invalid price.

## Step 6 · Build the accepted sales report

Filter to accepted rows before calculating revenue. Cast quantity to long before multiplication to allow larger totals. Verify both revenue and row accounting.

```python
clean = (checked.filter("reason IS NULL")
         .select("order_id", "territory", "qty", "unit_cents")
         .withColumn("sales_cents", F.col("qty").cast("long") * F.col("unit_cents")))
clean.orderBy("order_id").show()
assert (clean.count(), rejects.count(), raw.count()-typed.count()) == (2,4,1)
assert clean.agg(F.sum("sales_cents")).first()[0] == 4600
```

**Checkpoint** A01 contributes 2,500 cents and A05 contributes 2,100. Seven incoming rows equal two accepted, four rejected and one duplicate.

## Independent practice

In a copy of Step 3 change three to 3. Rebuild the later DataFrames and adjust the checks. Expect three accepted rows, three rejects, one duplicate and 6,100 cents.

## Troubleshooting

If the duplicate persists, compare all original fields including spaces. If different rows share an ID, resolve the conflict with the supplier before dropping either. If conversion raises an exception, check that you used try_cast.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
