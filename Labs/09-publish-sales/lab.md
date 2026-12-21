[Download the notebook](files/09-publish-sales.ipynb) | [payments.csv](files/payments.csv)

# Lab 9 · Publish a Parquet extract and a managed Delta table

**Suggested time** 30 minutes · Beginner

## Description

Produce a paid-sales summary, write two durable outputs and verify that both match the source calculation.

## Learning objectives

- Choose a volume path and a managed table name
- Write Parquet and Delta using DataFrameWriter
- Read both outputs back and check row equality

## Prerequisites

Use a Unity Catalog workspace with Python notebook access and serverless or UC-enabled classic compute (Databricks Runtime 14.3 LTS or newer). Start with a fresh notebook. No prior lab is required. Obtain a training volume with USE CATALOG, USE SCHEMA, READ VOLUME and WRITE VOLUME. Use your own training directory. You also need CREATE TABLE in the training schema. Use a managed Delta table and a separate volume directory for Parquet.

## Business scenario

A finance partner consumes Parquet files while analysts query a governed Delta table. Both need identical paid sales by region. Refunded payments are excluded.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **09-publish-sales**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Choose safe destinations

1. Open **Catalog** in the sidebar. Expand your approved training catalog and schema. Record their names. Expand **Volumes** and copy the path of a writable training volume or personal subdirectory.
2. Replace the three example settings below. Use the actual volume path starting with /Volumes. Use only catalog and schema names in the first two settings.
3. Run the cell once per new publication. A random suffix separates learners and runs. Keep the printed names. The managed table uses the schema’s managed storage.

```python
from uuid import uuid4
catalog = "training"
schema = "default"
volume = "/Volumes/training/default/exports"
run_id = uuid4().hex[:12]
path = f"{volume.rstrip('/')}/paid_sales_{run_id}"
table = f"`{catalog}`.`{schema}`.`paid_sales_{run_id}`"
print(path, table, sep=" / ")
dbutils.fs.ls(volume)
```

**Checkpoint** Confirm the volume is accessible and the destinations include the same suffix. Listing confirms read access. Writes require additional permissions.

## Step 3 · Prepare the publication

The payments.csv records are embedded below. payment_id identifies each payment, region is the reporting territory, cents is the amount and status determines eligibility. Filter before summing.

```python
from pyspark.sql import functions as F
payments = spark.createDataFrame([
    ('P1', 'East', 3000, 'Paid'),
    ('P2', 'East', 4000, 'Paid'),
    ('P3', 'West', 4000, 'Paid'),
    ('P4', 'West', 800, 'Refunded'),
], "payment_id STRING, region STRING, cents LONG, status STRING")
summary = (payments.filter("status = 'Paid'").groupBy("region")
           .agg(F.sum("cents").alias("paid_cents")))
summary.orderBy("region").show()
assert sorted(tuple(r) for r in summary.collect()) == [("East",7000),("West",4000)]
```

**Checkpoint** Payment P4 is excluded. Confirm the two amounts before writing.

## Step 4 · Write the partner extract

Use errorifexists to protect existing data. Spark creates a directory containing part files. Inspect the directory in the notebook and refresh the volume in Catalog Explorer.

```python
summary.write.mode("errorifexists").parquet(path)
parts = [f.name for f in dbutils.fs.ls(path) if f.name.endswith(".parquet")]
print(parts)
assert parts
```

**Checkpoint** At least one Parquet part file appears. File count and names depend on execution. Share the directory path with the trainer.

## Step 5 · Publish the Delta table

Specify Delta explicitly. saveAsTable registers a managed table because no storage path is supplied. In Catalog, refresh the training schema, locate the printed table name and open its sample data.

```python
summary.write.format("delta").mode("errorifexists").saveAsTable(table)
spark.sql(f"DESCRIBE HISTORY {table}").select("version","operation").show()
```

**Checkpoint** A new table has an initial version 0. Record its operation. Delta tracks table commits through a transaction log.

## Step 6 · Read back and compare

Read the entire Parquet directory and query the registered table. Compare columns and types, then use exceptAll in both directions to detect missing, extra or duplicated rows. Column order matters.

```python
extract = spark.read.parquet(path)
published = spark.table(table)
for output in (extract, published):
    output.orderBy("region").show()
    assert output.dtypes == summary.dtypes
    assert summary.exceptAll(output).count() == 0
    assert output.exceptAll(summary).count() == 0
    assert output.agg(F.sum("paid_cents")).first()[0] == 11000
print("Both outputs verified")
```

**Checkpoint** Each output has two rows and 11,000 cents. Save the paths, history entry and verification message for assessment.

## Independent practice

Use published.filter("paid_cents >= 5000").show() to check the reporting threshold. Only East qualifies. Explain why appending the same summary again would double the totals.

## Troubleshooting

For permission errors, verify WRITE VOLUME for the directory and CREATE TABLE on the schema. If only one write succeeded, keep the original destinations and rerun only the failed write after resolving access. For a fresh run regenerate both names in Step 2. Do not overwrite another learner’s output.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. The Parquet directory and managed Delta table persist. Record both names for cleanup under the training retention policy. Leave shared compute running and follow your training policy for personal compute.
