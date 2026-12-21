[Notebook](files/14-delta-inventory.ipynb)

# Lab 14 · Correct inventory and audit Delta changes

**Suggested time** 40 minutes · Beginner

## Description

Create a managed Delta inventory table and trace the effects of each write using queries and transaction history.

## Learning objectives

- Create and query a Delta table
- Apply INSERT, UPDATE, DELETE and MERGE
- Compare a historical snapshot with the current state

## Prerequisites

Use a Unity Catalog training workspace with Python notebook access, approved serverless or Unity Catalog enabled classic compute, USE CATALOG, USE SCHEMA and CREATE TABLE on the assigned training destination. Work with your own new managed Delta tables. No warehouse or external storage path is required. This lab is independent. All sample records are included.

## Business scenario

A retailer receives a stock correction, retires a test product and imports a supplier count. Operations needs the final stock and evidence of the original values.

## Step 1 · Prepare a private set of table names

1. Open **Catalog** in the sidebar. Expand the assigned catalog and locate the writable training schema. Copy the two names separately.
2. Import the lab notebook into your personal **Workspace** folder or select **+ New → Notebook**, name it **lab14** and choose **Python**. Check the compute selector and connect to approved notebook compute.
3. Replace training and retail_lab below. Use plain names without surrounding quotes or backticks inside the strings. Run each code block in its own Python cell with **Shift+Enter**. SQL statements inside spark.sql run on the same connection.
4. Run this setup once per attempt. A new suffix creates a separate set of tables. Record the printed prefix so you can locate them again.

~~~python
from uuid import uuid4
from pyspark.sql import functions as F
catalog = "training"
schema = "retail_lab"
prefix = "lab14_" + uuid4().hex[:10]
def name(layer):
    return f"`{catalog}`.`{schema}`.`{prefix}_{layer}`"
print(prefix)
spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").show(5)
~~~

**Checkpoint** The schema resolves even if it contains no tables. Listing objects alone does not confirm permission to create them.


## Step 2 · Create a stock ledger

One row represents the current on-hand quantity per product. sku is the product code and units is a whole-item count. Omitting LOCATION creates a managed table. Run the insert once because Delta does not automatically deduplicate repeated input.

~~~python
stock = name("stock")
spark.sql(f"CREATE TABLE {stock} (sku STRING, units INT) USING DELTA")
spark.sql(f"INSERT INTO {stock} VALUES ('A',10), ('B',20), ('TEST',1)")
def snapshot():
    return [(r.sku, r.units) for r in spark.table(stock).orderBy("sku").collect()]
print(snapshot())
assert snapshot() == [("A",10), ("B",20), ("TEST",1)]
~~~

**Checkpoint** Three rows total 31 units, including the test record. The helper collects only this tiny training table.

## Step 3 · Capture a baseline version

Read the history before changing any stock. Use the maximum version from the actual log instead of assuming a fixed commit number. Save the printed number in your notes.

~~~python
def history():
    return spark.sql(f"DESCRIBE HISTORY {stock}")
baseline = history().agg(F.max("version")).first()[0]
print("Baseline", baseline)
history().select("version","timestamp","operation").show()
~~~

**Checkpoint** Identify the commit containing the original three rows. The initial table creation and data write may be separate entries.

## Step 4 · Correct one item and remove the test row

Preview both affected keys. The stock team counted 12 units of A. Set an absolute value so repeating the correction cannot add another two units.

~~~python
spark.sql(f"SELECT * FROM {stock} WHERE sku IN ('A','TEST')").show()
spark.sql(f"UPDATE {stock} SET units = 12 WHERE sku = 'A'")
assert snapshot() == [("A",12), ("B",20), ("TEST",1)]
spark.sql(f"DELETE FROM {stock} WHERE sku = 'TEST'")
assert snapshot() == [("A",12), ("B",20)]
print(snapshot())
~~~

**Checkpoint** Two rows remain with 32 units. Explain which records an UPDATE without a WHERE clause would affect.

## Step 5 · Merge supplier counts

The feed supplies absolute balances for B and C. Reject duplicate source keys before matching. Use a temporary view to make the DataFrame available to the SQL statement.

~~~python
feed = spark.createDataFrame([("B",18),("C",7)], "sku STRING, units INT")
assert feed.count() == feed.select("sku").distinct().count()
feed.createOrReplaceTempView(prefix + "_feed")
spark.sql(f'''
MERGE INTO {stock} AS t
USING {prefix}_feed AS s ON t.sku = s.sku
WHEN MATCHED THEN UPDATE SET units = s.units
WHEN NOT MATCHED THEN INSERT (sku, units) VALUES (s.sku, s.units)
''')
print(snapshot())
assert snapshot() == [("A",12), ("B",18), ("C",7)]
~~~

**Checkpoint** B changes from 20 to 18. C is new. A remains 12 because no source row matches it. The resulting total is 37.

## Step 6 · Trace each operation

~~~python
history().select("version","timestamp","operation","operationMetrics").orderBy(
    F.desc("version")).show(truncate=False)
~~~

Find UPDATE, DELETE and MERGE after the baseline. Inspect the merge metrics for updated and inserted rows when available. Record the observed version and timestamp for each operation.

## Step 7 · Compare versions without changing the current table

Run this block if historical reads are supported. A historical SELECT reads an earlier snapshot without restoring it.

~~~python
before = spark.sql(f"SELECT * FROM {stock} VERSION AS OF {baseline} ORDER BY sku")
before.show()
assert [(r.sku,r.units) for r in before.collect()] == [("A",10),("B",20),("TEST",1)]
assert sum(qty for _,qty in snapshot()) == 37
~~~

**Checkpoint** The earlier snapshot has TEST and no C. The current state has C and no TEST. If historical access is restricted, compare the recorded Step 2 result with Step 5 and mark the historical query unverified. Log entries can survive after old data files are no longer readable. History is not a backup.

## Independent practice

Rerun Step 5 only. Verify that stock stays at 37 even if another commit appears. Explain why adding supplier balances to the previous values would give the wrong answer.

## Troubleshooting

If you inserted twice, start a fresh attempt from Step 1. If a version is missing, confirm the prefix and baseline belong together and check retention with the trainer. Avoid VACUUM during this exercise.

## Finish

Refresh the schema in **Catalog** and search for your prefix. Save the table names and checkpoint results in a Markdown cell. These are persistent managed tables. Follow the trainer’s retention policy for your own outputs and leave shared resources unchanged.
