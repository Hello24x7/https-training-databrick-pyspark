[Notebook](files/15-delta-schema.ipynb)

# Lab 15 · Approve a new customer attribute

**Suggested time** 30 minutes · Beginner

## Description

Test how Delta handles an unexpected column, verify that a rejected write leaves the target intact and approve a single additive change.

## Learning objectives

- Inspect a schema contract
- Distinguish schema rejection from unrelated failures
- Apply mergeSchema on one append and verify historical rows

## Prerequisites

Use a Unity Catalog training workspace with Python notebook access, approved serverless or Unity Catalog enabled classic compute, USE CATALOG, USE SCHEMA and CREATE TABLE on the assigned training destination. Work with your own new managed Delta tables. No warehouse or external storage path is required. This lab is independent. All sample records are included.

## Business scenario

A loyalty feed introduces a channel field. The data team must prevent silent changes until the field is reviewed. Existing customers must retain their records.

## Step 1 · Prepare a private set of table names

1. Open **Catalog** in the sidebar. Expand the assigned catalog and locate the writable training schema. Copy the two names separately.
2. Import the lab notebook into your personal **Workspace** folder or select **+ New → Notebook**, name it **lab15** and choose **Python**. Check the compute selector and connect to approved notebook compute.
3. Replace training and retail_lab below. Use plain names without surrounding quotes or backticks inside the strings. Run each code block in its own Python cell with **Shift+Enter**. SQL statements inside spark.sql run on the same connection.
4. Run this setup once per attempt. A new suffix creates a separate set of tables. Record the printed prefix so you can locate them again.

~~~python
from uuid import uuid4
from pyspark.sql import functions as F
catalog = "training"
schema = "retail_lab"
prefix = "lab15_" + uuid4().hex[:10]
def name(layer):
    return f"`{catalog}`.`{schema}`.`{prefix}_{layer}`"
print(prefix)
spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").show(5)
~~~

**Checkpoint** The schema resolves even if it contains no tables. Listing objects alone does not confirm permission to create them.


## Step 2 · Establish the original contract

Create two existing members. member_id is a string business key and points is an integer balance. Explicitly set both types. Save the baseline schema before attempting the new write.

~~~python
members = name("members")
original = spark.createDataFrame([("M1",100),("M2",80)], "member_id STRING, points INT")
original.write.format("delta").mode("errorifexists").saveAsTable(members)
spark.table(members).printSchema()
baseline = spark.table(members).dtypes
assert baseline == [("member_id","string"),("points","int")]
~~~

**Checkpoint** Two columns are registered. The table is created once per attempt.

## Step 3 · Detect drift before writing

The upstream team now provides channel, the enrollment source. Compare column names and existing types before deciding how to handle it.

~~~python
incoming = spark.createDataFrame([("M3",60,"web"),("M4",40,"store")],
    "member_id STRING, points INT, channel STRING")
extra = set(incoming.columns) - set(dict(baseline))
print(extra)
assert extra == {"channel"}
assert all(dict(incoming.dtypes).get(k) == v for k,v in baseline)
incoming.show()
~~~

**Checkpoint** The two existing types agree. The extra field is an additive change. Confirm with the data owner that older members may have unknown channels.

## Step 4 · Test enforcement

Disable evolution for this append only. Catch a schema-related failure for discussion and rethrow unrelated errors. If the write unexpectedly succeeds, stop and investigate before retrying.

~~~python
try:
    (incoming.write.format("delta").mode("append")
        .option("mergeSchema","false").saveAsTable(members))
except Exception as error:
    msg = str(error).lower()
    if not any(k in msg for k in ["schema mismatch","schema_mismatch","too many data columns",
                                   "too_many_data_columns","column number","column count","columns does not match"]):
        raise
    print(str(error)[:600])
else:
    raise AssertionError("Unexpected successful write. Inspect the target before proceeding.")
assert spark.table(members).dtypes == baseline
assert spark.table(members).count() == 2
~~~

**Checkpoint** Record the mismatch message and confirm the two original rows remain. An authorization error does not demonstrate enforcement.

## Step 5 · Approve the additive change

Run this cell once. The guard prevents repeated appends to the same table. Enable evolution only on this write so unrelated pipelines keep their existing behavior.

~~~python
assert spark.table(members).count() == 2
(incoming.write.format("delta").mode("append")
    .option("mergeSchema","true").saveAsTable(members))
updated = spark.table(members)
updated.printSchema()
updated.orderBy("member_id").show()
~~~

**Checkpoint** Four rows now share a three-column schema. Older rows have null channel values because the incoming batch did not backfill them.

## Step 6 · Reconcile historical and new records

~~~python
assert dict(updated.dtypes)["channel"] == "string"
assert [(r.member_id,r.points,r.channel) for r in updated.orderBy("member_id").collect()] == [
    ("M1",100,None), ("M2",80,None), ("M3",60,"web"), ("M4",40,"store")]
spark.sql(f"DESCRIBE HISTORY {members}").select("version","operation").show()
~~~

**Checkpoint** The rejected attempt should not create a successful data commit. Confirm the four balances total 280 points.

## Independent practice

Use updated.fillna({"channel":"unknown"}).show() to display a reporting default. Query the table again. The two stored nulls remain because the transformation did not write data.

## Troubleshooting

If the runtime uses different wording, inspect the full error and confirm a column mismatch plus an unchanged target before proceeding. For incompatible numeric values, validate or quarantine them before writing. Adding a column does not repair malformed values.

## Finish

Refresh the schema in **Catalog** and search for your prefix. Save the table names and checkpoint results in a Markdown cell. These are persistent managed tables. Follow the trainer’s retention policy for your own outputs and leave shared resources unchanged.
