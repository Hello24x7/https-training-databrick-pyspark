[Source CSV](files/orders.csv) | [01-bronze](files/01-bronze.ipynb) | [02-silver](files/02-silver.ipynb) | [03-gold](files/03-gold.ipynb)

[Notebook](files/16-medallion-retail.ipynb)

# Lab 16 · Build a Bronze-to-Silver-to-Gold retail pipeline

**Suggested time** 60 minutes · Beginner

## Description

Turn an order event feed into a trusted regional revenue report. Persist every layer as Delta, retain rejected records and process a late correction without double counting.

## Learning objectives

- Land raw events in Bronze
- Validate, deduplicate and merge current orders into Silver
- Aggregate paid orders into Gold
- Replay a correction and reconcile every layer

## Prerequisites

Use a Unity Catalog training workspace with Python notebook access, approved serverless or Unity Catalog enabled classic compute, USE CATALOG, USE SCHEMA and CREATE TABLE on the assigned training destination. Work with your own new managed Delta tables. No warehouse or external storage path is required. This lab is independent. All sample records are included.

## Business scenario

A retailer receives duplicate messages, damaged quantities and a revised order after the first report. Finance wants current paid revenue by region. Support needs to trace every excluded record.

## Step 1 · Prepare a private set of table names

1. Open **Catalog** in the sidebar. Expand the assigned catalog and locate the writable training schema. Copy the two names separately.
2. Import the lab notebook into your personal **Workspace** folder or select **+ New → Notebook**, name it **lab16** and choose **Python**. Check the compute selector and connect to approved notebook compute.
3. Replace training and retail_lab below. Use plain names without surrounding quotes or backticks inside the strings. Run each code block in its own Python cell with **Shift+Enter**. SQL statements inside spark.sql run on the same connection.
4. Run this setup once per attempt. A new suffix creates a separate set of tables. Record the printed prefix so you can locate them again.

~~~python
from uuid import uuid4
from pyspark.sql import functions as F
catalog = "training"
schema = "retail_lab"
prefix = "lab16_" + uuid4().hex[:10]
def name(layer):
    return f"`{catalog}`.`{schema}`.`{prefix}_{layer}`"
print(prefix)
spark.sql(f"SHOW TABLES IN `{catalog}`.`{schema}`").show(5)
~~~

**Checkpoint** The schema resolves even if it contains no tables. Listing objects alone does not confirm permission to create them.


## Step 2 · Map the pipeline and inspect the feed

Open **files/orders.csv** in a text editor. Its records are embedded below so the exercise needs no upload. Run the full notebook sequentially or import the three numbered stage notebooks in **files**. For separate notebooks, run Bronze first and copy the printed prefix into the setup cell of Silver and Gold. All three must use the same catalog and schema. Choose one route per attempt.

| Layer | Grain | Policy |
|---|---|---|
| Bronze | Every received line | Preserve raw strings, duplicates and batch ID |
| Rejects | Invalid unique event | Keep input values and reason for support |
| Silver | One current row per order | Highest valid revision wins, including cancellations |
| Gold | One row per region | Sum paid orders only |

event_id identifies a message, order_id identifies a purchase and revision orders its changes. region is the territory, qty is units, unit_cents is price per unit and status is Paid or Cancelled. Identical event IDs in this feed are exact retries. Conflicting copies would require review.

## Step 3 · Bronze — land the first seven records

The final line is a late arrival. Hold it back until after the first report. Preserve malformed quantities as text. Add a batch number and ingestion timestamp for traceability.

~~~python
events = [
    ('E01', 'O1', '1', ' east ', '2', '1000', 'paid'),
    ('E02', 'O2', '1', 'West', '1', '3000', 'Paid'),
    ('E02', 'O2', '1', 'West', '1', '3000', 'Paid'),
    ('E03', 'O3', '1', 'East', 'two', '500', 'Paid'),
    ('E04', 'O4', '1', 'West', '1', '900', 'Cancelled'),
    ('E05', 'O5', '1', 'East', '3', '500', 'Paid'),
    ('E06', 'O6', '1', 'West', '2', '750', 'Paid'),
    ('E07', 'O1', '2', 'East', '3', '1000', 'Paid'),
]
raw_schema = "event_id STRING, order_id STRING, revision STRING, region STRING, qty STRING, unit_cents STRING, status STRING"
def land(records, batch, mode):
    frame = (spark.createDataFrame(records, raw_schema)
             .withColumn("batch_id", F.lit(batch))
             .withColumn("loaded_at", F.current_timestamp()))
    frame.write.format("delta").mode(mode).saveAsTable(name("bronze"))
land(events[:-1], 1, "errorifexists")
bronze = spark.table(name("bronze"))
bronze.orderBy("event_id").show(truncate=False)
assert bronze.count() == 7
assert bronze.select("event_id").distinct().count() == 6
~~~

**Checkpoint** E02 appears twice and E03 still contains two. Save the prefix and the row counts. In a split run, open the Silver notebook next.

## Step 4 · Silver — standardize and quarantine

Read persistent Bronze on every pass. Remove duplicate event payloads before applying type conversions. Preserve source text alongside parsed columns. This small exercise reprocesses the complete feed for clarity.

~~~python
def validate():
    source = spark.table(name("bronze")).drop("loaded_at","batch_id").distinct()
    assert source.count() == source.select("event_id").distinct().count(), "Conflicting event IDs"
    parsed = (source.withColumn("area",F.upper(F.trim("region")))
              .withColumn("state",F.upper(F.trim("status")))
              .withColumn("rev",F.expr("try_cast(revision AS INT)"))
              .withColumn("units",F.expr("try_cast(qty AS INT)"))
              .withColumn("price",F.expr("try_cast(unit_cents AS BIGINT)")))
    return parsed.withColumn("reason",
        F.when(F.coalesce("units",F.lit(0)) <= 0,"Invalid quantity")
         .when(F.coalesce("price",F.lit(-1)) < 0,"Invalid price")
         .when(F.coalesce("rev",F.lit(0)) <= 0,"Invalid revision")
         .when(~F.coalesce("area",F.lit("")).isin("EAST","WEST"),"Invalid region")
         .when(~F.coalesce("state",F.lit("")).isin("PAID","CANCELLED"),"Invalid status"))
checked = validate()
rejected = checked.filter("reason IS NOT NULL")
rejected.select("event_id","qty","reason").show()
assert rejected.count() == 1
~~~

**Checkpoint** E03 is quarantined for invalid quantity. The valid cancellation belongs in Silver because it is a real order state.

## Step 5 · Silver — select the latest valid order and merge

Use a window to choose one source row per key before MERGE. Reject ambiguous revisions. Materialize the reject report as a full snapshot and update Silver only when an incoming revision is newer. The first call creates the tables. Later calls target only this attempt’s generated names.

~~~python
from pyspark.sql import Window
def refresh_silver(first=False):
    checked = validate()
    good = checked.filter("reason IS NULL")
    assert good.groupBy("order_id","rev").count().filter("count > 1").count() == 0
    w = Window.partitionBy("order_id").orderBy(F.desc("rev"))
    latest = (good.withColumn("rn",F.row_number().over(w)).filter("rn = 1")
              .select("order_id","event_id","rev","area","state","units","price",
                      (F.col("units")*F.col("price")).alias("amount")))
    (checked.filter("reason IS NOT NULL").write.format("delta")
        .mode("errorifexists" if first else "overwrite").saveAsTable(name("rejects")))
    if first:
        latest.write.format("delta").mode("errorifexists").saveAsTable(name("silver"))
    else:
        latest.createOrReplaceTempView(prefix + "_latest")
        spark.sql(f'''
            MERGE INTO {name("silver")} t USING {prefix}_latest s
            ON t.order_id = s.order_id
            WHEN MATCHED AND s.rev > t.rev THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        ''')
    current = spark.table(name("silver"))
    current.orderBy("order_id").show()
    assert current.count() == current.select("order_id").distinct().count() == 5
refresh_silver(first=True)
~~~

**Checkpoint** O1 contributes 2,000 cents at revision 1. O4 is cancelled. Five current orders remain. Open Gold next for the split route.

## Step 6 · Gold — publish the first report

Read only Silver. Count paid orders and sum amounts by normalized region. Save an initial snapshot, then query the stored Gold table to verify it.

~~~python
def publish_gold(first=False):
    summary = (spark.table(name("silver")).filter("state = 'PAID'").groupBy("area")
               .agg(F.count("*").alias("orders"),F.sum("amount").alias("sales_cents")))
    summary.write.format("delta").mode("errorifexists" if first else "overwrite").saveAsTable(name("gold"))
    result = spark.sql(f'''SELECT * FROM {name("gold")} ORDER BY area''')
    result.show()
    return [tuple(r) for r in result.collect()]
assert publish_gold(first=True) == [("EAST",2,3500),("WEST",2,4500)]
~~~

**Checkpoint** Four paid orders total 8,000 cents. Save the first result before continuing. Gold excludes the 900-cent cancellation.

## Step 7 · Process the late correction

In the combined notebook run the next three blocks in order. In the split route return to the still-connected Bronze notebook for the first block, Silver for the second and Gold for the third. Do not rerun first-load cells.

~~~python
if spark.table(name("bronze")).filter("batch_id = 2").count() == 0:
    land(events[-1:], 2, "append")
assert spark.table(name("bronze")).count() == 8
~~~

~~~python
refresh_silver()
assert spark.table(name("silver")).filter("order_id = 'O1' AND rev = 2 AND amount = 3000").count() == 1
~~~

~~~python
expected = [("EAST",2,4500),("WEST",2,4500)]
assert publish_gold() == expected
~~~

**Checkpoint** O1 changes from two units to three. Revenue increases by 1,000 cents, with no additional order. Silver still has five rows.

## Step 8 · Replay and audit

Repeat the three correction blocks once. The Bronze guard skips the second batch, the merge ignores equal revisions and Gold replaces its summary. This guard is intended for a single learner running serially. Production concurrent ingestion needs durable coordination.

~~~python
counts = {layer:spark.table(name(layer)).count()
          for layer in ["bronze","rejects","silver","gold"]}
print(counts)
assert counts == {"bronze":8,"rejects":1,"silver":5,"gold":2}
assert spark.table(name("gold")).agg(F.sum("sales_cents")).first()[0] == 9000
spark.sql(f'''DESCRIBE HISTORY {name("silver")}''').select("version","operation").show()
~~~

**Checkpoint** Explain all eight lines. Remove one retry, quarantine one malformed event and supersede one older revision to reach five current orders. Four paid orders contribute to two regions. Additional history entries can appear even when totals are unchanged.

## Independent practice

Trace O1 in Bronze and Silver by filtering each table on order_id. Predict the overstatement if both revisions were summed. It would be 2,000 cents. Record how you would alert support about E03.

## Troubleshooting

If a layer is missing, check catalog, schema and prefix in every notebook. For an interrupted split session, start a fresh combined attempt with a new prefix. If totals are high, check the duplicate event and the revision window before reviewing the paid filter.

## Finish

Refresh the schema in **Catalog** and search for your prefix. Save the table names and checkpoint results in a Markdown cell. These are persistent managed tables. Follow the trainer’s retention policy for your own outputs and leave shared resources unchanged.
