[Download the notebook](files/06-shipment-ingestion.ipynb) | [shipments.csv](files/shipments.csv) | [tracking.json](files/tracking.json) | [manifest.parquet](files/manifest.parquet)

# Lab 6 · Reconcile shipment files across three formats

**Suggested time** 30 minutes · Beginner

## Description

Read three files from a Unity Catalog volume. Verify the schema and reconcile every shipment before reporting delays.

## Learning objectives

- Upload files to a volume
- Read CSV, JSON and Parquet
- Preserve leading zeros and check key coverage

## Prerequisites

Use a Unity Catalog workspace with Python notebook access and serverless or UC-enabled classic compute (Databricks Runtime 14.3 LTS or newer). Start with a fresh notebook. No prior lab is required. Obtain a training volume with USE CATALOG, USE SCHEMA, READ VOLUME and WRITE VOLUME. Use your own training directory. Extract the package locally and locate this lab’s files folder before starting.

## Business scenario

A dispatcher receives destinations as CSV, tracking events as newline-delimited JSON and package counts as Parquet. Which city needs a delay notification and how many units are affected?

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **06-shipment-ingestion**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Upload the three source files

1. Open **+ New → Add or upload data → Upload files to a volume**. Keep the notebook open in another tab.
2. Browse to **Labs/06-shipment-ingestion/files**. Select shipments.csv, tracking.json and manifest.parquet. Leave the notebook on your computer.
3. Under **Destination volume**, select the assigned catalog, schema and volume. Create and select a new personal directory such as alex_shipments_06. Click **Upload**.
4. In **Catalog**, expand the catalog, schema and **Volumes**. Open your directory and copy its path starting with /Volumes, without a filename.
5. Return to the notebook. Replace the entire example directory below. List the files before reading any records.

```python
base = "/Volumes/training/default/inbox/alex_shipments_06".rstrip("/")
names = {f.name for f in dbutils.fs.ls(base)}
print(sorted(names))
assert {"shipments.csv", "tracking.json", "manifest.parquet"} <= names
```

**Checkpoint** Confirm all three names, including case and extensions.

## Step 3 · Read the destinations

shipment_id is a text identifier and city is the destination. Specify both types in file order and treat the first line as column names. FAILFAST stops parsing on malformed records.

```python
dest = (spark.read.schema("shipment_id STRING, city STRING")
        .option("header", True).option("mode", "FAILFAST")
        .csv(f"{base}/shipments.csv"))
dest.printSchema()
dest.orderBy("shipment_id").show()
```

**Checkpoint** Three destinations appear. Boston has ID 001. Inferring a numeric ID could discard the zeros.

## Step 4 · Read tracking events

Each line is one complete JSON object. The status field describes the latest event. Use the default line-oriented reader and inspect the inferred fields.

```python
tracking = spark.read.json(f"{base}/tracking.json")
tracking.printSchema()
tracking.orderBy("shipment_id").show()
```

**Checkpoint** Both fields are strings. Shipment 002 is Delayed. A file containing one formatted JSON array would require multiLine=true.

## Step 5 · Read package counts

Parquet stores a schema in its metadata. Read it directly and inspect units, the number of items per shipment.

```python
manifest = spark.read.parquet(f"{base}/manifest.parquet")
manifest.printSchema()
manifest.orderBy("shipment_id").show()
```

**Checkpoint** Expect integer unit counts of 2, 5 and 3 and a string shipment_id.

## Step 6 · Validate the keys before joining

Compare the small training files with the dispatch list. Comparing sorted lists detects duplicate, missing and unexpected keys. Avoid collecting production datasets.

```python
for source in (dest, tracking, manifest):
    ids = [r.shipment_id for r in source.orderBy("shipment_id").select("shipment_id").collect()]
    assert ids == ["001", "002", "003"], ids
print("All sources agree")
```

**Checkpoint** Every key occurs exactly once in each file. An inner join can now match all three shipments.

## Step 7 · Prepare the delay notification

Join on the common identifier, check the complete inventory and filter for the dispatch team.

```python
dispatch = dest.join(tracking, "shipment_id").join(manifest, "shipment_id")
dispatch.orderBy("shipment_id").show()
assert dispatch.agg({"units":"sum"}).first()[0] == 10
delays = dispatch.filter("status = 'Delayed'").select("city", "units")
delays.show()
assert [tuple(r) for r in delays.collect()] == [("Denver", 5)]
```

**Checkpoint** Denver accounts for five of ten units. Record the city and affected share.

## Independent practice

Filter dispatch for Delivered and sum units. Expect two destinations and five units. Explain why changing the CSV identifier to INT would be risky.

## Troubleshooting

For PATH_NOT_FOUND, list the parent directory and check the folder name. For access errors confirm volume privileges. If the JSON schema looks wrong, open the file as text and confirm one object per line.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. Uploaded files remain in the training volume. Follow the trainer’s retention policy. Leave shared compute running and follow your training policy for personal compute.
