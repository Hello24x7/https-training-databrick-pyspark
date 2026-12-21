[Download the notebook](files/04-lazy-evaluation.ipynb)

# Lab 4 · Read execution plans and test lazy evaluation

**Suggested time** 25 minutes · Beginner

## Description

Compare a transformation, its planned execution and its returned result using generated event IDs.

## Learning objectives

- Explain lazy evaluation
- Locate filters and aggregates in explain output
- Predict and validate the effect of changing a filter

## Prerequisites

Use a Databricks workspace with permission to create notebooks and use Python notebook compute. No previous lab, uploaded file, table privileges or package installation is needed.

## Business scenario

A website team wants to count events for four traffic groups. You need to explain when Spark processes the records and where data might move between workers.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **04-lazy-evaluation**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Define the input

Generate IDs from zero to 99,999. Assign groups using the remainder after division by four. Run cells individually and avoid displaying intermediate DataFrames.

```python
from pyspark.sql import functions as F
events = spark.range(0, 100000, 1, 8)
tagged = events.withColumn("bucket", F.col("id") % 4)
```

**Checkpoint** These assignments describe work. No result rows have been requested. Eight is the requested number of range partitions.

## Step 3 · Define the question

Keep the first 20,000 events and count rows per group. Predict the count for each group before continuing.

```python
summary = tagged.filter(F.col("id") < 20000).groupBy("bucket").count()
```

**Checkpoint** Here count belongs to GroupedData and creates a DataFrame. Calling count on a DataFrame instead returns a number and triggers an action.

## Step 4 · Inspect the physical plan

Run explain before requesting rows. Read from Range toward the final aggregate. Follow the node numbers to the details in formatted output.

```python
summary.explain()
summary.explain(mode="formatted")
```

**Checkpoint** Look for Range, Filter, Project and aggregate operators. An Exchange can redistribute rows by bucket. Partial aggregation can reduce the data sent. Operators may be combined or renamed by Photon or adaptive execution.

## Step 5 · Compare logical and physical plans

In the extended output, locate the optimized logical plan and physical plan. Find the predicate on id. Compare its position with the bucket calculation.

```python
summary.explain(mode="extended")
```

**Checkpoint** The logical plan describes the requested result. The physical plan describes how Spark intends to produce it. Spark may move the filter earlier. Planning can involve analysis and metadata work without returning the grouped rows.

## Step 6 · Execute and validate

Collect the four groups, then sort the small result in Python. This action requests the rows. Compare the counts with your prediction.

```python
result = sorted((r.bucket, r["count"]) for r in summary.collect())
print(result)
assert result == [(i, 5000) for i in range(4)]
```

**Checkpoint** Each group has 5,000 events. Record which cell requested rows and why a second action may repeat computation. An initial adaptive plan can change at runtime.

## Independent practice

Change the threshold to 20002, rebuild summary and rerun explain. Before collecting, revise the assertion to expect [(0, 5001), (1, 5001), (2, 5000), (3, 5000)]. Explain which groups receive the two extra IDs.

## Troubleshooting

If the old filter still appears, rerun the summary assignment. If output is collapsed, expand the cell result. Use the formatted view to locate operator details. An exact operator count is unnecessary.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
