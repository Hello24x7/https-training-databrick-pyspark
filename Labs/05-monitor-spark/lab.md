[Download the notebook](files/05-monitor-spark.ipynb)

# Lab 5 · Inspect Spark jobs, stages and tasks

**Suggested time** 30 minutes · Beginner

## Description

Trace a single notebook action into the available monitoring interface and capture execution evidence.

## Learning objectives

- Relate a Spark action to jobs, stages and tasks on classic compute
- Identify a shuffle and compare task metrics
- Describe what a serverless query profile can show

## Prerequisites

Use a Databricks workspace with permission to create notebooks and use Python notebook compute. No previous lab, uploaded file, table privileges or package installation is needed. For the full exercise, arrange classic all-purpose compute with Spark UI access. Serverless learners can complete the query profile alternative only.

## Business scenario

An operations analyst wants evidence for how a regional event count runs. Capture the execution time and identify where records move between partitions before recommending any tuning.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **05-monitor-spark**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Choose the approved classic all-purpose compute for job and stage inspection. If only Serverless is available, follow path B below. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Prepare a distributed aggregation

Create one million IDs in eight input partitions. Assign ten regions. Grouping requires matching region keys to meet for the final count. Run this cell separately.

```python
from pyspark.sql import functions as F
events = spark.range(0, 1000000, 1, 8)
regional = (events.withColumn("region", F.col("id") % 10)
            .groupBy("region").agg(F.count("*").alias("events")))
```

**Checkpoint** The transformation defines ten groups. The next cell contains the only Spark action in the baseline run.

## Step 3 · Run and timestamp the action

Note the compute name and run this cell once. Keep the notebook open. Python sorts the ten returned rows locally.

```python
from datetime import datetime, timezone
print("Start UTC", datetime.now(timezone.utc).isoformat())
rows = regional.collect()
print("End UTC", datetime.now(timezone.utc).isoformat())
print(sorted((r.region, r.events) for r in rows))
assert len(rows) == 10 and all(r.events == 100000 for r in rows)
```

**Checkpoint** Regions 0 through 9 each have 100,000 events. Use the timestamps to match your run. Client elapsed time can include communication overhead.

## Step 4 · Path A · Locate a classic Spark job

Use this path on classic compute. Serverless learners should skip to Step 6.

1. Expand **Spark Jobs** below the action cell if available. Follow a job link. Otherwise open **Compute** in the sidebar, select your attached all-purpose compute and open **Spark UI → Jobs**.
2. Look under completed jobs. Match the submission time, accounting for the displayed time zone, and the description or notebook link. Avoid selecting another learner’s job.
3. Open a matching job ID. Record its duration, status and associated stage IDs. Inspect the DAG visualization if available.
4. A Spark job schedules work for an action. One action can launch several jobs. The workspace **Jobs & Pipelines** page tracks orchestrated runs separately.

**Checkpoint** Identify one completed job from your cell. Record all associated jobs you can confirm. Job IDs and durations vary.

## Step 5 · Path A · Drill into stages and tasks

1. On the job details page, locate completed stages. Follow a stage description or use **Stages** and match the ID.
2. Record the number of successful tasks and stage duration. A stage groups tasks that can run together. Each task normally processes one partition for that stage.
3. Look for **Shuffle Write** upstream and **Shuffle Read** downstream. A shuffle redistributes data and commonly separates stages. Follow related jobs if adaptive execution split the work.
4. In the stage summary compare median and maximum task duration. If there is only one task, choose an upstream stage with several tasks. A single slow task alone cannot establish data skew.
5. Continue to Step 7.

**Checkpoint** Record a stage ID, task count and one observed metric with units. Adaptive execution may merge partitions. Eight input partitions do not guarantee eight tasks in every stage.

## Step 6 · Path B · Inspect a serverless query

1. Under the completed action cell select **See performance**. Select the Spark statement for the aggregation.
2. Record the duration and any available row metrics. Choose **See query profile** once the query finishes.
3. Trace the graph from the input to the aggregate. Select an operator and record an available metric with units. Look for redistribution or shuffle information if shown.
4. If the link is missing, open **Query History** in the sidebar and filter by your user and run time. Open the matching statement and its profile if available.

**Checkpoint** Serverless does not expose Spark UI job or stage IDs. Label these fields unavailable. A profile operator is not a stage. Complete Steps 2–5 on classic compute to demonstrate stage inspection.

## Step 7 · Connect the plan to the evidence

Inspect the physical plan and compare an aggregate or exchange with your observations. This plan is supporting evidence and may differ from the final runtime graph.

```python
regional.explain(mode="formatted")
```

**Checkpoint** Submit the compute type, start time, result count, job and stage IDs where available, task count or operator name, duration and one observation about redistribution.

## Independent practice

Repeat from Step 2 with four input partitions. Compare the upstream task count or profile metrics. The ten results must stay the same. Explain why a single timing comparison is insufficient to choose a faster configuration.

## Troubleshooting

If the Spark UI is missing, check compute type and access with the trainer. If compute restarted, rerun the exercise. For an empty profile, wait for completion and refresh. Avoid reporting guessed metrics.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
