[Notebook](files/13-lakeflow-job.ipynb) | [Job task notebook](files/check_batch.ipynb)

# Lab 13 · Run or inspect a daily batch check

**Suggested time** 25 minutes · Beginner

## Description

Configure a single notebook task for a manual run or trace the same check through a completed training job.

## Learning objectives

- Distinguish a job, task and run
- Configure a notebook task or inspect its settings
- Validate run status and output

## Prerequisites

For creation, use an approved workspace folder, permission to create and run Lakeflow Jobs and approved job compute. The run identity needs access to the task notebook and compute. For inspection, use CAN VIEW on a trainer-provided job with a completed run of check_batch.ipynb. No interactive compute is needed for inspection. This lab is independent. All sample records are included.

## Business scenario

Before accepting a daily store batch, operations needs evidence that all three expected stores arrived once and reported 38,000 cents in total. A failed assertion should fail the task.

## Step 1 · Choose your path

- **Create and run** — Follow Steps 2–4 and 6. Use your own training job. Keep it manual.
- **Inspect only** — Go directly to Step 5 and then Step 6. Leave existing jobs, triggers and compute unchanged.

A job describes the workflow. A task is a unit of work inside it. Each execution creates a run. Spark jobs inside one notebook action are a separate execution detail.

## Step 2 · Prepare the task notebook

1. Locate **files/check_batch.ipynb** in this lab. In **Workspace**, open your personal training folder, choose **Import** from the folder menu, select that file and confirm. Use the small task notebook for the job.
2. Alternatively create a new Python notebook named **check_batch** and copy only the following code into one cell. No earlier session variables or tables are required.
3. Verify the saved workspace path. The store key is a string and cents is the reported daily total.

~~~python
from pyspark.sql import functions as F
batch = spark.createDataFrame(
    [("S01",12500), ("S02",7500), ("S03",18000)],
    "store_id STRING, cents LONG")
stats = batch.agg(F.count("*").alias("rows_seen"),
                  F.collect_set("store_id").alias("stores"),
                  F.sum("cents").alias("total")).first()
assert stats.rows_seen == 3, "Unexpected row count"
assert set(stats.stores) == {"S01","S02","S03"}, "Check store coverage"
assert stats.total == 38000, "Reconcile the batch total"
print("PASS | 3 stores | 38000 cents")
~~~

**Checkpoint** The task creates its own batch and tests row count, exact store membership and total. An assertion error prevents the PASS message.

## Step 3 · Configure one notebook task

1. Open **Jobs & Pipelines → Create → Job**. Name the job **store-check-** followed by your learner ID.
2. Choose **Notebook** from the task tiles or use **Add task → Notebook**. Set task name to **validate_stores**.
3. Choose **Workspace** as the source. Browse to your personal **check_batch** notebook and confirm the path.
4. Select approved serverless jobs compute if available, or the trainer-approved jobs compute configuration. Review the run identity. Keep the schedule and triggers unset.
5. Click **Create task** or **Save** as displayed. Confirm the task graph contains only validate_stores.

**Checkpoint** Verify the path, compute option and manual trigger before running. If access is denied, follow Step 5 with a supplied job.

## Step 4 · Run once

Click **Run now** once. Open the new run from **Runs** or the run notification. Wait for the final status. Queued or pending indicates the run has not completed. Continue to Step 6.

## Step 5 · Inspect a trainer-provided run

1. Open **Jobs & Pipelines**, filter for jobs and search for the exact training job name provided by the trainer.
2. Open the job. Inspect **Tasks** or the task graph to identify the notebook path and compute where visible.
3. Under **Runs**, select a completed run of the supplied check. Record its run ID and trigger. Do not click Run now, Repair or Edit.

## Step 6 · Gather evidence

1. Open **validate_stores** in the run graph or task list. Inspect task output and find the last printed line.
2. Record job name, run ID, trigger, duration, task state and output. Distinguish the observed result from the expected result.
3. Expect a successful run with **PASS | 3 stores | 38000 cents**. For failures, record the failed task and first relevant error. A job can have multiple attempts, so use the selected run’s evidence.
4. Leave the job unscheduled. Keep your job and notebook together until review. Follow the trainer’s cleanup policy.

## Independent practice

Predict what happens if S03 is replaced with S02 while the amounts remain unchanged. The row count passes but the store coverage assertion fails. Explain why checking only the total would miss this error.

## Troubleshooting

If a notebook cannot be found, check its workspace path and run identity permissions. If the job is queued, inspect the queue message before taking action. If no run is visible, confirm the job name and CAN VIEW access with the trainer.
