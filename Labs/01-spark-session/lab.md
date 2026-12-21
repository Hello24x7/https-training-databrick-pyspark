[Download the notebook](files/01-spark-session.ipynb)

# Lab 1 · Create a notebook and initialize SparkSession

**Suggested time** 15 minutes · Beginner

## Description

Use the SparkSession supplied by Databricks to run a small readiness test.

## Learning objectives

- Create and connect a Python notebook
- Identify the active session and Spark version
- Verify that a distributed calculation returns the expected result

## Prerequisites

Use a Databricks workspace with permission to create notebooks and use Python notebook compute. No previous lab, uploaded file, table privileges or package installation is needed.

## Business scenario

A retail analytics team needs a quick environment check before starting a workshop. Your evidence must show both the Spark version and a successful calculation.

## Step 1 · Prepare your notebook

1. Sign in to the training workspace. For the manual exercise, select **+ New → Notebook** in the left sidebar. Click the title, enter **01-spark-session**, and press Enter. If you already imported this notebook, use it directly.
2. Check the language beside the title. Choose **Python** if needed. Check the compute selector at the top right, even if Databricks connected automatically.
3. Keep **Serverless** if connected, or select **Connect** and choose the assigned serverless or classic all-purpose compute. Wait until the connection is ready. A SQL warehouse cannot run these Python cells.
4. Work from top to bottom. For each code block, use **+ Code** between cells or use the existing imported cell. Press **Shift+Enter** to run it. Pause at each checkpoint before continuing.

## Step 2 · Identify the active session

Databricks initializes the SparkSession when the notebook connects. It exposes the session as spark. Assign a local name to that existing session. Keep the managed configuration and leave the session running.

```python
session = spark
print(type(session).__name__)
print("Spark version", session.version)
```

**Checkpoint** Look for SparkSession and a version string. The version belongs to Spark and can differ from the Databricks Runtime label.

## Step 3 · Create a test DataFrame

A SparkSession is the entry point for creating DataFrames and running SQL. Generate five test identifiers. The upper bound is exclusive.

```python
checks = session.range(1, 6)
checks.printSchema()
checks.orderBy("id").show()
```

**Checkpoint** The id column has type long. Rows run from 1 through 5. The schema describes the column, while show requests data.

## Step 4 · Verify the result

Run an action and check its value in Python. An assertion stops the cell if the condition is false.

```python
rows = checks.count()
assert rows == 5
print("Ready with", rows, "rows")
```

**Checkpoint** Record the version and the message Ready with 5 rows.

## Independent practice

Generate IDs 10 through 14 inclusive in a new cell. Predict the stop value and verify the count. The stop value is 15 and the count is 5.

## Troubleshooting

If spark is undefined, verify the Python language and reconnect to notebook compute. Rerun from Step 2 after a restart. Do not call spark.stop() in this managed notebook.

## Finish

Save your answers in a text cell using **+ Text**. Keep the notebook for review. All data is session-local. No tables or files need removal. Leave shared compute running and follow your training policy for personal compute.
