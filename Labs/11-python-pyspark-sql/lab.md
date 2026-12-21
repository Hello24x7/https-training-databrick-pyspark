[Notebook](files/11-python-pyspark-sql.ipynb)

# Lab 11 · Investigate late deliveries in one notebook

**Suggested time** 25 minutes · Beginner

## Description

Use Python to define a service target, PySpark to classify shipments and SQL to summarize performance.

## Learning objectives

- Run cells in different languages
- Expose a DataFrame through a session temporary view
- Reconcile SQL results with Python assertions

## Prerequisites

Use Python notebook compute on serverless or an assigned classic resource. No table creation privilege or warehouse is needed. This lab is independent. All sample records are included.

## Business scenario

A delivery team promises arrival within 30 minutes. Count late deliveries by depot and verify how a delivery exactly at the limit is classified.

## Step 1 · Prepare a mixed-language notebook

1. Select **+ New → Notebook** and name it **11-delivery-review**, or open the imported notebook.
2. Confirm **Python** as the default language. Use the top-right compute selector to connect to approved notebook compute.
3. Use a separate cell for each code block. Run in order with **Shift+Enter**. PySpark uses the Python language selector.

## Step 2 · Define the business rule in Python

Each tuple holds a delivery ID, depot and elapsed minutes. The target is inclusive. Count the source rows before using Spark.

~~~python
target = 30
deliveries = [("D1","North",25), ("D2","North",34),
              ("D3","South",30), ("D4","South",42), ("D5","South",38)]
print(len(deliveries), target)
~~~

**Checkpoint** Expect 5 and 30. Predict the classification of D3.

## Step 3 · Apply the rule with PySpark

In another Python cell create a DataFrame. Use a strict greater-than comparison. Register the result under a name that the SQL cell can resolve in this session.

~~~python
from pyspark.sql import functions as F
df = spark.createDataFrame(deliveries, "delivery_id STRING, depot STRING, minutes INT")
review = df.withColumn("late", F.col("minutes") > F.lit(target))
review.orderBy("delivery_id").show()
review.createOrReplaceTempView("lab11_deliveries")
~~~

**Checkpoint** D3 is on time. The temporary view makes the calculated column available to SQL. A Python variable alone is not a SQL table.

## Step 4 · Run a SQL cell

For manual entry, use **+ Code** and change that cell’s language to **SQL**. Alternatively, keep Python and put **%sql** alone on the first line above the query. The imported notebook includes the magic command. Run this in the same notebook session.

~~~sql
SELECT depot, COUNT(*) AS deliveries,
       SUM(CASE WHEN late THEN 1 ELSE 0 END) AS late_count
FROM lab11_deliveries
GROUP BY depot
ORDER BY depot;
~~~

| Depot | Deliveries | Late |
|---|---:|---:|
| North | 2 | 1 |
| South | 3 | 2 |

## Step 5 · Verify in Python

Switch the next cell back to Python. Read the view through Spark and compare the count with the sum of both SQL groups.

~~~python
late_count = spark.table("lab11_deliveries").filter("late").count()
print(f"{late_count} late out of {len(deliveries)}")
assert late_count == 3
~~~

**Checkpoint** Record three late deliveries out of five, or 60%. The temporary view expires with its session.

## Independent practice

Change target to 35. Rerun Steps 2–4 and update the assertion in Step 5 to 2. North should have zero late deliveries and South two.

## Troubleshooting

If SQL cannot find the view, rerun Steps 2 and 3 on the current connection. A separate SQL editor warehouse cannot see this session view. If Python reports invalid syntax at SELECT, check the cell language.
