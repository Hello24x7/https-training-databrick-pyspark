[Notebook](files/12-catalog-managed-table.ipynb) | [SQL editor script](files/store_report.sql)

# Lab 12 · Publish a managed store sales table

**Suggested time** 30 minutes · Beginner

## Description

Explore the three-level namespace, create a managed Delta table and run a regional report in the SQL editor.

## Learning objectives

- Identify catalog, schema and table
- Create a managed table using SQL
- Verify ownership of storage and reconcile totals

## Prerequisites

Use a Unity Catalog workspace with Databricks SQL access, CAN USE on an approved SQL warehouse, USE CATALOG and USE SCHEMA on the target parents, and CREATE TABLE in a training schema. For read-only practice the trainer must supply a populated equivalent table with SELECT access. This lab is independent. All sample records are included.

## Business scenario

Regional managers need an approved sales table that remains queryable after the analyst closes the notebook. Each row is one store’s daily sales in cents.

## Step 1 · Find the destination

1. Open **Catalog** in the sidebar. Expand the assigned catalog, then expand the training schema. Locate the tables within it.
2. Select a visible table if available. Inspect its columns and data types on the overview page. Record the three components of its full name.
3. The catalog groups schemas. A schema groups objects such as tables and views. A table stores rows with named columns. The full name avoids dependence on the editor’s current defaults.

## Step 2 · Open the SQL editor

1. Select **SQL Editor** and open a new query tab using **+**. Select the approved SQL warehouse. A query may start a stopped warehouse, so use only an approved one.
2. Paste the supplied **store_report.sql** script or copy the SQL blocks below. The optional notebook is a reference. When copying from a notebook omit the %sql command in the SQL editor.
3. Replace **training** and **retail_lab** throughout with your assigned catalog and schema. Replace **learner01** with your own unique letters and digits. Keep the backticks around each identifier.
4. Highlight one statement at a time and click **Run**. Review each result before continuing.

~~~sql
SHOW CATALOGS;
SHOW SCHEMAS IN `training`;
SHOW TABLES IN `training`.`retail_lab`;
~~~

**Checkpoint** Match the results to Catalog Explorer. Visibility depends on privileges. Confirm your proposed table name is unused. Read-only learners should substitute the trainer’s existing table name and skip Step 3.

## Step 3 · Create and populate the managed table

Use one CREATE TABLE AS SELECT statement. The VALUES clause supplies the store identifier, region and amount. USING DELTA selects the format. Omitting LOCATION lets Unity Catalog manage the storage.

~~~sql
CREATE TABLE `training`.`retail_lab`.`store_sales_learner01`
USING DELTA AS
SELECT * FROM VALUES
  ('S01', 'East', 12500),
  ('S02', 'East', 7500),
  ('S03', 'West', 18000)
AS sales(store_id, region, sales_cents);
~~~

**Checkpoint** Expect successful creation. Run this statement only once. If the name exists, choose a fresh suffix throughout instead of replacing any table.

## Step 4 · Inspect the registered object

Refresh the schema in **Catalog**. Find your new table and inspect the three columns. Return to the editor and run the next statement.

~~~sql
DESCRIBE TABLE EXTENDED `training`.`retail_lab`.`store_sales_learner01`;
~~~

**Checkpoint** Find Type MANAGED and Provider delta in the detailed information. Record the fully qualified name and both values.

## Step 5 · Query the persisted data

Open a second SQL editor tab on the approved warehouse. Paste the next two queries with your identifiers. Run the detail query first and compare its rows to Step 3. Then run the regional summary.

~~~sql
SELECT * FROM `training`.`retail_lab`.`store_sales_learner01` ORDER BY store_id;

SELECT region, COUNT(*) AS stores, SUM(sales_cents) AS total_cents
FROM `training`.`retail_lab`.`store_sales_learner01`
GROUP BY region ORDER BY region;
~~~

| Region | Stores | Total cents |
|---|---:|---:|
| East | 2 | 20000 |
| West | 1 | 18000 |

**Checkpoint** Confirm 38,000 cents across three stores. Save the summary query under a personal name. Record whether you created or inspected the table. The managed table persists after you close the editor. Follow the trainer’s retention policy and leave shared warehouses unchanged.

## Independent practice

Add HAVING SUM(sales_cents) > 18000 between GROUP BY region and ORDER BY region. Only East qualifies.

## Troubleshooting

For permission errors confirm warehouse access and the three object privileges. For an unresolved table compare every identifier with Catalog Explorer. If you can only inspect a supplied table, mark creation as pending.
