# PySpark on Databricks | Lab guide

Choose any lab independently. Each learner guide contains all code and checkpoints. Open a lab exercise to follow the steps. Each files subfolder contains an optional notebook and sample data where needed. Lab 06 requires file upload. Labs 07–09 include embedded copies of their CSV inputs.

| Topic | Lab exercise | Time | Notebook |
|---|---|---|---|
| Notebooks and SparkSession | [01. Create a notebook and initialize SparkSession](Labs/01-spark-session/lab.md) | 15 min | [Import](Labs/01-spark-session/files/01-spark-session.ipynb) |
| DataFrames and schemas | [02. Load sample orders and inspect the schema](Labs/02-inspect-schema/lab.md) | 20 min | [Import](Labs/02-inspect-schema/files/02-inspect-schema.ipynb) |
| Transformations and actions | [03. Transform orders and calculate regional sales](Labs/03-transform-orders/lab.md) | 25 min | [Import](Labs/03-transform-orders/files/03-transform-orders.ipynb) |
| Execution plans and lazy evaluation | [04. Read execution plans and test lazy evaluation](Labs/04-lazy-evaluation/lab.md) | 25 min | [Import](Labs/04-lazy-evaluation/files/04-lazy-evaluation.ipynb) |
| Spark jobs, stages and tasks | [05. Inspect Spark jobs, stages and tasks](Labs/05-monitor-spark/lab.md) | 30 min | [Import](Labs/05-monitor-spark/files/05-monitor-spark.ipynb) |
| CSV, JSON and Parquet readers | [06. Reconcile shipment files across three formats](Labs/06-shipment-ingestion/lab.md) | 30 min | [Import](Labs/06-shipment-ingestion/files/06-shipment-ingestion.ipynb) |
| Explicit schemas, mismatches and cleaning | [07. Clean order records and isolate schema mismatches](Labs/07-order-quality/lab.md) | 35 min | [Import](Labs/07-order-quality/files/07-order-quality.ipynb) |
| Joins, aggregations and windows | [08. Rank customers and track regional sales](Labs/08-regional-sales/lab.md) | 35 min | [Import](Labs/08-regional-sales/files/08-regional-sales.ipynb) |
| Parquet and Delta writes | [09. Publish a Parquet extract and a managed Delta table](Labs/09-publish-sales/lab.md) | 30 min | [Import](Labs/09-publish-sales/files/09-publish-sales.ipynb) |
| Workspace navigation and compute | [10. Prepare a workspace for a retail analyst](Labs/10-workspace-and-compute/lab.md) | 25 min | [Import](Labs/10-workspace-and-compute/files/10-workspace-and-compute.ipynb) |
| Python, PySpark and SQL cells | [11. Investigate late deliveries in one notebook](Labs/11-python-pyspark-sql/lab.md) | 25 min | [Import](Labs/11-python-pyspark-sql/files/11-python-pyspark-sql.ipynb) |
| Unity Catalog and Databricks SQL | [12. Publish a managed store sales table](Labs/12-catalog-managed-table/lab.md) | 30 min | [Import](Labs/12-catalog-managed-table/files/12-catalog-managed-table.ipynb) |
| Lakeflow Jobs and workflow monitoring | [13. Run or inspect a daily batch check](Labs/13-lakeflow-job/lab.md) | 25 min | [Import](Labs/13-lakeflow-job/files/13-lakeflow-job.ipynb) |
| Delta DML, history and time travel | [14. Correct inventory and audit Delta changes](Labs/14-delta-inventory/lab.md) | 40 min | [Import](Labs/14-delta-inventory/files/14-delta-inventory.ipynb) |
| Schema enforcement and evolution | [15. Approve a new customer attribute](Labs/15-delta-schema/lab.md) | 30 min | [Import](Labs/15-delta-schema/files/15-delta-schema.ipynb) |
| Medallion architecture capstone | [16. Build a Bronze-to-Silver-to-Gold retail pipeline](Labs/16-medallion-retail/lab.md) | 60 min | [Import](Labs/16-medallion-retail/files/16-medallion-retail.ipynb) |

## Before class

For Labs 14–16 provide a writable Unity Catalog training schema and notebook compute. Use a fresh prefix per attempt. Plan retention for managed tables. Lab 16 offers a combined notebook and three separate stage notebooks. Use one route per attempt. Allow time for both the first load and correction replay.


For onboarding, start with Labs 10–13. Identify approved compute and designate any personal classic resources for lifecycle practice. Prepare a SQL warehouse and writable training schema for Lab 12. For restricted users, pre-create the Lab 12 table with the supplied SQL and run the Lab 13 task once, then grant the appropriate read access.


For Lab 06, distribute the full ZIP and provide each learner with a writable Unity Catalog volume directory. Lab 09 needs volume access and CREATE TABLE on a training schema. Plan for removal of the training outputs after review. Labs 07 and 08 work without uploading files.


1. Reserve 480 minutes for all exercises (115 for Labs 01–05, 130 for Labs 06–09, 105 for Labs 10–13 and 130 for Labs 14–16) plus discussion. For a shorter session choose individual labs. Each starts from a fresh Python notebook.
2. Confirm each learner can create a notebook and connect to training compute. Test classic Spark UI access before promising job and stage inspection. Arrange a classic instructor demonstration if learners have only serverless access.
3. For the import route, extract the ZIP locally. In **Workspace**, open a personal folder, use its **⋮ → Import** menu, choose a local file, select one .ipynb and confirm **Import**. Open it and check the compute selector. Alternatively use the Markdown guides for manual entry.
4. Run each notebook one cell at a time. Keep the baseline unchanged when trying extensions by duplicating the relevant cells. Use the built-in checkpoints for review.

## Debrief and assessment

| Lab | Ask learners to demonstrate | Successful response |
|---|---|---|---|
| 1 | Show the session check | Spark version and five rows |
| 2 | Explain the difference between nullable and missing | One missing region, order 003 |
| 3 | Reconcile the report | Five paid orders, 9,750 cents |
| 4 | Identify the action and explain the plan | collect requests four groups of 5,000 |
| 5 | Trace an action using recorded evidence | Classic job, stage and task metrics. Mark serverless profile work as partial coverage. |
| 6 | Reconcile three formats | Three shipments, one delayed, 10 units |
| 7 | Preserve rejected records | Two valid orders, four rejects, one duplicate removed |
| 8 | Explain the tie and running total | East 7000 cents, West 4000 cents, one unmatched order |
| 9 | Read both outputs back | Two regions, 11000 cents, matching rows |
| 10 | Document compute access | Initial and final states and notebook path |
| 11 | Compare SQL and PySpark | Three late deliveries of five |
| 12 | Inspect the managed Delta table | Three stores and 38,000 cents |
| 13 | Review a Lakeflow run | Run ID, task status and batch check output |
| 14 | Compare inventory snapshots | 31 units at baseline and 37 after merge |
| 15 | Verify enforcement and additive evolution | Four members, two null channels and 280 points |
| 16 | Reconcile the medallion pipeline | Eight raw events, one reject, five current orders and 9,000 cents after replay |

## Reference documentation

The navigation follows the Databricks AWS workspace documentation. Labels and feature visibility can vary by cloud, permissions and workspace rollout.

- [Delta MERGE](https://docs.databricks.com/aws/en/sql/language-manual/delta-merge-into)
- [Table history and time travel](https://docs.databricks.com/aws/en/tables/history)
- [Schema enforcement and evolution](https://docs.databricks.com/aws/en/tables/schema-enforcement)
- [Medallion architecture](https://docs.databricks.com/aws/en/lakehouse/medallion)
- [Classic compute permissions](https://docs.databricks.com/aws/en/compute/use-compute)
- [Notebook languages](https://docs.databricks.com/aws/en/notebooks/notebooks-code)
- [Databricks SQL editor](https://docs.databricks.com/aws/en/sql/user/sql-editor/run-queries)
- [Managed table creation](https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-syntax-ddl-create-table-using)
- [Lakeflow Jobs quickstart](https://docs.databricks.com/aws/en/jobs/jobs-quickstart)
- [Upload files to a volume](https://docs.databricks.com/aws/en/volumes/volume-files)
- [Create a notebook](https://docs.databricks.com/aws/en/notebooks/notebooks-manage)
- [Import notebooks](https://docs.databricks.com/aws/en/notebooks/notebook-export-import)
- [Classic compute and Spark UI](https://docs.databricks.com/aws/en/compute/clusters-manage)
- [Serverless query insights](https://docs.databricks.com/aws/en/compute/serverless/notebooks)
- [Serverless limitations](https://docs.databricks.com/aws/en/compute/serverless/limitations)
- [PySpark DataFrame.explain](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.explain.html)
