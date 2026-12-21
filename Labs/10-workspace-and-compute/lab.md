[Notebook](files/10-workspace-and-compute.ipynb)

# Lab 10 · Prepare a workspace for a retail analyst

**Suggested time** 25 minutes · Beginner

## Description

Locate your work, create a notebook and check which compute resources you can use.

## Learning objectives

- Distinguish workspace files from catalog objects
- Create and reopen a Python notebook
- Choose compute and follow the permitted start and stop procedure

## Prerequisites

Sign in to a training workspace with permission to create notebooks. Ask the trainer which resources you may use. For the lifecycle exercise you need an assigned, unshared classic resource with CAN RESTART or CAN MANAGE and permission to start and terminate it. Otherwise follow the observation path. This lab is independent. All sample records are included.

## Business scenario

A new analyst needs a personal place to test store reports. The operations team needs a record of which resources were used and their final state.

## Step 1 · Map the workspace

1. Expand the left sidebar. Check the workspace name against your training invitation.
2. Open **Workspace** and locate your home folder under **Users**. This is where notebooks and folders live.
3. Open **Catalog**. Expand one visible catalog and schema to find tables or views. Record one visible name. If none appear, record the access limitation.
4. Locate **SQL Editor**, **Compute** and **Jobs & Pipelines**. Use the sidebar search or expand the relevant section if a label is collapsed.

**Checkpoint** Identify where you would find a saved notebook, a sales table and the history of an automated report.

## Step 2 · Compare available compute before connecting

Open **Compute**. Inspect the all-purpose list and the SQL warehouses section or sidebar entry. Record a resource name and state only where visible. Viewing options does not require starting them.

| Option | Typical use | Lifecycle |
|---|---|---|
| Serverless notebook compute | Interactive Python, PySpark and SQL | Databricks manages startup and shutdown |
| Classic all-purpose | Interactive notebooks on a configured cluster | Authorized users can start and terminate it |
| SQL warehouse | SQL editor and SQL queries | Can start on query submission if permitted |
| Jobs compute | Automated notebook tasks | Selected in the job and managed for the run |

**Checkpoint** Choose a notebook option for PySpark and a warehouse for SQL. A missing option may reflect workspace settings or your permissions.

## Step 3 · Choose one access path

- **Assigned classic resource** — Open its details, verify the name and initial state, and check that no one else is using it. If it is terminated and you are authorized, click **Start** and wait for **Running**. If already running, record that fact and leave it running at the end. Restart interrupts active work.
- **Serverless or shared access** — Use approved serverless notebook compute or an already running assigned resource. Leave lifecycle controls untouched.
- **Observation only** — Record the visible state and available controls. If no execution is permitted, create the notebook below, leave it disconnected and record the expected result as a prediction.

## Step 4 · Create and locate your notebook

1. Return to **Workspace** and open your home folder. Use its menu to select **Create → Notebook**, or use **+ New → Notebook**.
2. Rename the notebook to **10-retail-readiness** and choose **Python** beside the title. If using the imported guide, create a separate blank notebook for this exercise.
3. Check the compute selector at the top right. Confirm the resource even if attached automatically. Use **Connect** to choose the approved option if necessary.
4. Add a Markdown cell using **+ Text** or the cell language menu. Enter a heading and your compute choice. Add a Python code cell below it.
5. If permitted, press **Shift+Enter** in the code cell.

~~~python
stores = spark.range(1, 4)
print("Store count", stores.count())
~~~

**Checkpoint** Expect Store count 3. Return to **Workspace**, reopen the named notebook and confirm both cells are present. Record its folder path.

## Step 5 · Restore the initial state

1. Save the result in your notes. Check that no commands or jobs are active on your assigned resource.
2. Only if you started the dedicated classic resource in Step 3 and may stop it, return to **Compute**, open that exact resource, click **Terminate**, confirm and wait for **Terminated**. Do not delete it.
3. For serverless, finish your work and close the notebook. For shared or pre-running resources leave the state unchanged. Record the actual final state or mark it managed.

**Checkpoint** Submit the notebook path, compute type, initial state, action taken and final state.

## Independent practice

Explain why a SQL warehouse works for a dashboard query but cannot run the Python cell above.

## Troubleshooting

If Start is unavailable, use the observation path. If connection fails, verify your assigned resource and attachment permission. Do not create replacement compute.
