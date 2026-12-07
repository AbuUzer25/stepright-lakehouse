# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "5"
# ///
# MAGIC %md
# MAGIC #### Environment Setup
# MAGIC Creates the `<catalog>` catalog and `<catalog>.stepright` schema, the `landing` volume, and its
# MAGIC seven subfolders.
# MAGIC
# MAGIC Parameterized via a `catalog` widget — this is one-time-per-environment setup, run once against
# MAGIC `dev`, once against `uat`, once against `prod`. Every statement below is idempotent
# MAGIC (`IF NOT EXISTS` / `mkdirs`), so a re-run against an environment that already exists is a safe
# MAGIC no-op, not an error.

# COMMAND ----------

# MAGIC %sql
# MAGIC create catalog if not exists dev;

# COMMAND ----------

# MAGIC %sql
# MAGIC show catalogs like 'dev';

# COMMAND ----------

# MAGIC %sql
# MAGIC create schema if not exists dev.stepright;

# COMMAND ----------

# MAGIC %sql
# MAGIC show schemas in dev like 'stepright';

# COMMAND ----------

# MAGIC %sql
# MAGIC create volume if not exists dev.stepright.landing;

# COMMAND ----------

# MAGIC %md
# MAGIC #### Create the seven landing subfolders
# MAGIC Three CDC subfolders (orders, order_items, customers) and four file-based subfolders
# MAGIC (products, categories, clickstream, inventory) — one folder per source, inside the single
# MAGIC `landing` volume.

# COMMAND ----------

landing_root = f"/Volumes/dev/stepright/landing"

subfolders = [
    "orders_cdc",
    "order_items_cdc",
    "customers_cdc",
    "products",
    "categories",
    "clickstream",
    "inventory",
]

for folder in subfolders:
    dbutils.fs.mkdirs(f"{landing_root}/{folder}")
    print(f"Created: {landing_root}/{folder}")

# COMMAND ----------

# MAGIC %md
# MAGIC #### Verify the landing zone

# COMMAND ----------

display(dbutils.fs.ls(landing_root))

# COMMAND ----------

# MAGIC %md
# MAGIC All seven folders should be listed above. On a first run against a new catalog they'll be
# MAGIC empty; on a re-run against an environment that already has data, this step is a safe no-op.

# COMMAND ----------

# MAGIC %md
# MAGIC ####Scaffold the GitHub
# MAGIC Setup complete project structure now, using the terminal built into this Git folder.
# MAGIC ```bash
# MAGIC mkdir -p setup
# MAGIC mkdir -p pipelines/ingestion_pipeline/transformations
# MAGIC mkdir -p pipelines/ingestion_pipeline/utilities
# MAGIC mkdir -p pipelines/ingestion_pipeline/tests
# MAGIC mkdir -p pipelines/transformation_pipeline/transformations
# MAGIC mkdir -p pipelines/transformation_pipeline/utilities
# MAGIC mkdir -p pipelines/transformation_pipeline/tests
# MAGIC mkdir -p jobs
# MAGIC mkdir -p bundle/resources
# MAGIC mkdir -p .github/workflows
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ####Placeholder files
# MAGIC Git does not track empty folders. If we commit right now, most of these empty folders will simply disappear from GitHub. So, we place one placeholder file inside each empty folder.
# MAGIC
# MAGIC ```bash
# MAGIC find setup pipelines jobs bundle .github -type d -empty -exec touch {}/.gitkeep \;
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ####Let us also create three files we already know we will need.
# MAGIC ```bash
# MAGIC touch README.md
# MAGIC touch requirements.txt
# MAGIC touch data_generator.py
# MAGIC ```

# COMMAND ----------

# MAGIC %md
# MAGIC ####Commit to GitHub
# MAGIC Make sure you have repo and workflow access to your GitHub PAT
# MAGIC