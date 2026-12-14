# Databricks notebook source
# MAGIC %md
# MAGIC # Merchant fraud workspace setup
# MAGIC
# MAGIC Run this notebook from the project Git folder on Unity Catalog compute.
# MAGIC Set the **Development catalog** widget to an existing development catalog.
# MAGIC Run the catalog selection before the SQL cells in each session.
# MAGIC Each creation cell can be rerun safely. For an existing workspace, run the
# MAGIC catalog selection and verification sections to inspect the setup.

# COMMAND ----------

import re

dbutils.widgets.text("catalog", "", "Development catalog")

# COMMAND ----------

catalog = dbutils.widgets.get("catalog")
if not re.fullmatch(r"[a-z][a-z0-9_-]*", catalog) or catalog in {
    "hive_metastore",
    "system",
}:
    raise ValueError("Select an existing Unity Catalog development catalog by name.")

# COMMAND ----------

# MAGIC %sql
# MAGIC USE CATALOG IDENTIFIER(:catalog);

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the schemas and landing volume
# MAGIC
# MAGIC Bronze holds ingested records. Silver holds validated and reconciled data.
# MAGIC Gold holds merchant analytics, features, and risk scores.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_bronze
# MAGIC COMMENT 'Raw payment events and PostgreSQL change records';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_silver
# MAGIC COMMENT 'Validated events, operational history, and reconciled records';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS fraud_gold
# MAGIC COMMENT 'Merchant analytics, features, and risk scores';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS fraud_bronze.landing
# MAGIC COMMENT 'Incoming Parquet batches for Bronze ingestion';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the workspace
# MAGIC
# MAGIC Confirm all three schemas are listed and the landing volume is managed.
# MAGIC Listing the directory verifies read access. The first ingestion run verifies
# MAGIC write access.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS LIKE 'fraud_bronze|fraud_silver|fraud_gold';

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE VOLUME fraud_bronze.landing;

# COMMAND ----------

catalog = spark.catalog.currentCatalog()
landing_path = f"/Volumes/{catalog}/fraud_bronze/landing/"
dbutils.fs.ls(landing_path)
print(f"Landing directory is readable at {landing_path}")
