# Databricks notebook source
# MAGIC %md
# MAGIC # Merchant fraud workspace setup
# MAGIC
# MAGIC Run from the project Git folder on Unity Catalog-enabled compute.
# MAGIC This development setup targets the existing `payment_risk` catalog.
# MAGIC Each statement names its catalog explicitly and can be run on its own
# MAGIC once its parent objects exist.

# COMMAND ----------

# MAGIC %md
# MAGIC ## Create the schemas and landing volume
# MAGIC
# MAGIC Run these four cells in order. The landing volume belongs to Bronze.

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS payment_risk.fraud_bronze
# MAGIC COMMENT 'Raw payment events and PostgreSQL change records';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS payment_risk.fraud_silver
# MAGIC COMMENT 'Validated events, operational history, and reconciled records';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE SCHEMA IF NOT EXISTS payment_risk.fraud_gold
# MAGIC COMMENT 'Merchant analytics, features, and risk scores';

# COMMAND ----------

# MAGIC %sql
# MAGIC CREATE VOLUME IF NOT EXISTS payment_risk.fraud_bronze.landing
# MAGIC COMMENT 'Incoming Parquet batches for Bronze ingestion';

# COMMAND ----------

# MAGIC %md
# MAGIC ## Verify the workspace
# MAGIC
# MAGIC Confirm all three schemas are listed and `volumeType` is `MANAGED`.
# MAGIC The final listing can be empty on a new volume. It checks read access.
# MAGIC The first ingestion run will verify write access.

# COMMAND ----------

# MAGIC %sql
# MAGIC SHOW SCHEMAS IN payment_risk LIKE 'fraud_bronze|fraud_silver|fraud_gold';

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE VOLUME payment_risk.fraud_bronze.landing;

# COMMAND ----------

# MAGIC %sql
# MAGIC LIST '/Volumes/payment_risk/fraud_bronze/landing/' LIMIT 10;
