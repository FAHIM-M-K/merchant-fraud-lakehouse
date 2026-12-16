# Merchant Fraud Review Lakehouse

## Overview

Payment providers can face losses when unauthorized charges are reported after a merchant has already been paid. This project uses synthetic payments, refunds, disputes, and payouts to build a daily queue of merchants for review before their next payout.

**Tech stack:** Python, PostgreSQL, Databricks, PySpark, Delta Lake, MLflow, and Power BI.

## Architecture

**PostgreSQL CDC and Parquet → Databricks Bronze, Silver, and Gold → MLflow scoring → Power BI**

1. **Bronze** loads new batches into Delta Lake and tracks which releases have been processed.
2. **Silver** validates events, quarantines invalid records, and tracks merchant history with SCD Type 2.
3. **Gold** builds merchant features using data available at each scoring cutoff. Models are evaluated against a rules baseline on chronological splits and tracked in MLflow.
4. **Daily scoring** ranks eligible merchants and selects up to 10 for review, with a 30-day cooldown. Power BI displays the queue, scheduled payouts, and merchant signals.

## Results

| Check | Result |
| --- | --- |
| February 13, 2026 scoring run | 935 merchants scored, 10 selected |
| Scheduled payouts for selected merchants | $13,589.31 |
| PostgreSQL replay | 409 committed days skipped, zero new writes |

## CI/CD

GitHub Actions runs linting and two pipeline tests. A passing push to `main` is promoted to `databricks-release`, the Git source branch for the Databricks job. The job uses one commit for all tasks in each run.

## Repository layout

| Path | Contents |
| --- | --- |
| `src/merchant_risk/` | Source simulation, PostgreSQL replay, and Bronze batch preparation |
| `notebooks/` | Databricks processing, model training, and daily scoring |
| `sql/` | PostgreSQL schema and CDC triggers |
| `tests/` | Regression tests for Bronze restart behavior and scoring rules |
| `merchant_risk.pbix` | Merchant investigation report |
