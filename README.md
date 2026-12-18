
# Promo Analytics Pipeline

An end-to-end data engineering pipeline that simulates promotional code checkout activity, manages staging data, and orchestrates idempotent hourly synchronizations into Snowflake (`PROMO_ANALYTICS_DB`) using Apache Airflow 3.

## Overview

This project automates the movement of promotional code metadata and checkout attempt events from staging (`RAW`) into an analytics star schema (`ANALYTICS`). It demonstrates:

* **Idempotent `MERGE` pipelines** in Snowflake with foreign-key ordering (`DIM` before `FACT`).
* **Airflow 3 orchestration** using `SQLExecuteQueryOperator`, connection-based PAT authentication, exponential-backoff retries, and structured failure logging.
* **Operational hygiene** with documented schema caveats, post-run idempotency checks, and clean secret separation.

## Architecture

`promo_snowflake_sync_dag.py` orchestrates an hourly, idempotent Snowflake sync inside `PROMO_ANALYTICS_DB` using Airflow 3 and `SQLExecuteQueryOperator`.

```text
PROMO_ANALYTICS_DB.RAW                    PROMO_ANALYTICS_DB.ANALYTICS
──────────────────────                    ────────────────────────────
DIM staging source   ──► merge_dim_promo_code ──► DIM_PROMO_CODE
STG_CHECKOUT_ATTEMPT ──► merge_fact_checkout_attempt ──► FACT_CHECKOUT_ATTEMPT
                         (11-column MERGE on ATTEMPT_ID)
```
