from datetime import datetime, timedelta
import logging

from airflow import DAG
from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator

logger = logging.getLogger(__name__)

MERGE_DIM_PROMO_CODE_SQL = """
MERGE INTO PROMO_ANALYTICS_DB.ANALYTICS.DIM_PROMO_CODE AS target
USING (
    SELECT
        promo_code_key,
        promo_code_id,
        code_value,
        campaign_id,
        campaign_name,
        discount_type,
        discount_value,
        max_redemptions,
        per_user_limit,
        valid_from_ts,
        valid_to_ts,
        current_status
    FROM PROMO_ANALYTICS_DB.RAW.STG_PROMO_CODE
    QUALIFY ROW_NUMBER() OVER (PARTITION BY promo_code_key ORDER BY loaded_at DESC) = 1
) AS src
    ON target.promo_code_key = src.promo_code_key
WHEN MATCHED AND (
    target.code_value <> src.code_value
    OR target.campaign_id <> src.campaign_id
    OR target.campaign_name <> src.campaign_name
    OR target.discount_type <> src.discount_type
    OR target.discount_value <> src.discount_value
    OR target.max_redemptions <> src.max_redemptions
    OR target.per_user_limit <> src.per_user_limit
    OR target.valid_from_ts <> src.valid_from_ts
    OR target.valid_to_ts <> src.valid_to_ts
    OR target.current_status <> src.current_status
) THEN
    UPDATE SET
        target.code_value = src.code_value,
        target.campaign_id = src.campaign_id,
        target.campaign_name = src.campaign_name,
        target.discount_type = src.discount_type,
        target.discount_value = src.discount_value,
        target.max_redemptions = src.max_redemptions,
        target.per_user_limit = src.per_user_limit,
        target.valid_from_ts = src.valid_from_ts,
        target.valid_to_ts = src.valid_to_ts,
        target.current_status = src.current_status,
        target.updated_at = CURRENT_TIMESTAMP()
WHEN NOT MATCHED THEN
    INSERT (
        promo_code_key,
        promo_code_id,
        code_value,
        campaign_id,
        campaign_name,
        discount_type,
        discount_value,
        max_redemptions,
        per_user_limit,
        valid_from_ts,
        valid_to_ts,
        current_status
    )
    VALUES (
        src.promo_code_key,
        src.promo_code_id,
        src.code_value,
        src.campaign_id,
        src.campaign_name,
        src.discount_type,
        src.discount_value,
        src.max_redemptions,
        src.per_user_limit,
        src.valid_from_ts,
        src.valid_to_ts,
        src.current_status
    );
"""
# Intentionally 11 columns: ANALYTICS.FACT_CHECKOUT_ATTEMPT lacks BATCH_ID and LOADED_AT
# (RAW.STG_CHECKOUT_ATTEMPT has 13). Revisit if those lineage columns are added to the target.
MERGE_FACT_CHECKOUT_ATTEMPT_SQL = """
    MERGE INTO PROMO_ANALYTICS_DB.ANALYTICS.FACT_CHECKOUT_ATTEMPT AS target
    USING PROMO_ANALYTICS_DB.RAW.STG_CHECKOUT_ATTEMPT AS source
        ON target.ATTEMPT_ID = source.ATTEMPT_ID
    WHEN MATCHED THEN UPDATE SET
        target.PROMO_CODE_KEY = source.PROMO_CODE_KEY,
        target.PARTNER_KEY = source.PARTNER_KEY,
        target.USER_KEY = source.USER_KEY,
        target.ATTEMPT_DATE_KEY = source.ATTEMPT_DATE_KEY,
        target.ATTEMPTED_AT = source.ATTEMPTED_AT,
        target.OUTCOME_STATUS = source.OUTCOME_STATUS,
        target.LOCK_WAIT_MS = source.LOCK_WAIT_MS,
        target.TX_DURATION_MS = source.TX_DURATION_MS,
        target.RETRY_COUNT = source.RETRY_COUNT,
        target.SIMULATION_RUN_ID = source.SIMULATION_RUN_ID
    WHEN NOT MATCHED THEN INSERT (
        ATTEMPT_ID,
        PROMO_CODE_KEY,
        PARTNER_KEY,
        USER_KEY,
        ATTEMPT_DATE_KEY,
        ATTEMPTED_AT,
        OUTCOME_STATUS,
        LOCK_WAIT_MS,
        TX_DURATION_MS,
        RETRY_COUNT,
        SIMULATION_RUN_ID
    ) VALUES (
        source.ATTEMPT_ID,
        source.PROMO_CODE_KEY,
        source.PARTNER_KEY,
        source.USER_KEY,
        source.ATTEMPT_DATE_KEY,
        source.ATTEMPTED_AT,
        source.OUTCOME_STATUS,
        source.LOCK_WAIT_MS,
        source.TX_DURATION_MS,
        source.RETRY_COUNT,
        source.SIMULATION_RUN_ID
    );
"""


def notify_snowflake_sync_failure(context: dict) -> None:
    """Log structured failure details; extend with webhook/Slack/email alerting as needed."""
    ti = context.get("task_instance")
    dag_run = context.get("dag_run")
    exception = context.get("exception")

    logger.error(
        "Snowflake sync failed | dag_id=%s task_id=%s run_id=%s logical_date=%s try_number=%s error=%s",
        getattr(ti, "dag_id", "promo_snowflake_sync"),
        getattr(ti, "task_id", "unknown"),
        getattr(dag_run, "run_id", "unknown"),
        context.get("logical_date"),
        getattr(ti, "try_number", "unknown"),
        exception,
    )


default_args = {
    "owner": "data-engineering",
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=15),
    "execution_timeout": timedelta(minutes=15),
    "on_failure_callback": notify_snowflake_sync_failure,
}

with DAG(
    dag_id="promo_snowflake_sync",
    default_args=default_args,
    start_date=datetime(2026, 12, 18),
    schedule="0 * * * *",  # Hourly; adjust to match your staging load cadence
    catchup=False,
    max_active_runs=1,
    on_failure_callback=[notify_snowflake_sync_failure],
    tags=["promo", "snowflake", "analytics"],
) as dag:
    merge_dim_promo_code = SQLExecuteQueryOperator(
        task_id="merge_dim_promo_code",
        conn_id="snowflake_default",
        sql=MERGE_DIM_PROMO_CODE_SQL,
    )

    merge_fact_checkout_attempt = SQLExecuteQueryOperator(
        task_id="merge_fact_checkout_attempt",
        conn_id="snowflake_default",
        sql=MERGE_FACT_CHECKOUT_ATTEMPT_SQL,
    )

    merge_dim_promo_code >> merge_fact_checkout_attempt