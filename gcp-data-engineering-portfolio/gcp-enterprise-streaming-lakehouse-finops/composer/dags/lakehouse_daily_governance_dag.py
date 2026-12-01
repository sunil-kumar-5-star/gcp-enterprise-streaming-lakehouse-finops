"""
Cloud Composer (Airflow 2.x) DAG: Lakehouse Silver MERGE, DQ Gate & FinOps Audit.
Demonstrates production BigQueryInsertJobOperator + BigQueryCheckOperator patterns.
"""

from datetime import datetime, timedelta
from airflow import DAG
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCheckOperator,
    BigQueryInsertJobOperator,
)

DEFAULT_ARGS = {
    "owner": "principal-data-eng",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": True,
}

MERGE_SQL = """
MERGE `lakehouse_silver_prod.orders_events_clean` AS target
USING (
    SELECT
        event_id,
        DATE(event_ts) AS event_date,
        event_ts,
        region,
        customer_email_hash,
        amount_usd,
        CURRENT_TIMESTAMP() AS updated_at
    FROM `lakehouse_bronze_prod.orders_events_raw`
    WHERE DATE(ingestion_ts) >= DATE_SUB(CURRENT_DATE(), INTERVAL 2 DAY)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY event_ts DESC, ingestion_ts DESC) = 1
) AS src
ON target.event_id = src.event_id
   AND target.event_date BETWEEN DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY) AND CURRENT_DATE()
WHEN MATCHED AND src.event_ts > target.event_ts THEN
    UPDATE SET
        target.amount_usd = src.amount_usd,
        target.region     = src.region,
        target.updated_at = src.updated_at
WHEN NOT MATCHED THEN
    INSERT (event_id, event_date, event_ts, region, customer_email_hash, amount_usd, updated_at)
    VALUES (src.event_id, src.event_date, src.event_ts, src.region, src.customer_email_hash, src.amount_usd, src.updated_at);
"""

with DAG(
    dag_id="gcp_lakehouse_silver_merge_and_dq",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 */2 * * *",  # Every 2 hours
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["gcp", "bigquery", "lakehouse", "finops"],
) as dag:

    bronze_freshness_check = BigQueryCheckOperator(
        task_id="check_bronze_freshness",
        sql="""
            SELECT COUNT(1) > 0
            FROM `lakehouse_bronze_prod.orders_events_raw`
            WHERE DATE(ingestion_ts) = CURRENT_DATE()
        """,
        use_legacy_sql=False,
    )

    merge_bronze_to_silver = BigQueryInsertJobOperator(
        task_id="merge_bronze_to_silver",
        configuration={
            "query": {
                "query": MERGE_SQL,
                "useLegacySql": False,
            }
        },
        location="US",
    )

    silver_zero_duplicates_check = BigQueryCheckOperator(
        task_id="check_silver_zero_duplicates",
        sql="""
            SELECT COUNT(1) = 0
            FROM (
                SELECT event_id
                FROM `lakehouse_silver_prod.orders_events_clean`
                WHERE event_date >= DATE_SUB(CURRENT_DATE(), INTERVAL 7 DAY)
                GROUP BY event_id
                HAVING COUNT(1) > 1
            )
        """,
        use_legacy_sql=False,
    )

    bronze_freshness_check >> merge_bronze_to_silver >> silver_zero_duplicates_check
