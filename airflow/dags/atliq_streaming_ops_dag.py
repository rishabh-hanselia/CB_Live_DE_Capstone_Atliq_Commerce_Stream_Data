"""
AtliQ Phase 2 — Streaming Ops DAG
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.providers.databricks.operators.databricks_sql import DatabricksSqlOperator

# Paste your actual Databricks SQL Warehouse HTTP Path here
SQL_WAREHOUSE_HTTP_PATH = "/sql/1.0/warehouses/ecc6dfd18a9d1388"

default_args = {
    "owner": "atliq-data-eng",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="atliq_streaming_ops",
    start_date=datetime(2026, 8, 1),
    schedule="@hourly",
    catchup=False,
    default_args=default_args,
    tags=["atliq", "phase2", "streaming"],
) as dag:

    # TODO 1 — Data-quality gate.
    check_fresh_events = DatabricksSqlOperator(
        task_id="check_fresh_events",
        databricks_conn_id="databricks_default",
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql="""
            SELECT assert_true(
                COUNT(*) > 0,
                'DQ Gate Failed: No events landed in silver_order_events in the last 2 hours!'
            )
            FROM atliq.streaming.silver_order_events
            WHERE event_ts >= current_timestamp() - INTERVAL 2 HOURS;
        """,
    )

    # TODO 2 — Table maintenance.
    optimize_tables = DatabricksSqlOperator(
        task_id="optimize_tables",
        databricks_conn_id="databricks_default",
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql="""
            OPTIMIZE atliq.streaming.silver_order_events;
            OPTIMIZE atliq.streaming.gold_revenue_5min;
        """,
    )

    # TODO 3 — Daily rollup.
    refresh_daily_summary = DatabricksSqlOperator(
        task_id="refresh_daily_summary",
        databricks_conn_id="databricks_default",
        http_path=SQL_WAREHOUSE_HTTP_PATH,
        sql="""
            CREATE OR REPLACE TABLE atliq.streaming.gold_daily_summary AS
            SELECT
                DATE(event_ts) AS event_date,
                COUNT(CASE WHEN event_type = 'order_placed' THEN 1 END) AS orders_placed,
                COUNT(CASE WHEN event_type = 'payment_received' THEN 1 END) AS orders_paid,
                COUNT(CASE WHEN event_type = 'order_cancelled' THEN 1 END) AS orders_cancelled,
                SUM(CASE WHEN event_type = 'payment_received' THEN order_amount ELSE 0 END) AS total_revenue
            FROM atliq.streaming.silver_order_events
            GROUP BY DATE(event_ts);
        """,
    )

    # TODO 4 — Chain the tasks in order
    check_fresh_events >> optimize_tables >> refresh_daily_summary