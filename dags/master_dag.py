from airflow import DAG
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from airflow.decorators import task
from datetime import datetime, timedelta

default_args = {
    'owner': 'nayla',
    'start_date': datetime(2026, 7, 10),
    'retries': 0
}

with DAG(
    dag_id='master_dag',
    default_args=default_args,
    schedule='@daily', 
    catchup=False,
    description='Orchestrator to run all  end-to-end pipelines'
) as dag:

    # 1. trigger DAG Ingest API
    trigger_api = TriggerDagRunOperator(
        task_id='trigger_ingest_api',
        trigger_dag_id='ingest_api_payments',
        wait_for_completion=True,
        deferrable=True
    )

    # 2. trigger DAG Ingest CSV
    trigger_csv = TriggerDagRunOperator(
        task_id='trigger_ingest_csv',
        trigger_dag_id='ingest_csv_orders',
        wait_for_completion=True,
        deferrable=True
    )

    # 3.trigger DAG Ingest SQL
    trigger_sql = TriggerDagRunOperator(
        task_id='trigger_ingest_sql',
        trigger_dag_id='ingest_sql_databases',
        wait_for_completion=True,
        deferrable=True
    )

    # 4. refresh Gold Layer in Snowflake
    @task
    def refresh_gold_marts():
        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        
        # SQL to rebuild fact tabel (Gold Layer)
        sql = """
        CREATE OR REPLACE TABLE ECOM_RAW.MARTS.fact_sales AS
        SELECT 
            o.order_id,
            o.order_timestamp,
            c.full_name as customer_name,
            c.city as customer_city,
            p.product_name,
            p.warehouse,
            o.quantity,
            o.unit_price,
            (o.quantity * o.unit_price) as total_order_amount,
            pay.payment_status,
            pay.amount as amount_paid
        FROM ECOM_RAW.CSV_ORDERS.silver_orders o
        LEFT JOIN ECOM_RAW.SQL_CUSTOMERS.silver_customers c ON o.customer_id = c.customer_id
        LEFT JOIN ECOM_RAW.SQL_INVENTORY.raw_inventory p ON o.product_id = p.product_id
        LEFT JOIN ECOM_RAW.API_PAYMENTS.silver_payments pay ON o.customer_id = pay.customer_id 
              AND ABS(DATEDIFF(second, o.order_timestamp, pay.payment_timestamp)) < 300;
        """
        hook.run(sql)
        print("Gold Layer (fact_sales) has been successfully refreshed!")

    # flow
    [trigger_api, trigger_csv, trigger_sql] >> refresh_gold_marts()