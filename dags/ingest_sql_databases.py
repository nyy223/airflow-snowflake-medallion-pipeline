from airflow import DAG
from airflow.decorators import task
from airflow.providers.microsoft.mssql.hooks.mssql import MsSqlHook
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta
import pandas as pd

default_args = {
    'owner': 'nayla',
    'retries': 1,
}

with DAG(
    dag_id='ingest_sql_databases',
    default_args=default_args,
    start_date=datetime(2026, 7, 10),
    schedule='@hourly',
    catchup=False
) as dag:

    @task
    def ingest_customers():
        sf_hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        
        # Ambil watermark (kita gunakan TRY_CAST agar aman)
        sql_watermark = "SELECT TO_VARCHAR(MAX(updated_at), 'YYYY-MM-DD HH24:MI:SS') FROM ECOM_RAW.SQL_CUSTOMERS.raw_customers"
        try:
            res = sf_hook.get_first(sql_watermark)
            last_ts = res[0] if res and res[0] else '1900-01-01 00:00:00'
        except:
            last_ts = '1900-01-01 00:00:00'
        
        print(f"Current Watermark: {last_ts}")

        sql_hook = MsSqlHook(mssql_conn_id='mssql_customers')
        query = f"SELECT customer_id, full_name, email, city, signup_date, updated_at FROM CustomersDB.dbo.Customers WHERE updated_at > '{last_ts}'"
        df = sql_hook.get_pandas_df(query)
        
        if df.empty:
            print("No new customers.")
            return

        # --- JURUS PAMUNGKAS: Ubah ke String dengan Format yang Disukai Snowflake ---
        df['signup_date'] = pd.to_datetime(df['signup_date']).dt.strftime('%Y-%m-%d %H:%M:%S')
        df['updated_at'] = pd.to_datetime(df['updated_at']).dt.strftime('%Y-%m-%d %H:%M:%S')

        from snowflake.connector.pandas_tools import write_pandas
        conn = sf_hook.get_conn()
        write_pandas(conn, df, table_name='RAW_CUSTOMERS', database='ECOM_RAW', schema='SQL_CUSTOMERS', quote_identifiers=False)
        print(f"Ingested {len(df)} customers.")

    @task
    def ingest_inventory():
        sf_hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        sql_watermark = "SELECT TO_VARCHAR(MAX(updated_at), 'YYYY-MM-DD HH24:MI:SS') FROM ECOM_RAW.SQL_INVENTORY.raw_inventory"
        try:
            res = sf_hook.get_first(sql_watermark)
            last_ts = res[0] if res and res[0] else '1900-01-01 00:00:00'
        except:
            last_ts = '1900-01-01 00:00:00'

        sql_hook = MsSqlHook(mssql_conn_id='mssql_inventory')
        query = f"SELECT product_id, product_name, warehouse, stock_quantity, updated_at FROM InventoryDB.dbo.Inventory WHERE updated_at > '{last_ts}'"
        df = sql_hook.get_pandas_df(query)
        
        if df.empty:
            print("No new inventory updates.")
            return

        # --- JURUS PAMUNGKAS ---
        df['updated_at'] = pd.to_datetime(df['updated_at']).dt.strftime('%Y-%m-%d %H:%M:%S')

        from snowflake.connector.pandas_tools import write_pandas
        conn = sf_hook.get_conn()
        write_pandas(conn, df, table_name='RAW_INVENTORY', database='ECOM_RAW', schema='SQL_INVENTORY', quote_identifiers=False)
        print(f"Ingested {len(df)} inventory records.")

    ingest_customers()
    ingest_inventory()