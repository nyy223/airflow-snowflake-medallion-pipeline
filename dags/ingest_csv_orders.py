from airflow import DAG
from airflow.decorators import task
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta
import os

default_args = {
    'owner': 'nayla',
    'retries': 1,
}

with DAG(
    dag_id='ingest_csv_orders',
    default_args=default_args,
    start_date=datetime(2026, 7, 10),
    schedule='@hourly',
    catchup=False
) as dag:

    @task
    def upload_to_snowflake_stage():
        """Upload file CSV dari folder lokal Docker ke Snowflake Stage"""
        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        
        # Path di dalam container (sesuai docker-compose volume)
        local_path = '/usr/local/airflow/include/data/incoming/orders'
        
        # Ambil semua file .csv
        files = [f for f in os.listdir(local_path) if f.endswith('.csv')]
        
        if not files:
            print("No CSV files found.")
            return []

        for file in files:
            file_path = os.path.join(local_path, file)
            # Perintah PUT untuk kirim file ke cloud
            sql = f"PUT 'file://{file_path}' @ECOM_RAW.CSV_ORDERS.orders_stage AUTO_COMPRESS=TRUE"
            hook.run(sql)
            print(f"Uploaded {file} to Snowflake Stage.")
        
        return files

    @task
    def copy_into_table(files):
        """Pindahkan data dari Stage ke Tabel dengan Casting Timestamp"""
        if not files:
            return

        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        
        # Perhatikan bagian TO_TIMESTAMP($7, ...)
        # Ini untuk paksa Snowflake baca format: YYYY-MM-DD"T"HH24:MI:SSTZHTZM
        sql = """
        COPY INTO ECOM_RAW.CSV_ORDERS.raw_orders (
            order_id, 
            customer_id, 
            product_id, 
            quantity, 
            unit_price, 
            status, 
            order_timestamp, 
            file_name
        )
        FROM (
            SELECT 
                $1, $2, $3, $4, $5, $6, 
                TO_TIMESTAMP($7, 'YYYY-MM-DD"T"HH24:MI:SSTZHTZM'), 
                METADATA$FILENAME 
            FROM @ECOM_RAW.CSV_ORDERS.orders_stage
        )
        FILE_FORMAT = (
            TYPE = CSV, 
            SKIP_HEADER = 1, 
            FIELD_OPTIONALLY_ENCLOSED_BY = '"', 
            NULL_IF = ('')
        )
        ON_ERROR = 'CONTINUE'
        PURGE = TRUE
        FORCE = TRUE; -- Tambahkan FORCE agar dia mau narik file yang tadi gagal
        """
        hook.run(sql)
        print("Successfully loaded data with explicit timestamp formatting.")

    # Alur
    uploaded_files = upload_to_snowflake_stage()
    copy_into_table(uploaded_files)