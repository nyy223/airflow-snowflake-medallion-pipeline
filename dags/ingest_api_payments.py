from airflow import DAG
from airflow.decorators import task
from airflow.providers.http.operators.http import HttpOperator
from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from datetime import datetime, timedelta
import json

default_args = {
    'owner': 'nayla',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

with DAG(
    dag_id='ingest_api_payments',
    default_args=default_args,
    start_date=datetime(2026, 7, 10),
    schedule='@hourly', # Jalan tiap jam
    catchup=False
) as dag:

    @task
    def get_last_watermark():
        """Cek di Snowflake, kapan data terakhir yang kita punya?"""
        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        # Ambil created_at terbaru dari data JSON
        sql = "SELECT MAX(json_data:created_at::string) FROM ECOM_RAW.API_PAYMENTS.raw_payments"
        result = hook.get_first(sql)
        
        last_timestamp = result[0] if result[0] else "2026-07-10T00:00:00+00:00"
        print(f"Last watermark found: {last_timestamp}")
        return last_timestamp

    # Task untuk memanggil API
    extract_from_api = HttpOperator(
        task_id='extract_from_api',
        http_conn_id='payment_api',
        endpoint='/transactions',
        method='GET',
        data={'since': "{{ task_instance.xcom_pull(task_ids='get_last_watermark') }}"},
        response_filter=lambda response: response.json(),
        log_response=True
    )

    @task
    def load_to_snowflake(api_response):
        """Masukkan hasil API ke Snowflake"""
        # Pindahkan import ke dalam sini agar aman dari error UnboundLocal
        import json 
        
        # Jika api_response ternyata masih string (belum jadi dict), kita parse
        if isinstance(api_response, str):
            api_response = json.loads(api_response)

        data = api_response.get('data', [])
        if not data:
            print("No new data found.")
            return

        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')
        conn = hook.get_conn()
        cursor = conn.cursor()
        
        try:
            for row in data:
                # Sekarang json.dumps pasti aman karena import ada di baris pertama fungsi
                json_string = json.dumps(row)
                sql = "INSERT INTO ECOM_RAW.API_PAYMENTS.raw_payments (json_data) SELECT PARSE_JSON(%s)"
                cursor.execute(sql, (json_string,))
            
            print(f"Successfully loaded {len(data)} records.")
        except Exception as e:
            print(f"Error while loading to Snowflake: {e}")
            raise e
        finally:
            cursor.close()
            conn.close()

    # Alur Pipeline
    watermark_val = get_last_watermark()
    api_call = extract_from_api
    
    # Watermark jalan dulu, baru API dipanggil
    watermark_val >> api_call
    
    # Load ke Snowflake menggunakan HASIL (.output) dari API
    load_to_snowflake(api_call.output)