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
    schedule='@hourly', # run every hour
    catchup=False
) as dag:

    @task
    def get_last_watermark():
        hook = SnowflakeHook(snowflake_conn_id='snowflake_conn')

        sql = "SELECT MAX(json_data:created_at::string) FROM ECOM_RAW.API_PAYMENTS.raw_payments"
        result = hook.get_first(sql)
        
        last_timestamp = result[0] if result[0] else "2026-07-10T00:00:00+00:00"
        print(f"Last watermark found: {last_timestamp}")
        return last_timestamp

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
        import json 
        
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

    # pipeline 
    watermark_val = get_last_watermark()
    api_call = extract_from_api
    
    watermark_val >> api_call
    
    load_to_snowflake(api_call.output)