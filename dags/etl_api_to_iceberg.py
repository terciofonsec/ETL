from datetime import datetime
import requests
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
from minio import Minio
import os
from utils.transform import transform_data

from airflow.decorators import dag, task

def fetch_api_data():
    url = 'https://api.coindesk.com/v1/bpi/currentprice.json'
    response =  requests.get(url)
    data  = response.json()
    df = pd.json_normalize(data['bpi'])
    return df


    
def airflow_transform(df_row: pd.DataFrame) -> pd.DataFrame:
    raw_json = df_row.to_json()
    transformed_json = transform_data(raw_json)
    return pd.read_json(transformed_json)

def save_to_iceberg(df_transformed_data: pd.DataFrame):

    table = pa.Table.from_pandas(df_transformed_data)
    pq.write_table(table, '/tmp/data.parquet')
    client = Minio('minio:9000',
                   access_key='minioadmin',
                   secret_key='minioadmin',
                   secure=False)
    bucket = 'etl-bucket'
    if not client.bucket_exists(bucket):
        client.make_bucket(bucket)
    
    client.fput_object(bucket, 'data.parquet', '/tmp/data.parquet')
    os.remove('/tmp/data.parquet')


@dag(
    dag_id="etl_api_to_iceberg",
    schedule=None,
    start_date=datetime(2025, 1, 1),
    catchup=False,
    tags=["etl", "iceberg"],
)   
def etl_iceberg_dag():

    @task
    def fetch_api_data__task():
      return fetch_api_data()


    @task
    def transform_data_task(df_raw: pd.DataFrame):
        return airflow_transform(df_raw)
    
    @task
    def save_to_iceberg_task(df_transformed: pd.DataFrame):
        save_to_iceberg(df_transformed)


    raw_data = fetch_api_data__task()
    transformed_data = transform_data_task(raw_data)
    save_to_iceberg_task(transformed_data)


etl_iceberg_dag()
