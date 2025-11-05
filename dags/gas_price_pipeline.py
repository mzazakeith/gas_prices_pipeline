from datetime import timedelta, datetime
from pathlib import Path
import pandas as pd
import os
from dotenv import load_dotenv
import requests
from airflow import DAG
from airflow.operators.python import PythonOperator
from sqlalchemy import create_engine
import logging

dotenv_path = Path('.env')
load_dotenv(dotenv_path=dotenv_path)

TARGET_STATE = "WA"
api_endpoint = f'https://api.collectapi.com/gasPrice/stateUsaPrice?state={TARGET_STATE}'


def fetch_gas_data(**kwargs):
	headers = {
		'content-type': "application/json",
		'authorization': "apikey " + str(os.getenv('FUEL_API_KEY'))
	}
	response = requests.get(api_endpoint, headers=headers)
	response.raise_for_status()
	data = response.json()
	
	if not data.get('success'):
		raise Exception(f"API Error: {data.get('message', 'Unknown error')}")
	
	kwargs['ti'].xcom_push(key='raw_gas_info', value=data['result'])


def process_gas_data(**kwargs):
	ti = kwargs['ti']
	raw_data = ti.xcom_pull(task_ids='fetch_gas_data', key='raw_gas_info')
	
	if not raw_data or 'cities' not in raw_data:
		raise ValueError("No cities data received from XCom")
	
	cities = raw_data['cities']
	df = pd.DataFrame(cities)
	df.drop('lowername', axis=1, inplace=True)
	df.rename(columns={'name': 'city'}, inplace=True)
	df['state'] = TARGET_STATE
	
	for col in ['gasoline', 'midGrade', 'premium', 'diesel']:
		df[col] = pd.to_numeric(df[col], errors='coerce')
	
	# // Pushh Xcom
	return df

def save_to_database(**kwargs):
	ti = kwargs['ti']
	df = ti.xcom_pull(task_ids='process_gas_data')
	
	if df is None or df.empty:
		raise ValueError("No data to store in PostgreSQL")
	
	db_host = os.getenv('DB_HOST', 'localhost')
	db_port = os.getenv('DB_PORT', '5432')
	db_name = os.getenv('DB_NAME')
	db_user = os.getenv('DB_USER')
	db_password = os.getenv('DB_PASSWORD')
	
	if not all([db_name, db_user, db_password]):
		raise ValueError("Missing PostgreSQL environment variables")
	
	database_url = f"postgres://{db_user}:{db_password}@{db_host}:{db_port}/{db_name}"
	engine = create_engine(database_url)
	
	try:
		df.to_sql(
			name='fuel_prices',
			con=engine,
			if_exists='append',
			index=False,
			method='multi'
		)
		logging.info(f"Successfully inserted {len(df)} rows into fuel_prices table.")
	except Exception as e:
		logging.error(f"Failed to insert data into PostgreSQL: {e}")
		raise
	finally:
		engine.dispose()

default_args = {
	'owner': 'airflow',
	'depends_on_past': False,
	'email_on_failure': False,
	'retries': 1,
	'retry_delay': timedelta(minutes=5),
}

dag = DAG(
	dag_id='fuel_data_pipeline',
	default_args=default_args,
	description='Pipeline to collect, clean, and store gas prices hourly',
	schedule='@hourly',
	catchup=False,
	start_date=datetime(2025, 1, 1),
)


task_get = PythonOperator(
	task_id='fetch_gas_data',
	python_callable=fetch_gas_data,
	dag=dag,
)

task_clean = PythonOperator(
	task_id='process_gas_data',
	python_callable=process_gas_data,
	dag=dag,
)

task_store = PythonOperator(
	task_id='save_to_database',
	python_callable=save_to_database,
	dag=dag,
)

task_get >> task_clean >> task_store