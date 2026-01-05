from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.postgres.operators.postgres import PostgresOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from datetime import datetime, timedelta
import pandas as pd
import os

# WHY: Define default arguments to avoid repetition and ensure consistent behavior (like retries)
default_args = {
    'owner': 'airflow',
    'depends_on_past': False,
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# WHY: Use the @dag decorator (or standard context manager) for clarity.
# catchup=False prevents running all missing runs from start_date to now.
with DAG(
    'ecommerce_sales_etl',
    default_args=default_args,
    description='A simple ETL pipeline for E-Commerce data',
    schedule_interval=timedelta(days=1),
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['example', 'etl'],
) as dag:

    # --- Configuration ---
    RAW_DATA_PATH = '/opt/airflow/data/raw/sales_extracted.csv'
    PROCESSED_DATA_PATH = '/opt/airflow/data/processed/daily_revenue.csv'

    # --- Task 1: Create Table (Database Setup) ---
    # WHY: Ensure the target table exists before trying to load data.
    # We use PostgresOperator to execute raw SQL.
    create_table = PostgresOperator(
        task_id='create_table',
        postgres_conn_id='postgres_default',
        sql='sql/create_table.sql',
    )

    # --- Task 2: Extract (Validation) ---
    # WHY: In a real scenario, this might pull from S3/API. Here we validate the source file exists.
    def extract_data_func():
        if not os.path.exists(RAW_DATA_PATH):
            raise FileNotFoundError(f"File not found at {RAW_DATA_PATH}")
        print(f"Found file at {RAW_DATA_PATH}")

    extract_task = PythonOperator(
        task_id='extract_data',
        python_callable=extract_data_func,
    )

    # --- Task 3: Transform (Pandas) ---
    # WHY: Use Pandas for memory-efficient data manipulation.
    def transform_data_func():
        # Read the raw data
        print("Reading raw data...")
        df = pd.read_csv(RAW_DATA_PATH)
        
        # Validation of schema
        required_cols = ['OrderDate', 'TotalAmount']
        if not all(col in df.columns for col in required_cols):
             # Fallback check for lowercase if user provided different implementation
             if 'date' in df.columns and 'total_amount' in df.columns:
                 df.rename(columns={'date': 'OrderDate', 'total_amount': 'TotalAmount'}, inplace=True)
             else:
                 raise ValueError(f"Missing required columns: {required_cols}. Found: {df.columns}")

        # Convert date column
        df['OrderDate'] = pd.to_datetime(df['OrderDate'])
        
        # Aggregation: Group by Date and Sum Revenue
        print("Transforming data...")
        daily_revenue = df.groupby(df['OrderDate'].dt.date)['TotalAmount'].sum().reset_index()
        daily_revenue.columns = ['date', 'revenue']
        
        # Save processed data
        os.makedirs(os.path.dirname(PROCESSED_DATA_PATH), exist_ok=True)
        daily_revenue.to_csv(PROCESSED_DATA_PATH, index=False)
        print(f"Saved processed data to {PROCESSED_DATA_PATH}")

    transform_task = PythonOperator(
        task_id='transform_data',
        python_callable=transform_data_func,
    )

    # --- Task 4: Load (Postgres) ---
    # WHY: Use PostgresHook to interact with the database using Python.
    # We delete existing data for the dates we are loading to ensure idempotency.
    def load_data_func():
        if not os.path.exists(PROCESSED_DATA_PATH):
            raise FileNotFoundError(f"Processed file not found at {PROCESSED_DATA_PATH}")
        
        df = pd.read_csv(PROCESSED_DATA_PATH)
        
        # Connect to Postgres
        hook = PostgresHook(postgres_conn_id='postgres_default')
        
        # Prepare data for insertion
        rows = list(df.itertuples(index=False, name=None))
        
        # Insert raw SQL or use insert_rows
        # Using insert_rows is simpler for lists of tuples
        print(f"Loading {len(rows)} rows into Postgres...")
        
        # Clear table logic (optional, for full reload demo)
        hook.run("TRUNCATE TABLE daily_sales_revenue;") 
        
        hook.insert_rows(
            table='daily_sales_revenue',
            rows=rows,
            target_fields=['date', 'revenue']
        )
        print("Data loaded successfully.")

    load_task = PythonOperator(
        task_id='load_data',
        python_callable=load_data_func,
    )

    # --- Dependencies ---
    # WHY: Define the order of execution.
    # create_table -> extract -> transform -> load
    create_table >> extract_task >> transform_task >> load_task
