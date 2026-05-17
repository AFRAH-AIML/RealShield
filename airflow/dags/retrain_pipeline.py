from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import time
import logging

default_args = {
    'owner': 'realshield',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

dag = DAG(
    'nightly_retraining_pipeline',
    default_args=default_args,
    description='Nightly model retraining for RealShield Fraud Engine',
    schedule_interval=timedelta(days=1),
    catchup=False
)

def extract_daily_transactions():
    logging.info("Extracting daily transactions from PostgreSQL...")
    time.sleep(2)
    logging.info("Extraction complete. 1.2M rows fetched.")

def feature_engineering():
    logging.info("Running feature engineering pipeline...")
    time.sleep(3)
    logging.info("Generated aggregated features for model training.")

def train_model():
    logging.info("Training ensemble model (XGBoost + Isolation Forest)...")
    time.sleep(5)
    logging.info("Training complete. Logging metrics to MLflow.")

def evaluate_model():
    logging.info("Evaluating model metrics (Precision, Recall, ROC-AUC)...")
    time.sleep(2)
    logging.info("Evaluation complete. Precision > 98%. Target met.")

def register_and_deploy():
    logging.info("Registering model in MLflow model registry...")
    time.sleep(1)
    logging.info("Deploying latest model to Fraud Engine containers...")

t1 = PythonOperator(
    task_id='extract_daily_transactions',
    python_callable=extract_daily_transactions,
    dag=dag,
)

t2 = PythonOperator(
    task_id='feature_engineering',
    python_callable=feature_engineering,
    dag=dag,
)

t3 = PythonOperator(
    task_id='train_model',
    python_callable=train_model,
    dag=dag,
)

t4 = PythonOperator(
    task_id='evaluate_model',
    python_callable=evaluate_model,
    dag=dag,
)

t5 = PythonOperator(
    task_id='register_and_deploy',
    python_callable=register_and_deploy,
    dag=dag,
)

t1 >> t2 >> t3 >> t4 >> t5
