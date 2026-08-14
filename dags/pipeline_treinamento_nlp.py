from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta
import subprocess
import os

BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

def preparar_dados():
    print("Preparando dados para treinamento...")

def treinar_modelo():
    subprocess.run(
        ["python", os.path.join(BASE_DIR, "scripts", "train_model.py")],
        check=True
    )

def salvar_modelo():
    modelo = os.path.join(BASE_DIR, "models", "medical_classifier.pkl")
    if os.path.exists(modelo):
        print(f"Modelo salvo em: {modelo}")
    else:
        raise FileNotFoundError("Modelo não encontrado.")

default_args = {
    "owner": "engenharia_dados",
    "depends_on_past": False,
    "start_date": datetime(2024, 1, 1),
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="pipeline_treinamento_nlp",
    default_args=default_args,
    description="Pipeline de treinamento do classificador NLP",
    schedule=timedelta(days=1),
    catchup=False,
    tags=["nlp", "mlops", "tech-challenge"],
) as dag:

    t1 = PythonOperator(
        task_id="preparar_dados",
        python_callable=preparar_dados,
    )

    t2 = PythonOperator(
        task_id="treinar_modelo",
        python_callable=treinar_modelo,
    )

    t3 = PythonOperator(
        task_id="salvar_modelo",
        python_callable=salvar_modelo,
    )

    t1 >> t2 >> t3

