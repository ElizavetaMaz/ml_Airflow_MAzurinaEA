import random
from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from datetime import datetime
import requests
import os
from dotenv import load_dotenv

load_dotenv()

TG_BOT_TOKEN = os.getenv("TG_BOT_TOKEN")
CHAT_ID = os.getenv("CHAT_ID")
MODEL_VERSION = os.getenv("MODEL_VERSION", "v1.0.0")

def extract_data():
    print("Сбор данных из источника...")

def train_model():
    print("Обучение модели...") ml_retrain_pipeline.py

def evaluate_model(**context):
    print("Оценка качества модели...")
    metric = random.random()
    print(f"Метрика модели: {metric}")
    context["ti"].xcom_push(key="metric", value=metric)

def choose_branch(**context):
    metric = context["ti"].xcom_pull(key="metric", task_ids="evaluate_model")
    print(f"Полученная метрика: {metric}")
    if metric > 0.5:
        print("Метрика хорошая — выполняем деплой")
        return "deploy_model"
    else:
        print("Метрика плохая — деплой пропускаем")
        return "skip_deploy"

def deploy_model():
    print("Публикация новой версии модели...")

def skip_deploy():
    print("Деплой пропущен из-за низкой метрики")

def send_telegram_message():
    token = TG_BOT_TOKEN
    chat_id = CHAT_ID
    html_content=f"Новая модель <b>{MODEL_VERSION}</b> успешно развернута"
    requests.get(
        url=f"https://api.telegram.org/bot{token}/sendMessage",
        params={
            "chat_id": chat_id,
            "text": html_content,
            "parse_mode":
                "HTML"
        }
    )


with DAG(
    "ml_retrain_pipeline",
    start_date=datetime(2025, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["mlops", "retrain"]
) as dag:

    extract = PythonOperator(task_id="extract_data", python_callable=extract_data)
    train = PythonOperator(task_id="train_model", python_callable=train_model)
    evaluate = PythonOperator( task_id="evaluate_model", python_callable=evaluate_model, provide_context=True )
    branch = BranchPythonOperator( task_id="branch_on_metric", python_callable=choose_branch, provide_context=True )
    deploy = PythonOperator(task_id="deploy_model", python_callable=deploy_model)
    skip = PythonOperator(task_id="skip_deploy", python_callable=skip_deploy)
    notify = PythonOperator(
    task_id="notify_success",
    python_callable=send_telegram_message
)

    extract >> train >> evaluate >> branch
    branch >> deploy >> notify
    branch >> skip


