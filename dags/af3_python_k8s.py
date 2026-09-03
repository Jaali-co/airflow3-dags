"""DAG KubernetesPodOperator : python echo (Airflow 3)."""
from datetime import datetime

from airflow import DAG
from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator

with DAG(
    dag_id="af3_python_k8s",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["example", "kubernetes", "python", "airflow3"],
) as dag:
    KubernetesPodOperator(
        task_id="python_echo",
        name="af3-python-echo",
        namespace="airflow3-python-jobs",
        image="python:3.12-slim",
        cmds=["python", "-c"],
        arguments=[
            "import time; print('hello from airflow3-python-jobs'); time.sleep(3); print('done')"
        ],
        service_account_name="airflow-task",
        get_logs=True,
        is_delete_operator_pod=True,
        in_cluster=True,
        executor="CeleryExecutor",
    )
