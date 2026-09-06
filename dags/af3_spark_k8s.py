"""DAG Spark via SparkK8sOperator (package vigie-spark-operator)."""
from datetime import datetime

from airflow import DAG

from vigie_spark_operator import SparkK8sOperator

with DAG(
    dag_id="af3_spark_k8s",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["example", "spark", "airflow3"],
) as dag:
    SparkK8sOperator(
        task_id="spark_pi",
        name="af3-pi",
        namespace="airflow3-spark-jobs",
        image="spark:3.5.1",
        application_type="Scala",
        main_class="org.apache.spark.examples.SparkPi",
        main_application_file="local:///opt/spark/examples/jars/spark-examples_2.12-3.5.1.jar",
        arguments=["10"],
        spark_version="3.5.1",
        driver_cores=1,
        driver_cores_request="100m",
        driver_memory="512m",
        executor_cores=1,
        executor_cores_request="100m",
        executor_memory="512m",
        executor_instances=1,
        service_account="spark-operator-spark",
        # Image spark:3.5.1 tourne en uid spark(185). runAsUser=0 + drop
        # dans l'entrypoint rend le token SA illisible → 401 fabric8.
        run_as_user=185,
        fs_group=185,
        timeout_job=600,
        executor="CeleryExecutor",
        managed_by="vigie",
    )
