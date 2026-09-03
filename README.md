# airflow3-dags

DAGs pour Airflow 3 (`airflow3.jaali.dev`) — sync via git-sync.

## Contenu

| DAG | Runtime |
|-----|---------|
| `af3_echo_sleep` | Celery (BashOperator) |
| `af3_python_k8s` | KubernetesPodOperator → `airflow3-python-jobs` |
| `af3_spark_k8s` | `SparkK8sOperator` custom → `airflow3-spark-jobs` |

Branche sync : `main`.
