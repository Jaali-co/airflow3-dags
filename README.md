# airflow3-dags

DAGs pour Airflow 3 (`airflow3.jaali.dev`) — sync via git-sync.

## Contenu

| DAG | Runtime |
|-----|---------|
| `af3_echo_sleep` | Celery (BashOperator) |
| `af3_python_k8s` | KubernetesPodOperator → `airflow3-python-jobs` |
| `af3_spark_k8s` | `vigie_spark_operator.SparkK8sOperator` → `airflow3-spark-jobs` |

Le package `vigie_spark_operator` (labels `dag_id` / `task_id` / `run_id` pour Supervision)
est vendu sous `dags/vigie_spark_operator/` (source monorepo `vigie-spark-operator` v0.1.0).

```python
from vigie_spark_operator import SparkK8sOperator
```

Branche sync : `main`.
