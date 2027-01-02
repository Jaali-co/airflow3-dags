"""Premier DAG du projet test : une tâche par dépôt de code.

Chaque tâche lance l'image construite par la CI de son dépôt. La version vient du
fichier .env, mis à jour par cette CI ; la liste des images vient de projet.json,
tenu par Vigie. Ce fichier est à vous : modifiez-le librement.
"""
import json
import sys
from datetime import datetime
from pathlib import Path

try:  # Airflow 3
    from airflow.sdk import DAG, task
except ImportError:  # Airflow 2
    from airflow import DAG
    from airflow.decorators import task

DOSSIER = Path(__file__).resolve().parents[1]
PROJET = json.loads((DOSSIER / "projet.json").read_text(encoding="utf-8"))


def lire_versions():
    """CLE=version, une par ligne."""
    fichier = DOSSIER / PROJET["fichier_versions"]
    lignes = fichier.read_text(encoding="utf-8").splitlines() if fichier.exists() else []
    paires = (ligne.split("=", 1) for ligne in lignes if "=" in ligne and not ligne.startswith("#"))
    return {cle.strip(): version.strip() for cle, version in paires}


VERSIONS = lire_versions()


def tache_python(traitement, image, reglages):
    from airflow.providers.cncf.kubernetes.operators.pod import KubernetesPodOperator
    from kubernetes.client import models as k8s

    return KubernetesPodOperator(
        task_id=traitement["nom"],
        name=traitement["nom"],
        namespace=reglages["namespace"],
        image=image,
        image_pull_secrets=[k8s.V1LocalObjectReference(name=PROJET["secret_registre"])],
        service_account_name=reglages["compte_de_service"],
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "100m", "memory": "256Mi"}, limits={"memory": "512Mi"}
        ),
        labels={"managed-by": "vigie"},
        get_logs=True,
    )


def tache_pyspark(traitement, image, reglages):
    # Le paquet installé dans l'image Airflow passe avant la copie du projet.
    sys.path.append(str(DOSSIER / "libs"))
    from vigie_spark_operator import SparkK8sOperator

    return SparkK8sOperator(
        task_id=traitement["nom"],
        name=traitement["nom"],
        namespace=reglages["namespace"],
        image=image,
        main_application_file="local:///opt/app/src/pipeline/main.py",
        spark_version="3.5.1",
        service_account=reglages["compte_de_service"],
        driver_cores_request="100m",
        executor_cores_request="100m",
        executor_instances=1,
        managed_by="vigie",
    )


with DAG(
    dag_id="test_main",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    tags=["test", "vigie"],
) as dag:

    @task
    def verifier_les_versions():
        manquantes = [t["nom"] for t in PROJET["traitements"] if not VERSIONS.get(t["cle"])]
        if manquantes:
            raise ValueError(
                "Pas encore d'image pour " + ", ".join(manquantes)
                + " : attendez la fin de la CI du dépôt de code, ou regardez pourquoi elle a échoué."
            )
        print("Versions :", VERSIONS)

    depart = verifier_les_versions()
    for traitement in PROJET["traitements"]:
        image = f"{traitement['image']}:{VERSIONS.get(traitement['cle']) or 'absente'}"
        creer = tache_pyspark if traitement["type"] == "pyspark" else tache_python
        depart >> creer(traitement, image, PROJET["kubernetes"][traitement["type"]])
