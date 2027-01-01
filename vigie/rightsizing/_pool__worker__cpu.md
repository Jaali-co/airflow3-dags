# Vigie rightsizing — _pool.worker (cpu)
# verdict=under samples=513813 p95=320m current=100m recommended=400m
# Apply in the DAG Python (operator kwargs / pod_override / SparkK8sOperator) — NOT Helm/Argo.

# BEFORE
# resources={"requests": {"cpu": "100m"}}  # or executor_config / pod_override
# AFTER
# resources={"requests": {"cpu": "400m"}}  # or executor_config / pod_override

# Example KubernetesExecutor / pod_override:
# executor_config={"pod_override": k8s.V1Pod(spec=k8s.V1PodSpec(containers=[k8s.V1Container(name="base", resources=k8s.V1ResourceRequirements(requests={"cpu": "400m"}))]))}
