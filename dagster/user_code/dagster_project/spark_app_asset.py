# spark_app_asset.py
# ----
# A Dagster asset that submits a SparkApplication CRD to the Spark Operator on Kubernetes.
#
# Prereqs inside the user-code image:
#   pip install dagster kubernetes
#
# RBAC (example) for the Dagster user-code ServiceAccount to create SparkApplication CRDs:
# ---
# apiVersion: rbac.authorization.k8s.io/v1
# kind: Role
# metadata:
#   name: dagster-sparkapp-role
#   namespace: dagster-poc
# rules:
# - apiGroups: ["sparkoperator.k8s.io"]
#   resources: ["sparkapplications"]
#   verbs: ["get", "list", "create", "patch", "watch", "delete"]
# - apiGroups: [""]
#   resources: ["pods"]
#   verbs: ["get", "list", "watch"]
# ---
# apiVersion: rbac.authorization.k8s.io/v1
# kind: RoleBinding
# metadata:
#   name: dagster-sparkapp-rb
#   namespace: dagster-poc
# subjects:
# - kind: ServiceAccount
#   name: dagster-dagster-user-deployments-user-deployments   # <- your Dagster user-code SA
#   namespace: dagster-poc
# roleRef:
#   kind: Role
#   name: dagster-sparkapp-role
#   apiGroup: rbac.authorization.k8s.io
#
# Point your Dagster code server at this file, e.g.:
# dagster api grpc --python-file /iris_analysis/jobs/spark_app_asset.py -h 0.0.0.0 -p 3030

import os
import time
from typing import Optional, Dict

import dagster as dg

# Kubernetes client
from kubernetes import client, config
from kubernetes.client import ApiException


def _load_kube_config(context: dg.AssetExecutionContext):
    """Load in-cluster config when running in K8s; fall back to local kubeconfig for dev."""
    try:
        config.load_incluster_config()
        context.log.info("Loaded in-cluster Kubernetes config.")
    except Exception:
        config.load_kube_config()
        context.log.info("Loaded local kubeconfig.")


def _spark_app_manifest(
    name: str,
    namespace: str,
    image: str,
    main_file: str,
    spark_version: str = "3.5.0",
    driver_sa: str = "spark",
    driver_cores: int = 1,
    driver_memory: str = "1g",
    executor_cores: int = 1,
    executor_memory: str = "1g",
    executor_instances: int = 2,
    python_version: Optional[str] = None,
    env: Optional[Dict[str, str]] = None,
    extra_conf: Optional[Dict[str, str]] = None,
) -> Dict:
    """
    Build a SparkApplication (Python) manifest for the Spark Operator.
    """
    conf_items = [
        {"name": k, "value": v}
        for k, v in (extra_conf or {}).items()
    ]

    env_list = [{"name": k, "value": v} for k, v in (env or {}).items()]

    spec = {
        "type": "Python",
        "mode": "cluster",
        "image": image,
        "imagePullPolicy": "IfNotPresent",
        "mainApplicationFile": main_file,  # e.g. "local:///iris_analysis/jobs/data_cleansing.py"
        "sparkVersion": spark_version,
        "restartPolicy": {"type": "Never"},
        "driver": {
            "cores": driver_cores,
            "memory": driver_memory,
            "serviceAccount": driver_sa,
            "env": env_list,
            "javaOptions": None,
            "podName": f"{name}-driver",
        },
        "executor": {
            "cores": executor_cores,
            "instances": executor_instances,
            "memory": executor_memory,
            "env": env_list,
        },
        "deps": {},
        "sparkConf": {
            "spark.sql.legacy.timeParserPolicy": "LEGACY"
        },
    }

    # Optional: set python version for PySpark if needed
    if python_version:
        spec.setdefault("pythonVersion", python_version)

    # Optional: extra Spark conf
    if conf_items:
        spec["sparkConf"] = {i["name"]: i["value"] for i in conf_items}

    manifest = {
        "apiVersion": "sparkoperator.k8s.io/v1beta2",
        "kind": "SparkApplication",
        "metadata": {
            "name": name,
            "namespace": namespace,
            # add labels/annotations as needed
            "labels": {"app": name, "submitted-by": "dagster"},
        },
        "spec": spec,
    }
    return manifest


def _submit_spark_app(context: dg.AssetExecutionContext, manifest: Dict, namespace: str):
    api = client.CustomObjectsApi()
    name = manifest["metadata"]["name"]

    # If an old run with same name exists, delete it first (clean replace semantics)
    try:
        api.get_namespaced_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=namespace,
            plural="sparkapplications",
            name=name,
        )
        context.log.warning(f"SparkApplication '{name}' already exists; deleting it to re-submit.")
        api.delete_namespaced_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=namespace,
            plural="sparkapplications",
            name=name,
            body=client.V1DeleteOptions(),  # foreground by default
        )
        # Wait briefly for deletion
        for _ in range(30):
            time.sleep(2)
            try:
                api.get_namespaced_custom_object(
                    group="sparkoperator.k8s.io",
                    version="v1beta2",
                    namespace=namespace,
                    plural="sparkapplications",
                    name=name,
                )
            except ApiException as e:
                if e.status == 404:
                    context.log.info("Previous SparkApplication removed.")
                    break
    except ApiException as e:
        if e.status != 404:
            raise

    context.log.info(f"Creating SparkApplication '{name}' in ns '{namespace}'.")
    created = api.create_namespaced_custom_object(
        group="sparkoperator.k8s.io",
        version="v1beta2",
        namespace=namespace,
        plural="sparkapplications",
        body=manifest,
    )
    return created


def _poll_spark_app_status(
    context: dg.AssetExecutionContext,
    name: str,
    namespace: str,
    timeout_s: int = 3600,
    poll_interval_s: int = 10,
):
    api = client.CustomObjectsApi()
    start = time.time()
    last_state = None
    driver_pod = None

    TERMINAL = {"COMPLETED", "FAILED"}
    INTERMEDIATE = {"SUBMITTED", "RUNNING", "PENDING_RERUN", "UNKNOWN"}

    while True:
        resp = api.get_namespaced_custom_object_status(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=namespace,
            plural="sparkapplications",
            name=name,
        )

        status = (resp.get("status") or {})
        app_state = ((status.get("applicationState") or {}).get("state")) or "UNKNOWN"
        driver_info = status.get("driverInfo") or {}
        if driver_info.get("podName"):
            driver_pod = driver_info["podName"]

        if app_state != last_state:
            context.log.info(f"[SparkApplication {name}] state: {app_state}"
                             + (f" | driverPod: {driver_pod}" if driver_pod else ""))
            last_state = app_state

        if app_state in TERMINAL:
            return app_state, driver_pod

        if time.time() - start > timeout_s:
            context.log.warning(f"[SparkApplication {name}] Timed out after {timeout_s}s; leaving to run.")
            return app_state, driver_pod

        time.sleep(poll_interval_s)


@dg.asset(
    name="cleaned_customer_data_sparkapp",
    config_schema={
        # Core submission settings (with sensible defaults)
        "namespace": dg.StringSource,                       # e.g. "dagster-poc"
        "name": dg.StringSource,                            # e.g. "spark-data-cleansing"
        "image": dg.StringSource,                           # e.g. "us-central1.../iris_analysis:1.0.6"
        "main_file": dg.StringSource,                       # e.g. "local:///iris_analysis/jobs/data_cleansing.py"
        "spark_version": dg.Field(str, default_value="3.5.0"),
        "driver_service_account": dg.Field(str, default_value="spark"),
        "driver_cores": dg.Field(int, default_value=1),
        "driver_memory": dg.Field(str, default_value="1g"),
        "executor_cores": dg.Field(int, default_value=1),
        "executor_memory": dg.Field(str, default_value="1g"),
        "executor_instances": dg.Field(int, default_value=2),
        "python_version": dg.Field(str, default_value="", description="Set to '3' or '2' if needed; empty to omit."),
        # Optional: pass env vars into driver & executors
        "env": dg.Field(dict, default_value={}, description="Dict of env vars for driver/executors."),
        # Optional SparkConf entries
        "spark_conf": dg.Field(dict, default_value={}, description="Additional sparkConf key/values."),
        # Control whether the asset waits for completion
        "wait_for_completion": dg.Field(bool, default_value=True),
        "timeout_seconds": dg.Field(int, default_value=3600),
        "poll_interval_seconds": dg.Field(int, default_value=10),
    },
    description="Submits a SparkApplication CR to the Spark Operator to run the data cleansing PySpark job.",
)
def cleaned_customer_data_sparkapp(context: dg.AssetExecutionContext):
    cfg = context.op_config

    namespace = cfg["namespace"]
    name = cfg["name"]
    image = cfg["image"]
    main_file = cfg["main_file"]
    spark_version = cfg["spark_version"]
    driver_sa = cfg["driver_service_account"]
    driver_cores = cfg["driver_cores"]
    driver_mem = cfg["driver_memory"]
    executor_cores = cfg["executor_cores"]
    executor_mem = cfg["executor_memory"]
    executor_instances = cfg["executor_instances"]
    python_version = cfg["python_version"] or None
    env = cfg["env"] or {}
    spark_conf = cfg["spark_conf"] or {}
    wait = cfg["wait_for_completion"]
    timeout_s = cfg["timeout_seconds"]
    poll_interval_s = cfg["poll_interval_seconds"]

    _load_kube_config(context)

    manifest = _spark_app_manifest(
        name=name,
        namespace=namespace,
        image=image,
        main_file=main_file,
        spark_version=spark_version,
        driver_sa=driver_sa,
        driver_cores=driver_cores,
        driver_memory=driver_mem,
        executor_cores=executor_cores,
        executor_memory=executor_mem,
        executor_instances=executor_instances,
        python_version=python_version,
        env=env,
        extra_conf=spark_conf,
    )

    created = _submit_spark_app(context, manifest, namespace)
    context.log.info(f"Submitted SparkApplication '{name}'.")
    context.add_output_metadata(
        {
            "sparkapplication.name": name,
            "sparkapplication.namespace": namespace,
            "image": image,
            "main_file": main_file,
            "spark_version": spark_version,
        }
    )

    if not wait:
        return {"state": "SUBMITTED", "name": name, "namespace": namespace}

    final_state, driver_pod = _poll_spark_app_status(
        context, name=name, namespace=namespace, timeout_s=timeout_s, poll_interval_s=poll_interval_s
    )

    context.log.info(f"[SparkApplication {name}] final state: {final_state}")
    context.add_output_metadata(
        {
            "final_state": final_state,
            "driver_pod": driver_pod or "",
        }
    )

    # Optional: mark failure if Spark job failed
    if final_state == "FAILED":
        raise dg.Failure(
            description=f"SparkApplication {name} FAILED.",
            metadata={"driver_pod": driver_pod or ""},
        )

    return {"state": final_state, "name": name, "namespace": namespace, "driver_pod": driver_pod or ""}


# Dagster entrypoint
defs = dg.Definitions(assets=[cleaned_customer_data_sparkapp])

