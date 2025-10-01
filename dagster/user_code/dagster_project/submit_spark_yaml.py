# submit_spark_yaml.py
# ----
# A Dagster asset that submits an existing SparkApplication YAML to the Spark Operator on Kubernetes.
#
# Prereqs inside the user-code image:
#   pip install dagster kubernetes pyyaml
#

import os
import time
import yaml
from typing import Dict, Optional

import dagster as dg

# Kubernetes client
from kubernetes import client, config
from kubernetes.client import ApiException

# Import the Direct Spark IO manager
from spark_logs_manager import spark_logs_manager

def _load_kube_config(context: dg.AssetExecutionContext):
    """Load in-cluster config when running in K8s; fall back to local kubeconfig for dev."""
    try:
        config.load_incluster_config()
        context.log.info("Loaded in-cluster Kubernetes config.")
    except Exception:
        config.load_kube_config()
        context.log.info("Loaded local kubeconfig.")


def _load_spark_yaml(yaml_path: str) -> Dict:
    """Load a SparkApplication YAML file."""
    with open(yaml_path, 'r') as f:
        manifest = yaml.safe_load(f)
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
    name="spark_yaml_submission",
    config_schema={
        # Core submission settings
        "yaml_path": dg.StringSource,                      # Path to the SparkApplication YAML file
        "namespace": dg.Field(str, default_value=""),    # Optional: override namespace in YAML
        # Spark driver configuration
        "driver_cores": dg.Field(int, default_value=1),
        "driver_memory": dg.Field(str, default_value="1g"),
        # Spark executor configuration
        "executor_cores": dg.Field(int, default_value=1),
        "executor_memory": dg.Field(str, default_value="1g"),
        "executor_instances": dg.Field(int, default_value=2),
        # Control whether the asset waits for completion
        "wait_for_completion": dg.Field(bool, default_value=True),
        "timeout_seconds": dg.Field(int, default_value=3600),
        "poll_interval_seconds": dg.Field(int, default_value=10),
    },
    io_manager_key="spark_logs_manager",
    description="Submits an existing SparkApplication YAML file to the Spark Operator.",
)
def spark_yaml_submission(context: dg.AssetExecutionContext):
    cfg = context.op_config

    yaml_path = cfg["yaml_path"]
    override_namespace = cfg["namespace"]
    driver_cores = cfg["driver_cores"]
    driver_memory = cfg["driver_memory"]
    executor_cores = cfg["executor_cores"]
    executor_memory = cfg["executor_memory"]
    executor_instances = cfg["executor_instances"]
    wait = cfg["wait_for_completion"]
    timeout_s = cfg["timeout_seconds"]
    poll_interval_s = cfg["poll_interval_seconds"]

    # sets up a k8 client
    _load_kube_config(context)

    # Load the SparkApplication manifest from YAML
    manifest = _load_spark_yaml(yaml_path)

    # Get or override namespace
    namespace = override_namespace if override_namespace else manifest["metadata"]["namespace"]
    if override_namespace:
        manifest["metadata"]["namespace"] = override_namespace

    # Update driver and executor configuration
    if "spec" in manifest:
        if "driver" in manifest["spec"]:
            manifest["spec"]["driver"]["cores"] = driver_cores
            manifest["spec"]["driver"]["memory"] = driver_memory

        if "executor" in manifest["spec"]:
            manifest["spec"]["executor"]["cores"] = executor_cores
            manifest["spec"]["executor"]["memory"] = executor_memory
            manifest["spec"]["executor"]["instances"] = executor_instances

    context.log.info(f"Updated SparkApplication configuration with driver cores={driver_cores}, memory={driver_memory} "
                    f"and executor cores={executor_cores}, memory={executor_memory}, instances={executor_instances}")

    name = manifest["metadata"]["name"]

    # Submit the SparkApplication
    created = _submit_spark_app(context, manifest, namespace)
    context.log.info(f"Submitted SparkApplication '{name}'.")

    # Add metadata about the submission
    context.add_output_metadata(
        {
            "sparkapplication.name": name,
            "sparkapplication.namespace": namespace,
            "yaml_path": yaml_path,
            "image": manifest["spec"].get("image", ""),
            "main_file": manifest["spec"].get("mainApplicationFile", ""),
            "driver_cores": driver_cores,
            "driver_memory": driver_memory,
            "executor_cores": executor_cores,
            "executor_memory": executor_memory,
            "executor_instances": executor_instances,
        }
    )

    if not wait:
        return {"state": "SUBMITTED", "name": name, "namespace": namespace}

    # Poll for completion if requested
    final_state, driver_pod = _poll_spark_app_status(
        context, name=name, namespace=namespace,
        timeout_s=timeout_s, poll_interval_s=poll_interval_s
    )

    context.log.info(f"[SparkApplication {name}] final state: {final_state}")
    context.add_output_metadata(
        {
            "final_state": final_state,
            "driver_pod": driver_pod or "",
        }
    )

    # Mark as failure if Spark job failed
    if final_state == "FAILED":
        raise dg.Failure(
            description=f"SparkApplication {name} FAILED.",
            metadata={"driver_pod": driver_pod or ""},
        )

    return {"state": final_state, "name": name, "namespace": namespace, "driver_pod": driver_pod or ""}


# Create a job to run the asset
single_spark_job = dg.define_asset_job(
    name="single_spark_application",
    selection=["spark_yaml_submission"],
)

# # Dagster entrypoint
# defs = dg.Definitions(
#     assets=[spark_yaml_submission],
#     resources={
#         "spark_logs_manager": spark_logs_manager,
#     }
# )