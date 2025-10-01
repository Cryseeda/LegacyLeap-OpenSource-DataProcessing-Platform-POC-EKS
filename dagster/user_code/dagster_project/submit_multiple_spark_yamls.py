# submit_multiple_spark_yamls.py
# ----
# A Dagster asset group that submits multiple SparkApplication YAMLs to the Spark Operator on Kubernetes.
#
# Prereqs inside the user-code image:
#   pip install dagster kubernetes pyyaml
#

import os
import time
import yaml
import concurrent.futures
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
    except Exception as e:
        context.log.info(f"Failed to load in-cluster config: {str(e)}. Falling back to local kubeconfig.")
        try:
            config.load_kube_config()
            context.log.info("Loaded local kubeconfig.")
        except Exception as e:
            context.log.error(f"Failed to load local kubeconfig: {str(e)}")
            raise


def _load_spark_yaml(yaml_path: str) -> Dict:
    """Load a SparkApplication YAML file."""
    try:
        with open(yaml_path, 'r') as f:
            manifest = yaml.safe_load(f)
        return manifest
    except FileNotFoundError:
        raise FileNotFoundError(f"SparkApplication YAML file not found at path: {yaml_path}. Current working directory: {os.getcwd()}")
    except Exception as e:
        raise Exception(f"Failed to load SparkApplication YAML file at path {yaml_path}: {str(e)}")


def _submit_spark_app(context: dg.AssetExecutionContext, manifest: Dict, namespace: str):
    api = client.CustomObjectsApi()
    name = manifest["metadata"]["name"]

    # Check if the SparkOperator CRD exists
    try:
        api_ext = client.ApiextensionsV1Api()
        crds = api_ext.list_custom_resource_definition()
        spark_crd_exists = False
        for crd in crds.items:
            if crd.spec.names.kind == "SparkApplication":
                spark_crd_exists = True
                context.log.info(f"Found SparkApplication CRD: {crd.metadata.name}")
                break
        
        if not spark_crd_exists:
            context.log.error("SparkApplication CRD not found. Is the Spark Operator installed?")
    except Exception as e:
        context.log.error(f"Failed to check for SparkApplication CRD: {str(e)}")

    # If an old run with same name exists, delete it first (clean replace semantics)
    try:
        context.log.info(f"Checking if SparkApplication '{name}' already exists in namespace '{namespace}'")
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
        for i in range(30):
            time.sleep(2)
            try:
                api.get_namespaced_custom_object(
                    group="sparkoperator.k8s.io",
                    version="v1beta2",
                    namespace=namespace,
                    plural="sparkapplications",
                    name=name,
                )
                if i % 5 == 0:  # Log every 10 seconds
                    context.log.info(f"Still waiting for SparkApplication '{name}' to be deleted...")
            except ApiException as e:
                if e.status == 404:
                    context.log.info("Previous SparkApplication removed.")
                    break
        else:
            context.log.warning(f"Timed out waiting for SparkApplication '{name}' to be deleted.")
    except ApiException as e:
        if e.status == 404:
            context.log.info(f"No existing SparkApplication '{name}' found.")
        else:
            context.log.error(f"Error checking for existing SparkApplication: {str(e)}")
            if e.status != 404:
                raise

    # Log the manifest for debugging
    context.log.info(f"SparkApplication manifest to be submitted: {yaml.dump(manifest)}")
    
    context.log.info(f"Creating SparkApplication '{name}' in namespace '{namespace}'.")
    try:
        created = api.create_namespaced_custom_object(
            group="sparkoperator.k8s.io",
            version="v1beta2",
            namespace=namespace,
            plural="sparkapplications",
            body=manifest,
        )
        context.log.info(f"Successfully created SparkApplication '{name}'")
        return created
    except Exception as e:
        context.log.error(f"Failed to create SparkApplication '{name}': {str(e)}")
        raise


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
    poll_count = 0

    TERMINAL = {"COMPLETED", "FAILED"}
    INTERMEDIATE = {"SUBMITTED", "RUNNING", "PENDING_RERUN", "UNKNOWN"}

    context.log.info(f"Starting to poll SparkApplication '{name}' in namespace '{namespace}'")
    
    while True:
        poll_count += 1
        try:
            resp = api.get_namespaced_custom_object_status(
                group="sparkoperator.k8s.io",
                version="v1beta2",
                namespace=namespace,
                plural="sparkapplications",
                name=name,
            )
            
            # Log full status every 10 polls for debugging
            if poll_count % 10 == 1:
                context.log.info(f"Full SparkApplication status: {resp}")

            status = (resp.get("status") or {})
            app_state = ((status.get("applicationState") or {}).get("state")) or "UNKNOWN"
            driver_info = status.get("driverInfo") or {}
            
            if driver_info.get("podName"):
                driver_pod = driver_info["podName"]
                # Check if driver pod exists
                try:
                    v1 = client.CoreV1Api()
                    pod = v1.read_namespaced_pod(driver_pod, namespace)
                    context.log.info(f"Driver pod '{driver_pod}' exists with phase: {pod.status.phase}")
                except Exception as e:
                    context.log.warning(f"Failed to get driver pod '{driver_pod}' info: {str(e)}")

            if app_state != last_state:
                context.log.info(f"[SparkApplication {name}] state changed: {last_state} -> {app_state}"
                                + (f" | driverPod: {driver_pod}" if driver_pod else ""))
                last_state = app_state
            elif poll_count % 6 == 0:  # Log every ~60 seconds if no state change
                context.log.info(f"[SparkApplication {name}] still in state: {app_state}"
                                + (f" | driverPod: {driver_pod}" if driver_pod else ""))

            if app_state in TERMINAL:
                context.log.info(f"SparkApplication '{name}' reached terminal state: {app_state}")
                return app_state, driver_pod

        except ApiException as e:
            context.log.error(f"Error polling SparkApplication '{name}': {str(e)}")
            if e.status == 404:
                context.log.error(f"SparkApplication '{name}' not found! It may have been deleted.")
                return "UNKNOWN", driver_pod
        except Exception as e:
            context.log.error(f"Unexpected error polling SparkApplication '{name}': {str(e)}")

        if time.time() - start > timeout_s:
            context.log.warning(f"[SparkApplication {name}] Timed out after {timeout_s}s; leaving to run.")
            return app_state, driver_pod

        time.sleep(poll_interval_s)


def create_spark_yaml_submission_asset(yaml_path, asset_name):
    @dg.asset(
        name=asset_name,
        config_schema={
            # Core submission settings
            "yaml_path": dg.Field(str, default_value=yaml_path),  # Path to the SparkApplication YAML file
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
        description=f"Submits SparkApplication YAML file {yaml_path} to the Spark Operator.",
        group_name="spark_applications",
    )
    def spark_yaml_submission_asset(context: dg.AssetExecutionContext):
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
        try:
            created = _submit_spark_app(context, manifest, namespace)
            context.log.info(f"Submitted SparkApplication '{name}'.")
            context.log.info(f"SparkApplication response: {created}")
        except Exception as e:
            context.log.error(f"Failed to submit SparkApplication '{name}': {str(e)}")
            raise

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
    
    return spark_yaml_submission_asset


# # Get the current directory
# current_dir = os.path.dirname(os.path.abspath(__file__))

# Create individual assets for each YAML file
spark_app1 = create_spark_yaml_submission_asset(
    yaml_path="/user_code/dagster_project/spark_applications/spark-prometheus.yaml",
    asset_name="spark_yaml_submission_1"
)

spark_app2 = create_spark_yaml_submission_asset(
    yaml_path="/user_code/dagster_project/spark_applications/spark-prometheus-2.yaml",
    asset_name="spark_yaml_submission_2"
)

spark_app3 = create_spark_yaml_submission_asset(
    yaml_path="/user_code/dagster_project/spark_applications/spark-prometheus-3.yaml",
    asset_name="spark_yaml_submission_3"
)

# Helper function to process a single Spark application
def process_spark_application(context, app_index, yaml_path, cfg):
    """Process a single Spark application in a separate thread"""
    try:
        context.log.info(f"Processing Spark application {app_index} from {yaml_path}")
        manifest = _load_spark_yaml(yaml_path)
        namespace = cfg["namespace"] if cfg["namespace"] else manifest["metadata"]["namespace"]
        
        # Update driver and executor configuration
        if "spec" in manifest:
            if "driver" in manifest["spec"]:
                manifest["spec"]["driver"]["cores"] = cfg["driver_cores"]
                manifest["spec"]["driver"]["memory"] = cfg["driver_memory"]
            if "executor" in manifest["spec"]:
                manifest["spec"]["executor"]["cores"] = cfg["executor_cores"]
                manifest["spec"]["executor"]["memory"] = cfg["executor_memory"]
                manifest["spec"]["executor"]["instances"] = cfg["executor_instances"]
        
        name = manifest["metadata"]["name"]
        created = _submit_spark_app(context, manifest, namespace)
        context.log.info(f"Submitted SparkApplication '{name}'")
        
        if cfg["wait_for_completion"]:
            final_state, driver_pod = _poll_spark_app_status(
                context, name=name, namespace=namespace,
                timeout_s=cfg["timeout_seconds"], poll_interval_s=cfg["poll_interval_seconds"]
            )
            return {"name": name, "state": final_state, "driver_pod": driver_pod or ""}
        else:
            return {"name": name, "state": "SUBMITTED"}
    except Exception as e:
        context.log.error(f"Failed to process Spark application {app_index}: {str(e)}")
        return {"name": f"app-{app_index}", "state": "FAILED", "error": str(e)}


@dg.asset(
    name="all_spark_applications",
    description="Combined asset that materializes all three Spark applications in parallel",
    group_name="spark_applications",
    compute_kind="combined",
)
def all_spark_applications(context: dg.AssetExecutionContext):
    """Submit all three Spark applications in parallel"""
    # Directly submit all three Spark applications
    
    # First application
    yaml_path1 = "/user_code/dagster_project/spark_applications/spark-prometheus.yaml"
    context.log.info(f"Submitting Spark application from {yaml_path1}")
    
    # Load config from first asset
    cfg1 = {
        "yaml_path": yaml_path1,
        "namespace": "",
        "driver_cores": 1,
        "driver_memory": "1g",
        "executor_cores": 1,
        "executor_memory": "1g",
        "executor_instances": 2,
        "wait_for_completion": True,
        "timeout_seconds": 3600,
        "poll_interval_seconds": 10,
    }
    
    # Second application
    yaml_path2 = "/user_code/dagster_project/spark_applications/spark-prometheus-2.yaml"
    context.log.info(f"Submitting Spark application from {yaml_path2}")
    
    # Load config from second asset
    cfg2 = {
        "yaml_path": yaml_path2,
        "namespace": "",
        "driver_cores": 1,
        "driver_memory": "1g",
        "executor_cores": 1,
        "executor_memory": "1g",
        "executor_instances": 2,
        "wait_for_completion": True,
        "timeout_seconds": 3600,
        "poll_interval_seconds": 10,
    }
    
    # Third application
    yaml_path3 = "/user_code/dagster_project/spark_applications/spark-prometheus-3.yaml"
    context.log.info(f"Submitting Spark application from {yaml_path3}")
    
    # Load config from third asset
    cfg3 = {
        "yaml_path": yaml_path3,
        "namespace": "",
        "driver_cores": 1,
        "driver_memory": "1g",
        "executor_cores": 1,
        "executor_memory": "1g",
        "executor_instances": 2,
        "wait_for_completion": True,
        "timeout_seconds": 3600,
        "poll_interval_seconds": 10,
    }
    
    # sets up a k8 client
    _load_kube_config(context)
    
    # Process all three applications in parallel using ThreadPoolExecutor
    context.log.info("Starting parallel execution of Spark applications")
    results = []
    
    # Create a list of applications to process
    apps = [
        (1, yaml_path1, cfg1),
        (2, yaml_path2, cfg2),
        (3, yaml_path3, cfg3),
    ]
    
    # Use ThreadPoolExecutor to run applications in parallel
    with concurrent.futures.ThreadPoolExecutor(max_workers=3) as executor:
        # Submit all tasks to the executor
        future_to_app = {
            executor.submit(process_spark_application, context, app[0], app[1], app[2]): app[0]
            for app in apps
        }
        
        # Process results as they complete
        for future in concurrent.futures.as_completed(future_to_app):
            app_index = future_to_app[future]
            try:
                result = future.result()
                results.append(result)
                context.log.info(f"Completed Spark application {app_index}: {result}")
            except Exception as e:
                context.log.error(f"Exception processing Spark application {app_index}: {str(e)}")
                results.append({"name": f"app-{app_index}", "state": "FAILED", "error": str(e)})
    
    context.log.info(f"All Spark applications processed in parallel: {results}")
    return {"status": "completed", "results": results}


# Create a job to run the combined asset
spark_parallel_job = dg.define_asset_job(
    name="spark_applications_parallel",
    selection=["all_spark_applications"],
)

# # Dagster entrypoint
# defs = dg.Definitions(
#     assets=[all_spark_applications],
#     resources={
#         "spark_logs_manager": spark_logs_manager,
#     },
#     jobs=[spark_parallel_job]
# )
