"""
Spark Pipes IO Manager for Dagster

This module provides an IO Manager that captures logs from Spark jobs
using Dagster Pipes and streams them to the Dagster UI.
"""

import os
import sys
import time
from typing import Any, Dict, Optional, List

import dagster as dg
from dagster import PipesSubprocessClient
from kubernetes import client, config
from kubernetes.client import ApiException


class SparkPipesIOManager(dg.IOManager):
    """An IOManager that uses Dagster Pipes to capture logs from Spark jobs."""

    def __init__(self, poll_interval: int = 5, max_wait_time: int = 300):
        self.poll_interval = poll_interval
        self.max_wait_time = max_wait_time
        self.pipes_client = PipesSubprocessClient()

    def _load_kube_config(self, context: dg.OutputContext):
        """Load in-cluster config when running in K8s; fall back to local kubeconfig for dev."""
        try:
            config.load_incluster_config()
            context.log.info("Loaded in-cluster Kubernetes config.")
        except Exception:
            config.load_kube_config()
            context.log.info("Loaded local kubeconfig.")

    def _wait_for_driver_pod(self, context: dg.OutputContext, app_name: str, namespace: str) -> Optional[str]:
        """Wait for the driver pod to be ready and return its name."""
        api = client.CustomObjectsApi()
        start_time = time.time()
        
        context.log.info(f"Waiting for SparkApplication {app_name} to start in namespace {namespace}...")
        
        while time.time() - start_time < self.max_wait_time:
            try:
                resp = api.get_namespaced_custom_object_status(
                    group="sparkoperator.k8s.io",
                    version="v1beta2",
                    namespace=namespace,
                    plural="sparkapplications",
                    name=app_name,
                )
                
                status = (resp.get("status") or {})
                app_state = ((status.get("applicationState") or {}).get("state")) or "UNKNOWN"
                driver_info = status.get("driverInfo") or {}
                
                # Log the application state for visibility
                context.log.info(f"SparkApplication {app_name} state: {app_state}")
                
                if driver_info.get("podName"):
                    driver_pod = driver_info["podName"]
                    context.log.info(f"Found driver pod: {driver_pod}")
                    return driver_pod
                    
                if app_state in {"COMPLETED", "FAILED"}:
                    context.log.info(f"SparkApplication {app_name} is in terminal state {app_state}")
                    return None
                    
            except ApiException as e:
                if e.status == 404:
                    context.log.warning(f"SparkApplication {app_name} not found")
                    return None
                else:
                    context.log.error(f"Error checking SparkApplication status: {str(e)}")
            
            time.sleep(self.poll_interval)
            
        context.log.warning(f"Could not find driver pod for SparkApplication {app_name} after {self.max_wait_time}s")
        return None

    def _get_executor_pods(self, context: dg.OutputContext, app_name: str, namespace: str) -> List[str]:
        """Find executor pods for a Spark application."""
        v1 = client.CoreV1Api()
        executor_pods = []
        
        # Try different label patterns to find executor pods
        label_selectors = [
            f"spark-role=executor,app-name={app_name}",
            f"spark-role=executor,spark-app-name={app_name}",
            f"spark-role=executor,sparkoperator.k8s.io/app-name={app_name}",
        ]
        
        for selector in label_selectors:
            try:
                pods = v1.list_namespaced_pod(
                    namespace=namespace,
                    label_selector=selector
                )
                
                if pods.items:
                    context.log.info(f"Found {len(pods.items)} executor pods with selector: {selector}")
                    for pod in pods.items:
                        executor_pods.append(pod.metadata.name)
            except Exception as e:
                context.log.warning(f"Error finding pods with selector {selector}: {str(e)}")
        
        # If no pods found with labels, try by name pattern
        if not executor_pods:
            try:
                all_pods = v1.list_namespaced_pod(namespace=namespace)
                for pod in all_pods.items:
                    pod_name = pod.metadata.name
                    if (app_name in pod_name and 
                        ("executor" in pod_name.lower() or "-exec-" in pod_name.lower())):
                        executor_pods.append(pod_name)
                        context.log.info(f"Found potential executor pod by name: {pod_name}")
            except Exception as e:
                context.log.warning(f"Error finding pods by name pattern: {str(e)}")
                
        return executor_pods

    def _stream_pod_logs_with_pipes(self, context: dg.OutputContext, pod_name: str, namespace: str, container: Optional[str] = None):
        """Stream logs from a Kubernetes pod using our Python script and Dagster Pipes."""
        try:
            context.log.info(f"Starting log streaming for pod {pod_name} using Dagster Pipes")
            
            # Build command to run our log streaming script
            script_path = os.path.join(os.path.dirname(__file__), "k8s_log_streamer.py")
            
            # Ensure the script is executable
            if not os.access(script_path, os.X_OK):
                os.chmod(script_path, 0o755)
            
            # Build command with arguments
            cmd = [
                "python", script_path,
                "--pod-name", pod_name,
                "--namespace", namespace,
            ]
            
            # Add container if specified
            if container:
                cmd.extend(["--container", container])
            
            # Run the script using Pipes
            context.log.info(f"Executing log streaming command: {' '.join(cmd)}")
            self.pipes_client.run(
                command=cmd,
                context=context,
            )
        except Exception as e:
            context.log.error(f"Error streaming logs from {pod_name}: {str(e)}")

    def handle_output(self, context: dg.OutputContext, obj: Dict[str, Any]):
        """Handle the output from the Spark job and stream logs using Dagster Pipes."""
        # Extract Spark application details from the output
        if not isinstance(obj, dict):
            context.log.warning(f"Expected dict output, got {type(obj)}")
            return
            
        app_name = obj.get("name")
        namespace = obj.get("namespace")
        
        if not app_name or not namespace:
            context.log.warning("Missing Spark application name or namespace in output")
            return
            
        # Load Kubernetes config
        self._load_kube_config(context)
        
        # Wait for driver pod to be ready
        driver_pod = self._wait_for_driver_pod(context, app_name, namespace)
        if not driver_pod:
            context.log.warning(f"Could not find driver pod for {app_name}")
            return
            
        # Stream driver pod logs using Pipes
        context.log.info(f"Starting to stream logs from driver pod {driver_pod}")
        self._stream_pod_logs_with_pipes(context, driver_pod, namespace)
        
        # Find and stream executor pod logs
        executor_pods = self._get_executor_pods(context, app_name, namespace)
        for executor_pod in executor_pods:
            context.log.info(f"Starting to stream logs from executor pod {executor_pod}")
            self._stream_pod_logs_with_pipes(context, executor_pod, namespace)

    def load_input(self, context: dg.InputContext) -> Any:
        """This IO manager is output-only."""
        raise NotImplementedError("SparkPipesIOManager is output-only")


@dg.io_manager(config_schema={
    "poll_interval": dg.Field(int, default_value=5),
    "max_wait_time": dg.Field(int, default_value=300)
})
def spark_pipes_io_manager(init_context):
    """Factory function for creating a SparkPipesIOManager."""
    config = init_context.resource_config or {}
    return SparkPipesIOManager(
        poll_interval=config.get("poll_interval", 5),
        max_wait_time=config.get("max_wait_time", 300)
    )
