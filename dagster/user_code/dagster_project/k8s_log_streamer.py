#!/usr/bin/env python
"""
Kubernetes Log Streamer for Dagster Pipes

This script streams logs from Kubernetes pods to stdout, which is captured by Dagster Pipes.
It's designed to be run as a subprocess by the SparkPipesIOManager.
"""

import argparse
import sys
import time
from kubernetes import client, config, watch


def setup_k8s_client():
    """Set up the Kubernetes client using available config."""
    try:
        # Try in-cluster config first
        config.load_incluster_config()
        print("Using in-cluster Kubernetes config")
    except Exception:
        # Fall back to local kubeconfig
        config.load_kube_config()
        print("Using local kubeconfig")
    
    return client.CoreV1Api()


def stream_pod_logs(v1_client, pod_name, namespace, container=None, follow=True, tail_lines=100):
    """Stream logs from a Kubernetes pod to stdout."""
    try:
        # Get pod details to find available containers
        pod = v1_client.read_namespaced_pod(name=pod_name, namespace=namespace)
        containers = [c.name for c in pod.spec.containers]
        
        if not containers:
            print(f"No containers found in pod {pod_name}")
            return
        
        # If container is not specified or not in the pod, use the first container
        if not container or container not in containers:
            container = containers[0]
        
        print(f"Streaming logs from pod {pod_name}, container {container}")
        
        # First get existing logs
        try:
            existing_logs = v1_client.read_namespaced_pod_log(
                name=pod_name,
                namespace=namespace,
                container=container,
                follow=False,
                timestamps=True,
                tail_lines=tail_lines,
            )
            
            # Process and print existing logs
            for line in existing_logs.split('\n'):
                if line.strip():
                    print(f"[{pod_name}] {line}")
        except Exception as e:
            print(f"Error getting existing logs: {str(e)}")
        
        # Now stream new logs if follow is enabled
        if follow:
            w = watch.Watch()
            for line in w.stream(
                v1_client.read_namespaced_pod_log,
                name=pod_name,
                namespace=namespace,
                container=container,
                follow=True,
                timestamps=True,
                _preload_content=False,
            ):
                if line:
                    line_str = line.decode('utf-8').strip()
                    if line_str:
                        print(f"[{pod_name}] {line_str}")
                        # Flush to ensure logs are sent immediately
                        sys.stdout.flush()
    
    except Exception as e:
        print(f"Error streaming logs from {pod_name}: {str(e)}")
        return


def main():
    """Main entry point for the log streamer."""
    parser = argparse.ArgumentParser(description="Stream logs from a Kubernetes pod")
    parser.add_argument("--pod-name", required=True, help="Name of the pod")
    parser.add_argument("--namespace", required=True, help="Kubernetes namespace")
    parser.add_argument("--container", help="Container name (optional)")
    parser.add_argument("--follow", action="store_true", default=True, help="Follow logs")
    parser.add_argument("--tail", type=int, default=100, help="Number of lines to show from the end of the logs")
    
    args = parser.parse_args()
    
    # Set up Kubernetes client
    v1_client = setup_k8s_client()
    
    # Stream logs
    stream_pod_logs(
        v1_client=v1_client,
        pod_name=args.pod_name,
        namespace=args.namespace,
        container=args.container,
        follow=args.follow,
        tail_lines=args.tail
    )


if __name__ == "__main__":
    main()
