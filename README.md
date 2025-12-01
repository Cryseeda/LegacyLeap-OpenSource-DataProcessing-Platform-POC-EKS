## Open Source Data Processing Platform (AWS)

A lightweight, modular platform to orchestrate and run Apache Spark workloads on Kubernetes with Dagster, packaged and deployed via Terraform and Helm.

![alt text](https://github.com/Cryseeda/LegacyLeap-OpenSource-DataProcessing-Platform-POC-EKS/blob/main/architecture%26flow.png?raw=true)

### Repo layout
- `aws_terraform/`: Terraform for AWS infrastructure (EKS, networking, IAM, etc.)
- `dagster/`: Dagster code and Dockerfile for orchestration
- `helm/`: Helm values for Dagster, Spark History Server, monitoring
- `k8_manifest/`: Raw Kubernetes manifests (RBAC, monitors, bindings)
- `pyspark/`: PySpark example jobs and SparkApplication YAMLs
- `spark_image/`: Spark runtime image, PySpark jobs, and Java Spark example
- `spark-history-server/`: Dockerfile for Spark History Server

### Prerequisites
- AWS account + credentials configured (`aws configure`)
- Terraform ≥ 1.5, kubectl, Helm ≥ 3, Docker
- Python 3.10+ (for PySpark jobs), Java 11 + Maven (for Java job)

### Quick start
1) Provision infrastructure
```bash
cd aws_terraform
terraform init
terraform plan
terraform apply
```

2) Configure kubectl for the new EKS cluster
```bash
aws eks update-kubeconfig --name <cluster-name> --region <region>
kubectl get nodes
```

3) Deploy core components with Helm
```bash
# Dagster
helm upgrade --install dagster dagster/dagster \
  -n dagster --create-namespace \
  -f helm/dagster-values.yaml

# Spark History Server
helm upgrade --install spark-history-server bitnami/spark \
  -n spark --create-namespace \
  -f helm/spark-history-server-values.yaml

# (Optional) Monitoring stack
helm upgrade --install monitoring grafana/loki-stack \
  -n monitoring --create-namespace \
  -f helm/monitoring-values.yaml -f helm/loki-values.yaml
```

4) Apply additional Kubernetes manifests
```bash
kubectl apply -f k8_manifest/
```

### Build and publish the Spark runtime image
```bash
cd spark_image
docker build -t <registry>/<repo>:spark-runtime .
docker push <registry>/<repo>:spark-runtime
```
Update image references in SparkApplication YAMLs if needed.

### Running example Spark jobs
- PySpark examples: see `pyspark/basic_examples/` and `pyspark/flight_examples/`.
- Submit via Spark Operator YAMLs (if installed):
```bash
kubectl apply -f pyspark/basic_examples/spark-pi-1.yaml
kubectl get pods -n spark
```
- Orchestrate via Dagster assets/jobs in `dagster/user_code/dagster_project/`.

### Java Spark example (optional)
```bash
cd spark_image/flight_data_processing_java
mvn -q -DskipTests package
# Reference the built jar in your Spark job submission
```

### Troubleshooting
- Verify node IAM roles and RBAC if Spark pods fail to start.
- Check `kubectl describe pod` and Spark driver/executor logs.
- Ensure the Spark image/tag matches what YAMLs reference.
