# !/bin/bash
# set -euo pipefail

echo "Installing Prometheus..."
helm install prometheus prometheus-community/kube-prometheus-stack \
  --namespace monitoring \
  -f monitoring-values.yaml

echo "Installing Spark-Operator..."
helm install spark-operator spark-operator/spark-operator --namespace spark-operator --set webhook.enable=true

echo "Installing loki....."
helm install --values loki-values.yaml loki grafana/loki -n monitoring

echo "Installing promtail..."
helm upgrade --install promtail grafana/promtail \
  --namespace monitoring \
  --set "config.clients[0].url=http://loki-gateway.monitoring.svc.cluster.local/loki/api/v1/push" \
  --set "config.clients[0].tenant_id=default" \
  --set "config.positions.filename=/run/promtail/positions.yaml" \
  --set "config.scrape_configs[0].job_name=kubepods" \
  --set "config.scrape_configs[0].kubernetes_sd_configs[0].role=pod" \
  --set "config.scrape_configs[0].pipeline_stages[0].cri={}" \
  --set "config.scrape_configs[0].relabel_configs[0].source_labels={__meta_kubernetes_pod_node_name}" \
  --set "config.scrape_configs[0].relabel_configs[0].target_label=host" \
  --set "config.scrape_configs[0].relabel_configs[1].source_labels={__meta_kubernetes_namespace}" \
  --set "config.scrape_configs[0].relabel_configs[1].target_label=namespace" \
  --set "config.scrape_configs[0].relabel_configs[2].source_labels={__meta_kubernetes_pod_name}" \
  --set "config.scrape_configs[0].relabel_configs[2].target_label=pod" \
  --set "config.scrape_configs[0].relabel_configs[3].source_labels={__meta_kubernetes_pod_label_spark_role}" \
  --set "config.scrape_configs[0].relabel_configs[3].target_label=spark_role" \
  --set "config.scrape_configs[0].relabel_configs[4].source_labels={__meta_kubernetes_pod_label_sparkoperator_k8s_io_app_name}" \
  --set "config.scrape_configs[0].relabel_configs[4].target_label=spark_app" \
  --set "config.scrape_configs[0].relabel_configs[5].source_labels={__meta_kubernetes_pod_container_name}" \
  --set "config.scrape_configs[0].relabel_configs[5].target_label=container" \
  --set "config.scrape_configs[0].relabel_configs[6].action=keep" \
  --set "config.scrape_configs[0].relabel_configs[6].source_labels={__meta_kubernetes_pod_label_spark_role}" \
  --set "config.scrape_configs[0].relabel_configs[6].regex=.+"

echo "Creating podMonitoring..."
kubectl apply -f ../k8_manifest/prometheus_spark_pod_monitor.yaml

echo "Installing dagster..."
helm upgrade --install dagster dagster/dagster -n dagster -f dagster-values.yaml

echo "Dagster role binding..."
kubectl apply -f ../k8_manifest/dagster_sa_rolebinding.yaml

echo "Installing Auto scaler..."
helm upgrade --install cluster-autoscaler autoscaler/cluster-autoscaler \
  -n kube-system \
  --set autoDiscovery.clusterName=legacy-leap-data-platform \
  --set awsRegion=us-east-1 \
  --set rbac.serviceAccount.create=true \
  --set rbac.serviceAccount.name=cluster-autoscaler \
  --set "rbac.serviceAccount.annotations.eks\.amazonaws\.com/role-arn=arn:aws:iam::614857483369:role/legacy-leap-data-platform-cas-20250923055801605800000001" \
  --set extraArgs.balance-similar-node-groups=true \
  --set extraArgs.skip-nodes-with-local-storage=false \
  --set extraArgs.expander=least-waste

echo "Installing spark-history-server"
helm upgrade --install spark-history-server kubedai/spark-history-server \
  --namespace monitoring -f spark-history-server-values.yaml

# echo "Portforward"
# kubectl -n monitoring port-forward svc/prometheus-grafana 3000:80
# kubectl -n monitoring port-forward svc/prometheus-kube-prometheus-prometheus 9090
# kubectl -n dagster port-forward svc/dagster-dagster-webserver 8080:80
# kubectl -n monitoring port-forward svc/spark-history-server 8080:80