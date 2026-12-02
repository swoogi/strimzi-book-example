#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

echo 'Installing Prometheus, kube-state-metrics, Grafana, with empty alert rules.'
kubectl --context "$CONTEXT" apply \
  -f monitoring/rbac.yaml -f monitoring/exporter-services.yaml

apply_configmap() {
  local name=$1 file=$2
  kubectl --context "$CONTEXT" -n monitoring create configmap "$name" \
    --from-file="$file" --dry-run=client -o yaml |
    kubectl --context "$CONTEXT" -n monitoring apply -f -
}

apply_configmap prometheus-config monitoring/prometheus.yml
kubectl --context "$CONTEXT" -n monitoring create configmap prometheus-rules \
  --from-literal='rules.yml=groups: []' --dry-run=client -o yaml |
  kubectl --context "$CONTEXT" -n monitoring apply -f -
apply_configmap grafana-datasources monitoring/datasources.yml
apply_configmap grafana-providers monitoring/dashboards.yml
apply_configmap grafana-dashboard monitoring/dashboard.json
kubectl --context "$CONTEXT" apply \
  -f monitoring/prometheus.yaml -f monitoring/grafana.yaml

for deployment in prometheus kube-state-metrics grafana; do
  echo "Waiting for $deployment (timeout: 300s)."
  km rollout status "deployment/$deployment" --timeout=300s
done
echo 'Monitoring deployments are ready; no alert rules are installed.'
