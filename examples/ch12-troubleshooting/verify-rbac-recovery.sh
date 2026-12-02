#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

k wait kafka/"$KAFKA_CLUSTER" --for=condition=Ready --timeout=300s >/dev/null
pods=$(k get pods -l "strimzi.io/name=$KAFKA_CLUSTER-kafka" -o name)
pod_count=$(printf '%s\n' "$pods" | grep -c '^pod/' || true)
[[ "$pod_count" == 3 ]] || {
  echo "Expected three Kafka Pods after RBAC recovery, found $pod_count." >&2
  exit 1
}
while IFS= read -r pod; do
  k exec "$pod" -- grep -Fxq 'log.retention.hours=2' /tmp/strimzi.properties || {
    echo "Recovered configuration is missing from $pod." >&2
    exit 1
  }
done <<<"$pods"
subject="system:serviceaccount:$NAMESPACE:strimzi-cluster-operator"
target="$KAFKA_CLUSTER-cluster-operator"
permission=$(kubectl --context "$CONTEXT" auth can-i get "serviceaccounts/$target" \
  --as="$subject" -n "$NAMESPACE")
[[ "$permission" == yes ]] || {
  echo "Expected allowed ServiceAccount GET for $subject on $target, got: $permission" >&2
  exit 1
}
state=$(k get kafka "$KAFKA_CLUSTER" -o json)
generation=$(jq -r '.metadata.generation' <<<"$state")
observed=$(jq -r '.status.observedGeneration' <<<"$state")
ready=$(jq -r '[.status.conditions[] | select(.type=="Ready" and .status=="True")] | length' <<<"$state")
[[ "$generation" == "$observed" && "$ready" == 1 ]] || {
  echo 'Kafka status did not converge after RBAC recovery.' >&2
  exit 1
}
printf 'rbac_recovery generation=%s observedGeneration=%s Ready=True\nrequester=%s\nserviceaccount_get=allowed target=%s\nactual_log_retention_hours=2\n' \
  "$generation" "$observed" "$subject" "$target"
