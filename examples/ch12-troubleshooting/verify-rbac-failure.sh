#!/usr/bin/env bash
set -Eeuo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

subject="system:serviceaccount:$NAMESPACE:strimzi-cluster-operator"
target="$KAFKA_CLUSTER-cluster-operator"
if permission=$(kubectl --context "$CONTEXT" auth can-i get "serviceaccounts/$target" \
  --as="$subject" -n "$NAMESPACE"); then
  permission_rc=0
else
  permission_rc=$?
fi
if [[ "$permission_rc" != 1 || "$permission" != no ]]; then
  echo "Expected denied ServiceAccount GET for $subject on $target, got rc=$permission_rc output=$permission" >&2
  exit 1
fi

state=$(k get kafka "$KAFKA_CLUSTER" -o json)
generation=$(jq -r '.metadata.generation' <<<"$state")
observed=$(jq -r '.status.observedGeneration' <<<"$state")
condition=$(jq -r --arg subject "$subject" --arg target "$target" --arg namespace "$NAMESPACE" '
  [.status.conditions[] |
    select(.type=="NotReady" and .status=="True" and .reason=="CompletionException" and
      (.message | contains("GET at:") and
        contains("/serviceaccounts/" + $target) and
        contains("serviceaccounts \"" + $target + "\" is forbidden") and
        contains("User \"" + $subject + "\" cannot get resource \"serviceaccounts\"") and
        contains("in the namespace \"" + $namespace + "\"")))] | length
' <<<"$state")
[[ "$generation" == "$observed" && "$condition" == 1 ]] || {
  echo 'Kafka did not expose the current-generation ServiceAccount GET permission failure.' >&2
  exit 1
}

operator_log=$(mktemp)
trap 'rm -f -- "$operator_log"' EXIT
k logs deployment/strimzi-cluster-operator --since=10m >"$operator_log"
grep -F "/serviceaccounts/$target" "$operator_log" | \
  grep -F "serviceaccounts \"$target\" is forbidden" | \
  grep -F "User \"$subject\" cannot get resource \"serviceaccounts\"" | \
  grep -F "in the namespace \"$NAMESPACE\"" >/dev/null || {
  echo 'Cluster Operator log does not contain the matching ServiceAccount GET Forbidden error.' >&2
  exit 1
}
pods=$(k get pods -l "strimzi.io/name=$KAFKA_CLUSTER-kafka" -o name)
pod_count=$(printf '%s\n' "$pods" | grep -c '^pod/' || true)
[[ "$pod_count" == 3 ]] || {
  echo "Expected three Kafka Pods when checking the blocked configuration, found $pod_count." >&2
  exit 1
}
while IFS= read -r pod; do
  properties=$(k exec "$pod" -- cat /tmp/strimzi.properties)
  if grep -Fxq 'log.retention.hours=2' <<<"$properties"; then
    echo "The blocked Kafka configuration was unexpectedly applied to $pod." >&2
    exit 1
  fi
done <<<"$pods"
printf 'rbac_failure generation=%s observedGeneration=%s condition=NotReady\nreason=CompletionException\nrequester=%s\nserviceaccount_get=denied target=%s\nactual_log_retention_hours=unchanged\n' \
  "$generation" "$observed" "$subject" "$target"
