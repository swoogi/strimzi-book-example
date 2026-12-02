#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

mode=${1:-}
[[ "$mode" =~ ^(healthy|drop-used|drop-all)$ ]] || {
  echo 'Usage: bash verify-pvc-stats-missing.sh {healthy|drop-used|drop-all}' >&2
  exit 2
}

pvc0=data-0-commerce-kafka-brokers-0
pvc1=data-0-commerce-kafka-brokers-1
raw_file=$(mktemp)
trap 'rm -f -- "$raw_file"' EXIT
k --request-timeout=20s get --raw "/api/v1/nodes/$NODE/proxy/metrics" > "$raw_file"

for job in kubelet kube-state-metrics; do
  value=$(bash query-value.sh "up{job=\"$job\"}")
  [[ "$value" == 1 ]] || {
    echo "Expected a healthy $job target, got up=$value." >&2
    exit 1
  }
  echo "$job up=$value"
done

for index in 0 1; do
  pvc="data-0-commerce-kafka-brokers-$index"
  pod="commerce-kafka-brokers-$index"
  phase=$(k get pvc "$pvc" -o jsonpath='{.status.phase}')
  [[ "$phase" == Bound ]] || {
    echo "Expected $pvc to be Bound, got $phase." >&2
    exit 1
  }
  claims=$(k get pod "$pod" -o json | jq -r '.spec.volumes[]? | .persistentVolumeClaim.claimName? // empty')
  grep -Fxq -- "$pvc" <<< "$claims" || {
    echo "Pod $pod does not mount $pvc." >&2
    exit 1
  }
  ksm_bound=$(bash query-value.sh "kube_persistentvolumeclaim_status_phase{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\",phase=\"Bound\"}")
  [[ "$ksm_bound" == 1 ]] || {
    echo "KSM does not report $pvc as Bound: $ksm_bound" >&2
    exit 1
  }
  echo "PVC mapping: pod=$pod claim=$pvc API=$phase KSM_Bound=$ksm_bound"

  for part in capacity used available; do
    metric="kubelet_volume_stats_${part}_bytes"
    raw=$(awk -v metric="$metric" -v pvc="$pvc" '
      $0 ~ "^" metric "\\{" &&
        index($0, "namespace=\"kafka\"") &&
        index($0, "persistentvolumeclaim=\"" pvc "\"") {print}
    ' "$raw_file")
    [[ $(wc -l <<< "$raw") -eq 1 && -n "$raw" ]] || {
      echo "Expected exactly one raw kubelet $metric sample for $pvc." >&2
      exit 1
    }
    echo "Raw kubelet: $raw"

    expected=present
    if [[ "$index" == 0 &&
          ( "$mode" == drop-all || ( "$mode" == drop-used && "$part" == used ) ) ]]; then
      expected=absent
    fi
    response=$(bash query.sh "${metric}{namespace=\"kafka\",persistentvolumeclaim=\"$pvc\"}")
    if [[ "$expected" == present ]]; then
      jq -e '.status == "success" and .data.resultType == "vector" and
        (.data.result | length == 1) and
        (.data.result[0].value[1] | test("^-?([0-9]+([.][0-9]*)?|[.][0-9]+)([eE][+-]?[0-9]+)?$"))' \
        <<< "$response" >/dev/null || {
        echo "Expected one Prometheus $metric sample for $pvc." >&2
        jq . <<< "$response" >&2
        exit 1
      }
      value=$(jq -r '.data.result[0].value[1]' <<< "$response")
      echo "Prometheus: pvc=$pvc metric=$metric value=$value"
    else
      jq -e '.status == "success" and .data.resultType == "vector" and
        (.data.result | length == 0)' <<< "$response" >/dev/null || {
        echo "Expected Prometheus $metric to be absent for $pvc." >&2
        jq . <<< "$response" >&2
        exit 1
      }
      echo "Prometheus: pvc=$pvc metric=$metric absent (raw kubelet sample remains)"
    fi
  done
done

cause=''
for part in capacity used available; do
  selector="kubelet_volume_stats_${part}_bytes{namespace=\"kafka\",persistentvolumeclaim=\"$pvc0\"}"
  if [[ -n "$cause" ]]; then
    cause+=' or '
  fi
  cause+="absent($selector)"
done
cause_response=$(bash query.sh "$cause")
if [[ "$mode" == healthy ]]; then
  expected_cause_count=0
else
  expected_cause_count=1
fi
jq -e --argjson expected "$expected_cause_count" '.status == "success" and
  .data.resultType == "vector" and (.data.result | length == $expected) and
  all(.data.result[]; .value[1] == "1")' <<< "$cause_response" >/dev/null || {
  echo "Unexpected PVC-0 absent cause expression for mode $mode." >&2
  jq . <<< "$cause_response" >&2
  exit 1
}
echo "PVC-0 absent cause: $(jq -c '.data.result' <<< "$cause_response")"

other_alerts=$(bash query.sh "ALERTS{alertname=\"BrokerPVCStatsMissing\",persistentvolumeclaim=\"$pvc1\"}")
jq -e '.status == "success" and .data.resultType == "vector" and
  (.data.result | length == 0)' <<< "$other_alerts" >/dev/null || {
  echo "Unexpected BrokerPVCStatsMissing alert for $pvc1." >&2
  jq . <<< "$other_alerts" >&2
  exit 1
}

if [[ "$mode" == healthy ]]; then
  bash wait-alert.sh BrokerPVCStatsMissing inactive \
    "persistentvolumeclaim=\"$pvc0\""
else
  bash wait-alert.sh BrokerPVCStatsMissing firing \
    "persistentvolumeclaim=\"$pvc0\""
fi
echo "PVC statistics mode verified: $mode; broker-1 alert absent."
