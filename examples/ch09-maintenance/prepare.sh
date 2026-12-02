#!/usr/bin/env bash
set -Eeuo pipefail

quiet() {
  local output_file ch09_exit
  output_file=$(mktemp)
  if "$@" >"$output_file" 2>&1; then
    rm -f -- "$output_file"
    return 0
  else
    ch09_exit=$?
    cat "$output_file" >&2
    rm -f -- "$output_file"
    return "$ch09_exit"
  fi
}

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
export KIND_EXPERIMENTAL_PROVIDER=docker

echo '[1] Checking tools, Docker connectivity, and isolated target names.'
for tool in docker kind kubectl jq openssl base64 shasum mktemp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
quiet docker info
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo "Cluster $CLUSTER already exists. Review it and run bash cleanup.sh before retrying." >&2
  exit 1
fi
if [[ -e "$KUBECONFIG" || -L "$KUBECONFIG" ]]; then
  echo 'The lab .kubeconfig already exists. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi
if find .state -mindepth 1 ! -name .gitkeep -print -quit | grep -q .; then
  echo 'The lab state directory is not empty. Review it and run bash cleanup.sh before retrying.' >&2
  exit 1
fi

diagnose() {
  echo 'Setup failed. Review these chapter-only resources, then run bash cleanup.sh.' >&2
  if [[ -f "$KUBECONFIG" && ! -L "$KUBECONFIG" ]]; then
    kubectl --context "$CONTEXT" --request-timeout=10s get nodes >&2 || true
    k --request-timeout=10s get pods,pvc >&2 || true
    ks --request-timeout=10s get pods >&2 || true
    k --request-timeout=10s get events --sort-by=.metadata.creationTimestamp >&2 || true
  fi
}
trap diagnose ERR

echo "[2] Creating $CLUSTER with one control-plane and three worker nodes (timeout: 240s)."
quiet kind create cluster --name "$CLUSTER" --config kind.yaml \
  --kubeconfig "$KUBECONFIG" --wait 240s
require_lab
quiet kubectl --context "$CONTEXT" wait node --all --for=condition=Ready --timeout=180s

echo '[3] Installing the pinned Rawfile LocalPV lab driver and waiting for capacity advertising.'
quiet kubectl --context "$CONTEXT" create namespace "$STORAGE_NAMESPACE"
quiet kubectl --context "$CONTEXT" -n "$STORAGE_NAMESPACE" apply \
  -f vendor/rawfile-localpv-0.15.1.yaml
quiet ks rollout status deployment/ch09-rawfile-rawfile-localpv-controller --timeout=300s
quiet ks rollout status daemonset/ch09-rawfile-rawfile-localpv-node --timeout=300s
provisioner=$(kubectl --context "$CONTEXT" get storageclass rawfile-localpv -o jsonpath='{.provisioner}')
expandable=$(kubectl --context "$CONTEXT" get storageclass rawfile-localpv -o jsonpath='{.allowVolumeExpansion}')
[[ "$provisioner" == rawfile.csi.openebs.io && "$expandable" == true ]]
deadline=$((SECONDS + 180))
while (( SECONDS < deadline )); do
  capacity_count=$(kubectl --context "$CONTEXT" get csistoragecapacities -A -o json | jq -r \
    '[.items[] | select(.storageClassName=="rawfile-localpv" and .capacity != null)] | length')
  [[ "$capacity_count" -ge 3 ]] && break
  sleep 2
done
[[ "$capacity_count" -ge 3 ]] || {
  echo 'Rawfile CSI capacity advertising did not converge for the worker nodes.' >&2
  exit 1
}

echo '[4] Installing Strimzi and the three-node secured Kafka baseline.'
quiet kubectl --context "$CONTEXT" create namespace "$NAMESPACE"
quiet k create -f ../common/strimzi-1.3.1/operator.yaml
quiet k patch deployment strimzi-cluster-operator --type=merge -p \
  '{"spec":{"template":{"spec":{"nodeSelector":{"node-role.kubernetes.io/control-plane":""},"tolerations":[{"key":"node-role.kubernetes.io/control-plane","operator":"Exists","effect":"NoSchedule"}]}}}}'
quiet k rollout status deployment/strimzi-cluster-operator --timeout=300s
operator_nodes=$(k get pods -l name=strimzi-cluster-operator -o json | jq -r \
  '[.items[] | select(.metadata.deletionTimestamp == null) | .spec.nodeName] | unique | join(",")')
[[ "$operator_nodes" == "$CLUSTER-control-plane" ]] || {
  echo "Cluster Operator is not isolated on the control-plane: $operator_nodes" >&2
  exit 1
}
quiet k apply -f manifests/node-pool.yaml -f manifests/kafka.yaml -f manifests/client.yaml
generation=$(k get kafka "$KAFKA_CLUSTER" -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation" >/dev/null
quiet k wait pod/kafka-client --for=condition=Ready --timeout=180s
quiet k apply -f manifests/topic.yaml -f manifests/order-writer.yaml \
  -f manifests/delivery-reader.yaml -f manifests/maintenance-observer.yaml
quiet k wait kafkatopic/orders --for=condition=Ready --timeout=180s
bash configure-clients.sh >/dev/null

echo '[5] Verifying replica placement, 512Mi filesystems, ISR, and the security round trip.'
nodes=$(k get pods -l "strimzi.io/cluster=$KAFKA_CLUSTER,strimzi.io/pool-name=$NODE_POOL" \
  -o json | jq -r '[.items[].spec.nodeName] | unique | length')
[[ "$nodes" -eq 3 ]]
pvc_count=$(k get pvc -o json | jq -r \
  '[.items[] | select(.metadata.name | startswith("data-0-commerce-kafka-maintenance-")) | select(.status.phase=="Bound")] | length')
[[ "$pvc_count" -eq 3 ]]
bash storage-snapshot.sh before >/dev/null
awk -F'\t' '$2!="512Mi" || $3!="512Mi" || $4<500000000 || $8!="none" {bad++} END {exit bad+0}' \
  .state/before-storage.tsv
bash topic-state.sh 3 >/dev/null
bash verify-roundtrip.sh baseline-001 baseline

kubectl --context "$CONTEXT" get pv -o json | jq -r --arg ns "$NAMESPACE" '
  .items[] | select(.spec.claimRef.namespace==$ns) |
  [.metadata.name,
   .spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0],
   ("/var/local/openebs/rawfile/default-pool/" + .metadata.name + "/disk.img")] | @tsv' \
  | sort > .state/pv-inventory.tsv
[[ $(wc -l < .state/pv-inventory.tsv) -eq 3 ]]

trap - ERR
echo 'Setup complete: secured three-node Kafka, RF=3/minISR=2 orders, and three 512Mi Rawfile volumes are ready.'
echo 'The baseline SCRAM write and mTLS exact-record read succeeded.'
printf '\nCopy and run these commands in the current terminal:\n'
printf 'export KUBECONFIG=%q\n' "$KUBECONFIG"
printf 'kubectl config use-context %s\n' "$CONTEXT"
