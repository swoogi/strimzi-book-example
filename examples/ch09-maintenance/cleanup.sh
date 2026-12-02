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
storage_verified=false
inventory_tmp=

remove_inventory_tmp() {
  [[ -z "$inventory_tmp" ]] || rm -f -- "$inventory_tmp"
}
trap remove_inventory_tmp EXIT

echo '[1] Checking the exact chapter 9 cleanup target.'
for tool in docker kind kubectl jq mktemp; do
  command -v "$tool" >/dev/null || {
    echo "Required command not found: $tool" >&2
    exit 1
  }
done
[[ ! -L "$KUBECONFIG" && ( ! -e "$KUBECONFIG" || -f "$KUBECONFIG" ) ]] || {
  echo 'Refusing to modify a symlink or non-regular lab .kubeconfig.' >&2
  exit 1
}
quiet docker info
clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  [[ -f "$KUBECONFIG" ]] || {
    echo 'The lab cluster exists but its dedicated kubeconfig is missing; refusing cleanup.' >&2
    exit 1
  }
  require_lab
  inventory_tmp=$(mktemp)
  kubectl --context "$CONTEXT" get pv -o json | jq -r --arg ns "$NAMESPACE" '
    .items[] | select(.spec.claimRef.namespace==$ns and .spec.csi.driver=="rawfile.csi.openebs.io") |
    [.metadata.name,
     .spec.nodeAffinity.required.nodeSelectorTerms[0].matchExpressions[0].values[0],
     ("/var/local/openebs/rawfile/default-pool/" + .metadata.name + "/disk.img")] | @tsv' \
    > "$inventory_tmp"
  if [[ -f .state/pv-inventory.tsv ]]; then
    cat .state/pv-inventory.tsv >> "$inventory_tmp"
  fi
  sort -u "$inventory_tmp" > .state/pv-inventory.tsv
  while IFS=$'\t' read -r pv_name node_name backing_path extra; do
    [[ "$pv_name" =~ ^pvc-[a-f0-9-]+$ && "$node_name" =~ ^${CLUSTER}-worker[0-9]*$ && \
      "$backing_path" == "/var/local/openebs/rawfile/default-pool/$pv_name/disk.img" && -z "$extra" ]] || {
      echo "Unsafe or malformed recorded PV target: $pv_name $node_name $backing_path $extra" >&2
      exit 1
    }
  done < .state/pv-inventory.tsv

  echo '[2] Removing Kafka resources and waiting for their exact PVs to be reclaimed.'
  if kubectl --context "$CONTEXT" get crd kafkatopics.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkatopic --all --ignore-not-found --wait=true --timeout=180s
  fi
  if kubectl --context "$CONTEXT" get crd kafkausers.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkauser --all --ignore-not-found --wait=true --timeout=180s
  fi
  k delete pod kafka-client --ignore-not-found --wait=true --timeout=120s
  if kubectl --context "$CONTEXT" get crd kafkas.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafka "$KAFKA_CLUSTER" --ignore-not-found --wait=true --timeout=300s
  fi
  if kubectl --context "$CONTEXT" get crd kafkanodepools.kafka.strimzi.io >/dev/null 2>&1; then
    k delete kafkanodepool "$NODE_POOL" --ignore-not-found --wait=true --timeout=180s
  fi
  while IFS=$'\t' read -r pv_name node_name backing_path; do
    [[ -n "$pv_name" ]] || continue
    kubectl --context "$CONTEXT" wait --for=delete "pv/$pv_name" --timeout=180s
    docker exec "$node_name" test ! -e "$backing_path"
    mapping=$(docker exec "$node_name" losetup -j "$backing_path")
    [[ -z "$mapping" ]]
    printf 'reclaimed pv=%s node=%s backing_path=%s loop_mapping=none\n' \
      "$pv_name" "$node_name" "$backing_path"
  done < .state/pv-inventory.tsv
  remaining_pvs=$(kubectl --context "$CONTEXT" get pv -o json | jq -r --arg ns "$NAMESPACE" \
    '[.items[] | select(.spec.claimRef.namespace==$ns and .spec.csi.driver=="rawfile.csi.openebs.io")] | length')
  [[ "$remaining_pvs" -eq 0 ]] || {
    echo "Cleanup stopped: $remaining_pvs chapter Rawfile PVs remain." >&2
    exit 1
  }
  storage_verified=true
  quiet kubectl --context "$CONTEXT" delete namespace "$NAMESPACE" \
    --ignore-not-found --wait=true --timeout=300s

  echo '[3] Removing the pinned Rawfile manifest, its namespace, and the kind cluster.'
  quiet kubectl --context "$CONTEXT" -n "$STORAGE_NAMESPACE" delete \
    -f vendor/rawfile-localpv-0.15.1.yaml --ignore-not-found --wait=true --timeout=300s
  quiet kubectl --context "$CONTEXT" delete namespace "$STORAGE_NAMESPACE" \
    --ignore-not-found --wait=true --timeout=300s
  quiet kind delete cluster --name "$CLUSTER"
else
  echo '[2] The chapter 9 kind cluster is absent; no Kubernetes or loop resource can be inspected.'
fi

clusters=$(kind get clusters)
if printf '%s\n' "$clusters" | grep -Fxq "$CLUSTER"; then
  echo 'Cleanup failed: the chapter 9 cluster is still present. The kubeconfig and state were retained.' >&2
  exit 1
fi
echo '[4] Cluster removal verified; removing only the dedicated kubeconfig and recorded state.'
rm -f -- "$KUBECONFIG"
if [[ "$storage_verified" == true ]]; then
  find .state -mindepth 1 ! -name .gitkeep -type f -delete
  echo 'Cleanup complete: the chapter 9 cluster, exact recorded PV backing files, kubeconfig, and state are absent.'
else
  echo 'Cleanup complete: the chapter 9 cluster and kubeconfig are absent; backing files were not inspectable.'
  echo 'Recorded .state files were preserved for ownership diagnosis.'
fi
echo 'Other clusters, unrecorded loop devices, example files, and cached images were not removed.'
printf '\nCopy and run this command in the current terminal:\n'
echo 'unset KUBECONFIG'
