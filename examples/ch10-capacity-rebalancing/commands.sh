#!/usr/bin/env bash
# Reference commands: copy one documented section at a time.
echo "Do not execute this file. Follow the chapter or README step by step." >&2
exit 1

# tag::ch10cap-input-prepare[]
cd examples/ch10-capacity-rebalancing
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch10-capacity
kubectl -n kafka get kafkanodepool,pods
bash inspect.sh replicas
# end::ch10cap-input-prepare[]

# tag::ch10cap-input-enable-cc[]
kubectl -n kafka apply -f manifests/kafka-cruise-control.yaml
bash wait-kafka.sh
kubectl -n kafka get pods
bash traffic.sh load
# end::ch10cap-input-enable-cc[]

# tag::ch10cap-input-add-broker[]
kubectl -n kafka apply -f manifests/brokers-three.yaml
bash wait-broker.sh
kubectl -n kafka get kafkanodepool brokers -o yaml
bash inspect.sh replicas
# end::ch10cap-input-add-broker[]

# tag::ch10cap-input-add-proposal[]
kubectl -n kafka apply -f manifests/add-broker.yaml
bash wait-rebalance.sh proposal add-broker-3
bash inspect.sh proposal add-broker-3
# end::ch10cap-input-add-proposal[]

# If the proposal wait rejects zero movement or an incomplete model, do not
# approve. Inspect the proposal, wait for fresh samples, then use the refresh
# block below to validate a new session. Stop and diagnose if it repeats.

# tag::ch10cap-input-refresh[]
proposal_evidence="$PWD/results/proposals/manual-$(date +%Y%m%dT%H%M%S)" &&
  bash refresh-proposal.sh prepare "$proposal_evidence" &&
  read -r old_session < "$proposal_evidence/old-session.txt" &&
  test -n "$old_session" &&
  kubectl -n kafka annotate kafkarebalance add-broker-3 \
    strimzi.io/rebalance=refresh --overwrite &&
  bash wait-refreshed.sh "$old_session" &&
  bash refresh-proposal.sh verify "$proposal_evidence" &&
  bash inspect.sh proposal add-broker-3 &&
  bash inspect.sh replicas
# end::ch10cap-input-refresh[]

# Run this block in a second terminal; approve only after it prints a fresh session.
# tag::ch10cap-input-pulse[]
cd examples/ch10-capacity-rebalancing
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch10-capacity
python3 observe-movement.py run-1
# end::ch10cap-input-pulse[]

# tag::ch10cap-input-add-approve[]
kubectl -n kafka annotate kafkarebalance add-broker-3 \
  strimzi.io/rebalance=approve --overwrite
bash wait-rebalance.sh ready add-broker-3
bash inspect.sh replicas
bash inspect.sh metrics
# end::ch10cap-input-add-approve[]

# Run after the pulse command has completed.
# tag::ch10cap-input-consume[]
bash traffic.sh consume scale-up
# end::ch10cap-input-consume[]

# This is an expected nonzero safety-gate result before removal.
# tag::ch10cap-input-empty-blocked[]
bash verify-broker-empty.sh 3
# end::ch10cap-input-empty-blocked[]

# tag::ch10cap-input-remove-proposal[]
kubectl -n kafka apply -f manifests/remove-broker.yaml
bash wait-rebalance.sh proposal remove-broker-3
bash inspect.sh proposal remove-broker-3
# end::ch10cap-input-remove-proposal[]

# tag::ch10cap-input-remove-approve[]
kubectl -n kafka annotate kafkarebalance remove-broker-3 \
  strimzi.io/rebalance=approve --overwrite
bash wait-rebalance.sh ready remove-broker-3
bash verify-broker-empty.sh 3
# end::ch10cap-input-remove-approve[]

# tag::ch10cap-input-scale-down[]
kubectl -n kafka annotate kafkanodepool brokers \
  strimzi.io/remove-node-ids='[3]' --overwrite
kubectl -n kafka apply -f manifests/brokers.yaml
bash wait-broker-removed.sh 3
kubectl -n kafka get kafkanodepool,pods,pvc
bash inspect.sh replicas
bash traffic.sh roundtrip post-scale
# end::ch10cap-input-scale-down[]

# tag::ch10cap-input-cleanup[]
bash cleanup.sh
unset KUBECONFIG
# end::ch10cap-input-cleanup[]
