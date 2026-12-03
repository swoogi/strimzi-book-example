#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo "Reference only. Follow the chapter and run commands manually." >&2
exit 1

# tag::ch01-first-input-01[]
cd examples/ch01-first-cluster
docker info
kind version
kubectl version --client
kind get clusters
# end::ch01-first-input-01[]

# tag::ch01-first-input-02[]
export KUBECONFIG="$PWD/.kubeconfig"
test ! -e "$KUBECONFIG" && test ! -L "$KUBECONFIG" &&
  kind create cluster --name strimzi-ch01-first --config kind.yaml \
    --kubeconfig "$KUBECONFIG" --wait 180s &&
  kubectl config use-context kind-strimzi-ch01-first &&
  kubectl get nodes &&
  kubectl get storageclass
# end::ch01-first-input-02[]

# tag::ch01-first-input-03[]
kubectl --context kind-strimzi-ch01-first create namespace kafka
kubectl --context kind-strimzi-ch01-first -n kafka create \
  -f ../common/strimzi-1.3.1/operator.yaml
kubectl -n kafka rollout status \
  deployment/strimzi-cluster-operator --timeout=300s
kubectl -n kafka get deployments
# end::ch01-first-input-03[]

# tag::ch01-first-input-04[]
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/kafka.yaml
kubectl -n kafka wait kafka/first-kafka --for=condition=Ready --timeout=600s
# end::ch01-first-input-04[]

# tag::ch01-first-input-13[]
kubectl -n kafka get kafka,kafkanodepool,pods,pvc,services
kubectl -n kafka describe pod first-kafka-dual-role-0
# end::ch01-first-input-13[]

# tag::ch01-first-input-05[]
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/topic.yaml
kubectl -n kafka wait kafkatopic/orders --for=condition=Ready --timeout=180s
# end::ch01-first-input-05[]

# tag::ch01-first-input-06[]
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client --for=condition=Ready --timeout=180s
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --describe --topic orders
# end::ch01-first-input-06[]

# tag::ch01-first-input-11[]
bash roundtrip.sh
# end::ch01-first-input-11[]

# tag::ch01-first-input-09[]
kubectl -n kafka get pods,pvc
kubectl -n kafka describe kafka first-kafka
kubectl -n kafka get events \
  --sort-by=.metadata.creationTimestamp
kubectl -n kafka logs deployment/strimzi-cluster-operator --tail=100
# end::ch01-first-input-09[]

# tag::ch01-first-input-14[]
kubectl -n kafka describe kafkatopic orders
kubectl -n kafka logs deployment/first-kafka-entity-operator \
  -c topic-operator --tail=100
# end::ch01-first-input-14[]

# tag::ch01-first-input-10[]
kind delete cluster --name strimzi-ch01-first \
  --kubeconfig "$PWD/.kubeconfig"
kind get clusters
# end::ch01-first-input-10[]

# tag::ch01-first-input-12[]
rm -f .kubeconfig
unset KUBECONFIG
# end::ch01-first-input-12[]
