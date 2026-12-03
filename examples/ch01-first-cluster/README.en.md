# Chapter 1. Run your first Kafka cluster with Strimzi

[한국어](README.md)

Install the Strimzi Cluster Operator on a new kind cluster, create a Kafka cluster and a topic,
then send three order events. Compare the records you read back with the input before deleting
the lab cluster.

## Before you start

Use [Appendix A](../appendix-a/README.en.md) to install the tools and check the Docker connection.
Chapter 1 of the book explains how the components fit together.

- The lab uses kind 0.33.0, Kubernetes and kubectl 1.36.4, Strimzi 1.3.1, and Kafka 4.3.1.
- You need Bash, the Docker CLI, a running local Linux container engine, and network access to
  download the node, Kafka, and Operator images.
- The macOS ARM64 test used Colima with 4 CPUs and about 8 GiB of VM memory. These are the settings
  used for the test. On Windows, run the commands in Ubuntu under WSL2. Kafka deployment and
  message delivery were also checked in the [WSL2 environment](../appendix-a/README.en.md#wsl2-validation).
- The kind cluster is `strimzi-ch01-first`, the context is `kind-strimzi-ch01-first`, and the
  namespace is `kafka`. The lab stores its kubeconfig in `.kubeconfig` in this chapter's directory.
  If a cluster or kubeconfig with the same name already exists, identify it before proceeding.
- The topic has one partition on a single broker. Clients connect inside the cluster over plaintext.
  The PVC requests 5Gi. With the default local-path storage, that request does not impose a
  physical capacity limit.

Start in the repository root and run the steps in order in the same terminal. If a step fails,
use the troubleshooting steps below before continuing.

## 1. Create the kind cluster

<!-- snippet:start ch01-first-input-01 -->
```bash
cd examples/ch01-first-cluster
docker info
kind version
kubectl version --client
kind get clusters
```
<!-- snippet:end ch01-first-input-01 -->

Check the cluster list for a name collision. If the file check below fails, inspect the existing
kubeconfig before deciding whether it can be removed.

<!-- snippet:start ch01-first-input-02 -->
```bash
export KUBECONFIG="$PWD/.kubeconfig"
test ! -e "$KUBECONFIG" && test ! -L "$KUBECONFIG" &&
  kind create cluster --name strimzi-ch01-first --config kind.yaml \
    --kubeconfig "$KUBECONFIG" --wait 180s &&
  kubectl config use-context kind-strimzi-ch01-first &&
  kubectl get nodes &&
  kubectl get storageclass
```
<!-- snippet:end ch01-first-input-02 -->

Check that the node is `Ready` and that a default StorageClass exists. Commands that create or apply resources name the lab context explicitly.
Queries use the context selected in this terminal. If you open a new terminal, return to this chapter directory, export
`KUBECONFIG` again, and select the lab context.

## 2. Install the Operator

Apply the supplied installation manifest to create the CRDs, RBAC resources, and Cluster Operator
Deployment. Check that the Deployment shows `1/1` ready replicas. The broker is created in the
next step.

<!-- snippet:start ch01-first-input-03 -->
```bash
kubectl --context kind-strimzi-ch01-first create namespace kafka
kubectl --context kind-strimzi-ch01-first -n kafka create \
  -f ../common/strimzi-1.3.1/operator.yaml
kubectl -n kafka rollout status \
  deployment/strimzi-cluster-operator --timeout=300s
kubectl -n kafka get deployments
```
<!-- snippet:end ch01-first-input-03 -->

## 3. Declare the Kafka cluster and topic

Create the Kafka resource `first-kafka` and the KafkaNodePool `dual-role`. Wait for the Cluster
Operator to report `Ready=True` on the Kafka resource.

<!-- snippet:start ch01-first-input-04 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/kafka.yaml
kubectl -n kafka wait kafka/first-kafka --for=condition=Ready --timeout=600s
```
<!-- snippet:end ch01-first-input-04 -->

<!-- snippet:start ch01-first-input-13 -->
```bash
kubectl -n kafka get kafka,kafkanodepool,pods,pvc,services
kubectl -n kafka describe pod first-kafka-dual-role-0
```
<!-- snippet:end ch01-first-input-13 -->

Check for one node in the pool, a running broker Pod, a bound PVC, and the bootstrap Service.
In the Pod description, find `Volumes` and compare `ClaimName` with the name of the bound PVC.
Declare the `orders` topic using a KafkaTopic resource and wait for the Topic Operator to create
the topic in Kafka.

<!-- snippet:start ch01-first-input-05 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/topic.yaml
kubectl -n kafka wait kafkatopic/orders --for=condition=Ready --timeout=180s
```
<!-- snippet:end ch01-first-input-05 -->

## 4. Inspect the topic in Kafka

Create a client Pod and run the Kafka CLI. The topic should have one partition and a replication
factor of one. Broker 0 should appear as the leader, the sole replica, and the in-sync replica
(ISR) for partition 0.

<!-- snippet:start ch01-first-input-06 -->
```bash
kubectl --context kind-strimzi-ch01-first -n kafka apply \
  -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client --for=condition=Ready --timeout=180s
kubectl -n kafka exec kafka-client -- \
  /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server first-kafka-kafka-bootstrap:9092 \
  --describe --topic orders
```
<!-- snippet:end ch01-first-input-06 -->

## 5. Verify delivery from the starting offset

Make sure no other producer is writing to `orders`. The script appends the three lines from
`data/orders.txt` to partition 0 and reads back only those records. Each colon is part of the
message value.

<!-- snippet:start ch01-first-input-11 -->
```bash
bash roundtrip.sh
```
<!-- snippet:end ch01-first-input-11 -->

The script sends records only if the end-offset query succeeds and returns one line of the form
`orders:0:<integer>`. After the producer succeeds, the end offset must increase by exactly three
before the consumer starts. The script compares the consumer's standard output with the input
file using `cmp`. On a new topic, expect offsets 0 and 3, the three records, and
`Received messages match data/orders.txt exactly.`

If a step fails, the script stops without retrying. A partial write can produce duplicates on a
retry, so check the current end offset first. A second successful run after the first starts at
offset 3 and ends at 6.

## 6. Troubleshoot a failure or a readiness delay

<!-- snippet:start ch01-first-input-09 -->
```bash
kubectl -n kafka get pods,pvc
kubectl -n kafka describe kafka first-kafka
kubectl -n kafka get events \
  --sort-by=.metadata.creationTimestamp
kubectl -n kafka logs deployment/strimzi-cluster-operator --tail=100
```
<!-- snippet:end ch01-first-input-09 -->

- **kind cluster creation** — Check the Docker connection, the cluster name and kubeconfig for
  collisions, and whether the node image downloaded.
- **Operator readiness** — Inspect Pod events for image pull or scheduling errors.
- **Kafka readiness** — Read `Type`, `Reason`, and `Message` under `Status → Conditions`.
  A `NotReady` condition with `Status: True` means the cluster is not ready. For
  `UnsupportedKafkaVersionException`, compare `Spec → Kafka → Version` with the supplied manifest.
  Otherwise, follow the reported reason and inspect the broker Pod, PVC, events, and Operator log.
- **Topic readiness** — Use the commands below to inspect `Type`, `Status`, `Reason`, and `Message`
  in the KafkaTopic conditions. Compare them with errors mentioning `orders` in the Topic Operator
  log. A `Ready` condition with `Status: False` means the topic is not ready.
- **Consumer timeout** — Check for producer errors and verify the topic name, starting offset, and
  bootstrap address. Compare the received content with the input as well as checking the count.

<!-- snippet:start ch01-first-input-14 -->
```bash
kubectl -n kafka describe kafkatopic orders
kubectl -n kafka logs deployment/first-kafka-entity-operator \
  -c topic-operator --tail=100
```
<!-- snippet:end ch01-first-input-14 -->

The `-c topic-operator` option selects the Topic Operator container in the Entity Operator Pod.
The Cluster Operator deploys this Pod when the Kafka resource specifies `topicOperator: {}`.
Look for a Pod named `first-kafka-entity-operator-…`.

If a Pod is not ready, use its actual name with `kubectl -n kafka describe pod` to check events
and container status before extending a timeout or repeating installation. If you stop midway,
the cluster and kubeconfig remain available for diagnosis. Clean up before restarting from scratch.

## 7. Clean up

Deleting this kind cluster deletes the Kafka data stored in its node, even with
`deleteClaim: false`. Confirm that you have no data to keep before running the command.

<!-- snippet:start ch01-first-input-10 -->
```bash
kind delete cluster --name strimzi-ch01-first \
  --kubeconfig "$PWD/.kubeconfig"
kind get clusters
```
<!-- snippet:end ch01-first-input-10 -->

When `strimzi-ch01-first` no longer appears in the cluster list, remove the kubeconfig and clear
the variable in this terminal. If deletion fails, keep the kubeconfig for diagnosis.

<!-- snippet:start ch01-first-input-12 -->
```bash
rm -f .kubeconfig
unset KUBECONFIG
```
<!-- snippet:end ch01-first-input-12 -->

The example files and cached images remain on the host.
