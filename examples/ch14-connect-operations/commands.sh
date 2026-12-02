#!/usr/bin/env bash
# This file is a chapter command reference. Run each tagged block separately.
exit 1

# tag::ch14-input-01[]
cd examples/ch14-connect-operations
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch14
# end::ch14-input-01[]

# tag::ch14-input-02[]
kubectl -n kafka apply -f manifests/connect-topics.yaml
kubectl -n kafka apply -f manifests/users.yaml
kubectl -n kafka wait kafkatopic --all --for=condition=Ready --timeout=180s
kubectl -n kafka wait kafkauser --all --for=condition=Ready --timeout=180s
kubectl -n kafka apply -f manifests/client.yaml
kubectl -n kafka wait pod/kafka-client --for=condition=Ready --timeout=180s
bash inspect.sh db-security
# end::ch14-input-02[]

# tag::ch14-input-03[]
kubectl -n kafka apply -f manifests/connect.yaml
kubectl -n kafka wait kafkaconnect/orders-connect \
  --for=condition=Ready --timeout=1200s
bash inspect.sh plugins
# end::ch14-input-03[]

# tag::ch14-input-04[]
kubectl -n kafka apply -f manifests/connector.yaml
bash wait-connector-state.sh RUNNING
bash inspect.sh records 0 3
bash data/apply-sql.sh data/insert.sql
bash inspect.sh records 3 1
bash data/apply-sql.sh data/update.sql
bash inspect.sh records 4 1
# end::ch14-input-04[]

# tag::ch14-input-05[]
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"paused"}}'
bash wait-connector-state.sh PAUSED
bash inspect.sh slot
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
bash data/apply-sql.sh data/during-pause.sql
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"running"}}'
bash wait-connector-state.sh RUNNING
bash inspect.sh records 5 1
# end::ch14-input-05[]

# tag::ch14-input-06[]
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"stopped"}}'
bash wait-connector-state.sh STOPPED
bash inspect.sh slot
bash data/apply-sql.sh data/during-stop.sql
bash inspect.sh end-offset
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/connector-offsets=list --overwrite
bash wait-annotation.sh strimzi.io/connector-offsets
bash inspect.sh source-offsets
# end::ch14-input-06[]

# tag::ch14-input-07[]
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"config":{"column.exclude.list":"public.orders.amount"}}}'
kubectl -n kafka patch kafkaconnector orders-source --type=merge \
  -p '{"spec":{"state":"running"}}'
bash wait-connector-state.sh RUNNING
bash inspect.sh connector-config
bash inspect.sh records 6 1
kubectl -n kafka annotate kafkaconnector orders-source \
  strimzi.io/restart-task="0" --overwrite
bash wait-annotation.sh strimzi.io/restart-task
bash wait-connector-state.sh RUNNING
bash data/apply-sql.sh data/after-restart.sql
bash inspect.sh records 7 1
# end::ch14-input-07[]

# tag::ch14-input-08[]
kubectl -n kafka apply -f manifests/connector-missing.yaml
kubectl -n kafka wait kafkaconnector/missing-plugin \
  --for=condition=NotReady --timeout=180s
kubectl -n kafka get kafkaconnector missing-plugin \
  -o jsonpath='{.status.conditions}{"\n"}'
bash inspect.sh plugins
bash inspect.sh status
kubectl -n kafka delete -f manifests/connector-missing.yaml
# end::ch14-input-08[]

# tag::ch14-outage-observe[]
kubectl -n kafka scale deployment/orders-db --replicas=0 && \
  kubectl -n kafka wait kafkaconnector/orders-source \
    --for=condition=NotReady --timeout=300s && \
  bash inspect.sh status
# end::ch14-outage-observe[]

# tag::ch14-input-09[]
kubectl -n kafka scale deployment/orders-db --replicas=1 && \
  kubectl -n kafka rollout status deployment/orders-db --timeout=180s && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/connector-offsets=list --overwrite && \
  bash wait-annotation.sh strimzi.io/connector-offsets && \
  bash inspect.sh source-offsets && \
  bash inspect.sh slot && \
  bash check-restart.sh && \
  bash data/apply-sql.sh data/after-outage.sql && \
  bash check-restart.sh && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/restart-task="0" --overwrite && \
  bash wait-annotation.sh strimzi.io/restart-task && \
  bash wait-connector-state.sh RUNNING && \
  bash inspect.sh records 8 1 && \
  bash inspect.sh slot && \
  kubectl -n kafka annotate kafkaconnector orders-source \
    strimzi.io/connector-offsets=list --overwrite && \
  bash wait-annotation.sh strimzi.io/connector-offsets && \
  bash inspect.sh source-offsets && \
  bash verify-records.sh
# end::ch14-input-09[]

# tag::ch14-input-10[]
bash cleanup.sh
unset KUBECONFIG
# end::ch14-input-10[]
