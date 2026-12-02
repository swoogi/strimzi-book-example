#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo 'Reference only. Follow the chapter and run commands manually.' >&2
exit 1

# tag::ch07m-input-01[]
cd examples/ch07-metrics-monitoring
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch07-metrics-monitoring
# end::ch07m-input-01[]

# tag::ch07m-input-02[]
kubectl -n kafka apply -f manifests/metrics.yaml \
  -f changes/kafka-metrics.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
bash verify-exposure.sh
# end::ch07m-input-02[]

# tag::ch07m-input-03[]
bash install-monitoring.sh
bash verify-source-endpoints.sh
kubectl -n monitoring get deployment,pod,service,pvc
# end::ch07m-input-03[]

# tag::ch07m-input-04[]
bash generate-observation-data.sh
# end::ch07m-input-04[]

# tag::ch07m-input-05[]
bash verify-metrics.sh
bash query.sh \
  'sum(kafka_consumergroup_lag{consumergroup="delivery",topic="orders"})'
# end::ch07m-input-05[]

# tag::ch07m-input-06[]
bash verify-states.sh
# end::ch07m-input-06[]

# tag::ch07m-input-07[]
bash verify-storage.sh
pvc='data-0-commerce-kafka-brokers-0'
query='kubelet_volume_stats_capacity_bytes{namespace="kafka",'
query+="persistentvolumeclaim=\"$pvc\"}"
bash query.sh "$query"
# end::ch07m-input-07[]

# tag::ch07m-input-08[]
bash verify-grafana.sh
kubectl -n monitoring port-forward service/grafana 3000:3000
# end::ch07m-input-08[]

# tag::ch07m-input-09[]
bash cleanup.sh
unset KUBECONFIG
# end::ch07m-input-09[]
