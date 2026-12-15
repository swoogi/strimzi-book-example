#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo 'Reference only. Follow the chapter and run commands manually.' >&2
exit 1

# tag::ch08s-input-01[]
cd examples/ch08-signals-alerts
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch08-signals-alerts
# end::ch08s-input-01[]

# tag::ch08s-input-02[]
bash traffic.sh seed
bash traffic.sh replicas
# end::ch08s-input-02[]

# tag::ch08s-input-03[]
kubectl -n monitoring exec -i deployment/prometheus -- \
  sh -c 'cat > /tmp/ch08-rules.yml' < monitoring/rules.yml
kubectl -n monitoring exec deployment/prometheus -- \
  promtool check rules /tmp/ch08-rules.yml
kubectl -n monitoring exec -i deployment/prometheus -- \
  sh -c 'cat > /tmp/ch08-test.yml' < monitoring/collection.test.yml
kubectl -n monitoring exec deployment/prometheus -- \
  promtool test rules /tmp/ch08-test.yml
kubectl -n monitoring create configmap prometheus-rules \
  --from-file=rules.yml=monitoring/rules.yml --dry-run=client -o yaml | \
  kubectl -n monitoring apply -f -
bash reload-rules.sh
bash verify-baseline.sh
bash verify-lag-state.sh 3 3 0 inactive
# end::ch08s-input-03[]

# tag::ch08s-input-04[]
bash traffic.sh burst
bash wait-alert.sh DeliveryLag pending
bash verify-lag-state.sh 3 1203 1200 firing
bash traffic.sh replicas
# end::ch08s-input-04[]

# tag::ch08s-input-05[]
bash traffic.sh consume
bash verify-lag-state.sh 1203 1203 0 inactive
# end::ch08s-input-05[]

# tag::ch08s-input-06[]
bash space-pressure.sh fill
bash wait-alert.sh BrokerPVCFreeSpaceLow pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-space-state.sh firing
bash traffic.sh replicas
# end::ch08s-input-06[]

# tag::ch08s-input-07[]
bash space-pressure.sh release
bash verify-space-state.sh resolved
# end::ch08s-input-07[]

# tag::ch08s-input-08[]
bash set-scrape.sh fail
bash wait-alert.sh ExtraMetricsScrapeFailed pending
bash verify-scrape-state.sh failed
bash traffic.sh roundtrip scrape-failed
bash traffic.sh replicas
# end::ch08s-input-08[]

# tag::ch08s-input-09[]
bash set-scrape.sh restore
bash verify-scrape-state.sh healthy
# end::ch08s-input-09[]

# tag::ch08s-input-10[]
bash set-scrape.sh omit
bash wait-alert.sh ExtraMetricsTargetMissing pending
bash verify-scrape-state.sh missing
# end::ch08s-input-10[]

# tag::ch08s-input-11[]
bash set-scrape.sh restore
bash verify-scrape-state.sh healthy
bash verify-baseline.sh
# end::ch08s-input-11[]

# tag::ch08s-input-11a[]
bash verify-pvc-stats-missing.sh healthy
bash set-scrape.sh drop-used
bash wait-alert.sh BrokerPVCStatsMissing pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh drop-used
bash set-scrape.sh restore
bash wait-alert.sh BrokerPVCStatsMissing inactive \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh healthy
# end::ch08s-input-11a[]

# tag::ch08s-input-11b[]
bash set-scrape.sh drop-all
bash wait-alert.sh BrokerPVCStatsMissing pending \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh drop-all
bash set-scrape.sh restore
bash wait-alert.sh BrokerPVCStatsMissing inactive \
  'persistentvolumeclaim="data-0-commerce-kafka-brokers-0"'
bash verify-pvc-stats-missing.sh healthy
bash verify-baseline.sh
# end::ch08s-input-11b[]

# tag::ch08s-input-12[]
bash cleanup.sh
unset KUBECONFIG
# end::ch08s-input-12[]
