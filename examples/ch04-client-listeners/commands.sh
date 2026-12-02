#!/usr/bin/env bash
# Command reference for the chapter. Run one tagged block at a time.
echo 'This file is a command reference. Follow README and run one block at a time.' >&2
exit 1

# tag::ch04l-input-01[]
cd examples/ch04-client-listeners
bash prepare.sh
# end::ch04l-input-01[]

# tag::ch04l-input-02[]
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch04-listeners
# end::ch04l-input-02[]

# tag::ch04l-input-03[]
bash inspect-internal.sh
bash verify-internal.sh
# end::ch04l-input-03[]

# tag::ch04l-input-04[]
kubectl -n kafka apply -f manifests/kafka-external.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
# end::ch04l-input-04[]

# tag::ch04l-input-05[]
bash inspect-external.sh normal
bash verify-host-existing.sh
bash verify-host-to-internal.sh data/external-orders.txt
# end::ch04l-input-05[]

# tag::ch04l-input-06[]
kubectl -n kafka apply -f manifests/kafka-bad-address.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
# end::ch04l-input-06[]

# tag::ch04l-input-07[]
bash inspect-external.sh bad
bash verify-rejected-host-write.sh
# end::ch04l-input-07[]

# tag::ch04l-input-08[]
kubectl -n kafka apply -f manifests/kafka-external.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
# end::ch04l-input-08[]

# tag::ch04l-input-09[]
bash inspect-external.sh normal
bash verify-host-to-internal.sh data/recovered-orders.txt
# end::ch04l-input-09[]

# tag::ch04l-input-10[]
bash cleanup.sh
unset KUBECONFIG
# end::ch04l-input-10[]
