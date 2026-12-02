#!/usr/bin/env bash
# Reference commands. Run the relevant blocks manually.
echo 'Reference only. Follow the chapter and run commands manually.' >&2
exit 1

# tag::ch06s-input-01[]
cd examples/ch06-users-security
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch06-users-security
# end::ch06s-input-01[]

# tag::ch06s-input-02[]
kubectl -n kafka apply -f changes/kafka-secured.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
bash verify-no-plaintext.sh
# end::ch06s-input-02[]

# tag::ch06s-input-03[]
kubectl -n kafka apply -f manifests/order-writer.yaml \
  -f manifests/delivery-reader.yaml
bash wait-user.sh order-writer
bash wait-user.sh delivery-reader
bash inspect-users.sh
# end::ch06s-input-03[]

# tag::ch06s-input-04[]
bash configure-clients.sh
bash verify-normal.sh
# end::ch06s-input-04[]

# tag::ch06s-input-05[]
bash verify-rejected-write.sh wrong-trust
# end::ch06s-input-05[]

# tag::ch06s-input-06[]
bash verify-rejected-write.sh wrong-password
# end::ch06s-input-06[]

# tag::ch06s-input-07[]
bash verify-scram-recovery.sh
# end::ch06s-input-07[]

# tag::ch06s-input-08[]
bash verify-rejected-write.sh denied-write
# end::ch06s-input-08[]

# tag::ch06s-input-09[]
kubectl -n kafka apply -f changes/delivery-reader-write.yaml
bash wait-user.sh delivery-reader
bash verify-mtls-write.sh
# end::ch06s-input-09[]

# tag::ch06s-input-10[]
kubectl -n kafka apply -f manifests/delivery-reader.yaml
bash wait-user.sh delivery-reader
bash verify-final-reader.sh
bash verify-rejected-write.sh denied-write
bash inspect-users.sh
printf 'orders end offset: '
bash offset.sh
# end::ch06s-input-10[]

# tag::ch06s-input-12[]
kubectl -n kafka apply -f changes/kafka-hosttls.yaml
generation=$(kubectl -n kafka get kafka commerce-kafka \
  -o jsonpath='{.metadata.generation}')
bash wait-kafka.sh "$generation"
kubectl -n kafka apply -f manifests/host-reader.yaml
bash wait-user.sh host-reader
# end::ch06s-input-12[]

# Run the next two blocks in separate terminals; each command stays active.
# tag::ch06s-input-13[]
cd examples/ch06-users-security
kubectl --kubeconfig .kubeconfig --context kind-strimzi-ch06-users-security \
  -n kafka port-forward --address localhost \
  svc/commerce-kafka-kafka-hosttls-bootstrap 19095:9095
# end::ch06s-input-13[]

# tag::ch06s-input-14[]
cd examples/ch06-users-security
kubectl --kubeconfig .kubeconfig --context kind-strimzi-ch06-users-security \
  -n kafka port-forward --address localhost \
  svc/commerce-kafka-brokers-hosttls-0 19096:9095
# end::ch06s-input-14[]

# Run the remaining blocks in the first lab terminal.
# tag::ch06s-input-15[]
bash prepare-host-client.sh
.host-client-venv/bin/python host-client.py runtime
.host-client-venv/bin/python host-client.py metadata
# end::ch06s-input-15[]

# tag::ch06s-input-16[]
bash verify-host-write.sh normal
# end::ch06s-input-16[]

# tag::ch06s-input-17[]
bash verify-host-rejected-write.sh wrong-trust
bash verify-host-rejected-write.sh wrong-hostname
bash verify-host-rejected-write.sh wrong-password
bash verify-host-rejected-write.sh denied-write
# end::ch06s-input-17[]

# tag::ch06s-input-18[]
bash verify-host-write.sh recovery
# end::ch06s-input-18[]

# tag::ch06s-input-11[]
bash cleanup.sh
unset KUBECONFIG
# end::ch06s-input-11[]
