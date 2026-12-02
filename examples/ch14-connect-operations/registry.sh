#!/usr/bin/env bash
set -Eeuo pipefail

source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
registry=strimzi-ch14-registry
if docker inspect "$registry" >/dev/null 2>&1; then
  echo 'Lab registry already exists; refusing to reuse it.' >&2
  exit 1
fi

echo 'Creating the private lab registry on the kind Docker network.'
docker run -d --name "$registry" --network kind \
  --label strimzi-book.lab=strimzi-ch14 \
  -p 127.0.0.1:15014:5000 registry:2.8.3 >/dev/null
address=$(docker inspect -f '{{(index .NetworkSettings.Networks "kind").IPAddress}}' "$registry")

k apply -f - <<YAML
apiVersion: v1
kind: Service
metadata:
  name: $registry
spec:
  ports:
    - port: 5000
      targetPort: 5000
---
apiVersion: discovery.k8s.io/v1
kind: EndpointSlice
metadata:
  name: $registry
  labels:
    kubernetes.io/service-name: $registry
addressType: IPv4
ports:
  - port: 5000
    protocol: TCP
endpoints:
  - addresses: ["$address"]
YAML

docker exec "$CLUSTER-control-plane" \
  mkdir -p "/etc/containerd/certs.d/$registry:5000"
docker exec -i "$CLUSTER-control-plane" \
  sh -c 'cat > /etc/containerd/certs.d/strimzi-ch14-registry:5000/hosts.toml' <<'TOML'
[host."http://strimzi-ch14-registry:5000"]
  capabilities = ["pull", "resolve"]
TOML
echo 'Lab registry configured. HTTP is restricted to this disposable lab.'
