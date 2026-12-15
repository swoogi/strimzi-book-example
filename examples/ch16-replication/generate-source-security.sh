#!/usr/bin/env bash
set -Eeuo pipefail

LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
security_dir="$LAB_DIR/.state/security"
image=apache/kafka:4.3.1@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837

quiet() {
  local output status
  if output=$("$@" 2>&1); then return 0; else
    status=$?; printf '%s\n' "$output" >&2; return "$status"
  fi
}

if [[ -e "$security_dir" || -L "$security_dir" ]]; then
  echo 'Generated source security directory already exists.' >&2
  exit 1
fi
mkdir -p "$security_dir"
chmod 700 "$security_dir"

quiet openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 -out "$security_dir/ca.key"
openssl req -x509 -new -key "$security_dir/ca.key" -sha256 -days 7 \
  -subj /CN=ch16-source-ca -out "$security_dir/ca.crt"

issue_client() {
  local name=$1
  mkdir -p "$security_dir/$name"
  quiet openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 \
    -out "$security_dir/$name/tls.key"
  openssl req -new -key "$security_dir/$name/tls.key" -subj "/CN=$name" \
    -out "$security_dir/$name/tls.csr"
  printf 'extendedKeyUsage=clientAuth\n' > "$security_dir/$name/extensions.cnf"
  quiet openssl x509 -req -in "$security_dir/$name/tls.csr" \
    -CA "$security_dir/ca.crt" -CAkey "$security_dir/ca.key" -CAcreateserial \
    -days 7 -sha256 -extfile "$security_dir/$name/extensions.cnf" \
    -out "$security_dir/$name/tls.crt"
  openssl pkcs12 -export -name "$name" \
    -in "$security_dir/$name/tls.crt" -inkey "$security_dir/$name/tls.key" \
    -certfile "$security_dir/ca.crt" -passout pass:changeit \
    -out "$security_dir/$name/client.keystore.p12"
  rm -f -- "$security_dir/$name/tls.csr" "$security_dir/$name/extensions.cnf"
}

mkdir -p "$security_dir/server"
quiet openssl genpkey -algorithm RSA -pkeyopt rsa_keygen_bits:2048 \
  -out "$security_dir/server/tls.key"
openssl req -new -key "$security_dir/server/tls.key" -subj /CN=source-kafka \
  -out "$security_dir/server/tls.csr"
cat > "$security_dir/server/extensions.cnf" <<'EOF'
subjectAltName=DNS:source-kafka,DNS:source-kafka.kafka,DNS:source-kafka.kafka.svc
extendedKeyUsage=serverAuth,clientAuth
EOF
quiet openssl x509 -req -in "$security_dir/server/tls.csr" \
  -CA "$security_dir/ca.crt" -CAkey "$security_dir/ca.key" -CAcreateserial \
  -days 7 -sha256 -extfile "$security_dir/server/extensions.cnf" \
  -out "$security_dir/server/tls.crt"
openssl pkcs12 -export -name source-kafka \
  -in "$security_dir/server/tls.crt" -inkey "$security_dir/server/tls.key" \
  -certfile "$security_dir/ca.crt" -passout pass:changeit \
  -out "$security_dir/server/source.keystore.p12"
printf 'changeit\n' > "$security_dir/server/keystore.password"
printf 'changeit\n' > "$security_dir/server/key.password"
printf 'changeit\n' > "$security_dir/server/truststore.password"
# Stream only the public CA certificate. The Docker host need not mount the lab directory.
docker run --rm -i --entrypoint sh "$image" -ec '
  keytool -importcert -noprompt -alias source-ca -keystore /tmp/source.truststore.p12 \
    -storetype PKCS12 -storepass changeit >&2
  cat /tmp/source.truststore.p12
' < "$security_dir/ca.crt" > "$security_dir/server/source.truststore.p12"
cp "$security_dir/server/source.truststore.p12" "$security_dir/client.truststore.p12"
rm -f -- "$security_dir/server/tls.csr" "$security_dir/server/extensions.cnf"

for name in source-admin source-producer source-shipping mm2-source source-denied; do
  issue_client "$name"
done
chmod -R go-rwx "$security_dir"
echo 'Generated short-lived source CA, server certificate, and client identities.'
