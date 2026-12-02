#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "${BASH_SOURCE[0]}")"
source ./env.sh
require_lab

expected='{"eventId":"event-observe-001","orderId":"order-301","status":"CREATED"}'
[[ $(wc -l < data/orders.txt | tr -d ' ') -eq 3 ]] || {
  echo 'The observation input must contain exactly three records.' >&2
  exit 1
}
before=$(k exec kafka-client -- /opt/kafka/bin/kafka-get-offsets.sh \
  --bootstrap-server "$BOOTSTRAP" --topic orders)
[[ "$before" == 'orders:0:0' ]] || {
  echo "This one-time input requires orders:0:0; actual=$before" >&2
  exit 1
}
groups=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server "$BOOTSTRAP" --list)
if grep -Fxq delivery <<<"$groups"; then
  echo 'The delivery group already exists; refusing duplicate input.' >&2
  exit 1
fi

echo 'Sending three observation records, then consuming exactly one with group delivery.'
cat data/orders.txt | k exec -i kafka-client -- \
  /opt/kafka/bin/kafka-console-producer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic orders --sync
k cp config/consumer.properties kafka-client:/tmp/ch07-consumer.properties
output_file=$(mktemp)
remove_output() {
  rm -f -- "$output_file"
}
trap remove_output EXIT
k exec kafka-client -- /opt/kafka/bin/kafka-console-consumer.sh \
  --bootstrap-server "$BOOTSTRAP" --topic orders --group delivery \
  --from-beginning --max-messages 1 --timeout-ms 30000 \
  --command-config /tmp/ch07-consumer.properties >"$output_file"
[[ $(cat "$output_file") == "$expected" ]] || {
  echo 'The delivery consumer did not read the expected first record.' >&2
  cat "$output_file" >&2
  exit 1
}

deadline=$((SECONDS + 90))
last_group_query=not-run
while :; do
  description=
  row=
  if description=$(k exec kafka-client -- /opt/kafka/bin/kafka-consumer-groups.sh \
    --bootstrap-server "$BOOTSTRAP" --describe --group delivery); then
    last_group_query=success
    row=$(printf '%s\n' "$description" | awk \
      '$1=="delivery" && $2=="orders" && $3==0 {print $1"|"$2"|"$3"|"$4"|"$5"|"$6}')
  else
    last_group_query=failed
  fi
  if [[ "$row" == 'delivery|orders|0|1|3|2' ]]; then
    break
  fi
  if (( SECONDS >= deadline )); then
    echo "Timed out waiting for delivery offset 1 and lag 2; last group query=$last_group_query." >&2
    printf '%s\n' "$description" >&2
    exit 1
  fi
  sleep 3
done

echo 'Committed group position verified: current=1 end=3 lag=2.'
cat "$output_file"
