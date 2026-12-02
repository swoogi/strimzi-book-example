#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
source "$LAB_DIR/cli.sh"

action=${1:-}
case "$action" in add) ;;
  *) echo 'Usage: bash source-acls.sh add' >&2; exit 1 ;;
esac

acl() {
  run_cli /opt/kafka/bin/kafka-acls.sh \
    --bootstrap-server "$source_bootstrap" --command-config "$source_admin_config" "$@"
}

acl --add --allow-principal User:source-producer \
    --operation Write --operation Describe --topic orders
  acl --add --allow-principal User:source-shipping \
    --operation Read --operation Describe --topic orders
  acl --add --allow-principal User:source-shipping \
    --operation Read --group shipping
# tag::ch16-source-mm2-acls[]
  acl --add --allow-principal User:mm2-source \
    --operation Read --operation DescribeConfigs --topic orders
  acl --add --allow-principal User:mm2-source \
    --operation Describe --group shipping
  acl --add --allow-principal User:mm2-source \
    --operation Describe --cluster
# end::ch16-source-mm2-acls[]
echo 'Source ACLs applied: MM2 has read and describe access but no topic write access.'
