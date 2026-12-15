#!/usr/bin/env bash

checkpoint_output_has_offsets() {
  local output=$1 upstream=$2 downstream=$3 partition expected
  for partition in 0 1 2; do
    expected='Checkpoint{consumerGroupId=shipping, '
    expected+="topicPartition=legacy.orders-$partition, "
    # Only the last checkpoint for this group and partition represents its latest mapping.
    printf '%s\n' "$output" | grep -F "$expected" | tail -n 1 |
      grep -F "${expected}upstreamOffset=$upstream, downstreamOffset=$downstream," >/dev/null || return 1
  done
}

group_lookup_confirms_missing() {
  local status=$1 output=$2
  [[ "$status" == 0 ]] || return 1
  ! printf '%s\n' "$output" | grep -q '^shipping[[:space:]]' || return 1
  ! printf '%s\n' "$output" | grep -Eq \
    'AuthorizationException|AuthenticationException|command terminated' || return 1
  printf '%s\n' "$output" | grep -Fq \
    'GroupIdNotFoundException: Group shipping not found.'
}
