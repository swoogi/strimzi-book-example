#!/usr/bin/env bash

run_cli() {
  local output status
  if output=$(k --request-timeout=45s exec kafka-client -- "$@" 2>&1); then
    printf '%s\n' "$output"
    if printf '%s\n' "$output" | grep -Eq '(^Error:|^Exception|[A-Za-z]+AuthorizationException|AuthenticationException|SSLHandshakeException|command terminated)'; then
      return 1
    fi
  else
    status=$?
    printf '%s\n' "$output" >&2
    return "$status"
  fi
}
