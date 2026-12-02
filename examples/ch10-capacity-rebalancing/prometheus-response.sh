#!/usr/bin/env bash

prometheus_baseline_ready() {
  local response=${1:-}
  local marker body prefix suffix sample_time
  marker=${response##*$'\n'}
  body=${response%$'\n'*}
  [[ "$marker" == '__CH10_CURL_EXIT__=0' ]] || return 1
  prefix='{"status":"success","data":{"resultType":"vector","result":[{"metric":{},"value":['
  suffix=',"3"]}]}}'
  case "$body" in
    "$prefix"*"$suffix") ;;
    *) return 1 ;;
  esac
  sample_time=${body#"$prefix"}
  sample_time=${sample_time%"$suffix"}
  [[ "$sample_time" =~ ^[0-9]+([.][0-9]+)?$ ]]
}

prometheus_response_body() {
  local response=${1:-}
  printf '%s\n' "${response%$'\n'*}"
}
