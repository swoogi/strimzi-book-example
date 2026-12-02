#!/usr/bin/env bash
set -Eeuo pipefail
LAB_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
CLUSTER=strimzi-ch10-capacity
source "$LAB_DIR/../common/lab-runtime.sh"
require_target
