#!/usr/bin/env bash
set -Eeuo pipefail

echo 'This file is a chapter command reference. Run one tagged block at a time after reading README.md.' >&2
exit 1

# tag::ch18-command-prepare[]
cd examples/ch18-migration-cutover
bash prepare.sh
export KUBECONFIG="$PWD/.kubeconfig"
kubectl config use-context kind-strimzi-ch18
# end::ch18-command-prepare[]

# tag::ch18-command-start-source[]
bash start-source-apps.sh
# end::ch18-command-start-source[]

# tag::ch18-command-hold[]
bash pause-replication.sh
bash stop-source.sh first
bash assess-cutover.sh hold
bash verify-hold-gates.sh
# end::ch18-command-hold[]

# tag::ch18-command-safe-return[]
bash resume-source.sh
# end::ch18-command-safe-return[]

# tag::ch18-command-final-gate[]
bash stop-source.sh final
bash assess-cutover.sh final
bash proceed-cutover.sh
# end::ch18-command-final-gate[]

# tag::ch18-command-target-activity[]
bash consume-target.sh
bash write-target.sh
# end::ch18-command-target-activity[]

# tag::ch18-command-divergence[]
bash verify-divergence.sh
# end::ch18-command-divergence[]

# tag::ch18-command-cleanup[]
bash cleanup.sh
unset KUBECONFIG
# end::ch18-command-cleanup[]
