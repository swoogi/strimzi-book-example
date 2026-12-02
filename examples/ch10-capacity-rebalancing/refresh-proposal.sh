#!/usr/bin/env bash
set -Eeuo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"

phase=${1:-}
evidence_dir=${2:-}
case "$phase" in prepare|verify) ;; *) echo 'Usage: bash refresh-proposal.sh prepare|verify ABSOLUTE_RESULTS_DIR' >&2; exit 1 ;; esac
[[ "$evidence_dir" == "$LAB_DIR/results/"* ]] || {
  echo 'Evidence directory must be an absolute path beneath this lab results directory.' >&2
  exit 1
}
python3 -I - "$evidence_dir" "$LAB_DIR/results" <<'PY'
from pathlib import Path
import sys

candidate = Path(sys.argv[1]).resolve()
root = Path(sys.argv[2]).resolve()
if root not in candidate.parents:
    raise SystemExit("Evidence directory escapes this lab results directory.")
PY
name=add-broker-3

if [[ "$phase" == prepare ]]; then
  mkdir -p "$(dirname "$evidence_dir")"
  mkdir "$evidence_dir" || {
    echo "Existing proposal evidence must not be overwritten: $evidence_dir" >&2
    exit 1
  }
  echo "Saving the current unapproved proposal and its ConfigMap in $evidence_dir."
  k get kafkarebalance "$name" -o json > "$evidence_dir/before-rebalance.json"
  k get configmap "$name" -o json > "$evidence_dir/before-configmap.json"
  python3 -I - "$evidence_dir" <<'PY'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1])
rebalance = json.loads((directory / "before-rebalance.json").read_text())
configmap = json.loads((directory / "before-configmap.json").read_text())
metadata = rebalance["metadata"]
status = rebalance["status"]
assert rebalance["spec"].get("mode") == "add-brokers" and rebalance["spec"].get("brokers") == [3], "Unexpected proposal target"
assert metadata["generation"] == status.get("observedGeneration"), "Proposal generation is not current"
assert any(item.get("type") == "ProposalReady" and item.get("status") == "True" for item in status.get("conditions", [])), "Proposal is not ready"
assert "strimzi.io/rebalance" not in metadata.get("annotations", {}), "Proposal has an outstanding action"
assert status.get("sessionId"), "Proposal session is absent"
assert status.get("optimizationResult", {}).get("afterBeforeLoadConfigMap") == metadata["name"], "Unexpected load ConfigMap"
assert any(ref.get("uid") == metadata["uid"] and ref.get("kind") == "KafkaRebalance" and ref.get("name") == metadata["name"] for ref in configmap["metadata"].get("ownerReferences", [])), "ConfigMap owner UID differs from KafkaRebalance"
assert configmap.get("data", {}).get("brokerLoad.json"), "Broker load is absent"
(directory / "old-session.txt").write_text(status["sessionId"] + "\n")
PY
  echo 'Deleting only the owned proposal ConfigMap before refresh.'
  k delete configmap "$name" --wait=true
  if k get configmap "$name" -o name >/dev/null 2>&1; then
    echo 'The proposal ConfigMap reappeared; do not refresh or approve.' >&2
    exit 1
  fi
  k get kafkarebalance "$name" -o json > "$evidence_dir/after-delete-rebalance.json"
  python3 -I - "$evidence_dir" <<'PY'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1])
before = json.loads((directory / "before-rebalance.json").read_text())
after = json.loads((directory / "after-delete-rebalance.json").read_text())
assert after["metadata"]["uid"] == before["metadata"]["uid"], "KafkaRebalance UID changed"
assert after["status"].get("sessionId") == before["status"].get("sessionId"), "Proposal changed during ConfigMap deletion"
assert after["status"].get("observedGeneration") == after["metadata"].get("generation"), "Proposal generation changed"
assert any(item.get("type") == "ProposalReady" and item.get("status") == "True" for item in after["status"].get("conditions", [])), "Proposal is no longer ready"
assert "strimzi.io/rebalance" not in after["metadata"].get("annotations", {}), "Proposal action appeared"
PY
  if k get configmap "$name" -o name >/dev/null 2>&1; then
    echo 'The proposal ConfigMap reappeared during the safety check; do not refresh or approve.' >&2
    exit 1
  fi
  echo "Old proposal session saved. Refresh now, then run wait-refreshed.sh and this helper's verify phase."
  exit 0
fi

[[ -f "$evidence_dir/before-rebalance.json" && -f "$evidence_dir/before-configmap.json" && \
   -f "$evidence_dir/old-session.txt" ]] || {
  echo 'Saved pre-refresh proposal evidence is missing.' >&2
  exit 1
}
echo "Saving the refreshed proposal and ConfigMap in $evidence_dir."
k get kafkarebalance "$name" -o json > "$evidence_dir/after-rebalance.json"
k get configmap "$name" -o json > "$evidence_dir/after-configmap.json"
python3 -I - "$evidence_dir" <<'PY'
import json
import math
from pathlib import Path
import sys

directory = Path(sys.argv[1])
before = json.loads((directory / "before-rebalance.json").read_text())
old_map = json.loads((directory / "before-configmap.json").read_text())
rebalance = json.loads((directory / "after-rebalance.json").read_text())
configmap = json.loads((directory / "after-configmap.json").read_text())
metadata = rebalance["metadata"]
status = rebalance["status"]
summary = status.get("optimizationResult", {})
assert metadata["uid"] == before["metadata"]["uid"], "KafkaRebalance UID changed"
assert metadata["generation"] == status.get("observedGeneration"), "Refreshed generation is not current"
assert any(item.get("type") == "ProposalReady" and item.get("status") == "True" for item in status.get("conditions", [])), "Refreshed proposal is not ready"
assert "strimzi.io/rebalance" not in metadata.get("annotations", {}), "Refresh action remains pending"
assert status.get("sessionId") and status["sessionId"] != before["status"]["sessionId"], "New session is absent"
assert summary.get("afterBeforeLoadConfigMap") == metadata["name"], "Unexpected load ConfigMap"
assert summary.get("dataToMoveMB", 0) > 0 and summary.get("numReplicaMovements", 0) > 0 and summary.get("monitoredPartitionsPercentage") == 100, "Positive complete movement proposal is absent"
assert configmap["metadata"]["uid"] != old_map["metadata"]["uid"], "ConfigMap was not recreated"
assert configmap["metadata"]["creationTimestamp"] > old_map["metadata"]["creationTimestamp"], "ConfigMap creation time did not advance"
assert any(ref.get("uid") == metadata["uid"] and ref.get("kind") == "KafkaRebalance" and ref.get("name") == metadata["name"] for ref in configmap["metadata"].get("ownerReferences", [])), "New ConfigMap owner UID differs"
load = json.loads(configmap.get("data", {}).get("brokerLoad.json", "null"))
assert isinstance(load, dict) and "3" in load, "Broker 3 load is absent"
broker = load["3"]
for field in ("replicas", "diskUsedMB"):
    values = broker.get(field, {})
    previous, after = values.get("before"), values.get("after")
    assert all(isinstance(value, (int, float)) and math.isfinite(value) for value in (previous, after)), f"Invalid {field} load"
    assert after > previous >= 0, f"Broker 3 {field} did not increase"
for field in ("cpuPercentage", "networkOutRateKB", "leaderNetworkInRateKB", "followerNetworkInRateKB"):
    values = broker.get(field, {})
    assert all(isinstance(values.get(key), (int, float)) and math.isfinite(values[key]) and values[key] >= 0 for key in ("before", "after")), f"Invalid {field} load"
link = {"oldSession": before["status"]["sessionId"], "newSession": status["sessionId"],
        "rebalanceUid": metadata["uid"], "configMapUid": configmap["metadata"]["uid"],
        "configMapResourceVersion": configmap["metadata"]["resourceVersion"],
        "dataToMoveMB": summary["dataToMoveMB"], "replicaMovements": summary["numReplicaMovements"],
        "broker3Replicas": broker["replicas"], "broker3DiskUsedMB": broker["diskUsedMB"],
        "broker3CpuPercentage": broker["cpuPercentage"],
        "broker3NetworkRatesKB": {field: broker[field] for field in
                                  ("networkOutRateKB", "leaderNetworkInRateKB", "followerNetworkInRateKB")}}
(directory / "session-link.json").write_text(json.dumps(link, indent=2) + "\n")
print(f"Fresh broker load verified: session={status['sessionId']} ConfigMap UID={configmap['metadata']['uid']} broker3 replicas {broker['replicas']['before']}->{broker['replicas']['after']} diskUsedMB {broker['diskUsedMB']['before']}->{broker['diskUsedMB']['after']}.")
PY
