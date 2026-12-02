#!/usr/bin/env python3
"""Observe one add-broker rebalance and verify a live producer/consumer pair."""

import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import time


HERE = Path(__file__).resolve().parent
KUBECONFIG = HERE / ".kubeconfig"
ATTEMPT = sys.argv[1] if len(sys.argv) == 2 else "run-1"
RESULTS = HERE / "results" / f"movement-{ATTEMPT}"
BOOTSTRAP = "commerce-kafka-kafka-bootstrap:9092"
GROUP = f"rebalance-live-{ATTEMPT}"
EXPECTED_VALUES = {f"30.{number}" for number in range(30)}
PARTITION_RE = re.compile(r"\bPartition:\s*(\d+)\b")
FIELD_RE = re.compile(r"\b(Adding|Removing) Replicas:\s*([0-9,]*)")
ERROR_RE = re.compile(r"(?i)\b(error|exception|throwable|fatal)\b")
WINDOW_RE = re.compile(r"NumValidWindows: \((\d+)/(\d+)\)")
VALID_PARTITIONS_RE = re.compile(r"NumValidPartitions: (\d+)/(\d+)")
TOPIC_PARTITIONS_RE = re.compile(r"\bPartitionCount: (\d+)")


def require(ok, message):
    if not ok:
        raise RuntimeError(message)


def kubectl(*args, input_text=None, timeout=60):
    command = ["kubectl", "-n", "kafka", *args]
    result = subprocess.run(command, input=input_text, text=True, capture_output=True, timeout=timeout)
    require(result.returncode == 0, f"Command failed: {' '.join(command)}\n{result.stderr}")
    return result.stdout


def pod_time():
    value = kubectl("exec", "kafka-client", "--", "date", "+%s%3N").strip()
    require(value.isdecimal() and len(value) >= 13, f"Pod millisecond clock unavailable: {value!r}")
    return int(value)


def offset_total():
    output = kubectl("exec", "kafka-client", "--", "/opt/kafka/bin/kafka-get-offsets.sh",
                     "--bootstrap-server", BOOTSTRAP, "--topic", "orders", "--time", "-1")
    offsets = [line.split(":") for line in output.splitlines() if line.startswith("orders:")]
    require(len(offsets) == 6 and all(len(fields) == 3 and fields[2].isdecimal() for fields in offsets),
            f"Expected six orders end offsets: {output}")
    return sum(int(fields[2]) for fields in offsets)


def group_state(expected_total):
    output = kubectl("exec", "kafka-client", "--", "/opt/kafka/bin/kafka-consumer-groups.sh",
                     "--bootstrap-server", BOOTSTRAP, "--group", GROUP, "--describe")
    rows = [line.split() for line in output.splitlines() if line.startswith(GROUP + " ")]
    require(len(rows) == 6, f"Expected six committed group partitions: {output}")
    partitions = set()
    current_sum = end_sum = lag_sum = 0
    for row in rows:
        require(len(row) >= 6 and row[1] == "orders" and all(row[index].isdecimal() for index in (2, 3, 4, 5)),
                f"Invalid group row: {row}")
        partition = int(row[2])
        require(partition not in partitions, f"Duplicate group partition {partition}")
        partitions.add(partition)
        current_sum += int(row[3])
        end_sum += int(row[4])
        lag_sum += int(row[5])
    require(partitions == set(range(6)), f"Unexpected group partitions: {partitions}")
    return {"current_total": current_sum, "end_total": end_sum, "lag_total": lag_sum,
            "expected_total": expected_total, "raw": output.strip()}


def moving_targets(topic):
    targets = {}
    for line in topic.splitlines():
        match = PARTITION_RE.search(line)
        if match is None:
            continue
        fields = {name: tuple(sorted(int(value) for value in numbers.split(",") if value))
                  for name, numbers in FIELD_RE.findall(line)}
        if fields.get("Adding") and fields.get("Removing"):
            targets[int(match.group(1))] = {"adding": fields["Adding"], "removing": fields["Removing"]}
    return targets


def sample():
    start = pod_time()
    rebalance = json.loads(kubectl("get", "kafkarebalance", "add-broker-3", "-o", "json"))
    topic = kubectl("exec", "kafka-client", "--", "/opt/kafka/bin/kafka-topics.sh",
                    "--bootstrap-server", BOOTSTRAP, "--describe", "--topic", "orders")
    end = pod_time()
    conditions = rebalance.get("status", {}).get("conditions", [])
    current_generation = rebalance.get("metadata", {}).get("generation")
    observed_generation = rebalance.get("status", {}).get("observedGeneration")
    moving = any(item.get("type") == "Rebalancing" and item.get("status") == "True"
                 for item in conditions) and current_generation == observed_generation
    ready = any(item.get("type") == "Ready" and item.get("status") == "True"
                for item in conditions) and current_generation == observed_generation
    require(not (moving and ready), "Rebalancing and Ready are both current")
    targets = moving_targets(topic)
    return {"start_ms": start, "end_ms": end, "rebalancing": moving, "ready": ready,
            "generation": current_generation, "observed_generation": observed_generation,
            "targets": targets, "topic_describe": topic.strip(),
            "conditions": conditions}


class EventFile:
    def __init__(self, path):
        self.path = path
        self.reader = path.open(encoding="utf-8", errors="replace")
        self.count = 0
        self.pulse = []
        self.errors = []
        self.commits = []
        self.shutdown = False

    def collect(self):
        while True:
            position = self.reader.tell()
            line = self.reader.readline()
            if not line:
                return
            if not line.endswith("\n"):
                self.reader.seek(position)
                return
            try:
                item = json.loads(line)
            except json.JSONDecodeError:
                if ERROR_RE.search(line):
                    self.errors.append(line.strip())
                continue
            name = item.get("name")
            if name == "record_data":
                self.count += 1
                if isinstance(item.get("value"), str) and item["value"].startswith("30."):
                    self.pulse.append(item)
            elif name == "offsets_committed":
                if item.get("success") is False:
                    self.errors.append(str(item))
                self.commits.append(item)
            elif name == "shutdown_complete":
                self.shutdown = True


def check_stderr(path, label):
    value = path.read_text(encoding="utf-8", errors="replace")
    require(not ERROR_RE.search(value), f"{label} stderr contains an error; inspect {path}: {value[-2000:]}")
    return {"bytes": path.stat().st_size, "sha256": sha256(path)}


def sha256(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(block)
    return digest.hexdigest()


def process_events(path):
    events = []
    for line in path.read_text(encoding="utf-8", errors="replace").splitlines():
        try:
            item = json.loads(line)
        except json.JSONDecodeError:
            if ERROR_RE.search(line):
                raise RuntimeError(f"Producer output error: {line}")
            continue
        if item.get("name") == "producer_send_error":
            raise RuntimeError(f"Producer send failed: {item}")
        if item.get("name") == "producer_send_success":
            events.append(item)
    return events


def wait_model_ready():
    """Require a complete Cruise Control sampling window after the group exists."""
    described = kubectl("exec", "kafka-client", "--", "/opt/kafka/bin/kafka-topics.sh",
                        "--bootstrap-server", BOOTSTRAP, "--describe")
    expected_partitions = sum(int(value) for value in TOPIC_PARTITIONS_RE.findall(described))
    require(expected_partitions >= 6, f"Could not count all Kafka topic partitions: {described}")
    request = ('curl -fsS --cacert /etc/cruise-control/cc-certs/cruise-control.crt '
               '--user "${API_HEALTHCHECK_USERNAME}:$(cat '
               '/opt/cruise-control/api-auth-config/healthcheck.password)" '
               '"https://localhost:${API_PORT}/kafkacruisecontrol/state?substates=MONITOR"')
    deadline = time.monotonic() + 600
    last_state = ""
    while time.monotonic() < deadline:
        last_state = kubectl("exec", "deploy/commerce-kafka-cruise-control", "--", "sh", "-c", request).strip()
        windows = WINDOW_RE.search(last_state)
        partitions = VALID_PARTITIONS_RE.search(last_state)
        if windows and partitions and int(windows.group(1)) >= 1 and \
           int(partitions.group(1)) == int(partitions.group(2)) == expected_partitions and \
           "flawedPartitions: 0" in last_state and "state: RUNNING" in last_state:
            return last_state
        time.sleep(5)
    raise RuntimeError(f"Cruise Control has no complete post-group model window: {last_state}")


def refreshed_proposal():
    before = json.loads(kubectl("get", "kafkarebalance", "add-broker-3", "-o", "json"))
    previous_session = before.get("status", {}).get("sessionId")
    require(previous_session, "No existing proposal session to refresh after the live group was created")
    proposal_evidence = RESULTS / "proposal"
    preparation = subprocess.run(["bash", str(HERE / "refresh-proposal.sh"), "prepare",
                                  str(proposal_evidence)])
    require(preparation.returncode == 0, "Could not preserve and remove the old proposal ConfigMap")
    saved_session = (proposal_evidence / "old-session.txt").read_text(encoding="utf-8").strip()
    require(saved_session == previous_session, "Proposal session changed before refresh")
    kubectl("annotate", "kafkarebalance", "add-broker-3", "strimzi.io/rebalance=refresh", "--overwrite")
    deadline = time.monotonic() + 900
    while time.monotonic() < deadline:
        proposal = json.loads(kubectl("get", "kafkarebalance", "add-broker-3", "-o", "json"))
        status = proposal.get("status", {})
        ready = any(item.get("type") == "ProposalReady" and item.get("status") == "True"
                    for item in status.get("conditions", []))
        if ready and status.get("sessionId") != previous_session and \
           status.get("observedGeneration") == proposal.get("metadata", {}).get("generation") and \
           "strimzi.io/rebalance" not in proposal.get("metadata", {}).get("annotations", {}):
            result = status.get("optimizationResult", {})
            require(result.get("dataToMoveMB", 0) > 0 and result.get("numReplicaMovements", 0) > 0
                    and result.get("monitoredPartitionsPercentage") == 100,
                    f"Refreshed proposal is not usable: {result}")
            verification = subprocess.run(["bash", str(HERE / "refresh-proposal.sh"), "verify",
                                           str(proposal_evidence)])
            require(verification.returncode == 0, "Current-session broker load was not verified; do not approve")
            return json.loads((proposal_evidence / "after-rebalance.json").read_text(encoding="utf-8"))
        time.sleep(2)
    raise RuntimeError("A fresh positive ProposalReady did not follow the live-group refresh within 900s")


def event_key(item):
    require(item.get("topic") == "orders" and isinstance(item.get("partition"), int)
            and isinstance(item.get("offset"), int) and isinstance(item.get("timestamp"), int),
            f"Invalid event identity: {item}")
    return (item.get("value"), item["topic"], item["partition"], item["offset"])


def verify_pairs(samples, acks, received):
    joins = []
    received_by_key = {event_key(item): item for item in received}
    require(len(received_by_key) == 30, "Duplicate or missing consumer pulse records")
    for ack in acks:
        receive = received_by_key.get(event_key(ack))
        require(receive is not None, f"No matching consumed record: {ack}")
        for index, (first, second) in enumerate(zip(samples, samples[1:])):
            if not (first["rebalancing"] and second["rebalancing"]):
                continue
            common = {partition: target for partition, target in first["targets"].items()
                      if second["targets"].get(partition) == target}
            if not common:
                continue
            if first["end_ms"] < ack["timestamp"] < second["start_ms"] and \
               first["end_ms"] < receive["timestamp"] < second["start_ms"]:
                joins.append({"value": ack["value"], "topic": ack["topic"],
                              "partition": ack["partition"], "offset": ack["offset"],
                              "ack_ms": ack["timestamp"], "receive_ms": receive["timestamp"],
                              "first_sample": index, "second_sample": index + 1,
                              "first_end_ms": first["end_ms"], "second_start_ms": second["start_ms"],
                              "moving_targets": common})
                break
    require(joins, "No matched ACK and live receive inside a stable Adding/Removing observation window")
    return joins


def main():
    require(re.fullmatch(r"[a-z][a-z0-9-]{0,20}", ATTEMPT) is not None,
            "Usage: python3 observe-movement.py ATTEMPT_ID")
    require(KUBECONFIG.is_file(), f"Dedicated kubeconfig absent: {KUBECONFIG}")
    os.environ["KUBECONFIG"] = str(KUBECONFIG)
    context = subprocess.run(["kubectl", "config", "current-context"], capture_output=True, text=True, check=True).stdout.strip()
    require(context == "kind-strimzi-ch10-capacity", f"Unexpected context: {context}")
    require(not RESULTS.exists(), f"Refusing to overwrite {RESULTS}")
    RESULTS.mkdir(parents=True)
    require(offset_total() == 20000, "Expected exactly 20,000 baseline records")
    pod_time()
    properties = (HERE / "manifests" / "verifiable-producer.properties").read_text()
    kubectl("exec", "-i", "kafka-client", "--", "sh", "-c",
            "cat > /tmp/ch10-verifiable-producer.properties", input_text=properties)

    consumer_out = RESULTS / "consumer.jsonl"
    consumer_err = RESULTS / "consumer.stderr"
    producer_out = RESULTS / "producer.jsonl"
    producer_err = RESULTS / "producer.stderr"
    samples_path = RESULTS / "samples.jsonl"
    consumer_command = ["kubectl", "-n", "kafka", "exec", "kafka-client", "--",
                        "/opt/kafka/bin/kafka-verifiable-consumer.sh", "--bootstrap-server", BOOTSTRAP,
                        "--topic", "orders", "--group-id", GROUP, "--max-messages", "20030",
                        "--reset-policy", "earliest", "--verbose"]
    consumer = None
    producer = None
    with consumer_out.open("wb") as consumer_stdout, consumer_err.open("wb") as consumer_stderr:
        try:
            consumer = subprocess.Popen(consumer_command, stdout=consumer_stdout, stderr=consumer_stderr)
            reader = EventFile(consumer_out)
            print("Waiting for 20,000 baseline records and committed lag zero (300s).", flush=True)
            baseline_deadline = time.monotonic() + 300
            baseline_state = None
            while time.monotonic() < baseline_deadline:
                reader.collect()
                require(not reader.errors, f"Consumer errors: {reader.errors}")
                require(reader.count <= 20000, f"Consumer read {reader.count} records before approval")
                require(consumer.poll() is None, "Consumer exited before the movement window")
                if reader.count == 20000:
                    try:
                        state = group_state(20000)
                    except RuntimeError:
                        state = None
                    if state and (state["current_total"], state["end_total"], state["lag_total"]) == (20000, 20000, 0):
                        baseline_state = state
                        break
                time.sleep(1)
            require(baseline_state is not None, "Baseline consumption/commit/lag did not reach 20,000/0")
            print("Baseline 20,000 consumed, committed, lag zero.", flush=True)
            check_stderr(consumer_err, "Consumer")
            print("Waiting for a complete Cruise Control model window after the group exists (600s).", flush=True)
            model_state = wait_model_ready()
            print(f"Model ready: {model_state}", flush=True)
            print("Refreshing the proposal after the live consumer group exists (900s).", flush=True)
            proposal = refreshed_proposal()
            model_state = wait_model_ready()
            print(f"Model checked after refresh: {model_state}", flush=True)
            proposal_status = proposal.get("status", {})
            require(proposal_status.get("observedGeneration") == proposal.get("metadata", {}).get("generation")
                    and any(item.get("type") == "ProposalReady" and item.get("status") == "True"
                            for item in proposal_status.get("conditions", []))
                    and proposal_status.get("optimizationResult", {}).get("dataToMoveMB", 0) > 0
                    and proposal_status.get("optimizationResult", {}).get("numReplicaMovements", 0) > 0
                    and proposal_status.get("sessionId"),
                    "Current positive ProposalReady session is absent; no approval sent")
            print(f"Ready to approve session {proposal_status['sessionId']} with "
                  f"{proposal_status['optimizationResult']['dataToMoveMB']} MB proposed movement.", flush=True)
            print("In another terminal with the dedicated kubeconfig, run:", flush=True)
            print("kubectl -n kafka annotate kafkarebalance add-broker-3 "
                  "strimzi.io/rebalance=approve --overwrite", flush=True)

            samples = []
            producer_started = False
            with samples_path.open("w", encoding="utf-8") as sample_log, \
                 producer_out.open("wb") as producer_stdout, producer_err.open("wb") as producer_stderr:
                approval_deadline = time.monotonic() + 300
                movement_deadline = approval_deadline + 900
                approval_seen = False
                pending_since = None
                while time.monotonic() < movement_deadline:
                    current = sample()
                    samples.append(current)
                    sample_log.write(json.dumps(current, ensure_ascii=False) + "\n")
                    sample_log.flush()
                    reader.collect()
                    require(not reader.errors, f"Consumer errors: {reader.errors}")
                    print(f"Sample {len(samples)}: Rebalancing={current['rebalancing']} "
                          f"Ready={current['ready']} moving_partitions={len(current['targets'])} "
                          f"consumed={reader.count}", flush=True)
                    current_types = {item.get("type") for item in current["conditions"]}
                    if not approval_seen and (current["rebalancing"] or "PendingProposal" in current_types):
                        approval_seen = True
                        movement_deadline = time.monotonic() + 900
                    require(approval_seen or time.monotonic() < approval_deadline,
                            "No approval transition was observed within 300s")
                    if "PendingProposal" in current_types and not producer_started:
                        pending_since = pending_since or time.monotonic()
                        require(time.monotonic() - pending_since < 30,
                                "Approval returned to PendingProposal without movement; recheck a new session")
                    else:
                        pending_since = None
                    if current["rebalancing"] and current["targets"] and not producer_started:
                        producer_command = ["kubectl", "-n", "kafka", "exec", "kafka-client", "--",
                                            "/opt/kafka/bin/kafka-verifiable-producer.sh",
                                            "--bootstrap-server", BOOTSTRAP, "--topic", "orders",
                                            "--max-messages", "30", "--throughput", "2", "--acks", "-1",
                                            "--value-prefix", "30", "--command-config",
                                            "/tmp/ch10-verifiable-producer.properties"]
                        producer = subprocess.Popen(producer_command, stdout=producer_stdout, stderr=producer_stderr)
                        producer_started = True
                        print("Started live 30-record producer after movement was visible.", flush=True)
                    if current["ready"] and producer_started:
                        break
                    time.sleep(2)
                require(producer_started, "No observable Adding/Removing movement during Rebalancing")
                require(samples and samples[-1]["ready"], "Rebalance did not become Ready within 900s")
                require(producer.wait(timeout=120) == 0, "Verifiable producer exited unsuccessfully")
            require(consumer.wait(timeout=120) == 0, "Verifiable consumer exited unsuccessfully")
            reader.collect()
            require(reader.shutdown and reader.count == 20030,
                    f"Consumer failed exact 20,030/shutdown check: count={reader.count} shutdown={reader.shutdown}")
            require(not reader.errors, f"Consumer errors: {reader.errors}")
            require(len(reader.pulse) == 30, f"Expected 30 live pulse records, got {len(reader.pulse)}")
            require({item["value"] for item in reader.pulse} == EXPECTED_VALUES,
                    "Live consumer pulse values are not exactly 30.0 through 30.29")
            producer_events = process_events(producer_out)
            require(len(producer_events) == 30 and {item["value"] for item in producer_events} == EXPECTED_VALUES,
                    "Producer ACK values are not exactly 30.0 through 30.29")
            require(len({event_key(item) for item in producer_events}) == 30,
                    "Producer ACK identities are duplicated")
            consumer_stderr_info = check_stderr(consumer_err, "Consumer")
            producer_stderr_info = check_stderr(producer_err, "Producer")
            require(offset_total() == 20030, "Expected exactly 20,030 end offsets")
            final_state = group_state(20030)
            require((final_state["current_total"], final_state["end_total"], final_state["lag_total"]) ==
                    (20030, 20030, 0), f"Consumer commit/lag mismatch: {final_state}")
            joins = verify_pairs(samples, producer_events, reader.pulse)
            summary = {"status": "PASS", "baseline": baseline_state, "final": final_state,
                       "sample_count": len(samples), "overlap_count": len(joins), "overlaps": joins,
                       "producer_acks": producer_events, "consumer_pulse_records": reader.pulse,
                       "consumer_raw": {"bytes": consumer_out.stat().st_size, "sha256": sha256(consumer_out),
                                        "record_data_count": reader.count},
                       "consumer_stderr": consumer_stderr_info,
                       "producer_raw": {"bytes": producer_out.stat().st_size, "sha256": sha256(producer_out)},
                       "producer_stderr": producer_stderr_info,
                       "samples_raw": {"bytes": samples_path.stat().st_size, "sha256": sha256(samples_path)}}
            (RESULTS / "summary.json").write_text(json.dumps(summary, indent=2, ensure_ascii=False) + "\n")
            print(f"Movement verified: {len(joins)} matched ACK/receive pairs in one stable movement window; "
                  "30/30 pulse records, 20,030 consumed and committed, lag zero.", flush=True)
        finally:
            for process in (producer, consumer):
                if process is not None and process.poll() is None:
                    process.terminate()
                    try:
                        process.wait(timeout=10)
                    except subprocess.TimeoutExpired:
                        process.kill()


if __name__ == "__main__":
    try:
        main()
    except (RuntimeError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as error:
        print(f"Movement verification failed: {error}", file=sys.stderr)
        print(f"Inspect retained local output in {RESULTS}; do not repeat the pulse in this cluster.", file=sys.stderr)
        sys.exit(1)
