#!/usr/bin/env python3
"""Exercise a TLS and SCRAM Kafka client on the reader's host."""

from __future__ import annotations

import argparse
import base64
import json
import logging
import os
import platform
import re
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

import kafka
from kafka import KafkaAdminClient, KafkaConsumer, KafkaProducer
from kafka.errors import KafkaTimeoutError


LAB_DIR = Path(__file__).resolve().parent
STATE_DIR = LAB_DIR / ".host-client-state"
STATE_MARKER = "strimzi-book ch06 managed host credentials"
KUBECONFIG = LAB_DIR / ".kubeconfig"
CONTEXT = "kind-strimzi-ch06-users-security"
TOPIC = "orders"
BOOTSTRAP = "localhost:19095"
BROKER = "localhost:19096"


class CapturedErrors(logging.Handler):
    """Retain client error messages for a precise expected-failure decision."""

    def __init__(self) -> None:
        super().__init__(logging.WARNING)
        self.lines: list[str] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.lines.append(record.getMessage())


def read_secret_key(secret_name: str, key: str) -> bytes:
    result = subprocess.run(
        [
            "kubectl", "--kubeconfig", str(KUBECONFIG), "--context", CONTEXT,
            "-n", "kafka", "get", "secret", secret_name, "-o", "json",
        ],
        check=True,
        capture_output=True,
        text=True,
    )
    encoded = json.loads(result.stdout)["data"][key]
    return base64.b64decode(encoded, validate=True)


def write_private_file(path: Path, content: bytes) -> None:
    descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(descriptor, "wb") as output:
            output.write(content)
    except BaseException:
        path.unlink(missing_ok=True)
        raise


def install_credentials() -> None:
    if STATE_DIR.exists() or STATE_DIR.is_symlink():
        raise RuntimeError("Host credential directory already exists; use the lab cleanup first")
    if not KUBECONFIG.is_file() or KUBECONFIG.is_symlink():
        raise RuntimeError("The chapter kubeconfig is missing or unsafe")
    old_umask = os.umask(0o077)
    try:
        STATE_DIR.mkdir(mode=0o700)
        write_private_file(STATE_DIR / ".ch06-managed", STATE_MARKER.encode("ascii"))
        for filename, secret_name, key in (
            ("cluster-ca.crt", "commerce-kafka-cluster-ca-cert", "ca.crt"),
            ("wrong-ca.crt", "delivery-reader", "ca.crt"),
            ("writer-password", "order-writer", "password"),
            ("reader-password", "host-reader", "password"),
        ):
            write_private_file(STATE_DIR / filename, read_secret_key(secret_name, key))
    finally:
        os.umask(old_umask)
    print("Host trust and SCRAM files created with mode 0600; values are not displayed.")


def require_state() -> None:
    if STATE_DIR.is_symlink() or not STATE_DIR.is_dir():
        raise RuntimeError("The chapter-owned host credential directory is missing or unsafe")
    marker = STATE_DIR / ".ch06-managed"
    if marker.is_symlink() or marker.read_text(encoding="ascii") != STATE_MARKER:
        raise RuntimeError("The host credential directory has no valid ownership marker")
    if STATE_DIR.stat().st_mode & 0o077:
        raise RuntimeError("Host credential directory is not private (expected mode 0700)")


def client_config(user: str, *, wrong_trust: bool = False,
                  wrong_password: bool = False, wrong_hostname: bool = False) -> dict:
    require_state()
    password_path = STATE_DIR / f"{user}-password"
    if not password_path.is_file() or password_path.is_symlink():
        raise RuntimeError("The selected SCRAM password file is missing or unsafe")
    password = password_path.read_text(encoding="utf-8")
    if wrong_password:
        password = "deliberately-wrong"
    cafile = STATE_DIR / ("wrong-ca.crt" if wrong_trust else "cluster-ca.crt")
    return {
        "bootstrap_servers": "127.0.0.1:19095" if wrong_hostname else BOOTSTRAP,
        "security_protocol": "SASL_SSL",
        "ssl_cafile": str(cafile),
        "ssl_check_hostname": True,
        "sasl_mechanism": "SCRAM-SHA-512",
        "sasl_plain_username": "order-writer" if user == "writer" else "host-reader",
        "sasl_plain_password": password,
        "api_version": (4, 3),
        "bootstrap_timeout_ms": 10_000,
        "request_timeout_ms": 8_000,
    }


def metadata() -> None:
    client = KafkaAdminClient(client_id="ch06-host-metadata", **client_config("reader"))
    try:
        details = client.describe_cluster()
    finally:
        client.close()
    brokers = details.get("brokers", [])
    actual = sorted(
        f"{broker.get('broker_id', broker.get('node_id'))}={broker['host']}:{broker['port']}"
        for broker in brokers
    )
    print(f"Authenticated bootstrap: {BOOTSTRAP}")
    print("Broker addresses returned by Kafka: " + ", ".join(actual))
    if actual != [f"0={BROKER}"]:
        raise RuntimeError(f"Unexpected broker metadata: {actual}")


def read_record(path: Path) -> bytes:
    lines = [line for line in path.read_text(encoding="utf-8").splitlines() if line]
    if len(lines) != 1:
        raise ValueError(f"Expected exactly one nonempty record in {path}")
    return lines[0].encode("utf-8")


def produce(path: Path, *, user: str = "writer", wrong_trust: bool = False,
            wrong_password: bool = False, wrong_hostname: bool = False) -> None:
    value = read_record(path)
    is_writer = user == "writer"
    producer = KafkaProducer(
        client_id="ch06-host-producer",
        acks="all",
        retries=1 if is_writer else 0,
        enable_idempotence=is_writer,
        max_block_ms=10_000,
        delivery_timeout_ms=15_000,
        **client_config(user, wrong_trust=wrong_trust,
                        wrong_password=wrong_password, wrong_hostname=wrong_hostname),
    )
    try:
        delivery = producer.send(TOPIC, value=value).get(timeout=15)
        producer.flush(timeout=15)
    finally:
        producer.close(timeout=5)
    print(f"Host write acknowledged: topic={TOPIC} partition={delivery.partition} "
          f"offset={delivery.offset} value={value.decode('utf-8')}")


def consume(path: Path, expected_offset: int) -> None:
    expected = read_record(path)
    consumer = KafkaConsumer(
        TOPIC,
        client_id="ch06-host-consumer",
        group_id="host-delivery",
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        **client_config("reader"),
    )
    found = False
    try:
        deadline = time.monotonic() + 20
        while time.monotonic() < deadline and not found:
            for messages in consumer.poll(timeout_ms=1_000).values():
                for message in messages:
                    if message.offset == expected_offset:
                        if message.value != expected:
                            raise RuntimeError("Host read value does not match the input record")
                        found = True
                        break
        if not found:
            raise RuntimeError(f"Host group did not read {TOPIC}-0 at offset {expected_offset}")
        consumer.commit()
    finally:
        consumer.close(timeout_ms=5_000)
    print(f"Host group read verified: group=host-delivery topic={TOPIC} "
          f"offset={expected_offset} value={expected.decode('utf-8')}")


def rejected_produce(mode: str, path: Path) -> None:
    expected = {
        "wrong-trust": r"CERTIFICATE_VERIFY_FAILED|certificate verify failed|self-signed|unable to get local issuer",
        "wrong-hostname": r"IP address mismatch|hostname mismatch|doesn't match (?:either of )?['\"]?127\.0\.0\.1",
        "wrong-password": r"SaslAuthenticationFailed|SaslAuthenticationException|invalid credentials|Invalid username or password",
        "denied-write": r"TopicAuthorizationFailed|TopicAuthorizationException|Not authorized to access topics",
    }[mode]
    captured = CapturedErrors()
    logger = logging.getLogger("kafka")
    logger.addHandler(captured)
    prior_level = logger.level
    logger.setLevel(logging.WARNING)
    kwargs = {
        "user": "reader" if mode == "denied-write" else "writer",
        "wrong_trust": mode == "wrong-trust",
        "wrong_password": mode == "wrong-password",
        "wrong_hostname": mode == "wrong-hostname",
    }
    started_at = datetime.now(timezone.utc)
    try:
        try:
            produce(path, **kwargs)
        except Exception as error:
            ended_at = datetime.now(timezone.utc)
            detail = f"{type(error).__name__}: {error} " + " ".join(captured.lines)
            match = re.search(expected, detail, re.IGNORECASE)
            cause = match.group(0) if match else None
            if mode == "wrong-password" and isinstance(error, KafkaTimeoutError):
                result = subprocess.run(
                    ["kubectl", "--kubeconfig", str(KUBECONFIG), "--context", CONTEXT,
                     "-n", "kafka", "logs", "pod/commerce-kafka-brokers-0",
                     "--timestamps=true", f"--since-time={started_at.isoformat()}"],
                    check=True, capture_output=True, text=True,
                )
                matching_lines = []
                for line in result.stdout.splitlines():
                    timestamp = line.split(" ", 1)[0]
                    try:
                        event_at = datetime.fromisoformat(timestamp[:26]).replace(tzinfo=timezone.utc)
                    except ValueError:
                        continue
                    if started_at <= event_at <= ended_at and re.search(
                        r"HOSTTLS-9095.*Failed authentication.*invalid credentials "
                        r"with SASL mechanism SCRAM-SHA-512", line,
                    ):
                        matching_lines.append(line)
                if matching_lines:
                    cause = "broker rejected SCRAM-SHA-512 invalid credentials"
            if cause is None:
                raise RuntimeError(f"Rejected write had the wrong cause: {type(error).__name__}") from error
            print(f"Rejected host write verified: mode={mode}; "
                  f"cause={cause}; record not acknowledged")
            return
        raise RuntimeError(f"The {mode} host write unexpectedly succeeded")
    finally:
        logger.removeHandler(captured)
        logger.setLevel(prior_level)


def main() -> None:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("runtime")
    subparsers.add_parser("install-credentials")
    subparsers.add_parser("metadata")
    produce_parser = subparsers.add_parser("produce")
    produce_parser.add_argument("file", type=Path)
    consume_parser = subparsers.add_parser("consume")
    consume_parser.add_argument("file", type=Path)
    consume_parser.add_argument("offset", type=int)
    reject_parser = subparsers.add_parser("reject")
    reject_parser.add_argument("mode", choices=("wrong-trust", "wrong-hostname",
                                                "wrong-password", "denied-write"))
    reject_parser.add_argument("file", type=Path)
    args = parser.parse_args()
    if args.command == "runtime":
        print(f"Host Python {platform.python_version()}; kafka-python {kafka.__version__}")
    elif args.command == "install-credentials":
        install_credentials()
    elif args.command == "metadata":
        metadata()
    elif args.command == "produce":
        produce(args.file)
    elif args.command == "consume":
        consume(args.file, args.offset)
    elif args.command == "reject":
        rejected_produce(args.mode, args.file)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(f"{type(exc).__name__}: {exc}", file=sys.stderr)
        sys.exit(1)
