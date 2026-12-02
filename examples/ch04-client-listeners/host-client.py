#!/usr/bin/env python3
"""Run the chapter 4 Kafka client directly on the reader's host."""

from __future__ import annotations

import argparse
import logging
import platform
import socket
import struct
import sys
import time
from pathlib import Path

import kafka
from kafka import KafkaConsumer, KafkaProducer, TopicPartition


BOOTSTRAP = "127.0.0.1:19092"
TOPIC = "orders"
PARTITION = 0


class ConciseLogHandler(logging.StreamHandler):
    """Preserve each distinct client warning or error without repeated tracebacks."""

    def __init__(self) -> None:
        super().__init__(sys.stderr)
        self.seen: set[tuple[int, str, str]] = set()
        self.setFormatter(logging.Formatter("%(levelname)s %(name)s: %(message)s"))

    def emit(self, record: logging.LogRecord) -> None:
        key = (record.levelno, record.name, record.getMessage())
        if key in self.seen:
            return
        self.seen.add(key)
        super().emit(record)


def configure_logging() -> None:
    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(ConciseLogHandler())
    root.setLevel(logging.WARNING)


def read_records(path: Path) -> list[str]:
    records = [line for line in path.read_text(encoding="utf-8").splitlines() if line]
    if not records:
        raise ValueError(f"Input file has no records: {path}")
    return records


def tcp_probe() -> None:
    with socket.create_connection(("127.0.0.1", 19092), timeout=3) as connection:
        local_host, local_port = connection.getsockname()
        peer_host, peer_port = connection.getpeername()
        print(
            "TCP bootstrap probe: "
            f"local={local_host}:{local_port} peer={peer_host}:{peer_port}"
        )


def receive_exact(connection: socket.socket, size: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < size:
        chunk = connection.recv(size - len(chunks))
        if not chunk:
            raise ConnectionError("Kafka closed the socket before the response was complete")
        chunks.extend(chunk)
    return bytes(chunks)


class ResponseReader:
    def __init__(self, payload: bytes):
        self.payload = payload
        self.position = 0

    def read(self, size: int) -> bytes:
        end = self.position + size
        if size < 0 or end > len(self.payload):
            raise ValueError("Truncated Kafka MetadataResponse")
        value = self.payload[self.position:end]
        self.position = end
        return value

    def int16(self) -> int:
        return struct.unpack(">h", self.read(2))[0]

    def int32(self) -> int:
        return struct.unpack(">i", self.read(4))[0]

    def string(self) -> str:
        size = self.int16()
        if size < 0:
            raise ValueError("Unexpected null string in broker metadata")
        return self.read(size).decode("utf-8")


def describe_metadata(expected: str | None) -> None:
    correlation_id = 404
    client_id = b"ch04-host-metadata"
    request = (
        struct.pack(">hhi", 3, 0, correlation_id)
        + struct.pack(">h", len(client_id))
        + client_id
        + struct.pack(">i", 0)
    )
    with socket.create_connection(("127.0.0.1", 19092), timeout=5) as connection:
        connection.settimeout(10)
        local_host, local_port = connection.getsockname()
        peer_host, peer_port = connection.getpeername()
        connection.sendall(struct.pack(">i", len(request)) + request)
        response_size = struct.unpack(">i", receive_exact(connection, 4))[0]
        if response_size < 8 or response_size > 10_000_000:
            raise ValueError(f"Invalid Kafka response size: {response_size}")
        response = ResponseReader(receive_exact(connection, response_size))
    response_correlation = response.int32()
    if response_correlation != correlation_id:
        raise ValueError(
            f"Unexpected Kafka correlation ID: {response_correlation}"
        )
    broker_count = response.int32()
    if broker_count < 1 or broker_count > 100:
        raise ValueError(f"Invalid broker count: {broker_count}")
    brokers = []
    for _ in range(broker_count):
        brokers.append((response.int32(), response.string(), response.int32()))
    print(
        "Kafka MetadataResponse v0 through bootstrap: "
        f"local={local_host}:{local_port} peer={peer_host}:{peer_port} "
        f"correlation={response_correlation}"
    )
    print("Broker metadata returned through bootstrap:")
    actual = []
    for node_id, host, port in sorted(brokers):
        endpoint = f"{node_id}={host}:{port}"
        actual.append(endpoint)
        print(endpoint)
    if expected is not None:
        wanted = sorted(expected.split(","))
        if sorted(actual) != wanted:
            raise RuntimeError(
                f"Unexpected broker metadata: expected {wanted}, received {sorted(actual)}"
            )
        print(f"Metadata matches expected endpoints: {','.join(wanted)}")


def make_consumer() -> KafkaConsumer:
    return KafkaConsumer(
        bootstrap_servers=BOOTSTRAP,
        client_id="ch04-host-consumer",
        group_id=None,
        enable_auto_commit=False,
        auto_offset_reset="none",
        api_version=None,
        bootstrap_timeout_ms=10_000,
        request_timeout_ms=10_000,
    )


def end_offset() -> int:
    consumer = make_consumer()
    partition = TopicPartition(TOPIC, PARTITION)
    try:
        offsets = consumer.end_offsets([partition], timeout_ms=10_000)
        value = offsets.get(partition)
        if value is None:
            raise RuntimeError("Kafka returned no end offset for orders-0")
        print(f"Host end offset: {TOPIC}:{PARTITION}:{value}")
        return int(value)
    finally:
        consumer.close(timeout_ms=5_000)


def produce(path: Path) -> None:
    records = read_records(path)
    producer = KafkaProducer(
        bootstrap_servers=BOOTSTRAP,
        client_id="ch04-host-producer",
        acks="all",
        retries=0,
        enable_idempotence=False,
        api_version=None,
        bootstrap_timeout_ms=10_000,
        request_timeout_ms=5_000,
        max_block_ms=10_000,
        delivery_timeout_ms=15_000,
    )
    metadata = []
    try:
        for record in records:
            result = producer.send(TOPIC, value=record.encode("utf-8")).get(timeout=15)
            metadata.append((result.partition, result.offset, record))
        producer.flush(timeout=15)
    finally:
        producer.close(timeout=5)
    if len(metadata) != len(records):
        raise RuntimeError("Not all records received delivery metadata")
    print(f"Host producer delivered {len(metadata)} records with acks=all:")
    for partition, offset, record in metadata:
        print(f"partition={partition} offset={offset} value={record}")


def consume(path: Path, offset: int) -> None:
    expected = read_records(path)
    consumer = make_consumer()
    partition = TopicPartition(TOPIC, PARTITION)
    received: list[str] = []
    try:
        consumer.assign([partition])
        consumer.seek(partition, offset)
        deadline = time.monotonic() + 15
        while len(received) < len(expected) and time.monotonic() < deadline:
            remaining = len(expected) - len(received)
            batches = consumer.poll(timeout_ms=1_000, max_records=remaining)
            for messages in batches.values():
                for message in messages:
                    received.append(message.value.decode("utf-8"))
        if received != expected:
            raise RuntimeError(
                f"Record mismatch at offset {offset}: expected {expected}, received {received}"
            )
    finally:
        consumer.close(timeout_ms=5_000)
    print(f"Host consumer verified {len(received)} records from offset {offset}:")
    for record in received:
        print(record)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser()
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("runtime")
    subparsers.add_parser("probe")
    metadata = subparsers.add_parser("metadata")
    metadata.add_argument("--expect")
    produce_parser = subparsers.add_parser("produce")
    produce_parser.add_argument("file", type=Path)
    consume_parser = subparsers.add_parser("consume")
    consume_parser.add_argument("file", type=Path)
    consume_parser.add_argument("offset", type=int)
    subparsers.add_parser("end-offset")
    return parser.parse_args()


def main() -> int:
    configure_logging()
    args = parse_args()
    print(
        f"Host runtime: {platform.system()} {platform.machine()}, "
        f"Python {platform.python_version()}, kafka-python {kafka.__version__}"
    )
    try:
        if args.command == "runtime":
            return 0
        if args.command == "probe":
            tcp_probe()
        elif args.command == "metadata":
            describe_metadata(args.expect)
        elif args.command == "produce":
            produce(args.file)
        elif args.command == "consume":
            consume(args.file, args.offset)
        elif args.command == "end-offset":
            end_offset()
        return 0
    except Exception as error:
        print(f"Host Kafka client failed: {type(error).__name__}: {error}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
