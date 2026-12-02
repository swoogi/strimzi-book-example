#!/usr/bin/env python3
"""Check that the chapter's fixed host ports are unused before setup."""

from __future__ import annotations

import argparse
import socket
import sys


PORTS = (19092, 19093, 19094, 19993, 19994)


def check_free() -> int:
    sockets: list[socket.socket] = []
    try:
        for port in PORTS:
            listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
            listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 0)
            listener.bind(("127.0.0.1", port))
            sockets.append(listener)
    except OSError as error:
        print(f"Required host port is unavailable: 127.0.0.1:{port}: {error}", file=sys.stderr)
        return 1
    finally:
        for listener in sockets:
            listener.close()
    print("Host ports are free: 19092, 19093, 19094, 19993, 19994")
    return 0


def check_closed(ports: list[int]) -> int:
    for port in ports:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as connection:
            connection.settimeout(1)
            result = connection.connect_ex(("127.0.0.1", port))
        if result == 0:
            print(f"Expected an unmapped port, but a service accepted 127.0.0.1:{port}", file=sys.stderr)
            return 1
        print(f"Unmapped host port is closed: 127.0.0.1:{port} (connect_ex={result})")
    return 0


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("mode", choices=("free", "closed"), nargs="?", default="free")
    parser.add_argument("ports", nargs="*", type=int)
    args = parser.parse_args()
    if args.mode == "free":
        return check_free()
    if not args.ports:
        parser.error("closed requires at least one port")
    return check_closed(args.ports)


if __name__ == "__main__":
    raise SystemExit(main())
