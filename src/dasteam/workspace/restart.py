# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`scripts/restart-store-container`: restart the container of a store server without leaving its
published port connected to itself (docs/operations.md, "Restarting a store container").

A VM-based Docker host forwards the published port of the container. After a restart that is over
before the old forward is gone, the new one can take the published address as its target instead of
the container's: each connection then opens the next one to the same listener until the host has no
ports left. So: stop, wait until the address refuses connections, start, and check that the server
answers and the sockets do not grow; else do it again."""

from __future__ import annotations

import argparse
import socket
import sys
import time
import urllib.parse
from collections.abc import Sequence
from pathlib import Path

from ..config import load_config
from ..daemon.portwatch import store_port
from ..platform import ports
from ..store.client import RemoteStore
from ..util import UsageError
from .docker import docker

CLOSE_S = 30.0  # for the published address to refuse connections after the stop
ANSWER_S = 30.0  # for the server to answer after the start
SETTLE_S = 5.0  # watched for growth after it answers
GROWTH = 100  # sockets within SETTLE_S: a loop (a store's normal traffic opens and closes them)
ATTEMPTS = 3
POLL_S = 0.25


def accepts(host: str, port: int) -> bool | None:
    """Whether the address takes connections; None when this host cannot tell (no ports left, a timeout)."""
    try:
        with socket.create_connection((host, port), timeout=2.0):
            return True
    except ConnectionRefusedError:
        return False
    except OSError:
        return None


def answers(store: RemoteStore) -> bool:
    try:
        store.health(timeout=2.0)
        return True
    except (OSError, RuntimeError):
        return False


def healthy(store: RemoteStore, port: int) -> str | None:
    """Why the restarted server is not reached properly; None when it is."""
    deadline = time.monotonic() + ANSWER_S
    while not answers(store):
        if time.monotonic() > deadline:
            return f"no answer within {ANSWER_S:g} s"
        time.sleep(POLL_S)
    before = ports.client_sockets(port)
    time.sleep(SETTLE_S)
    after = ports.client_sockets(port)
    if before is not None and after is not None and after - before > GROWTH:
        return f"the sockets to port {port} grew from {before} to {after} in {SETTLE_S:g} s"
    return None if answers(store) else "it stopped answering"


def restart(name: str, store: RemoteStore) -> int:
    port = store_port(store.url)
    if port is None:
        raise UsageError(f"not a TCP address of a store server: {store.url}")
    host = urllib.parse.urlparse(store.url).hostname or "127.0.0.1"
    for attempt in range(1, ATTEMPTS + 1):
        docker("stop", name)
        deadline = time.monotonic() + CLOSE_S
        while (taken := accepts(host, port)) is not False:
            if time.monotonic() > deadline:
                if taken is None:
                    break  # the check after the start decides
                docker("start", name)
                raise UsageError(f"{host}:{port} still accepts connections {CLOSE_S:g} s after the stop of {name}: "
                                 "is it another container's? Started it again")
            time.sleep(POLL_S)
        docker("start", name)
        why = healthy(store, port)
        if why is None:
            print(f"restarted {name}: {store.url} answers")
            return 0
        print(f"attempt {attempt} of {ATTEMPTS}: {why}", file=sys.stderr, flush=True)
    return 1


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="restart-store-container", description="Restart a store server's container safely.")
    p.add_argument("name", help="the container")
    p.add_argument("--home", help="override DASTEAM_HOME")
    p.add_argument("--url", help="the server as this host reaches it (default: the configured url)")
    a = p.parse_args(argv)
    try:
        config = load_config(home=Path(a.home) if a.home else None, url=a.url)
        return restart(a.name, RemoteStore(config, config.url or ""))
    except UsageError as e:
        print(f"restart-store-container: {e}", file=sys.stderr)
        return 64
