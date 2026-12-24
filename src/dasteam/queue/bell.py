# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A wake-up between the dispatcher and the worker of its own host, which both use the store's
database directly: a store server's events (`RemoteStore.stream_events`), by which the dispatcher and
a remote worker wake each other, tell them nothing. A `Bell` is a Unix datagram socket in the
state directory. It carries nothing: what changed is in the store before it rings. Where it cannot be
had (a filesystem without sockets, too long a path) or nobody listens, the heartbeats find the change."""

from __future__ import annotations

import os
import socket
from pathlib import Path


def dispatcher_bell(home: Path, queue_name: str) -> Path:
    """The bell a worker rings when it has published new receipts."""
    return Path(home) / f"dispatcher-{queue_name}.bell"


def worker_bell(home: Path, queue_name: str, worker: str) -> Path:
    """The bell the dispatcher rings when it has written worker `worker`'s command."""
    return Path(home) / f"worker-{queue_name}-{worker}.bell"


class Bell:
    """The listening end at `path`, of the one process that holds its owner's lock (a socket left
    there by an earlier one is replaced). `fileno` is None where there can be none."""

    def __init__(self, path: Path) -> None:
        self.path = path
        self._sock: socket.socket | None = None
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            sock.setblocking(False)
            path.unlink(missing_ok=True)
            sock.bind(str(path))
            os.chmod(path, 0o600)
        except OSError:
            sock.close()
            return
        self._sock = sock

    def fileno(self) -> int | None:
        return None if self._sock is None else self._sock.fileno()

    def silence(self) -> None:
        """Take every ring so far: the caller looks at the store next."""
        try:
            while self._sock is not None:
                self._sock.recv(16)
        except OSError:
            pass

    def close(self) -> None:
        if self._sock is not None:
            self._sock.close()
            self._sock = None
            self.path.unlink(missing_ok=True)


def ring(path: Path) -> None:
    """Wake who listens at `path`, if anyone does; never waits and never fails."""
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
        try:
            sock.setblocking(False)
            sock.sendto(b"w", str(path))
        except OSError:
            pass  # nobody listens, or enough rings wait there already
