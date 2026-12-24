# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The liveness of a terminal's links (docs/managed.md): the dashboard's relay pings both legs, the
page's and the bridge's, sends the page a heartbeat, and ends both when either falls silent (a
half-open link after a sleep or a network change), so neither side waits on a dead link."""

from __future__ import annotations

import socket
import threading
import time
import unittest
from typing import Any

from dasteam.managed import websocket
from dasteam.managed.websocket import WebSocket


class Link:
    """A connected pair of ends over a socket pair: `here` (the relay's) and `there` (its peer)."""

    def __init__(self, here_client: bool) -> None:
        self.socks = socket.socketpair()
        self.files: list[Any] = []

        def end(sock: socket.socket, client: bool) -> WebSocket:
            rfile = sock.makefile("rb")
            self.files.append(rfile)
            return WebSocket(rfile, websocket._SocketWriter(sock), client=client, sock=sock)

        self.here = end(self.socks[0], here_client)
        self.there = end(self.socks[1], not here_client)

    def answer(self) -> list[tuple[int, bytes]]:
        """The peer reads (and so answers pings) in a thread, until its end closes; what it got."""
        got: list[tuple[int, bytes]] = []

        def run() -> None:
            while (m := self.there.recv()) is not None:
                got.append(m)
        self.reader = threading.Thread(target=run, daemon=True)
        self.reader.start()
        return got

    def free(self) -> None:
        for f in self.files:
            f.close()
        for s in self.socks:
            s.close()


class TestRelayLiveness(unittest.TestCase):
    INTERVAL, SILENT = 0.1, 1.0

    def setUp(self) -> None:
        self.page = Link(here_client=False)    # the dashboard is the page's server
        self.bridge = Link(here_client=True)   # and the bridge's client
        self.done = threading.Event()
        self.error: list[BaseException] = []

        def run() -> None:
            try:
                websocket.relay(self.page.here, self.bridge.here, beat=websocket.HEARTBEAT,
                                interval=self.INTERVAL, silent=self.SILENT)
            except BaseException as e:  # noqa: BLE001 (reported by the test)
                self.error.append(e)
            self.done.set()
        self.relay = threading.Thread(target=run, daemon=True)

    def tearDown(self) -> None:
        for link in (self.page, self.bridge):
            link.here.shutdown()
            link.there.shutdown()
        self.relay.join(5)
        for link in (self.page, self.bridge):
            if hasattr(link, "reader"):
                link.reader.join(5)
            link.free()

    def ended(self, within: float) -> bool:
        return self.done.wait(within) and not self.error

    def test_a_silent_page_ends_both_legs(self) -> None:
        # The page's leg is half-open: nothing comes back, not even a pong. The relay ends, and the
        # bridge's leg is closed, so its tmux client detaches.
        to_bridge = self.bridge.answer()
        self.relay.start()
        self.assertTrue(self.ended(5), self.error)
        self.bridge.reader.join(5)
        self.assertFalse(self.bridge.reader.is_alive())  # the bridge saw the close
        self.assertEqual(to_bridge, [])

    def test_a_silent_bridge_ends_both_legs(self) -> None:
        to_page = self.page.answer()
        self.relay.start()
        self.assertTrue(self.ended(5), self.error)
        self.page.reader.join(5)
        self.assertFalse(self.page.reader.is_alive())  # the page saw the close: it reattaches
        self.assertIn((websocket.OP_TEXT, websocket.HEARTBEAT.encode()), to_page)

    def test_live_legs_stay_and_the_page_hears_the_heartbeat(self) -> None:
        to_page, to_bridge = self.page.answer(), self.bridge.answer()
        self.relay.start()
        self.assertFalse(self.done.wait(4 * self.SILENT), self.error)  # a quiet terminal is not a dead link
        self.bridge.there.send_binary(b"output")
        self.page.there.send_binary(b"keys")
        deadline = time.monotonic() + 5
        while ((websocket.OP_BINARY, b"output") not in to_page or (websocket.OP_BINARY, b"keys") not in to_bridge) \
                and time.monotonic() < deadline:
            time.sleep(0.01)
        self.assertIn((websocket.OP_BINARY, b"output"), to_page)
        self.assertIn((websocket.OP_BINARY, b"keys"), to_bridge)
        self.assertGreaterEqual(to_page.count((websocket.OP_TEXT, websocket.HEARTBEAT.encode())), 3)
        self.assertNotIn(websocket.OP_TEXT, [op for op, _ in to_bridge])  # the bridge gets no heartbeat
        self.page.there.close()  # the page closes: both end
        self.assertTrue(self.ended(5), self.error)


if __name__ == "__main__":
    unittest.main()
