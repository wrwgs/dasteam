# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The unprivileged side of the fan service: one request over its socket (`request`), and what the
queue worker does with it on each heartbeat (`FanLink`): it publishes the fans' state and applies
the setting the team wrote in the store (docs/fans.md, "From other machines")."""

from __future__ import annotations

import json
import os
import socket
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

from ..util import ServiceUnavailable, UnknownMethod, UsageError
from . import fand
from .install import START

SOCKET_ENV = "DASTEAM_FAN_SOCKET"  # the socket of a service whose config names another path
TIMEOUT_S = 5.0
HEARTBEAT_TIMEOUT_S = 1.0  # a heartbeat does not wait longer for a service that hangs
SETTING_READ_S = 10.0  # the store's setting is read at most this often; a change takes up to this long


class NotRunning(ServiceUnavailable):
    """Nothing listens on the fan service's socket."""


def default_socket() -> Path:
    return Path(os.environ.get(SOCKET_ENV) or fand.DEFAULT_SOCKET)


def format_points(points: list[list[float]]) -> str:
    """Points as `dasteam fans curve` takes them."""
    return " ".join(f"{t:g}:{d:g}" for t, d in points)


def request(path: Path, message: dict[str, Any], timeout: float = TIMEOUT_S) -> dict[str, Any]:
    """Send one request and return the answer. A refusal by the service is a `UsageError`."""
    try:
        if not os.path.lexists(path):
            raise FileNotFoundError
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as s:
            s.settimeout(timeout)
            s.connect(str(path))
            s.sendall(json.dumps(message).encode("utf-8") + b"\n")
            with s.makefile("rb") as f:
                line = f.readline()
    except (FileNotFoundError, ConnectionRefusedError):
        raise NotRunning(f"no fan service at {path}; start it with `{START}` (docs/fans.md)") from None
    except PermissionError:
        raise ServiceUnavailable(f"{path}: only root and the group in the service's config may use it") from None
    except OSError as e:
        raise ServiceUnavailable(f"{path}: {e}") from None
    try:
        answer = json.loads(line)
        ok = answer.pop("ok", False)
    except (ValueError, AttributeError):
        raise ServiceUnavailable(f"{path}: the fan service gave no answer") from None
    if not ok:
        raise UsageError(str(answer.get("error", "refused")))
    return answer


class FanLink:
    """The worker's link to its machine's fan service. `poll` is one heartbeat's part."""

    def __init__(self, socket_path: Path | None = None, config: Path = fand.DEFAULT_CONFIG, *,
                 log: Callable[[str], None] | None = None) -> None:
        self.socket = default_socket() if socket_path is None else socket_path
        self.config = config
        self.log = log or (lambda text: print(f"fans: {text}", file=sys.stderr, flush=True))
        self._down_since: float | None = None
        self._trouble: str | None = None  # the last one logged; a new one is logged once
        # By profile, the points last sent and what the service made of them (it clamps to its limits).
        self._sent: dict[str, tuple[list[list[float]], list[list[float]]]] = {}
        # The setting last read (None: there was none) and when; between reads it is what the heartbeats apply.
        self._setting: dict[str, Any] | None = None
        self._read_at: float | None = None

    def poll(self, now: float, setting: Callable[[], dict[str, Any] | None]) -> dict[str, Any] | None:
        """The `fans` block of the worker's state, after the store's `setting` (read only when the
        service controls fans, and at most every `SETTING_READ_S`; in between, the last one read holds,
        so a service that restarted still gets it) is applied where it differs from what the service
        reports:

        - None: this machine has no fan service;
        - `{"running": False, "since"}`: it has the service's config, and nothing listens;
        - `{"running": None, "error"}`: the service is there and gives no usable answer;
        - `{"running": True, ...}`: the service's status, with the profiles' names only, `wanted` (the
          setting's profile), `curves` (the points in effect of the profiles the setting has points
          for) and `refused` (why a part of the setting is not in effect)."""
        try:
            status = request(self.socket, {"cmd": "status"}, HEARTBEAT_TIMEOUT_S)
        except NotRunning:
            if not os.path.exists(self.config):
                self._down_since = None
                return None
            if self._down_since is None:
                self._down_since = now
            return {"running": False, "since": self._down_since}
        except (ServiceUnavailable, UsageError) as e:
            return self._failed(str(e))
        self._down_since = None
        try:
            want: dict[str, Any] = {}
            refused: list[str] = []
            if status["mode"] == "control":
                want = self._read(now, setting) or {}
                refused = self._apply(status, want)
            out = {
                "running": True,
                **{k: status[k] for k in ("mode", "profile", "temperature", "limits", "alerts", "last_event")},
                "profiles": list(status["profiles"]),
                "channels": [{k: ch[k] for k in ("name", "duty", "rpm", "mode", "floor", "hold_s")}
                             for ch in status["channels"]],
            }
            if want.get("profile"):
                out["wanted"] = want["profile"]
            curves = {p: status["profiles"][p] for p in want.get("curves") or {} if p in status["profiles"]}
            if curves:
                out["curves"] = curves
        except (KeyError, TypeError, AttributeError) as e:
            return self._failed(f"the fan service's answer is not understood ({type(e).__name__}: {e}); "
                                "install it again after an upgrade")
        except ServiceUnavailable as e:  # it went away between two requests
            return self._failed(str(e))
        if refused:
            out["refused"] = "; ".join(refused)
        self._note(out.get("refused"))
        return out

    def _read(self, now: float, setting: Callable[[], dict[str, Any] | None]) -> dict[str, Any] | None:
        """The store's setting as of the last read, read again when `SETTING_READ_S` has passed (or the
        clock went back). A read that fails leaves the last one and is tried again at the next heartbeat."""
        if self._read_at is not None and 0 <= now - self._read_at < SETTING_READ_S:
            return self._setting
        try:
            self._setting = setting()
        except UnknownMethod:  # a store server older than this worker, until its restart
            self._setting = None
        self._read_at = now
        return self._setting

    def _failed(self, error: str) -> dict[str, Any]:
        self._note(error)
        return {"running": None, "error": error}

    def _note(self, trouble: str | None) -> None:
        if trouble is not None and trouble != self._trouble:
            self.log(trouble)
        self._trouble = trouble

    def _apply(self, status: dict[str, Any], want: dict[str, Any]) -> list[str]:
        """Send what differs from `status`, which is updated; returns the service's refusals. The
        curves come first, so that a new profile starts on its new points."""
        refused = []
        for profile, points in sorted((want.get("curves") or {}).items()):
            now = status["profiles"].get(profile)
            if now is not None and (now == points or self._sent.get(profile) == (points, now)):
                continue
            try:
                got = request(self.socket, {"cmd": "curve", "profile": profile, "points": points}, HEARTBEAT_TIMEOUT_S)
            except UsageError as e:
                refused.append(f"curve {profile}: {e}")
                continue
            self._sent[profile] = (points, got["points"])
            status["profiles"][profile] = got["points"]
            self.log(f"curve {profile} {format_points(got['points'])}")
        profile = want.get("profile")
        if profile and profile != status["profile"]:
            try:
                got = request(self.socket, {"cmd": "profile", "name": profile}, HEARTBEAT_TIMEOUT_S)
            except UsageError as e:
                refused.append(f"profile {profile}: {e}")
            else:
                self.log(f"profile {status['profile']} -> {got['profile']}")
                status["profile"] = got["profile"]
        return refused


def duties(fans: dict[str, Any] | None) -> dict[str, float]:
    """The duty of each channel that has one, from a `fans` block: the history's sample."""
    channels = (fans or {}).get("channels") or []
    return {ch["name"]: ch["duty"] for ch in channels if ch["duty"] is not None}
