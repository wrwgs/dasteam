# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The models the Add member form suggests for a CLI, an LLM gateway and an execution host, and the
full name of a short one given to an add (`resolve_model`).

Three sources, merged without duplicates in this order:

1. live: what the CLI, or the gateway, answers now (`live_models`). Without a gateway it is the
   CLI adapter's `models_query` (None: the CLI has none); with one it is the command configured as
   `[managed.gateways.<name>] models_command`. On an execution host the same query runs there
   (`ssh HOST dasteam managed models`). A query is bounded, fails to an empty list, and its answer
   is kept for an hour per (cli, gateway, host) in this process.
2. seen: the models sessions of the CLI ran on (`LocalStore.seen_models`), newest first: those of
   managed members with the chosen gateway, or of sessions without one when none is chosen.
3. levels: the model names of the `[levels]` table, short names as configured.

The form's field stays free text: an add resolves a short name against the live list, and passes a
name the list does not know as it is. An answer carries only model
names, levels, sources and times: no command, address, credential or environment.
"""

from __future__ import annotations

import json
import os
import shlex
import subprocess
import threading
import time
from collections.abc import Callable
from typing import Any

from ..adapters.launch import MANAGED_CLIS, PROXIES, adapter
from ..levels import LevelTable, has_part
from ..util import UsageError

# What one live query may take on its host, and over ssh on an execution host (its connection included).
QUERY_TIMEOUT_S = 3.0
SSH_QUERY_TIMEOUT_S = 10.0
SSH_QUERY_OPTIONS = ("BatchMode=yes", "NumberOfPasswordPrompts=0", "ConnectTimeout=5")
# How long an answer is kept, and an empty or failed one: a failure must not hide the list for an hour.
CACHE_S = 3600.0
EMPTY_CACHE_S = 60.0
# What a query may answer: bytes read, names kept, and the length of one name.
OUTPUT_MAX_BYTES = 1 << 18
LIVE_MAX = 200
SEEN_MAX = 30
NAME_MAX = 200
# The variables a gateway's `models_command` is told the request by.
ENV_CLI = "DASTEAM_MODELS_CLI"
ENV_GATEWAY = "DASTEAM_MODELS_GATEWAY"


def clean_names(names: Any) -> list[str]:
    """Model names out of a query's answer: non-empty strings without control characters, each once,
    in order, bounded in length and number. Anything else in the answer is dropped."""
    out: list[str] = []
    for n in names if isinstance(names, list) else []:
        if isinstance(n, dict):  # an entry of an OpenAI-style list: {"id": ...}
            n = n.get("id")
        if not isinstance(n, str):
            continue
        n = n.strip()
        if n and len(n) <= NAME_MAX and n.isprintable() and n not in out:
            out.append(n)
            if len(out) >= LIVE_MAX:
                break
    return out


def parse_names(text: str) -> list[str]:
    """What a `models_command` printed: a JSON list of names (or of objects with an `id`, or an
    object whose `data` or `models` is such a list), else one name per line."""
    text = text.strip()
    if text[:1] in ("[", "{"):
        try:
            doc = json.loads(text)
        except ValueError:
            return []
        if isinstance(doc, dict):
            doc = doc.get("data") if isinstance(doc.get("data"), list) else doc.get("models")
        return clean_names(doc)
    return clean_names(text.splitlines())


def gateway_command(managed: dict[str, Any], gateway: str) -> list[str] | None:
    """The argv of `[managed.gateways.<gateway>] models_command` (a string split as a shell splits
    it, or a list of strings); None when there is none or it is neither."""
    gateways = managed.get("gateways")
    entry = gateways.get(gateway) if isinstance(gateways, dict) else None
    command = entry.get("models_command") if isinstance(entry, dict) else None
    if isinstance(command, str):
        try:
            command = shlex.split(command)
        except ValueError:
            return None
    if isinstance(command, list) and command and all(isinstance(a, str) and a for a in command):
        return [os.path.expanduser(command[0]), *command[1:]]
    return None


def _run(argv: list[str], timeout_s: float, env: dict[str, str] | None = None) -> str | None:
    """The output of `argv` run without input within `timeout_s`; None when it cannot run, fails,
    is killed at the limit or prints more than `OUTPUT_MAX_BYTES`."""
    try:
        proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL,
                                env=env)
    except OSError:
        return None
    fired = threading.Event()
    timer = threading.Timer(timeout_s, lambda: (fired.set(), proc.kill()))
    timer.start()
    try:
        assert proc.stdout is not None
        out = proc.stdout.read(OUTPUT_MAX_BYTES + 1)
        if len(out) > OUTPUT_MAX_BYTES:
            proc.kill()
        rc = proc.wait()
    finally:
        timer.cancel()
        if proc.stdout is not None:
            proc.stdout.close()
    if fired.is_set() or rc != 0 or len(out) > OUTPUT_MAX_BYTES:
        return None
    return out.decode("utf-8", "replace")


def check_request(cli: Any, proxy: Any) -> tuple[str, str | None]:
    """`cli` and `proxy` of a request as the adapters know them; a UsageError names what is wrong."""
    if not isinstance(cli, str) or cli not in MANAGED_CLIS:
        raise UsageError(f"cli is one of {', '.join(MANAGED_CLIS)}")
    if proxy is not None and (not isinstance(proxy, str) or proxy not in PROXIES):
        raise UsageError(f"proxy is one of {', '.join(PROXIES)}, or none")
    if proxy is not None and not adapter(cli).proxy:
        raise UsageError(f"{cli} takes no LLM gateway")
    return cli, proxy


def live_models(managed: dict[str, Any], cli: str, proxy: str | None, *, timeout_s: float = QUERY_TIMEOUT_S) -> list[str]:
    """What `cli` (without a gateway) or the gateway `proxy` offers on this host now, asked within
    `timeout_s`; an empty list when there is no query for it, or it fails or is late."""
    cli, proxy = check_request(cli, proxy)
    if proxy is not None:
        argv = gateway_command(managed, proxy)
        if argv is None:
            return []
        out = _run(argv, timeout_s, {**os.environ, ENV_CLI: cli, ENV_GATEWAY: proxy})
        return parse_names(out) if out is not None else []
    query = adapter(cli).models_query
    if query is None:
        return []
    try:
        return clean_names(query(timeout_s))
    except Exception:  # the socket is absent, the server refuses or is late: no list
        return []


def remote_live_models(ssh_host: str, cli: str, proxy: str | None, *, timeout_s: float = SSH_QUERY_TIMEOUT_S) -> list[str]:
    """`live_models` as the execution host `ssh_host` (validated by the caller) answers it: one
    bounded `ssh HOST dasteam managed models`. A host that does not answer, or runs code without
    the command, has no list."""
    cli, proxy = check_request(cli, proxy)
    command = shlex.join(["dasteam", "managed", "models", "--cli", cli, *([f"--proxy={proxy}"] if proxy else [])])
    options = [opt for value in SSH_QUERY_OPTIONS for opt in ("-o", value)]
    out = _run(["ssh", *options, ssh_host, command], timeout_s)
    return parse_names(out) if out is not None else []


class AmbiguousModel(UsageError):
    """A short model name that several live models carry: `choices` are their names."""

    def __init__(self, name: str, choices: list[str]) -> None:
        super().__init__(f"model {name} is several models: give one of {', '.join(choices)}")
        self.choices = choices


def resolve_model(name: str, live: list[str]) -> str:
    """The model of the list `live` that `name` means: `name` itself when the list has it; else, for a
    short name (letters and digits only), the one model that has it as a whole part, case ignored
    (`kimi` -> `vendor/kimi-k3`), and AmbiguousModel when several do. `name` as it is when none does or
    the list is empty: the CLI may know an alias the list does not."""
    if name in live or not name.isalnum():
        return name
    matches = [n for n in live if has_part(n, name)]
    if len(matches) > 1:
        raise AmbiguousModel(name, matches)
    return matches[0] if matches else name


def can_list(cli: str, proxy: str | None) -> bool:
    """Whether `cli` can have a live list at all: through a gateway, or by a query of its own."""
    return proxy is not None or adapter(cli).models_query is not None


class ModelSuggestions:
    """The suggestions of one bridge (the module docstring), with its cache of live answers."""

    def __init__(self, store: Any, levels: Callable[[], LevelTable], managed: Callable[[], dict[str, Any]],
                 *, clock: Callable[[], float] = time.monotonic) -> None:
        self.store = store
        self.levels = levels
        self.managed = managed
        self.clock = clock
        self._lock = threading.Lock()
        self._cache: dict[tuple[str, str | None, str | None], tuple[float, list[str]]] = {}
        self._running: dict[tuple[str, str | None, str | None], threading.Lock] = {}

    def has_query(self, cli: str, proxy: str | None, host: str | None) -> bool:
        """Whether anything could answer live: on an execution host only that host knows."""
        if host:
            return True
        if proxy is not None:
            return gateway_command(self.managed(), proxy) is not None
        return adapter(cli).models_query is not None

    def cached(self, cli: str, proxy: str | None, host: str | None) -> list[str] | None:
        with self._lock:
            hit = self._cache.get((cli, proxy, host))
            return list(hit[1]) if hit is not None and hit[0] > self.clock() else None

    def live(self, cli: str, proxy: str | None, host: str | None) -> list[str]:
        """The live answer for the key: the kept one, else asked now, one query per key at a time
        (a second caller waits for the first and takes its answer)."""
        key = (cli, proxy, host)
        with self._lock:
            running = self._running.setdefault(key, threading.Lock())
        with running:
            names = self.cached(cli, proxy, host)
            if names is None:
                names = (remote_live_models(host, cli, proxy) if host else live_models(self.managed(), cli, proxy))
                with self._lock:
                    self._cache[key] = (self.clock() + (CACHE_S if names else EMPTY_CACHE_S), names)
            return names

    def suggest(self, cli: Any, proxy: Any = None, host: str | None = None, *, live: bool = False) -> dict[str, Any]:
        """`{"models": [{"id", "level", "source", "seen"}], "pending": bool}`: the merged list. Without
        `live` no query runs: the list has the kept live answer if there is one, and `pending` says
        that a call with `live` would ask. `source` is `live`, `seen` or `levels`; `seen` is when a
        session last ran on it (seconds since the epoch), None when none did; `level` is the level
        table's for the name, None when it has none. `host` is validated by the caller."""
        cli, proxy = check_request(cli, proxy)
        table = self.levels()
        names = self.live(cli, proxy, host) if live and self.has_query(cli, proxy, host) else self.cached(cli, proxy, host)
        pending = names is None and self.has_query(cli, proxy, host)
        seen: dict[str, dict[str, Any]] = {}
        for row in self.store.seen_models(cli=cli, limit=200):
            if row.get("proxy") == proxy and isinstance(row.get("model"), str) and len(seen) < SEEN_MAX:
                seen.setdefault(row["model"], row)
        out: dict[str, dict[str, Any]] = {}
        for name in names or []:
            row = seen.get(name)
            out[name] = {"id": name, "level": table.level_of(name, row.get("effort") if row else None),
                         "source": "live", "seen": row.get("last_seen") if row else None}
        for name, row in seen.items():
            out.setdefault(name, {"id": name, "level": table.level_of(name, row.get("effort")), "source": "seen",
                                  "seen": row.get("last_seen")})
        # A short name of the table is offered for this CLI when one of its models carries it; with no
        # model known for the CLI every name is: the table does not say which CLI runs which model.
        known = [n.lower() for n in out]
        for level, sub, effort in sorted(table.entries, key=lambda e: (e[2] is not None, -e[0])):
            if sub not in out and (not known or any(has_part(n, sub) for n in known)):
                # the level of the name alone; a name the table has only with an effort: that row's
                own = table.level_of(sub) if effort is None else None
                out[sub] = {"id": sub, "level": own if own is not None else level, "source": "levels", "seen": None}
        return {"models": list(out.values()), "pending": pending}
