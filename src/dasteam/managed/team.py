# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Managed teams (docs/managed.md): a topic bound to one host, one tmux session per root member.
A host can have several, each with a tmux server of its own.

`Managed` is the code of the `dasteam managed` commands; the terminal bridge runs the same code
for its controls. The store holds the registrations (`managed_teams`, `managed_members`); what
runs is the team's tmux server on its host.
"""

from __future__ import annotations

import os
import re
import secrets
import shlex
import shutil
import json
import signal
import subprocess
import sys
import tempfile
import threading
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any

from ..accounts import HOME_ENV, NO_ACCOUNT, Accounts, account_for
from ..adapters import codex
from ..adapters.base import AGENT_IDENTITY_ENV, SUPPORTED_CLIS, without_agent_identity
from ..adapters.chat import get_chat_adapter
from ..adapters.launch import MANAGED_CLIS, adapter
from ..adapters.limits import kill_group, parse_reply_detail
from ..adapters.transcript import session_outage
from ..platform import session_cgroup
from ..platform.process import children, parent_and_name
from ..config import DasteamConfig
from ..levels import format_free, level_name, load_free, session_level
from ..offers import allowance_line, format_offers, normalize_offers
from ..util import (
    Conflict,
    NotFound,
    UsageError,
    host_name,
    normalize_role,
    now_ts,
    validate_agent,
    validate_topic,
)
from .models import can_list, live_models, remote_live_models, resolve_model
from .sessions import published_sessions, session_limits
from .tmux import SOCKET, Tmux, TmuxError, team_socket

# Set by `dasteam managed run` for the CLI of a member: `<topic>/<name>`.
MANAGED_ENV = "DASTEAM_MANAGED"
MANAGED_START_ENV = "DASTEAM_MANAGED_START"  # the credential of the registration's latest pane start
# What places a process in a member's session, as `join_refusal` reads it, and the store `run` gives it:
# `run` passes them to the member's tool commands where they do not inherit its CLI's environment.
MEMBER_ENV = (MANAGED_ENV, MANAGED_START_ENV, "TMUX", "DASTEAM_HOME", "DASTEAM_URL")
HOST_NAME_ENV = "DASTEAM_HOST_NAME"  # what a host is called (a container's name), else its host name
# The placeholders of the prompt templates (first, resume, reset). `level` and `free` are the
# member's as its last session of its CLI recorded them, `offers` the sub-agents it may run,
# `listener` the command that arms a listener in the member's CLI (`Managed.prompt_values`).
PLACEHOLDERS = ("name", "role", "team", "host", "cwd", "level", "free", "offers", "listener")
NOT_RECORDED = "not recorded"
DEFAULT_PROMPT = ("Join {team} as {name} with role {role} (`msg join --as {name} --topic {team} --role {role}`) "
                  "and follow the team skill.")
DEFAULT_RESUME_TEMPLATE = "Your session was restarted: re-arm your listener ({listener}) and continue."
DEFAULT_MOVE_TEMPLATE = (
    "Your session was moved to {team}: join {team} as {name} with role {role} "
    "(`msg join --as {name} --topic {team} --role {role}`), re-arm your listener ({listener}) and continue.")
# The lifecycle controls of a member (`dasteam managed`, the bridge, the dashboard's terminal cards).
CONTROLS = ("start", "stop", "restart", "reset", "remove")
DEFAULT_RESET_TEMPLATE = (
    "Your session was reset: a new conversation, your earlier context is gone. Rejoin {team} as {name} with role "
    "{role} (`msg join --as {name} --topic {team} --role {role}`), level {level}, free slots {free} as last "
    "recorded; then follow the team skill's restart reference "
    "to restore your work from your status, tasks, mail and scratch trees, and continue.")
ROOT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")
# A plain shell (`Managed.open_shell`): a session of the team's server that is no member, named
# `_shell-<N>`, which no member's session can be (a root name starts with a letter or digit). The
# session is its only record; it is shown as `shell-<N>`.
SHELL_SESSION_RE = re.compile(r"^_shell-([1-9][0-9]{0,5})$")
# SSH host names or aliases only: no user@host, options, whitespace, or shell punctuation. Every
# remote host must also occur in the managed configuration, not merely match this grammar.
SSH_HOST_RE = re.compile(r"^[A-Za-z0-9](?:[A-Za-z0-9._-]{0,252}[A-Za-z0-9])?$")
SSH_OPTIONS = ("BatchMode=yes", "NumberOfPasswordPrompts=0", "ServerAliveInterval=30")
# The one bounded call that lists a directory on an execution host (`dasteam managed dirs`): the
# add-member picker's Browse, and the check `add` makes of a member's working directory there.
SSH_DIRS_OPTIONS = ("BatchMode=yes", "NumberOfPasswordPrompts=0", "ConnectTimeout=5")
# The chat view's relay (`dasteam managed chat`) stays open, so a dead connection must end it.
SSH_CHAT_OPTIONS = (*SSH_DIRS_OPTIONS, "ServerAliveInterval=30")
SSH_DIRS_TIMEOUT_S = 10.0
SSH_DIRS_MAX_BYTES = 1 << 20  # what a host may answer: it is another machine's output
SSH_ACCOUNT_TIMEOUT_S = 30.0  # `dasteam accounts check` there asks Codex about its hooks
SSH_READ_MAX_BYTES = 16 << 20  # a 10 MiB image in base64, or a 1 MiB file with every byte escaped
DIR_LIST_MAX = 200  # directory names one listing returns
# `dasteam managed limits` on an execution host: its CLI has `LIMITS_TIMEOUT_S` (120 s) there.
SSH_LIMITS_TIMEOUT_S = 135.0
# How long a CLI has to exit after its exit signal, and again after SIGTERM.
STOP_GRACE_S = 10.0
# How long `add` waits for a running member to come between turns before it gives up.
MOVE_WAIT_S = 600.0
# The bridge publishes the state of each team of its host this often, as `managed:<host>:<topic>:state`;
# a state older than STATE_FRESH_S means the host is offline.
STATE_INTERVAL_S = 2.0
STATE_FRESH_S = 30.0


# A blank add's name (`Managed.propose_name`): how long one call of the model may take, how many
# calls it makes, and how long a name may be.
NAME_TIMEOUT_S = 120.0
NAME_ATTEMPTS = 3
NAME_MAX = 32


def managed_host(env: Mapping[str, str]) -> str:
    """This host, as managed teams key and name it: `$DASTEAM_HOST_NAME` when set (a container's
    name), else `util.host_name()`."""
    return (env.get(HOST_NAME_ENV) or "").strip() or host_name()


def _host_identity_conflict(existing: Mapping[str, Any], *, os_host: str, home: str) -> str | None:
    """Return a short conflict reason when a live service row (`bridge:<host>` or
    `managed:<host>:<topic>:state`) belongs to a different container/host than `(os_host, home)`,
    or None when it matches this host (so multiple teams on one host still work)."""
    reasons: list[str] = []
    ex_os_host = str(existing.get("os_host") or "").strip()
    if ex_os_host and os_host and ex_os_host != os_host:
        reasons.append(f"os_host {ex_os_host!r} != {os_host!r}")
    ex_home = str(existing.get("home") or "").strip()
    if ex_home and home and ex_home != home:
        reasons.append(f"home {ex_home!r} != {home!r}")
    return ", ".join(reasons) if reasons else None


def run_model(argv: list[str], env: Mapping[str, str], cwd: str, timeout_s: float) -> str:
    """Run a CLI's non-interactive model call (`CliAdapter.ask_argv`) and return its output. A CLI
    that does not answer in `timeout_s` is ended with its process group (a launcher's children
    too); a timeout, a failure to start or a non-zero exit is a UsageError."""
    try:
        proc = subprocess.Popen(argv, cwd=cwd, env=dict(env), stdin=subprocess.DEVNULL, stdout=subprocess.PIPE,
                                stderr=subprocess.PIPE, text=True, start_new_session=True)
    except OSError as e:
        raise UsageError(f"cannot run {argv[0]}: {e}") from None
    try:
        out, err = proc.communicate(timeout=timeout_s)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(proc.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.communicate()
        raise UsageError(f"{argv[0]} did not answer in {timeout_s:.0f}s") from None
    if proc.returncode != 0:
        last = (err or out).strip().splitlines()[-1:] or ["no output"]
        raise UsageError(f"{argv[0]} failed (exit {proc.returncode}): {last[0][:200]}")
    return out


def name_prompt(topic: str, names: list[str], rejected: list[str], taken: Sequence[str] = ()) -> str:
    """What a blank add asks the model: a new name in the theme of the team's `names`, none of the
    `taken` ones (members of other teams), after the answers already `rejected` (each with its reason)."""
    text = (f"The members of team {topic} are named: {', '.join(names)}. These names follow a theme. Answer with "
            f"one new name in the same theme, not one of these, and nothing else: one word of letters, digits, "
            f"'-' or '_', at most {NAME_MAX} characters.")
    if taken:
        text += f" Already taken by other teams, do not use: {', '.join(taken)}."
    if rejected:
        text += f" Not these either, they were rejected: {', '.join(rejected)}."
    return text


def state_name(host: str, topic: str | None = None) -> str:
    """The name of `topic`'s published state; without a topic, that of a bridge from when a host had
    one team."""
    return f"managed:{host}:{topic}:state" if topic else f"managed:{host}:state"


def published_state(store: Any, team: Mapping[str, Any]) -> dict[str, Any] | None:
    """The state of `team` as its host's bridge last published it; None when none is fresh (the host
    is offline). A bridge not yet restarted since a host had one team publishes one state for the
    host, that of the server on `SOCKET`."""
    host = str(team["host"])
    found = {r.get("name"): r for r in store.current_services(prefix=f"managed:{host}:")}
    state = found.get(state_name(host, str(team["topic"])))
    return state if state is not None or team["socket"] != SOCKET else found.get(state_name(host))


def pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def transcript_here(session: Mapping[str, Any]) -> bool:
    """Whether the transcript of session row `session` is a file this process can read, on whichever
    host the session ran: hosts may share the CLI's transcript directory."""
    chat = get_chat_adapter(str(session.get("cli") or ""))
    path = chat.find_transcript(session.get("session_id"), session.get("transcript_path")) if chat else None
    if path is None:
        return False
    try:
        with open(path, "rb") as f:
            return bool(f.read(1))
    except OSError:
        return False


def descends_from(pid: int, ancestor: int, *, depth: int = 8) -> bool:
    """Whether process `pid` is `ancestor` or one of its descendants (within `depth` levels)."""
    for _ in range(depth):
        if pid == ancestor:
            return True
        info = parent_and_name(pid) if pid > 1 else None
        if info is None:
            return False
        pid = info[0]
    return False


def fill_prompt(template: str, values: Mapping[str, str]) -> str:
    """`template` with its placeholders (PLACEHOLDERS: `{name}`, `{role}`, `{team}`, `{host}`,
    `{cwd}`, `{level}`, `{free}`, `{offers}`, `{listener}`) filled in; other braces stay as they are, so a
    template may quote code."""
    return re.sub(r"\{(" + "|".join(PLACEHOLDERS) + r")\}", lambda m: str(values[m.group(1)]), template)


def root_name(name: str) -> str:
    """A root member's name, which is its session's name; a sub-agent has no session."""
    _, disp = validate_agent(name)
    if not ROOT_NAME_RE.match(disp):
        raise UsageError(f"{disp} is a sub-agent: it lives in its parent's session and gets none")
    return disp


def shell_session(number: int) -> str:
    return f"_shell-{number}"


def shell_number(session: str) -> int | None:
    """The number of plain shell `session`; None when it is not one (a member's session)."""
    m = SHELL_SESSION_RE.match(session)
    return int(m.group(1)) if m else None


def shell_entries(sessions: Mapping[str, Mapping[str, Any]]) -> list[dict[str, Any]]:
    """The plain shells among a host state's `sessions`, by number: name, number and pane, and for one
    on an execution host that `host`."""
    found = sorted((n, s) for s in sessions if (n := shell_number(s)) is not None)
    return [{"name": f"shell-{n}", "number": n, "session": sessions[s],
             **({"host": sessions[s]["host"]} if sessions[s].get("host") else {})} for n, s in found]


def session_label(session: str) -> str:
    """A session as it is shown: a member's by its name, a plain shell's as `shell-<N>`."""
    n = shell_number(session)
    return session if n is None else f"shell-{n}"


def external_member(member: dict[str, Any]) -> dict[str, Any]:
    """The one member-registration serialization for CLI, bridge and web clients. Launch and join
    authorization read the credential from the store; no external member representation carries it."""
    return {key: value for key, value in member.items() if key != "start_token"}


def record_offers(store: Any, topic: str, name: str, offers: Mapping[str, int] | None, *,
                  actor: str | None = None) -> dict[str, Any]:
    """Record the sub-agent `offers` of member `name` of managed team `topic` (of any host) as set by
    `actor`, else the owner, and mail the change to the member once."""
    sender = (actor or "").strip() or "owner"
    updated = store.set_managed_member_offers(topic=topic, name=name, offers=normalize_offers(offers), by=sender)
    text = format_offers(updated.get("offers")) or "none"
    msg = store.send_message(
        topic=topic,
        sender=sender,
        to=[updated["name"]],
        kind="notice",
        subject=f"Sub-agent allowance updated: {text}",
        body=(
            f"Your sub-agent allowance in {topic} is now: {text}.\n"
            "These numbers replace any in your creation message. Query: `msg offers`."
        ),
        priority="normal",
    )
    return {**updated, "notified_message_id": msg.get("id")}


def dasteam_argv() -> list[str]:
    """How to run this dasteam: the checkout's launcher, else the installed command."""
    launcher = Path(__file__).resolve().parents[3] / "bin" / "dasteam"
    if launcher.is_file():
        return [str(launcher)]
    found = shutil.which("dasteam")
    return [found] if found else [sys.executable, "-m", "dasteam.cli"]


def _tmux_socket(tmux_env: str | None) -> str | None:
    """The socket path of the server a `$TMUX` value names (`<socket path>,<pid>,<session>`)."""
    return tmux_env.rsplit(",", 2)[0] if tmux_env else None


def join_refusal(store: Any, agent: str, topics: list[str], env: Mapping[str, str]) -> str | None:
    """Why root member `agent` may not join `topics` here: a local managed member joins only from
    its own session in the team's server (`DASTEAM_MANAGED` and `$TMUX`, as `dasteam managed run`
    sets them). A member with an execution host instead proves this registration's latest start by
    presenting its current `DASTEAM_MANAGED_START`. None when it may join."""
    for topic in topics:
        team = store.managed_team(topic=topic)
        if team is None:
            continue
        member = store.managed_member(topic=team["topic"], name=agent)
        mine = (env.get(MANAGED_ENV) or "").lower() == f"{team['topic']}/{agent}".lower()
        sock = _tmux_socket(env.get("TMUX"))
        if member is not None and mine:
            if member.get("host"):
                stored = member.get("start_token")
                supplied = env.get(MANAGED_START_ENV)
                if stored and supplied and secrets.compare_digest(stored, supplied):
                    continue
            elif sock is not None and Path(sock).name == team["socket"]:
                continue
        where = f"`dasteam managed attach {member['name']} --team {team['topic']}` on {team['host']}" if member else \
            f"`dasteam managed add {agent} --team {team['topic']} --cli ... --role ... --cwd ... [--move]` on {team['host']}"
        return (f"{team['topic']} is a managed team: its member {agent} joins from its own session ({where}), "
                f"not from here")
    return None


class NoLimitsCommand(Exception):
    """An execution host runs older dasteam code, without `managed limits`."""


class Managed:
    """A managed team of this host, and the commands on it. A host is the machine (or container)
    the team's tmux server runs on, keyed and named by `managed_host`. `topic`: which of the
    host's teams; None: the caller's own, else the only one (`_which`). `tmux` addresses the server of that team, on the
    socket the store records for it (`bind`)."""

    def __init__(self, store: Any, config: DasteamConfig, *, topic: str | None = None, tmux: Tmux | None = None,
                 host: str | None = None, dasteam: list[str] | None = None, env: Mapping[str, str] | None = None,
                 grace_s: float = STOP_GRACE_S, poll_s: float = 1.0,
                 thread_status: Callable[[str], str | None] | None = None,
                 ask_model: Callable[[list[str], Mapping[str, str], str, float], str] | None = None) -> None:
        self.store = store
        self.topic = topic.lower() if topic else None
        # Runs a CLI's one-prompt model call (`run_model`): the name of a blank add.
        self.ask_model = ask_model or run_model
        # The live models of (cli, gateway, execution host); the bridge sets its own, which keeps answers.
        self.list_models: Callable[[str, str | None, str | None], list[str]] = self._list_models
        # Reads the status of a thread in the host's shared server (Codex's control socket).
        self.thread_status = thread_status or codex.thread_status
        self.grace_s = grace_s
        self.poll_s = poll_s
        self.config = config
        self.env = dict(env if env is not None else os.environ)
        self.accounts = Accounts(config)
        self.host = host or managed_host(self.env)
        # A server started from a member's session is no member's, nor of that member's team.
        self.tmux = tmux or Tmux(env={k: v for k, v in without_agent_identity(self.env).items()
                                      if k not in (MANAGED_ENV, MANAGED_START_ENV)})
        self.dasteam = dasteam or dasteam_argv()

    # -- the team ---------------------------------------------------------------------------

    def teams_here(self) -> list[dict[str, Any]]:
        """This host's managed teams, the first made first."""
        return [t for t in self.store.list_managed_teams() if t["host"] == self.host]

    def bind(self, team: dict[str, Any]) -> dict[str, Any]:
        """Address `team`'s tmux server from now on: the socket recorded for it, which for a server
        older than `team_socket` is `SOCKET`."""
        self.tmux.socket = team["socket"]
        return team

    def team(self) -> dict[str, Any]:
        teams = self.teams_here()
        if not teams:
            raise UsageError(f"{self.host} has no managed team (`dasteam managed create --team T`)")
        return self.bind(self._which(teams, self.host))

    def _which(self, teams: list[dict[str, Any]], host: str) -> dict[str, Any]:
        """The one of `teams`, those of `host`, that a command means. The one rule of every command:
        the team named (`topic`, `--team`); else the caller's own, whose member's session or whose
        server (`$TMUX`) it runs in; else the only one. With several and none named it is an error
        that lists them: no command picks a server by itself."""
        if self.topic is not None:
            named = next((t for t in teams if t["topic"] == self.topic), None)
            if named is None:
                raise UsageError(f"{self.topic} is not a managed team on {host}")
            return named
        mine = (self.env.get(MANAGED_ENV) or "").partition("/")[0].lower()
        own = next((t for t in teams if t["topic"] == mine), None)
        if own is None and (sock := _tmux_socket(self.env.get("TMUX"))) is not None:
            own = next((t for t in teams if self.tmux.at(t["socket"]).socket_path() == Path(sock)), None)
        if own is not None:
            return own
        if len(teams) > 1:
            raise UsageError(f"{host} has several managed teams ({', '.join(t['topic'] for t in teams)}): "
                             f"name one with --team")
        return teams[0]

    def start_server(self, team: dict[str, Any]) -> bool:
        """Start `team`'s tmux server unless it runs; True when started here. A team still on the
        socket all teams shared (`SOCKET`) moves to its own here, where no session is left to lose,
        and stays when its bridge has just seen the server running (this shell may look in another
        `TMUX_TMPDIR`)."""
        own = team_socket(team["topic"])
        if team["socket"] != own and not self.tmux.running():
            seen = self.host_state(team, local=False)
            if not (seen or {}).get("server"):
                self.bind(self.store.update_managed_team(host=self.host, topic=team["topic"], socket=own))
        return self.tmux.start_server()

    def _host_identity(self) -> dict[str, str]:
        return {
            "os_host": host_name(),
            "home": str(self.config.home.resolve()),
        }

    def _check_host_not_taken(self) -> None:
        """Refuse `create` when another live container/host holds `bridge:<host>` or publishes
        `managed:<host>:...:state` under the same host key (`self.host`). Same-host identity
        (`os_host` and `home`) is allowed so one host can create multiple managed teams."""
        ident = self._host_identity()
        bridge_name = f"bridge:{self.host}"
        for svc in self.store.current_services(prefix=bridge_name):
            if svc.get("name") != bridge_name or svc.get("offline") or not svc.get("url"):
                continue
            reason = _host_identity_conflict(svc, **ident)
            if reason is not None:
                owner = str(svc.get("os_host") or svc.get("url") or bridge_name)
                raise Conflict(
                    f"host {self.host} is already held by live bridge {owner} ({reason}); "
                    f"give each host/container a unique {HOST_NAME_ENV} or hostname, "
                    "or wait until the old bridge is offline"
                )
        state_prefix = f"managed:{self.host}:"
        legacy_name = state_name(self.host)
        for svc in self.store.current_services(prefix=state_prefix):
            name = str(svc.get("name") or "")
            if name != legacy_name and not (name.startswith(state_prefix) and name.endswith(":state")):
                continue
            reason = _host_identity_conflict(svc, **ident)
            if reason is not None:
                owner = str(svc.get("os_host") or name)
                raise Conflict(
                    f"host {self.host} is already used by live managed team state from {owner} ({reason}); "
                    f"give each host/container a unique {HOST_NAME_ENV} or hostname, "
                    "or wait until the old bridge is offline"
                )

    def create(self, topic: str, prompt_template: str | None = None, *, resume_template: str | None = None,
               reset_template: str | None = None) -> dict[str, Any]:
        """Bind `topic` to this host and start its tmux server, on a socket of its own."""
        slug = validate_topic(topic)[0]
        self._check_host_not_taken()
        team = self.store.create_managed_team(host=self.host, topic=slug, socket=team_socket(slug),
                                              bridge_token=secrets.token_urlsafe(24), prompt_template=prompt_template,
                                              resume_template=resume_template, reset_template=reset_template)
        self.topic = slug
        self.bind(team)
        try:
            started = self.tmux.start_server()
        except Exception:
            self.store.delete_managed_team(host=self.host, topic=slug)
            raise
        return {**team, "server_started": started}

    def rehost(self, old: str) -> dict[str, Any]:
        """Move the team keyed by host `old` (as an older dasteam keyed it: `[queue] local_name`; the
        selected one, where it has several) to this host's key. Run on the host whose tmux server is the team's, with its
        bridge stopped; refused when that server does not run here, or when `old` is this host's
        key already (a shell from before the host was renamed still holds the old one)."""
        teams = [t for t in self.store.list_managed_teams() if t["host"] == old]
        if not teams:
            raise UsageError(f"{old} has no managed team")
        team = self._which(teams, old)
        if old == self.host:
            source = HOST_NAME_ENV if (self.env.get(HOST_NAME_ENV) or "").strip() else "the host name"
            raise UsageError(f"{old} is this shell's host key already (from {source}): nothing to move; "
                             f"after a rename, run this with {HOST_NAME_ENV} set to the new name")
        team = self.bind(team)
        if not self.tmux.running():
            raise UsageError(f"the tmux server of {team['topic']} (-L {team['socket']}) does not run here: "
                             f"run this on the host where it runs")
        self.topic = team["topic"]
        return self.store.rehost_managed_team(old=old, host=self.host, topic=team["topic"])

    def set_template(self, text: str, *, resume: bool = False, reset: bool = False) -> dict[str, Any]:
        """Replace the team's first-prompt template, or its resume or reset template."""
        team = self.team()
        if resume and reset:
            raise UsageError("one template at a time: --resume or --reset")
        field = "resume_template" if resume else "reset_template" if reset else "prompt_template"
        return self.store.update_managed_team(host=self.host, topic=team["topic"], **{field: text})

    def destroy(self, *, force: bool = False) -> dict[str, Any]:
        """Unbind the topic and stop the server; refused while a member's CLI runs, unless `force`."""
        team = self.team()
        running = sorted(session_label(name) for name, p in self.tmux.panes().items() if not p.dead)
        if running and not force:
            raise UsageError(f"{len(running)} session(s) still run: {', '.join(running)} "
                             f"(`dasteam managed stop NAME`, a plain shell's card closed, or `destroy --force` ends them)")
        self.tmux.kill_server()
        res = self.store.delete_managed_team(host=self.host, topic=team["topic"])
        return {**res, "ended": running}

    # -- members ----------------------------------------------------------------------------

    def member(self, name: str) -> dict[str, Any]:
        team = self.team()
        m = self.store.managed_member(topic=team["topic"], name=name)
        if m is None:
            other = next((t["topic"] for t in self.teams_here()
                          if self.store.managed_member(topic=t["topic"], name=name) is not None), None)
            raise UsageError(f"{name} is not a member of managed team {team['topic']}"
                             + (f" (it is one of {other}: --team {other})" if other else ""))
        return m

    def set_offers(self, name: str, offers: dict[str, int] | None, *, actor: str | None = None) -> dict[str, Any]:
        """Update a managed member's sub-agent `offers` and mail the change to the member once."""
        return record_offers(self.store, self.team()["topic"], self.member(name)["name"], offers, actor=actor)

    def first_prompt(self, team: dict[str, Any], member: dict[str, Any]) -> str:
        if member.get("prompt"):
            return str(member["prompt"])
        return self.render_prompt(team.get("prompt_template") or DEFAULT_PROMPT, team, member)

    def prompt_values(self, team: dict[str, Any], member: dict[str, Any]) -> dict[str, str]:
        """The placeholders' values for `member`. `level` and `free` are those of its newest session
        of its CLI (`cli_session`, the one a resume continues): its level as the roster gives it
        (`session_level`: the level table's for its model, else the one it declared) and its free
        slots as it last declared them (`format_free`); NOT_RECORDED for what that session did not
        record, or when there is none."""
        last = self.store.cli_session(agent=member["name"], cli=member["cli"]) or {}
        level = session_level(self.config.levels, last) if last else None
        free = (format_free(load_free(last["free_levels"])) if last.get("free_levels") is not None else None)
        offers = member.get("offers")
        offers_text = format_offers(offers) if offers is not None else NOT_RECORDED
        return {"name": member["name"], "role": member["role"], "team": team["topic"], "host": team["host"],
                "cwd": member["cwd"], "level": level_name(level) if level is not None else NOT_RECORDED,
                "free": free or NOT_RECORDED,
                "offers": offers_text,
                "listener": adapter(member["cli"]).listener_for(
                    member["name"], team["topic"], manager=member["role"] == "manager",
                    architect=member["role"] == "architect", free=free)}

    def render_prompt(self, template: str, team: dict[str, Any], member: dict[str, Any]) -> str:
        return fill_prompt(template, self.prompt_values(team, member))

    def ssh_hosts(self, topic: str) -> list[str]:
        """The configured SSH host choices for `topic`: its team's override, else `[managed]
        ssh_hosts`. The local choice is separate and needs no entry. Configuration is validated
        here too, so no configured string can become an SSH option or shell syntax."""
        cfg = self.config.managed
        raw = cfg.get("ssh_hosts", [])
        teams = cfg.get("teams", {})
        if not isinstance(teams, dict):
            raise UsageError("[managed] teams must be a table of per-team settings")
        team = teams.get(topic)
        if team is not None:
            if not isinstance(team, dict):
                raise UsageError(f"[managed.teams.{topic}] must be a table")
            raw = team.get("ssh_hosts", [])
        if not isinstance(raw, list):
            raise UsageError("[managed] ssh_hosts (or its per-team override) must be a list of host names")
        hosts = []
        for host in raw:
            if not isinstance(host, str) or not SSH_HOST_RE.fullmatch(host):
                raise UsageError(f"invalid SSH host {host!r} in the managed configuration")
            if host not in hosts:
                hosts.append(host)
        return hosts

    def remote_host(self, topic: str, host: str) -> str:
        """Validate one execution host by grammar and the team's configured choices."""
        if not isinstance(host, str) or not SSH_HOST_RE.fullmatch(host):
            raise UsageError(f"invalid SSH host {host!r}: use letters, digits, '.', '_' or '-', with no spaces")
        if host not in self.ssh_hosts(topic):
            raise UsageError(f"{host!r} is not a configured SSH host for {topic}")
        return host

    def run_argv(self, topic: str, name: str, *, fresh: bool, reset: bool = False,
                 host: str | None = None, cwd: str | None = None, start_token: str) -> list[str]:
        """The command a member's local pane runs. A local member runs `dasteam managed run` as
        before; a remote member runs one quoted remote command through fixed SSH options. The
        remote command is the plain `dasteam` on that host's PATH: DASTEAM_MANAGED and this start's
        credential are set inline, and the remote environment and store are already configured."""
        how = ["--reset"] if reset else ["--fresh"] if fresh else []
        if host is None:
            store_args = ["--home", str(self.config.home)] + (["--url", self.config.url] if self.config.url else [])
            return [*self.dasteam, *store_args, "managed", "run", name, "--team", topic, *how]
        remote = self.remote_host(topic, host)
        argv = ["dasteam", "managed", "run", name, "--team", topic, *how]
        command = shlex.join(["env", f"{MANAGED_ENV}={topic}/{name}", f"{MANAGED_START_ENV}={start_token}", *argv])
        if cwd is not None:
            command = f"cd -- {shlex.quote(cwd)} && exec {command}"
        return [*self._ssh_login(remote), command]

    @staticmethod
    def _ssh_login(remote: str) -> list[str]:
        """An SSH login to `remote` (checked by `remote_host`) on a terminal: what a member there is
        started through, with its command appended, and alone the login shell of a plain shell there."""
        return ["ssh", "-t", *(opt for value in SSH_OPTIONS for opt in ("-o", value)), remote]

    def _pane_cwd(self, member: dict[str, Any]) -> str:
        """Where a member's local tmux pane starts. A member with an execution host has its working
        directory on that host (the remote command does `cd --` there), so its pane starts in the
        home directory here; the path need not exist on this machine."""
        return os.path.expanduser("~") if member.get("host") else member["cwd"]

    @staticmethod
    def run_bounded(argv: list[str], timeout_s: float, cap: int) -> tuple[int | None, bytes, str]:
        """Run `argv` without input: its exit code (None: killed at `timeout_s`, or its output passed
        `cap` bytes), the first `cap` bytes of its output and the first line of its error output.
        It runs as a process group of its own, which is killed as one."""
        with tempfile.TemporaryFile() as err:
            proc = subprocess.Popen(argv, stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=err,
                                    start_new_session=True)
            fired = threading.Event()
            timer = threading.Timer(timeout_s, lambda: (fired.set(), kill_group(proc)))
            timer.start()
            try:
                assert proc.stdout is not None
                out = proc.stdout.read(cap + 1)
                if len(out) > cap:
                    kill_group(proc)
                rc = proc.wait()
            finally:
                timer.cancel()
                if proc.returncode is None:  # interrupted: nothing is left running
                    kill_group(proc)
                if proc.stdout is not None:
                    proc.stdout.close()
            over = len(out) > cap
            killed = fired.is_set()
            err.seek(0)
            lines = err.read(4096).decode("utf-8", "replace").splitlines()
        reason = next((ln.strip() for ln in lines if ln.strip()), "")
        return (None if over or killed else rc), out[:cap], reason

    def remote_read(self, topic: str, host: str, kind: str, cwd: str, path: str,
                    author: dict[str, str] | None = None) -> dict[str, Any]:
        """A file (`kind` file, raw) or directory (list) of the execution host `host`: one bounded
        `ssh HOST dasteam managed read`. `author`: its options that say whose text a relative `path`
        is in; a host of older code, which has none of them, is refused rather than let guess."""
        host = self.remote_host(topic, host)
        if "\0" in path:
            raise UsageError("invalid path")
        command = shlex.join(["dasteam", "managed", "read", kind, f"--cwd={cwd}",
                              *(f"--{k}={v}" for k, v in (author or {}).items()), "--", path])
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        try:
            rc, out, reason = self.run_bounded(["ssh", *options, host, command], SSH_DIRS_TIMEOUT_S,
                                               SSH_READ_MAX_BYTES)
        except OSError as e:
            raise UsageError(f"{host} does not answer: cannot run ssh: {e}") from None
        if rc is None:
            raise UsageError(f"{host} does not answer: no complete reply within {SSH_DIRS_TIMEOUT_S:g} s")
        if rc in (2, 64):
            raise UsageError(f"{host} runs older dasteam code: it has no `managed read`"
                             + (" that finds a relative path" if author else "") + " (update it there)")
        if rc != 0:
            raise UsageError(f"{host} does not answer: {reason or f'exit {rc}'}")
        try:
            res = json.loads(out.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            res = None
        if isinstance(res, dict) and isinstance(res.get("error"), str):
            raise (NotFound if res.get("not_found") else UsageError)(f"{res['error']} (on {host})")
        shape = {"list": {"path": str, "entries": list, "truncated": bool}, "raw": {"data": str},
                 "file": {"path": str, "size": int, "truncated": bool, "text": str, "edit_error": str}}[kind]
        if not isinstance(res, dict) or not all(isinstance(res.get(k), v) for k, v in shape.items()):
            raise UsageError(f"{host} answered `managed read` with something else")
        kept = {k: res[k] for k in shape}
        if kind == "raw" and isinstance(res.get("path"), str):  # older code there does not send it
            kept["path"] = res["path"]
        return kept

    def chat_argv(self, topic: str, host: str, name: str) -> list[str]:
        """The command that tails member `name`'s transcript on its execution host `host`: one
        `ssh HOST dasteam managed chat`, which finds the session and the file itself."""
        host = self.remote_host(topic, host)
        options = [opt for value in SSH_CHAT_OPTIONS for opt in ("-o", value)]
        return ["ssh", *options, host, shlex.join(["exec", "dasteam", "managed", "chat", name, "--team", topic])]

    def remote_limits_detail(self, topic: str, host: str, cli: str,
                             account: str | None = None) -> tuple[list[dict[str, Any]] | None, str | None]:
        """Like `remote_limits`, also returning a sanitized failure reason when limits are not known."""
        host = self.remote_host(topic, host)
        command = shlex.join(["dasteam", "managed", "limits", "--cli", cli, *(["--account", account] if account else [])])
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        try:
            rc, out, _ = self.run_bounded(["ssh", *options, host, command], SSH_LIMITS_TIMEOUT_S, SSH_DIRS_MAX_BYTES)
        except OSError as e:
            return None, f"cannot run ssh: {e.strerror or type(e).__name__}"
        if rc is None:
            return None, f"ssh timeout after {SSH_LIMITS_TIMEOUT_S:g} s"
        if rc in (2, 64):
            raise NoLimitsCommand
        if rc != 0:
            return None, f"ssh exit {rc}"
        return parse_reply_detail(out)

    def remote_limits(self, topic: str, host: str, cli: str) -> list[dict[str, Any]] | None:
        """The limits of the account `cli` is signed in to on the execution host `host`: one bounded
        `ssh HOST dasteam managed limits`. None when the host does not tell them; raises `UsageError`
        for a host `topic` does not list, `NoLimitsCommand` for older code there and `SpentTokens`."""
        return self.remote_limits_detail(topic, host, cli)[0]

    def remote_dirs(self, topic: str, host: str, path: str) -> dict[str, Any]:
        """The subdirectories of `path` (empty: the home directory) on the execution host `host`: one
        bounded `ssh HOST dasteam managed dirs PATH --json`, its answer parsed strictly. A missing
        directory is NotFound; a host that does not answer, or answers anything else, is a UsageError."""
        host = self.remote_host(topic, host)
        if "\0" in path or (path and not path.startswith("/")):
            raise UsageError("an absolute directory path is required")
        command = shlex.join(["dasteam", "managed", "dirs", *([path] if path else []), "--json"])
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        try:
            rc, out, reason = self.run_bounded(["ssh", *options, host, command], SSH_DIRS_TIMEOUT_S, SSH_DIRS_MAX_BYTES)
        except OSError as e:
            raise UsageError(f"{host} does not answer: cannot run ssh: {e}") from None
        if rc is None:
            raise UsageError(f"{host} does not answer: no complete reply within {SSH_DIRS_TIMEOUT_S:g} s "
                             f"(or more than {SSH_DIRS_MAX_BYTES >> 10} KiB)")
        if rc == 1:
            said = reason.removeprefix("dasteam managed:").strip()  # why the host refused: missing, permission, a symlink
            raise NotFound(f"{path or '~'} on {host}: {said}" if said else f"{path or '~'}: no such directory on {host}")
        if rc in (2, 64):
            raise UsageError(f"{host} runs older dasteam code: it has no `managed dirs` (update it there)")
        if rc == 127:
            raise UsageError(f"{host} has no dasteam on its PATH")
        if rc != 0:
            raise UsageError(f"{host} does not answer: {reason or f'exit {rc}'}")
        try:
            res = json.loads(out.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            res = None
        names = res.get("entries") if isinstance(res, dict) else None
        if not (isinstance(res, dict) and isinstance(res.get("path"), str) and res["path"].startswith("/")
                and (res.get("parent") is None or isinstance(res.get("parent"), str))
                and isinstance(names, list) and len(names) <= DIR_LIST_MAX
                and all(isinstance(n, str) and n and "/" not in n and "\0" not in n for n in names)
                and isinstance(res.get("truncated"), bool)):
            raise UsageError(f"{host} answered `managed dirs` with something that is not a directory listing")
        return {"host": host, "path": res["path"], "parent": res["parent"], "entries": names,
                "truncated": res["truncated"]}

    def resumable(self, topic: str, name: str) -> str | None:
        """The id member `name`'s recorded conversation resumes by when its transcript is readable on
        this host, else None (`dasteam managed resumable`, which `restart --host` asks the new host)."""
        m = self.store.managed_member(topic=topic, name=name)
        if m is None:
            raise UsageError(f"{name} is not a member of managed team {topic}")
        last = self.store.cli_session(agent=m["name"], cli=m["cli"])
        return adapter(m["cli"]).resume_id(last) if last and transcript_here(last) else None

    def _check_resumable_on(self, topic: str, host: str | None, m: dict[str, Any]) -> None:
        """Refuse unless member `m`'s recorded conversation can resume on the execution host `host`
        (None: this one, where the transcript is looked for directly)."""
        name, where = m["name"], host or self.host
        wanted = adapter(m["cli"]).resume_id(self.store.cli_session(agent=name, cli=m["cli"]))
        if wanted is None:
            raise UsageError(f"{name} has no recorded {m['cli']} conversation to resume on {where} "
                             f"(--fresh starts a new one there)")
        found = self.resumable(topic, name) if host is None else self._remote_resumable(topic, host, name)
        if found != wanted:
            raise UsageError(f"{name}'s conversation {wanted} has no readable transcript on {where}: it cannot resume "
                             f"there (--fresh starts a new one)")

    def _remote_resumable(self, topic: str, host: str, name: str) -> Any:
        """`resumable` as the execution host `host` answers it: one bounded `ssh HOST dasteam managed
        resumable`, which looks for the transcript there."""
        host = self.remote_host(topic, host)
        command = shlex.join(["dasteam", "managed", "resumable", name, "--team", topic])
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        try:
            rc, out, reason = self.run_bounded(["ssh", *options, host, command], SSH_DIRS_TIMEOUT_S, SSH_DIRS_MAX_BYTES)
        except OSError as e:
            raise UsageError(f"{host} does not answer: cannot run ssh: {e}") from None
        if rc is None:
            raise UsageError(f"{host} does not answer: no complete reply within {SSH_DIRS_TIMEOUT_S:g} s")
        if rc != 0:  # older code there, no dasteam on its PATH, another store, no connection
            raise UsageError(f"{host} cannot say whether {name}'s conversation resumes there: {reason or f'exit {rc}'}")
        try:
            res = json.loads(out.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            res = None
        if not isinstance(res, dict) or "resume" not in res:
            raise UsageError(f"{host} answered `managed resumable` with something else")
        return res["resume"]

    def _check_account(self, topic: str, host: str | None, account: str, cwd: str) -> None:
        """Refuse unless a session in `cwd` can run on provider account `account` on the execution host
        `host` (None: here): one bounded `ssh HOST dasteam accounts check`, which looks there."""
        if host is None:
            self.accounts.check(account, cwd)
            return
        host = self.remote_host(topic, host)
        command = shlex.join(["dasteam", "accounts", "check", account, "--cwd", cwd])
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        try:
            rc, _, reason = self.run_bounded(["ssh", *options, host, command], SSH_ACCOUNT_TIMEOUT_S, SSH_DIRS_MAX_BYTES)
        except OSError as e:
            raise UsageError(f"{host} does not answer: cannot run ssh: {e}") from None
        if rc is None:
            raise UsageError(f"{host} does not answer: no complete reply within {SSH_ACCOUNT_TIMEOUT_S:g} s")
        if rc in (2, 64):
            raise UsageError(f"{host} runs older dasteam code: it has no `accounts` (update it there)")
        if rc != 0:
            raise UsageError(f"{host}: {reason.removeprefix('dasteam accounts:').strip() or f'exit {rc}'}")

    def _check_ended_on(self, topic: str, host: str, m: dict[str, Any], last: Mapping[str, Any] | None) -> str | None:
        """After the SSH connection of member `m`'s CLI on `host` ended: refuse while the process
        recorded in its session `last` still runs there after the grace period, since two CLIs would
        then write one conversation. None when it is gone, else why that is not known: a host that is
        down must not keep its member."""
        pid = int((last or {}).get("cli_pid") or 0)
        if last is None or pid <= 1:
            return "its process is not recorded"
        script = f"uname -n; if kill -0 {pid} 2>/dev/null; then echo runs; else echo gone; fi"
        options = [opt for value in SSH_DIRS_OPTIONS for opt in ("-o", value)]
        deadline = time.monotonic() + self.grace_s
        while True:
            try:
                rc, out, reason = self.run_bounded(
                    ["ssh", *options, self.remote_host(topic, host), shlex.join(["sh", "-c", script])],
                    SSH_DIRS_TIMEOUT_S, SSH_DIRS_MAX_BYTES)
            except (OSError, UsageError) as e:  # no ssh here, or `host` is no longer configured
                return str(e)
            said = out.decode("utf-8", "replace").split()
            if rc != 0 or len(said) < 2 or said[-1] not in ("runs", "gone"):
                return f"{host} does not answer: {reason or ('timeout' if rc is None else f'exit {rc}')}"
            if said[-2] != last.get("host"):  # the process id is another host's
                return f"its last recorded process ran on {last.get('host')}, not on {said[-2]}"
            if said[-1] == "gone":
                return None
            if time.monotonic() >= deadline:
                raise UsageError(f"{m['name']}'s CLI (pid {pid}) still runs on {host} after its SSH connection ended: "
                                 f"end it there, then repeat this command ({m['name']} stays registered on {host})")
            time.sleep(self.poll_s)

    def _pane_env(self, member: dict[str, Any]) -> dict[str, str] | None:
        """A local pane carries its start credential in its environment; SSH carries it inline."""
        return None if member.get("host") else {MANAGED_START_ENV: member["start_token"]}

    def _need_server(self, team: dict[str, Any], start: bool) -> None:
        if self.tmux.running():
            return
        if not start:
            raise UsageError(f"the team's tmux server does not run: run "
                             f"`dasteam managed restore --team {team['topic']}` on the host")
        self.start_server(team)

    def add(self, name: str | None, *, cli: str, role: str, cwd: str, model: str | None = None,
            prompt: str | None = None, args: list[str] | None = None, proxy: str | None = None,
            host: str | None = None, start_server: bool = True, wait_s: float = MOVE_WAIT_S,
            move: bool = False, offers: dict[str, int] | None = None, account: str | None = None,
            say: Any = lambda text: None) -> dict[str, Any]:
        """Register a member and create its session, which starts its CLI with its first prompt.
        A member running outside a session on this host is moved into it with its conversation
        (see `_move`); with `move=True`, a member of another managed team of this host or a
        retired/stopped member with a local conversation on `cli` is moved here and resumed
        without starting fresh. `say` reports each step of a move. A blank `name` (None or empty):
        the model of `cli` names the new member in the theme of the team's names (`_register_proposed`).
        A short `model` is resolved against the live list first (`resolve_model`): the member has the full
        name, and the answer the given one as `model_asked` (None: `model` was taken as given).
        `account`: the provider account of its host it runs on (its label), None for the login there."""
        name = root_name(name) if (name or "").strip() else None
        role = normalize_role(role)
        norm_offers = normalize_offers(offers)
        if move and name is None:
            raise UsageError("--move requires a member name")
        if cli not in SUPPORTED_CLIS:
            raise UsageError(f"unknown CLI {cli!r} (expected {'|'.join(SUPPORTED_CLIS)})")
        if cli not in MANAGED_CLIS:
            raise UsageError(f"{cli} is not yet supported by managed teams (its launch and resume lines are not verified)")
        try:
            adapter(cli).proxy_argv(proxy)
        except ValueError as e:
            raise UsageError(f"--proxy: {e}") from None
        account = account_for(cli, account) if account and account != NO_ACCOUNT else None
        if account and proxy:
            raise UsageError("--account and --proxy: a session runs on an account or through the LLM gateway")
        team = self.team()
        host = self.remote_host(team["topic"], host) if host is not None else None
        if host is None:
            path = Path(cwd).expanduser()
            if not path.is_absolute():
                raise UsageError(f"--cwd {cwd}: give an absolute directory")
            if not path.is_dir():
                raise UsageError(f"--cwd {cwd}: no such directory on {self.host}")
        else:  # with a host the directory is a path on that host: no expanduser here
            path = Path(cwd)
            if not cwd.startswith("/") or "\0" in cwd:
                raise UsageError(f"--cwd {cwd}: give an absolute directory (a path on {host})")
            try:
                self.remote_dirs(team["topic"], host, cwd)
            except NotFound as e:
                raise UsageError(f"--cwd {e}") from None
        if account:
            self._check_account(team["topic"], host, account, str(path))
        from_team: dict[str, Any] | None = None
        from_member: dict[str, Any] | None = None
        if name is not None:
            # Members are addressed by name, and the session `name` has now would be moved here: that
            # of the other team's member would end unless `move` was requested.
            for other in self.teams_here():
                if other["topic"] != team["topic"]:
                    m_other = self.store.managed_member(topic=other["topic"], name=name)
                    if m_other is not None:
                        if not move:
                            raise UsageError(f"{name} is a member of managed team {other['topic']} on {self.host}: "
                                             f"a name is in one team of a host (pass --move to move it to "
                                             f"{team['topic']})")
                        from_team, from_member = other, m_other
                        break
        if norm_offers is None and from_member is not None:
            norm_offers = from_member.get("offers")  # a member keeps its sub-agent allowance in another team
            kept = {"offers_by": from_member["offers_by"]} if from_member.get("offers_by") else {}
        else:
            kept = {}
        asked, model = model, self.full_model(model, cli, proxy or None, host)
        if model != asked:
            say(f"model {asked} -> {model}")
        self._need_server(team, start_server)
        fields: dict[str, Any] = {"cli": cli, "role": role, "cwd": str(path), "model": model or None,
                                  "args": list(args or []), "prompt": prompt or None, "proxy": proxy or None,
                                  "host": host, "start_token": secrets.token_urlsafe(24), "offers": norm_offers, **kept,
                                  **({"account": account} if account else {})}  # a store without accounts knows no such field
        running = None
        last = None
        if name is None:
            member = self._register_proposed(team, fields, say)
        else:
            if (taken := self.tmux.session_name(name)) is not None:
                raise UsageError(f"the team's server already has a session {taken}")
            running = self.store.get_session(agent=name)
            if running is not None and running.get("parent_agent"):
                running = None
            if running is not None and host is not None:
                raise UsageError(f"{name} is running: a conversation does not move to another execution host; "
                                 f"end it there (`msg retire`, then exit its CLI), then `add` starts it fresh on {host}")
            if running is not None:
                self._check_movable(running, cli)
                if account and adapter(cli).shared_server:
                    raise UsageError(f"{name} runs in the server of its present login: add it without --account, then "
                                     f"`dasteam managed restart {name} --account {account}`")
            elif move:
                if host is not None:
                    raise UsageError(f"{name} is being moved: a conversation does not move to another execution host")
                last = self.store.cli_session(agent=name, cli=cli)
                if last is None:
                    raise UsageError(f"{name} has no {cli} conversation to move")
                if last.get("host") != host_name():
                    raise UsageError(f"{name}'s last {cli} conversation is on {last.get('host')}: "
                                     f"a conversation does not move between hosts")
                if from_team is not None and from_member is not None:
                    other_tmux = self.tmux.at(from_team["socket"])
                    if other_tmux.running():
                        other_sess = other_tmux.session_name(from_member["name"])
                        other_pane = other_tmux.panes().get(other_sess) if other_sess else None
                        if other_pane is not None and not other_pane.dead:
                            raise UsageError(
                                f"{from_member['name']} is still running in {from_team['topic']} without an active "
                                f"session: stop it there (`dasteam managed stop {from_member['name']} "
                                f"--team {from_team['topic']}`) first")
            member = self.store.add_managed_member(topic=team["topic"], name=name, **fields)
        try:
            if running is None:
                self.tmux.new_session(member["name"], self._pane_cwd(member),
                                      self.run_argv(team["topic"], member["name"], fresh=not move,
                                                    host=member.get("host"), cwd=member["cwd"],
                                                    start_token=member["start_token"]),
                                      env=self._pane_env(member))
            else:
                self._move(team, member, running, wait_s=wait_s, say=say)
        except BaseException:
            self.tmux.kill_session(member["name"])
            self.store.remove_managed_member(topic=team["topic"], name=member["name"])
            raise
        if from_team is not None and from_member is not None:
            other_tmux = self.tmux.at(from_team["socket"])
            if other_tmux.running():
                other_sess = other_tmux.session_name(from_member["name"])
                if other_sess is not None:
                    other_tmux.kill_session(other_sess)
            self.store.remove_managed_member(topic=from_team["topic"], name=from_member["name"])
            say(f"{member['name']}: removed from managed team {from_team['topic']}")
        moved = running is not None or (move and last is not None)
        out = {**external_member(member), "moved": moved, "named": name is None,
               "model_asked": asked if model != asked else None}
        if from_team is not None:
            out["from_team"] = from_team["topic"]
        return out

    def _list_models(self, cli: str, proxy: str | None, host: str | None) -> list[str]:
        return remote_live_models(host, cli, proxy) if host else live_models(self.config.managed, cli, proxy)

    def full_model(self, model: str | None, cli: str, proxy: str | None, host: str | None) -> str | None:
        """`model` as the live list of the host the member runs on names it (`resolve_model`). Nothing
        is asked without a model, for an alias the CLI resolves itself (`CliAdapter.model_aliases`), or for
        a CLI that has no list without a gateway."""
        if not model or model.lower() in adapter(cli).model_aliases or not can_list(cli, proxy):
            return model
        return resolve_model(model, self.list_models(cli, proxy, host))

    # -- naming a member --------------------------------------------------------------------

    def _register_proposed(self, team: dict[str, Any], fields: dict[str, Any], say: Any) -> dict[str, Any]:
        """Register a member under a name the model proposes from the team's names. An answer that
        is not a name, or a name taken (by an existing member of any team, active or sleeping, which
        the registration's transaction checks again, or by a session of the team's server), is asked
        again with the rejected answers listed, NAME_ATTEMPTS calls at most. No name is ever chosen
        here: without the team's names, or without a usable answer, the add fails."""
        topic = team["topic"]
        names = self.store.team_member_names(topic=topic)
        if not names:
            raise UsageError(f"team {topic} has no member names to take a theme from: give the new member a name")
        everyone = self.store.team_member_names()
        known = {n.lower() for n in (*names, *everyone)}
        others = [n for n in everyone if n.lower() not in {t.lower() for t in names}]
        rejected: list[str] = []
        for _ in range(NAME_ATTEMPTS):
            say(f"asking {fields['cli']} for a name in the theme of {topic}'s names")
            answer = self.propose_name(topic, names, rejected, others, cli=fields["cli"], model=fields["model"],
                                       proxy=fields["proxy"]).strip()
            ok = len(answer) <= NAME_MAX and ROOT_NAME_RE.fullmatch(answer) is not None
            why = None if ok else "not a name"
            if ok and (answer.lower() in known or self.tmux.session_name(answer) is not None):
                why = "taken"
            if why is None:
                try:
                    return self.store.add_managed_member(topic=topic, name=answer, unused=True, **fields)
                except Conflict:
                    why = "taken"
            rejected.append(f"{answer if ok else repr(answer[:40])} ({why})")
            if ok:
                known.add(answer.lower())
        raise UsageError(f"{fields['cli']} gave no usable name in {NAME_ATTEMPTS} answers ({', '.join(rejected)}): "
                         f"give the new member a name")

    def propose_name(self, topic: str, names: list[str], rejected: list[str], taken: Sequence[str] = (), *, cli: str,
                     model: str | None, proxy: str | None) -> str:
        """One answer of `cli`'s model to `name_prompt`, called as the member's launch would call
        the CLI (its gateway and model), non-interactively, in an empty directory (no project's
        instructions), acting as no agent and no member."""
        argv = adapter(cli).ask_argv(name_prompt(topic, names, rejected, taken), model=model, proxy=proxy)
        env = {k: v for k, v in without_agent_identity(self.env).items() if k != MANAGED_ENV}
        with tempfile.TemporaryDirectory(prefix="dasteam-name-") as cwd:
            return adapter(cli).answer(self.ask_model(argv, env, cwd, NAME_TIMEOUT_S))

    # -- moving a running member ------------------------------------------------------------

    def _check_movable(self, running: dict[str, Any], cli: str) -> None:
        """A running member moves only from this host (its process and transcripts are here)
        and on its own CLI (a conversation does not change CLIs)."""
        name = running["agent_disp"]
        if running.get("host") != host_name():
            raise UsageError(f"{name} runs on {running.get('host')}: a conversation does not move between hosts; "
                             f"end it there (`msg retire`, then exit its CLI), then `add` starts it fresh here")
        if running.get("cli") != cli:
            raise UsageError(f"{name} runs on {running.get('cli')}, not {cli}: add it with --cli {running.get('cli')}, "
                             f"or end it first")
        if not running.get("cli_pid") and not (adapter(cli).shared_server and running.get("thread_id")):
            raise UsageError(f"{name}'s CLI process is not known yet (its Stop hook records it at a turn end, "
                             f"`msg wait` and `msg join` when they run in it); try again once it armed its listener")

    def between_turns(self, agent: str) -> tuple[bool, dict[str, Any] | None]:
        """Whether `agent` runs no turn: a live listener started before the last turn end its Stop
        hook let happen (a listener armed since then belongs to a turn in progress, the one that
        armed it, or a CLI that cannot end it: nothing recorded tells the two apart), or its CLI
        stopped on a failure it does not recover from by itself, a usage limit (`session_outage`,
        read from its transcript now): its last turn ended there, without its Stop hook. Or its
        CLI process, recorded on this host, is gone: a process that does not exist runs no turn,
        however it ended (by hand, a crash). Also its session as read now."""
        sess = self.store.get_session(agent=agent)
        if sess is None:
            return False, sess
        if self._cli_gone(sess):
            return True, sess
        if sess.get("turn_end_at") is not None:
            ended = float(sess["turn_end_at"])
            if any(float(l.get("started_at") or 0.0) <= ended for l in self.store.active_listeners(agent=agent)):
                return True, sess
        transcript = sess.get("transcript_path")
        return bool(transcript and session_outage(str(sess.get("cli") or ""), str(transcript))), sess

    def _cli_gone(self, sess: dict[str, Any]) -> bool:
        """Whether `sess` recorded its CLI process on this host and that process no longer exists."""
        pid = int(sess.get("cli_pid") or 0)
        return pid > 1 and sess.get("host") == host_name() and not pid_alive(pid)

    def _move(self, team: dict[str, Any], member: dict[str, Any], running: dict[str, Any], *, wait_s: float,
              say: Any) -> None:
        """Create the member's session without its CLI, wait until the running CLI is between
        turns, end it, and start the CLI in the session resuming its conversation. A CLI that
        runs in a shared server (see `CliAdapter.shared_server`) has no process to end: the move
        attaches (`_attach`)."""
        name = member["name"]
        ad = adapter(member["cli"])
        recorded = int(running.get("cli_pid") or 0)
        if ad.shared_server and (not recorded or ad.is_shared_server(recorded)):
            self._attach(team, member, running, wait_s=wait_s, say=say)
            return
        note = f"{name}: waiting for the running CLI (pid {running['cli_pid']}) to be between turns, to move it here"
        self.tmux.new_session(name, self._pane_cwd(member), [sys.executable, "-c", f"print({note!r})"])
        say(note)
        deadline = time.monotonic() + wait_s
        while True:
            idle, sess = self.between_turns(name)
            if idle and sess is not None:
                break
            if sess is None:
                raise UsageError(f"{name} ended while it was being moved; `dasteam managed add` it again")
            if time.monotonic() >= deadline:
                raise UsageError(f"{name} did not come between turns in {wait_s:.0f}s (a turn end with its listener "
                                 f"armed, or a stop on a failure such as a usage limit); "
                                 f"its status: {sess.get('status') or '(none)'}")
            time.sleep(self.poll_s)
        pid = int(sess.get("cli_pid") or running["cli_pid"])
        if self._cli_gone(sess):
            say(f"{name}: its CLI (pid {pid}) is gone already")
        else:
            say(f"{name}: ending its running CLI (pid {pid})")
            if not self._end_process(pid, ad.exit_signal, lambda: not pid_alive(pid), member["cli"]):
                raise UsageError(f"{name}'s running CLI (pid {pid}) did not exit after SIGTERM")
        self._wait_pane_ended(name)
        self.tmux.respawn(name, self._pane_cwd(member), self.run_argv(team["topic"], name, fresh=False,
                                                             host=member.get("host"), cwd=member["cwd"],
                                                             start_token=member["start_token"]),
                          env=self._pane_env(member))
        say(f"{name}: started in its session, resuming its conversation")

    def _attach(self, team: dict[str, Any], member: dict[str, Any], running: dict[str, Any], *, wait_s: float,
                say: Any) -> None:
        """Move a member whose CLI is a client of a shared server, as a thread in it: nothing is
        signalled, since ending the server's process would end every session in it. Wait until
        its thread is idle (read through the server's control socket), then start the CLI in the
        session resuming that thread, which connects to the same server. The old terminal client
        still shows the thread: its owner closes it."""
        name = member["name"]
        if member.get("proxy"):
            raise UsageError(f"{name} is added with --proxy={member['proxy']}: the launcher starts a gateway session in its "
                             f"own server (`--no-daemon`), which cannot see its thread {running.get('thread_id')} in the "
                             f"shared server; nothing was signalled: leave (`msg retire --as {name}`, then close its "
                             f"terminal) and `dasteam managed add` it again")
        thread = str(running.get("thread_id") or "")
        note = f"{name}: waiting for its thread {thread} to be idle, to attach it here (no process is ended)"
        self.tmux.new_session(name, self._pane_cwd(member), [sys.executable, "-c", f"print({note!r})"])
        say(note)
        deadline = time.monotonic() + wait_s
        while True:
            try:
                status = self.thread_status(thread)
            except (OSError, EOFError, RuntimeError, ValueError) as e:
                raise UsageError(f"{name}: the thread {thread} cannot be read through the shared server's control "
                                 f"socket ({e}); nothing was signalled: leave (`msg retire --as {name}`, then close "
                                 f"its terminal) and `dasteam managed add` it again") from None
            if status == "idle":
                break
            if time.monotonic() >= deadline:
                raise UsageError(f"{name}'s thread {thread} did not come idle in {wait_s:.0f}s "
                                 f"(its status: {status or '(none)'})")
            time.sleep(self.poll_s)
        self._wait_pane_ended(name)
        self.tmux.respawn(name, self._pane_cwd(member), self.run_argv(team["topic"], name, fresh=False,
                                                             host=member.get("host"), cwd=member["cwd"],
                                                             start_token=member["start_token"]),
                          env=self._pane_env(member))
        say(f"{name}: attached in its session, resuming its thread; its old terminal client still shows the "
            f"thread: close its old terminal")

    def _wait_pane_ended(self, name: str) -> None:
        """Until the process of session `name`'s pane (the note `_move` made it show) has ended, as
        `respawn` needs; its end is not ordered before that of the CLI that was running, so
        when that was gone before the move began, nothing else has waited for it."""
        deadline = time.monotonic() + self.grace_s
        while time.monotonic() < deadline:
            pane = self.tmux.panes().get(name)
            if pane is None or pane.dead:
                return
            time.sleep(0.05)

    def _end_process(self, pid: int, first: int, ended: Any, cli: str) -> bool:
        """Send `first`, then `SIGTERM` after the grace period, until `ended()`; whether it did.
        Never to the shared server of `cli`'s sessions (also when an older registration recorded it
        as a session's CLI): ending it ends them all."""
        if adapter(cli).is_shared_server(pid):
            raise UsageError(f"process {pid} is the shared {cli} server of all its sessions: refusing to signal it")
        for sig in (first, signal.SIGTERM):
            try:
                os.kill(pid, sig)
            except ProcessLookupError:
                return True
            deadline = time.monotonic() + self.grace_s
            while time.monotonic() < deadline:
                if ended():
                    return True
                time.sleep(0.05)
        return bool(ended())

    # -- lifecycle --------------------------------------------------------------------------

    def start(self, name: str, *, fresh: bool = False, reset: bool = False, start_server: bool = True) -> dict[str, Any]:
        """Start the member's CLI in its session unless it runs: resuming its conversation, or
        with `fresh` a new one with its first prompt, with `reset` a new one with the team's reset
        prompt."""
        team = self.team()
        m = self.member(name)
        self._need_server(team, start_server)
        session = self.tmux.session_name(m["name"])
        pane = self.tmux.panes().get(session) if session else None
        if pane is not None and not pane.dead:
            raise UsageError(f"{m['name']} is running (pid {pane.pid})")
        m = self.store.update_managed_member_start_token(topic=team["topic"], name=m["name"],
                                                        start_token=secrets.token_urlsafe(24))
        argv = self.run_argv(team["topic"], m["name"], fresh=fresh, reset=reset, host=m.get("host"), cwd=m["cwd"],
                             start_token=m["start_token"])
        if session is None:
            self.tmux.new_session(m["name"], self._pane_cwd(m), argv, env=self._pane_env(m))
            return {"name": m["name"], "started": True, "session_created": True}
        self.tmux.respawn(session, self._pane_cwd(m), argv, env=self._pane_env(m))
        return {"name": m["name"], "started": True, "session_created": False}

    def stop(self, name: str) -> dict[str, Any]:
        """Ask the member's CLI to exit (its exit signal, then SIGTERM after a grace period);
        the session stays, showing that it ended."""
        self.team()
        return self._stop(self.member(name))

    def _stop(self, m: dict[str, Any]) -> dict[str, Any]:
        """`stop`, for the member as registered when its CLI started: its host says what the pane runs."""
        session = self.tmux.session_name(m["name"])
        pane = self.tmux.panes().get(session) if session else None
        if pane is None or pane.dead or not pane.pid:
            return {"name": m["name"], "stopped": False, "why": "not running"}
        pid = self.cli_pid(m, pane.pid)

        def ended() -> bool:
            now = self.tmux.panes().get(session)
            return (now is None or now.dead) and not pid_alive(pid)

        if not self._end_process(pid, adapter(m["cli"]).exit_signal, ended, m["cli"]):
            raise UsageError(f"{m['name']}'s CLI (pid {pid}) did not exit after SIGTERM")
        return {"name": m["name"], "stopped": True}

    def cli_pid(self, m: dict[str, Any], pane_pid: int) -> int:
        """The process of member `m`'s CLI in its pane, whose pane process is `pane_pid`: the one
        its Stop hook recorded when it runs in the pane (never a shared server, which an older
        registration may have recorded), else the pane's process. A launcher that
        runs the CLI as its child (`agent-dispatch` runs agy so) is the pane's process, and its
        exit signal would end the launcher before the CLI. For a remote registration the local
        pane process is `ssh`, never the remote CLI's recorded process id."""
        last = self.store.cli_session(agent=m["name"], cli=m["cli"])
        if m.get("host"):  # the recorded CLI pid belongs to the remote host; the local pane process is ssh
            return pane_pid
        pid = int((last or {}).get("cli_pid") or 0)
        if pid > 1 and descends_from(pid, pane_pid) and not adapter(m["cli"]).is_shared_server(pid):
            return pid
        return pane_pid

    def restart(self, name: str, *, fresh: bool = False, host: str | None = None, account: str | None = None,
                start_server: bool = True) -> dict[str, Any]:
        """Stop, then start. With `host`, a configured SSH host or this host's own name, the member
        runs there from now on: refused, before anything ends, unless its working directory is there
        and (without `fresh`) its recorded conversation can resume there. A CLI that leaves an SSH
        host is looked for there before the new one starts; `old_cli_unchecked` says why it could not be.
        With `account`, the label of a provider account or `none`, it runs on that account of its host from
        now on: refused, before anything ends, unless the account is ready there."""
        if account is not None:
            return self._restart_on_account(name, account, fresh=fresh, host=host, start_server=start_server)
        if host is None:
            self.stop(name)
            return self.start(name, fresh=fresh, start_server=start_server)
        moved = self._move_to_host(name, host, fresh=fresh)
        return {**self.start(name, fresh=fresh, start_server=start_server), **moved}

    def _move_to_host(self, name: str, host: str, *, fresh: bool) -> dict[str, Any]:
        """`restart` with `host`, up to the start: the member is stopped and registered there."""
        topic = self.team()["topic"]
        m = self.member(name)
        to = None if host == self.host else self.remote_host(topic, host)  # None: registered as local
        if to is None:
            if not Path(m["cwd"]).is_dir():
                raise UsageError(f"{m['name']}'s working directory: {m['cwd']}: no such directory on {self.host}")
        else:
            try:
                self.remote_dirs(topic, to, m["cwd"])
            except NotFound as e:
                raise UsageError(f"{m['name']}'s working directory: {e}") from None
        if m.get("account"):  # each machine has accounts of its own
            self._check_account(topic, to, m["account"], m["cwd"])
        if not fresh:
            self._check_resumable_on(topic, to, m)
        old = m.get("host")
        last = self.store.cli_session(agent=m["name"], cli=m["cli"])
        unchecked = None
        # Registered before the CLI ends, so a store that cannot do it (older code) ends nothing.
        self.store.set_managed_member_host(topic=topic, name=m["name"], host=to)
        try:
            self._stop(m)
            if old and old != to:
                unchecked = self._check_ended_on(topic, old, m, last)
        except BaseException:
            self.store.set_managed_member_host(topic=topic, name=m["name"], host=old)
            raise
        return {"host": host, **({"old_cli_unchecked": f"{old}: {unchecked}"} if unchecked else {})}

    def _restart_on_account(self, name: str, account: str, *, fresh: bool, host: str | None,
                            start_server: bool) -> dict[str, Any]:
        """`restart` with `account`: registered before the CLI ends, as its host is, and taken back when
        the member could not be stopped or moved. Once it is stopped it stays on the new account, also
        when it does not start: the error says so."""
        topic, m = self.team()["topic"], self.member(name)
        to = account_for(m["cli"], account) if account != NO_ACCOUNT else None
        if to and m.get("proxy"):
            raise UsageError(f"{m['name']} runs through the LLM gateway ({m['proxy']}), not on an account")
        if to and host is None:  # with a host, `_move_to_host` checks it there
            self._check_account(topic, m.get("host"), to, m["cwd"])
        old = m.get("account")
        self.store.set_managed_member_account(topic=topic, name=m["name"], account=to)
        try:
            moved: dict[str, Any] = {}
            if host is None:
                self._stop(m)
            else:
                moved = self._move_to_host(name, host, fresh=fresh)
        except BaseException:
            self.store.set_managed_member_account(topic=topic, name=m["name"], account=old)
            raise
        try:
            return {**self.start(m["name"], fresh=fresh, start_server=start_server), **moved, "account": to}
        except (UsageError, NotFound, Conflict, TmuxError, OSError) as e:
            raise UsageError(f"{m['name']} is stopped and did not start: {e}. {self._stands_on(m['name'], to)}") from e

    @staticmethod
    def _stands_on(name: str, account: str | None) -> str:
        where = f"on account {account}" if account else "on its host's own login"
        return f"It is registered {where} now: `dasteam managed start {name}` tries again there"

    def reset(self, name: str, *, start_server: bool = True) -> dict[str, Any]:
        """Stop the member's CLI when it runs (as `stop`: a hung CLI ends on SIGTERM), then start a
        new conversation with the team's reset prompt: it recovers from what it recorded, not
        from its context."""
        self.stop(name)
        return self.start(name, reset=True, start_server=start_server)

    def restore(self) -> dict[str, Any]:
        """After the server ended (a host or container restart): start it, recreate every
        member's session and resume each CLI that does not run."""
        team = self.team()
        started = self.start_server(team)
        out = []
        panes = self.tmux.panes()
        for m in self.store.list_managed_members(topic=team["topic"]):
            session = next((s for s in panes if s.lower() == m["name"].lower()), None)
            pane = panes.get(session) if session else None
            if pane is not None and not pane.dead:
                out.append({"name": m["name"], "action": "running"})
                continue
            m = self.store.update_managed_member_start_token(topic=team["topic"], name=m["name"],
                                                            start_token=secrets.token_urlsafe(24))
            argv = self.run_argv(team["topic"], m["name"], fresh=False, host=m.get("host"), cwd=m["cwd"],
                                 start_token=m["start_token"])
            if session is None:
                self.tmux.new_session(m["name"], self._pane_cwd(m), argv, env=self._pane_env(m))
                out.append({"name": m["name"], "action": "created"})
            else:
                self.tmux.respawn(session, self._pane_cwd(m), argv, env=self._pane_env(m))
                out.append({"name": m["name"], "action": "respawned"})
        return {"topic": team["topic"], "server_started": started, "members": out}

    def remove(self, name: str, *, force: bool = False) -> dict[str, Any]:
        """End the member's session and unregister it; refused while it has not retired from
        `msg` (an active session), unless `force`. Its sessions in the team count as retired from then on."""
        team = self.team()
        m = self.member(name)
        live = self.store.get_session(agent=m["name"])
        if live is not None and team["topic"] in (live.get("topics") or []) and not force:
            raise UsageError(f"{m['name']} has not retired (`msg retire --as {m['name']}`, or `remove --force`)")
        self.tmux.kill_session(self.tmux.session_name(m["name"]) or m["name"])
        return external_member(self.store.remove_managed_member(topic=team["topic"], name=m["name"], retire=True))

    def attach_argv(self, name: str) -> tuple[list[str], dict[str, str]]:
        """The command that attaches this terminal to the member's session, and its environment:
        inside a client of the team's server the client switches to it, elsewhere tmux attaches
        (also from inside another tmux, which would refuse to nest)."""
        self.team()
        session = self.tmux.session_name(name)
        if session is None:
            raise UsageError(f"no session {name} in the team's server (`dasteam managed list`)")
        env = dict(self.tmux.env)
        sock = _tmux_socket(self.env.get("TMUX"))
        if sock is not None and Path(sock) == self.tmux.socket_path():
            return self.tmux.argv("switch-client", "-t", f"={session}"), env
        env.pop("TMUX", None)
        return self.tmux.attach_argv(session), env

    # -- plain shells -----------------------------------------------------------------------

    def open_shell(self, host: str | None = None) -> dict[str, Any]:
        """A plain shell in the team's server (docs/managed.md, "Plain shells"): what tmux runs in a
        new window, a login shell, in the server's $HOME, in a new session `_shell-<N>` with the
        lowest number no session has. No member: no registration, start token or prompt. The
        caller serialises opens (two could take one number; the second then fails).

        With `host` the session runs an SSH login there, in the login's home on that host. Only a
        host that a member of the team is registered to run on, and that is configured for the team
        as for starting that member; the answer then names the host and no `cwd`, which is not known."""
        team = self.team()
        if host is not None:
            host = self.remote_host(team["topic"], host)
            if not any(m.get("host") == host for m in self.store.list_managed_members(topic=team["topic"])):
                raise UsageError(f"no member of {team['topic']} runs on {host}")
        self._need_server(team, False)
        taken = {n for s in self.tmux.panes() if (n := shell_number(s)) is not None}
        number = next(n for n in range(1, len(taken) + 2) if n not in taken)
        home = self.tmux.server_env("HOME") or self.tmux.env.get("HOME") or str(Path.home())
        if host is not None:
            self.tmux.new_shell(shell_session(number), home, host=host, argv=self._ssh_login(host))
            return {"name": f"shell-{number}", "number": number, "host": host}
        self.tmux.new_shell(shell_session(number), home)
        return {"name": f"shell-{number}", "number": number, "cwd": home}

    def close_shell(self, number: int, *, force: bool = False) -> dict[str, Any]:
        """End plain shell `number` (its session). While a process other than the shell runs in it
        (a child of the shell, in the foreground or not) it stays, and the answer names those
        processes, unless `force`. A shell on an execution host is closed at once: what runs
        here is its ssh, always, and what runs there is not known here."""
        self.team()
        session = shell_session(number)
        pane = self.tmux.panes().get(session)
        if pane is None:
            raise NotFound(f"no plain shell shell-{number}")
        busy = [name for _pid, name in children(pane.pid)] if pane.pid and not pane.dead and not pane.host else []
        if busy and not force:
            return {"name": f"shell-{number}", "closed": False, "running": busy}
        self.tmux.kill_session(session)
        return {"name": f"shell-{number}", "closed": True, "running": busy}

    # -- state ------------------------------------------------------------------------------

    def local_state(self, tmux: Tmux | None = None) -> dict[str, Any]:
        """What runs in the team's server (or in `tmux`): per session its pane (see `tmux.Pane`).
        `ssh_shells`: this code opens a plain shell on a member's execution host (`open_shell`); a
        bridge from before it would ignore the host asked for and open one here."""
        tmux = tmux or self.tmux
        running = tmux.running()
        return {"host": self.host, "os_host": host_name(), "home": str(self.config.home.resolve()),
                "t": now_ts(), "server": running, "ssh_shells": True,
                "sessions": {name: p.as_dict() for name, p in (tmux.panes() if running else {}).items()}}

    def host_state(self, team: dict[str, Any], *, local: bool = True) -> dict[str, Any] | None:
        """The live state of `team`'s host: read here on the host itself (with `local`), else
        as its bridge last published it; None when unknown (the host is offline)."""
        if local and team["host"] == self.host:
            return self.local_state(self.tmux if team["socket"] == self.tmux.socket else self.tmux.at(team["socket"]))
        return published_state(self.store, team)

    def publish_state(
        self,
        code: dict[str, Any] | None = None,
        screens: Mapping[str, dict[str, Any]] | None = None,
    ) -> dict[str, Any]:
        """Publish the team's state for `list` elsewhere, the monitor and the dashboard; `code`,
        from the bridge, says whether the code it runs is still that of its checkout; `screens`,
        from the bridge's pane watcher, reports live member panes waiting on a dialog or
        unresponsive (pruned to panes currently running)."""
        topic = self.team()["topic"]
        state = self.local_state()
        if code is not None:
            state["code"] = code
        if screens is not None:
            running = {k.lower() for k, v in state["sessions"].items() if v.get("running")}
            state["screens"] = {k: dict(v) for k, v in screens.items() if k.lower() in running}
        self.store.report_service(name=state_name(self.host, topic), data=state, fresh_s=STATE_FRESH_S)
        return state

    def list(self, topic: str | None = None, *, local: bool = True) -> list[dict[str, Any]]:
        """The managed teams (or `topic`'s), with per member its session's state, and apart from
        the members the plain shells of the team's server (`shells`, as `shell_entries`), and whether
        its bridge opens one on a member's execution host (`ssh_shells`). A member's `cgroup` is what its
        session's cgroup holds (`published_sessions`), and `in_cgroup` whether its running session has
        one; None when it does not run, or its host has no cgroups or does not say."""
        out = []
        teams = self.store.list_managed_teams()  # first: a store daemon from before managed teams has none
        cgroups, cgroup_hosts = published_sessions(self.store)
        for team in teams:
            if topic is not None and team["topic"] != topic.lower():
                continue
            state = self.host_state(team, local=local)
            sessions = {k.lower(): v for k, v in ((state or {}).get("sessions") or {}).items()}
            members = []
            for m in self.store.list_managed_members(topic=team["topic"]):
                session = sessions.get(m["name"].lower())
                cgroup = cgroups.get((team["topic"], m["name"].lower()))
                counted = bool(session and session.get("running")) and cgroup_hosts.get(m.get("host") or team["host"], False)
                members.append({**external_member(m), "session": session, "state_known": state is not None,
                                "cgroup": cgroup, "in_cgroup": cgroup is not None if counted else None})
            out.append({"topic": team["topic"], "host": team["host"], "bridge_url": team.get("bridge_url"),
                        "online": state is not None, "server": (state or {}).get("server"),
                        "bridge_code": (state or {}).get("code"), "members": members,
                        "shells": shell_entries((state or {}).get("sessions") or {}),
                        "ssh_shells": bool((state or {}).get("ssh_shells"))})
        return out

    # -- the member's CLI -------------------------------------------------------------------

    def run(self, topic: str, name: str, *, fresh: bool = False, reset: bool = False) -> int:
        """`dasteam managed run NAME --team T`, in the member's pane: exec its CLI with the
        environment of the host's dasteam (this store) and `DASTEAM_MANAGED`, less any other
        agent's identity. It resumes the member's conversation when it can, with the resume prompt;
        with `fresh`, or when there is none to resume, it starts a new one with the first prompt;
        with `reset` a new one with the reset prompt. A recorded sub-agent allowance, read now, ends
        each of them."""
        team = self.store.managed_team(topic=topic)
        m = self.store.managed_member(topic=topic, name=name) if team else None
        if team is None or m is None:
            raise UsageError(f"{name} is not a member of managed team {topic}")
        ad = adapter(m["cli"])
        resume = None
        last = None
        if not fresh and not reset:
            last = self.store.cli_session(agent=m["name"], cli=m["cli"])
            # A conversation of another host resumes here only when its transcript is here too (a shared
            # directory, `restart --host`).
            resume = ad.resume_id(last) if last and (last.get("host") == host_name() or transcript_here(last)) else None
        if reset:
            prompt = self.render_prompt(team.get("reset_template") or DEFAULT_RESET_TEMPLATE, team, m)
        elif resume:
            if last and team["topic"] not in (last.get("topics") or []):
                prompt = self.render_prompt(DEFAULT_MOVE_TEMPLATE, team, m)
            else:
                prompt = self.render_prompt(team.get("resume_template") or DEFAULT_RESUME_TEMPLATE, team, m)
        else:
            prompt = self.first_prompt(team, m)
        if line := allowance_line(m.get("offers")):
            prompt = f"{prompt.rstrip()}\n{line}"
        env = {k: v for k, v in self.env.items() if k not in AGENT_IDENTITY_ENV}
        env[MANAGED_ENV] = f"{team['topic']}/{m['name']}"
        env["DASTEAM_HOME"] = str(self.config.home)
        if self.config.url:
            env["DASTEAM_URL"] = self.config.url
        else:
            env.pop("DASTEAM_URL", None)
        # A variable of an account whose session or server started this one names another login.
        for var in HOME_ENV.values():
            if var in env and self.accounts.is_ours(env[var]):
                del env[var]
        account = None if m.get("proxy") else m.get("account") or self.accounts.default(m["cli"])
        try:
            self._enter_account(m, account, env, resume, last)
        except (UsageError, OSError) as e:
            print(f"dasteam managed: {m['name']}: {e}. {self._stands_on(m['name'], m.get('account'))}",
                  file=sys.stderr, flush=True)
            return 1
        # The member's tool commands (its `msg join` first) are in its session as its CLI is. The start
        # token only for a member with an execution host, the one `join_refusal` checks it for: an
        # option is on the CLI's command line, which every user of the host can read.
        tool_env = {k: env[k] for k in MEMBER_ENV if k in env and (k != MANAGED_START_ENV or m.get("host"))}
        # Without a URL here the server's own DASTEAM_URL would reach them: an empty one is unset to
        # `load_config`, so they resolve the store as the CLI's own processes do.
        tool_env.setdefault("DASTEAM_URL", "")
        if account and m["cli"] == "codex":  # its `dasteam watch` finds the account's server by it
            tool_env[HOME_ENV["codex"]] = env[HOME_ENV["codex"]]
        argv = ad.launch_argv(prompt, resume, model=m.get("model"), args=m.get("args") or [], proxy=m.get("proxy"),
                              tool_env=tool_env, env=env)
        how = f"resuming {resume}" if resume else "reset" if reset else "fresh"
        print(f"dasteam managed: {m['name']} ({m['cli']}{f' as {account}' if account else ''}, {how}) in {m['cwd']} at "
              f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')}", flush=True)
        self._enter_cgroup(team["topic"], m["name"])
        try:
            os.chdir(m["cwd"])
            os.execvpe(argv[0], argv, env)
        except OSError as e:
            print(f"dasteam managed: cannot start {argv[0]}: {e}", file=sys.stderr, flush=True)
            return 127
        return 0  # not reached

    def _enter_account(self, m: dict[str, Any], account: str | None, env: dict[str, str], resume: str | None,
                       last: dict[str, Any] | None) -> None:
        """Point `env`, the environment of member `m`'s CLI, at provider account `account` (None: the
        host's own login). For Codex: the account's shared server runs, and no other server of this
        host has the conversation `resume` open any more."""
        if account:
            env.update(self.accounts.prepare(account, m["cwd"]))
        if m["cli"] != "codex" or not self.accounts.enabled or m.get("proxy"):
            return
        if account:
            # The server is every session's on the account, no member's; its hooks find the store by its environment.
            own = (MANAGED_ENV, MANAGED_START_ENV, "TMUX", "TMUX_PANE")
            self.accounts.start_server(account, {k: v for k, v in env.items() if k not in own})
        if resume:
            self.accounts.build_for((last or {}).get("transcript_path"))
            self.accounts.wait_released(resume, account, say=lambda text: print(f"dasteam managed: {m['name']}: {text}",
                                                                                flush=True))

    def _enter_cgroup(self, topic: str, name: str) -> None:
        """Put this process, the member's CLI from here on, in the member's cgroup (docs/managed.md,
        "A session's cgroup"). A failure is said in the pane and never keeps the CLI from starting."""
        mem, cpu, wrong = session_limits(self.config.managed)
        for line in wrong:
            print(f"dasteam managed: {line}", file=sys.stderr, flush=True)
        try:
            session_cgroup.enter(topic, name, mem_high_gib=mem, cpu_max_cores=cpu)
        except OSError as e:
            print(f"dasteam managed: {name} runs without a cgroup of its own, so without limits: {e}",
                  file=sys.stderr, flush=True)


__all__ = ["CONTROLS", "DEFAULT_MOVE_TEMPLATE", "DEFAULT_PROMPT", "DEFAULT_RESET_TEMPLATE", "DEFAULT_RESUME_TEMPLATE",
           "MANAGED_ENV", "MANAGED_START_ENV", "MEMBER_ENV", "Managed", "SOCKET", "fill_prompt", "join_refusal",
           "name_prompt", "published_state", "root_name", "run_model"]
