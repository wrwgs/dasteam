"""Managed teams (docs/managed.md): a topic bound to one host, one tmux session per root member.

`Managed` is the code of the `dasteam managed` commands; the terminal bridge runs the same code
for its controls. The store holds the registrations (`managed_teams`, `managed_members`); what
runs is the team's tmux server on its host.
"""

from __future__ import annotations

import os
import re
import secrets
import shutil
import sys
import time
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from ..adapters.base import AGENT_IDENTITY_ENV, SUPPORTED_CLIS, without_agent_identity
from ..adapters.launch import adapter
from ..config import DasteamConfig
from ..util import UsageError, now_ts, validate_agent
from .tmux import SOCKET, Tmux

# Set by `dasteam managed run` for the CLI of a member: `<topic>/<name>`.
MANAGED_ENV = "DASTEAM_MANAGED"
# The placeholders of a first-prompt template.
PLACEHOLDERS = ("name", "role", "team", "host", "cwd")
DEFAULT_PROMPT = ("Join {team} as {name} with role {role} (`msg join --as {name} --topic {team} --role {role}`) "
                  "and follow the team skill.")
ROOT_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_-]*$")


def fill_prompt(template: str, values: Mapping[str, str]) -> str:
    """`template` with `{name}`, `{role}`, `{team}`, `{host}` and `{cwd}` filled in; other braces
    stay as they are, so a template may quote code."""
    return re.sub(r"\{(" + "|".join(PLACEHOLDERS) + r")\}", lambda m: str(values[m.group(1)]), template)


def root_name(name: str) -> str:
    """A root member's name, which is its session's name; a sub-agent has no session."""
    _, disp = validate_agent(name)
    if not ROOT_NAME_RE.match(disp):
        raise UsageError(f"{disp} is a sub-agent: it lives in its parent's session and gets none")
    return disp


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
    """Why root member `agent` may not join `topics` here: a managed team's root member joins
    only from its own session in the team's server (`DASTEAM_MANAGED` and `$TMUX`, as `dasteam
    managed run` sets them). None when it may."""
    for topic in topics:
        team = store.managed_team(topic=topic)
        if team is None:
            continue
        member = store.managed_member(topic=team["topic"], name=agent)
        mine = (env.get(MANAGED_ENV) or "").lower() == f"{team['topic']}/{agent}".lower()
        sock = _tmux_socket(env.get("TMUX"))
        if member is not None and mine and sock is not None and Path(sock).name == team["socket"]:
            continue
        where = f"`dasteam managed attach {member['name']}` on {team['host']}" if member else \
            f"`dasteam managed add {agent} --cli ... --role ... --cwd ...` on {team['host']}"
        return (f"{team['topic']} is a managed team: its member {agent} joins from its own session ({where}), "
                f"not from here")
    return None


class Managed:
    """The managed team of this host (`[queue] local_name`), and the commands on it."""

    def __init__(self, store: Any, config: DasteamConfig, *, tmux: Tmux | None = None, host: str | None = None,
                 dasteam: list[str] | None = None, env: Mapping[str, str] | None = None) -> None:
        self.store = store
        self.config = config
        self.host = host or config.queue_local_name
        self.env = dict(env if env is not None else os.environ)
        self.tmux = tmux or Tmux(env=without_agent_identity(self.env))
        self.dasteam = dasteam or dasteam_argv()

    # -- the team ---------------------------------------------------------------------------

    def team(self) -> dict[str, Any]:
        team = self.store.managed_team(host=self.host)
        if team is None:
            raise UsageError(f"{self.host} has no managed team (`dasteam managed create --team T`)")
        return team

    def create(self, topic: str, prompt_template: str | None = None) -> dict[str, Any]:
        """Bind `topic` to this host and start its tmux server."""
        team = self.store.create_managed_team(host=self.host, topic=topic, socket=self.tmux.socket,
                                              bridge_token=secrets.token_urlsafe(24),
                                              prompt_template=prompt_template)
        try:
            started = self.tmux.start_server()
        except Exception:
            self.store.delete_managed_team(host=self.host)
            raise
        return {**team, "server_started": started}

    def set_template(self, text: str) -> dict[str, Any]:
        self.team()
        return self.store.update_managed_team(host=self.host, prompt_template=text)

    def destroy(self, *, force: bool = False) -> dict[str, Any]:
        """Unbind the topic and stop the server; refused while a member's CLI runs, unless `force`."""
        team = self.team()
        running = sorted(name for name, p in self.tmux.panes().items() if not p.dead)
        if running and not force:
            raise UsageError(f"{len(running)} session(s) still run: {', '.join(running)} "
                             f"(`dasteam managed stop NAME`, or `destroy --force` ends them)")
        self.tmux.kill_server()
        res = self.store.delete_managed_team(host=self.host)
        return {**res, "ended": running}

    # -- members ----------------------------------------------------------------------------

    def member(self, name: str) -> dict[str, Any]:
        team = self.team()
        m = self.store.managed_member(topic=team["topic"], name=name)
        if m is None:
            raise UsageError(f"{name} is not a member of managed team {team['topic']}")
        return m

    def first_prompt(self, team: dict[str, Any], member: dict[str, Any]) -> str:
        if member.get("prompt"):
            return str(member["prompt"])
        values = {"name": member["name"], "role": member["role"], "team": team["topic"], "host": team["host"],
                  "cwd": member["cwd"]}
        return fill_prompt(team.get("prompt_template") or DEFAULT_PROMPT, values)

    def run_argv(self, topic: str, name: str, *, fresh: bool) -> list[str]:
        """The command a member's pane runs: `dasteam managed run NAME --team T`, on this store."""
        store_args = ["--home", str(self.config.home)] + (["--url", self.config.url] if self.config.url else [])
        return [*self.dasteam, *store_args, "managed", "run", name, "--team", topic, *(["--fresh"] if fresh else [])]

    def _need_server(self, start: bool) -> None:
        if self.tmux.running():
            return
        if not start:
            raise UsageError("the team's tmux server does not run: run `dasteam managed restore` on the host")
        self.tmux.start_server()

    def add(self, name: str, *, cli: str, role: str, cwd: str, model: str | None = None,
            prompt: str | None = None, args: list[str] | None = None, start_server: bool = True) -> dict[str, Any]:
        """Register a member and create its session, which starts its CLI with its first prompt."""
        name = root_name(name)
        if cli not in SUPPORTED_CLIS:
            raise UsageError(f"unknown CLI {cli!r} (expected {'|'.join(SUPPORTED_CLIS)})")
        path = Path(cwd).expanduser()
        if not path.is_absolute():
            raise UsageError(f"--cwd {cwd}: give an absolute directory")
        if not path.is_dir():
            raise UsageError(f"--cwd {cwd}: no such directory on {self.host}")
        team = self.team()
        self._need_server(start_server)
        if (taken := self.tmux.session_name(name)) is not None:
            raise UsageError(f"the team's server already has a session {taken}")
        member = self.store.add_managed_member(topic=team["topic"], name=name, cli=cli, role=role, cwd=str(path),
                                               model=model or None, args=list(args or []), prompt=prompt or None)
        try:
            self.tmux.new_session(member["name"], member["cwd"], self.run_argv(team["topic"], member["name"], fresh=True))
        except Exception:
            self.store.remove_managed_member(topic=team["topic"], name=member["name"])
            raise
        return member

    def remove(self, name: str, *, force: bool = False) -> dict[str, Any]:
        """End the member's session and unregister it; refused while it has not retired from
        `msg` (an active session), unless `force`."""
        team = self.team()
        m = self.member(name)
        live = self.store.get_session(agent=m["name"])
        if live is not None and team["topic"] in (live.get("topics") or []) and not force:
            raise UsageError(f"{m['name']} has not retired (`msg retire --as {m['name']}`, or `remove --force`)")
        self.tmux.kill_session(self.tmux.session_name(m["name"]) or m["name"])
        return self.store.remove_managed_member(topic=team["topic"], name=m["name"])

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

    # -- state ------------------------------------------------------------------------------

    def local_state(self) -> dict[str, Any]:
        """What runs in this host's server: per session its pane (see `tmux.Pane`)."""
        running = self.tmux.running()
        return {"host": self.host, "t": now_ts(), "server": running,
                "sessions": {name: p.as_dict() for name, p in (self.tmux.panes() if running else {}).items()}}

    def host_state(self, team: dict[str, Any]) -> dict[str, Any] | None:
        """The live state of `team`'s host: read here on the host itself; None when unknown."""
        if team["host"] == self.host:
            return self.local_state()
        return None

    def list(self, topic: str | None = None) -> list[dict[str, Any]]:
        """The managed teams (or `topic`'s), with per member its session's state."""
        out = []
        for team in self.store.list_managed_teams():
            if topic is not None and team["topic"] != topic.lower():
                continue
            state = self.host_state(team)
            sessions = {k.lower(): v for k, v in ((state or {}).get("sessions") or {}).items()}
            members = []
            for m in self.store.list_managed_members(topic=team["topic"]):
                members.append({**m, "session": sessions.get(m["name"].lower()), "state_known": state is not None})
            out.append({"topic": team["topic"], "host": team["host"], "bridge_url": team.get("bridge_url"),
                        "online": state is not None, "server": (state or {}).get("server"), "members": members})
        return out

    # -- the member's CLI -------------------------------------------------------------------

    def run(self, topic: str, name: str, *, fresh: bool = False) -> int:
        """`dasteam managed run NAME --team T`, in the member's pane: exec its CLI with the
        environment of the host's dasteam (this store) and `DASTEAM_MANAGED`, less any other
        agent's identity."""
        team = self.store.managed_team(topic=topic)
        m = self.store.managed_member(topic=topic, name=name) if team else None
        if team is None or m is None:
            raise UsageError(f"{name} is not a member of managed team {topic}")
        ad = adapter(m["cli"])
        resume = None
        prompt = None if resume else self.first_prompt(team, m)
        argv = ad.launch_argv(prompt, resume, model=m.get("model"), args=m.get("args") or [])
        env = {k: v for k, v in self.env.items() if k not in AGENT_IDENTITY_ENV}
        env[MANAGED_ENV] = f"{team['topic']}/{m['name']}"
        env["DASTEAM_HOME"] = str(self.config.home)
        if self.config.url:
            env["DASTEAM_URL"] = self.config.url
        else:
            env.pop("DASTEAM_URL", None)
        how = f"resuming {resume}" if resume else "fresh"
        print(f"dasteam managed: {m['name']} ({m['cli']}, {how}) in {m['cwd']} at "
              f"{time.strftime('%Y-%m-%d %H:%M:%S %Z')}", flush=True)
        try:
            os.chdir(m["cwd"])
            os.execvpe(argv[0], argv, env)
        except OSError as e:
            print(f"dasteam managed: cannot start {argv[0]}: {e}", file=sys.stderr, flush=True)
            return 127
        return 0  # not reached


__all__ = ["DEFAULT_PROMPT", "MANAGED_ENV", "Managed", "SOCKET", "fill_prompt", "join_refusal", "root_name"]
