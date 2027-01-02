# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""How each agent CLI is started in a managed member's session (`dasteam managed run`).

An adapter knows its CLI's command line for a first prompt and for resuming a conversation
(`launch_argv`), which of the ids a session row records its CLI resumes by (`resume_id`), the
signal that asks it to exit as when its terminal closes (`exit_signal`), the processes between
it and its hooks and tool commands (`helpers`), which `cli_process` passes on its way to the CLI,
and the shared server its sessions run in, if it has one (`shared_server`), which is no session's
CLI and is never recorded or signalled. A CLI whose tool commands run in that server sets the
member's environment in them through its own options (`tool_env`). It also knows how the CLI asks
its model one prompt non-interactively (`ask_argv`), which names a member added without a name.
"""

from __future__ import annotations

import json
import os
import signal
from dataclasses import dataclass
from collections.abc import Callable, Mapping
from typing import Any

from ..platform.metrics import is_container
from ..platform.process import cli_process, cmdline
from .base import SUPPORTED_CLIS
from .codex import default_codex_socket, list_models

# The LLM gateways the launcher of `claude`, `codex` and `agy` (dev-config's `agent-dispatch`)
# takes as `--proxy=<gateway>`, its first argument only.
PROXIES = ("prod", "staging")


def codex_tool_env(env: Mapping[str, str]) -> list[str]:
    """Codex's options that set `env` in its thread's tool commands: one `-c` each, the value a
    TOML string (a JSON string is one)."""
    return [opt for name, value in env.items() for opt in ("-c", f"shell_environment_policy.set.{name}={json.dumps(value)}")]


@dataclass(frozen=True)
class CliAdapter:
    cli: str
    executable: str
    model_flag: str
    # The resume command line before the id: `claude --resume <id>`, `codex resume <id>`.
    resume_prefix: tuple[str, ...]
    # Between the options and the first prompt (for a CLI that takes it as an option's value).
    prompt_flag: tuple[str, ...] = ()
    # How the CLI runs one prompt non-interactively and prints the answer (`ask_argv`): what precedes
    # the options (a subcommand), and what precedes the prompt.
    print_args: tuple[str, ...] = ()
    print_flag: tuple[str, ...] = ("-p",)
    # Whether that run prints what it narrates before the answer (Grok Build does: "I'll check ..."),
    # so that the answer is its last non-empty line.
    answer_last: bool = False
    # Whether the resume id follows the options, as a subcommand's argument.
    resume_id_last: bool = False
    # The session row field the CLI's conversation id is in, first choice first.
    resume_fields: tuple[str, ...] = ("session_id",)
    # A CLI exits cleanly when its terminal hangs up; `SIGTERM` follows after a grace period.
    exit_signal: int = signal.SIGHUP
    # Whether its command is a launcher that takes the LLM gateway (`--proxy=prod|staging`) as its
    # first argument and strips it before the CLI's own (`agent-dispatch`, see `PROXIES`).
    proxy: bool = True
    # The command names of the processes the CLI runs its hooks and tool commands in, below it and
    # above their shells: not the CLI, though they descend from it. Ending one leaves the CLI running.
    helpers: frozenset[str] = frozenset()
    # The argument of the command line of the one server per host that its sessions run in, as
    # their terminal clients' threads: Codex's `codex app-server`. The server runs the hooks and
    # tool commands of every session, so it is no session's CLI: ending it ends all of them.
    shared_server: str | None = None
    # How a session of this CLI arms its listener, as the team skill gives it for the CLI: `{name}`
    # and `{team}` are the member's, `{manager}` is " --manager" for a manager, `{free}` is the
    # `--free` option it declares (none for an architect) and empty otherwise.
    listener: str = 'background `msg wait --status "..."{free}{manager}`'

    def listener_for(self, name: str, team: str, *, manager: bool, architect: bool, free: str | None) -> str:
        """The command text that arms a listener for `name` of `team` in this CLI. An architect
        declares no free slots; the others declare theirs, `free` as last recorded (`L6=1,L5=2`,
        `0` when none), else a placeholder for what they have."""
        declared = "" if architect else f" --free {free or '<your free slots>'}"
        return self.listener.format(name=name, team=team, manager=" --manager" if manager else "", free=declared)
    # The options that connect a client to that server (`codex --remote unix://SOCKET`). Without
    # them a client given a model or an effort starts a server of its own, and its thread is then
    # not on the shared server's control socket, where hooks, watchers and recovery reach it.
    # Not for a gateway session (`--proxy`): its launcher runs it without the shared server.
    connect: Callable[[Mapping[str, str] | None], list[str]] | None = None
    # Options always passed to the CLI on interactive launch, unless already present in `args`.
    default_args: tuple[str, ...] = ()
    # Options added only in a container, where the container is the boundary and no prompt is wanted.
    container_args: tuple[str, ...] = ()
    # The options that set variables in the environment of the CLI's tool commands, for a CLI that
    # does not run them below its own process: Codex runs them in the shared server, whose
    # environment is the server's, not the client's (`codex -c shell_environment_policy.set.NAME=`,
    # a thread's setting, taken on start and on resume). None: they inherit the CLI's environment.
    tool_env: Callable[[Mapping[str, str]], list[str]] | None = None
    # How the CLI is asked on this host which models it offers, within the given seconds: the
    # names its model option takes, in the CLI's order; it raises when it cannot answer. Only for
    # a session without a gateway (a gateway's list: `[managed.gateways.<name>] models_command`).
    # None: the CLI has no such query.
    models_query: Callable[[float], list[str]] | None = None
    # The names its model option takes that name no model but are resolved by the CLI or its launcher,
    # through a gateway too: an add passes them as given and never looks them up in a live list.
    model_aliases: frozenset[str] = frozenset()

    def is_shared_server(self, pid: int) -> bool:
        """THE predicate of a process shared by sessions: whether `pid` runs this CLI's executable
        with its `shared_server` argument. Nothing records or signals such a process. False for a
        CLI without one, and for a process that is gone."""
        if self.shared_server is None or (argv := cmdline(pid)) is None:
            return False
        return os.path.basename(argv[0]) == self.executable and self.shared_server in argv[1:]

    def own_process(self) -> int | None:
        """The process of this CLI that runs this process, a hook or a tool command (`msg wait`);
        None when that is its shared server."""
        return cli_process(helpers=self.helpers, shared=self.is_shared_server)

    def launch_argv(
        self, prompt: str | None, resume_id: str | None, *, model: str | None = None, args: list[str] | tuple[str, ...] = (),
        proxy: str | None = None, tool_env: Mapping[str, str] | None = None, env: Mapping[str, str] | None = None,
    ) -> list[str]:
        """The CLI's command line, with the first prompt for the resumed or fresh conversation, and
        `proxy` (a gateway of `PROXIES`) as the launcher's first argument. `tool_env`: variables its
        tool commands must see, set by the CLI's options when they do not inherit its environment.
        `env`: the environment it will run in (None: this process's), which says whose shared server it
        connects to."""
        head = [self.executable, *self.proxy_argv(proxy)]
        connect = self.connect(env) if self.connect and proxy is None else []
        env_opts = self.tool_env(tool_env) if self.tool_env and tool_env else []
        defaults = [a for a in self.default_args if a not in args]
        if self.container_args and is_container():
            defaults += [a for a in self.container_args if a not in args]
        opts = [*connect, *env_opts, *([self.model_flag, model] if model else []), *defaults, *args]
        first_input = [*self.prompt_flag, prompt] if prompt else []
        if resume_id:
            if self.resume_id_last:
                return [*head, *self.resume_prefix, *opts, resume_id, *first_input]
            return [*head, *self.resume_prefix, resume_id, *opts, *first_input]
        return [*head, *opts, *first_input]

    def ask_argv(self, prompt: str, *, model: str | None = None, proxy: str | None = None) -> list[str]:
        """The command line that asks the CLI's model `prompt` once, non-interactively, and prints its
        answer: through the same launcher and gateway as `launch_argv`."""
        return [self.executable, *self.proxy_argv(proxy), *self.print_args,
                *([self.model_flag, model] if model else []), *self.print_flag, prompt]

    def proxy_argv(self, proxy: str | None) -> list[str]:
        """The launcher's gateway argument; refused for a gateway the launcher does not take."""
        if proxy is None:
            return []
        if not self.proxy:
            raise ValueError(f"{self.cli} is not launched through the LLM gateway launcher: it takes no --proxy")
        if proxy not in PROXIES:
            raise ValueError(f"unknown gateway {proxy!r} (expected {'|'.join(PROXIES)})")
        return [f"--proxy={proxy}"]

    def answer(self, output: str) -> str:
        """The model's answer in what an `ask_argv` run printed."""
        lines = output.strip().splitlines()
        return lines[-1].strip() if self.answer_last and lines else output.strip()

    def resume_id(self, session: dict[str, Any] | None) -> str | None:
        """The id this CLI resumes the conversation of session row `session` by."""
        if not session:
            return None
        for f in self.resume_fields:
            v = str(session.get(f) or "").strip()
            if v and not v.startswith("local-"):  # a session id `msg` made up, not the CLI's
                return v
        return None


ADAPTERS: dict[str, CliAdapter] = {
    # The aliases of Claude Code's model configuration page; their `[1m]` forms are no short names.
    "claude": CliAdapter("claude", "claude", "--model", ("--resume",),
                         model_aliases=frozenset({"default", "best", "fable", "opus", "sonnet", "haiku", "opusplan"})),
    # `codex exec` prints the final answer on stdout; outside a repository and nothing kept or run.
    "codex": CliAdapter("codex", "codex", "--model", ("resume",), resume_id_last=True,
                        print_args=("exec", "--skip-git-repo-check", "--ephemeral", "--sandbox", "read-only"),
                        print_flag=(),
                        resume_fields=("thread_id", "session_id"), shared_server="app-server",
                        listener="background `dasteam watch --cli codex --as {name} --topic {team}{manager}`; "
                                 "when it wakes you, run `msg check --status \"...\"{free}`",
                        connect=lambda env: ["--remote", f"unix://{default_codex_socket(env)}"],
                        tool_env=codex_tool_env,
                        # The shared server's `model/list`, over its control socket.
                        models_query=lambda timeout_s: list_models(timeout_s=timeout_s),
                        # Run in the main screen buffer so tmux scrollback and mouse wheel work.
                        default_args=("--no-alt-screen",)),
    # agy takes the first prompt of an interactive session as `--prompt-interactive`.
    "agy": CliAdapter("agy", "agy", "--model", ("--conversation",), prompt_flag=("--prompt-interactive",),
                      print_flag=("--print",), container_args=("--dangerously-skip-permissions",)),
    # Grok Build runs its hooks and tool commands in its agent host, a `node` process it starts
    # under a `sh` supervisor: `grok` -> `sh` -> `node` -> the command's shell.
    "grok": CliAdapter("grok", "grok", "--model", ("--resume",), proxy=False, helpers=frozenset({"node"}),
                    answer_last=True,
                    listener='`msg wait --status "..."{free}{manager}` as a Shell background task with '
                             '`block_until_ms` 0'),
}
# The CLIs a managed team runs: those whose launch and resume lines have been verified.
MANAGED_CLIS = tuple(ADAPTERS)
assert set(MANAGED_CLIS) <= set(SUPPORTED_CLIS)


def adapter(cli: str) -> CliAdapter:
    try:
        return ADAPTERS[cli]
    except KeyError:
        raise ValueError(f"no managed-team adapter for CLI {cli!r} (expected {'|'.join(MANAGED_CLIS)})") from None
