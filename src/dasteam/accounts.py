# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Provider accounts (docs/accounts.md): several logins of one CLI on a machine, each a directory.

An account is `<provider>/<label>`. `[accounts] root` holds its login, one per machine, shared by the
machine's containers; everything else of the CLI (settings, skills, hooks, transcripts) stays in the
user's home and is linked from the directory the CLI is pointed at, so a conversation started on one
account resumes on another. How the two CLIs rewrite a login decides the layout:

- Claude Code replaces `.credentials.json` by a new file, also where it is a link: the login must be a
  real file in `$CLAUDE_CONFIG_DIR`, so that directory is the account's under the root itself.
- Codex writes `auth.json` through a link. Its directory also holds the socket and the process files of
  the account's shared server, which are one container's: `$CODEX_HOME` is a directory of the home
  (`VIEWS`) whose `auth.json` is a link to the one under the root.

Nothing here prints or returns a token, an email or an account id.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import re
import shutil
import subprocess
import sys
import time
from collections.abc import Callable, Mapping
from pathlib import Path
from typing import Any

from .config import DasteamConfig
from .platform.metrics import is_container
from .util import EX_USAGE, Conflict, NotFound, ServiceUnavailable, UsageError, atomic_write_text

LABEL = r"[a-z0-9][a-z0-9-]{0,31}"
ACCOUNT_RE = re.compile(rf"({LABEL})/({LABEL})")
# The CLIs that run on an account: the variable that points each at its directory, and the directory
# of the home it links to.
HOME_ENV = {"claude": "CLAUDE_CONFIG_DIR", "codex": "CODEX_HOME"}
HOME_DIR = {"claude": ".claude", "codex": ".codex"}
LOGIN_FILE = {"claude": ".credentials.json", "codex": "auth.json"}
NO_ACCOUNT = "none"  # `--account none`: back to the home's own login
VIEWS = ".dasteam-accounts"  # in the home: the directories and the default of this container

# What is an account's or a container's own, and never linked: the login and identity, the models a plan
# offers, and the files of a running server. Lock files and SQLite's -wal/-shm are never linked either:
# SQLite resolves a linked database and puts them beside the real file.
PRIVATE = {
    "claude": frozenset({".credentials.json", ".claude.json", "mcp-needs-auth-cache.json"}),
    "codex": frozenset({"auth.json", "models_cache.json", "app-server-control", "app-server-daemon", "ipc",
                        "turn_metadata_1.sqlite"}),
}
NEVER_LINKED = re.compile(r"\.lock$|-wal$|-shm$|-journal$|^\.claude\.json\.")
# Directories without which a conversation would not be found again, or two servers could write one:
# made in the home when it has none yet, so that the link is there before the CLI makes its own.
NEEDED_DIRS = {"claude": ("projects",), "codex": ("sessions", "archived_sessions", "thread-writer-locks")}
# Codex resumes a thread only through the database that lists it. The name has Codex's schema number:
# the one of Codex 0.180 is used where the home has no database yet.
STATE_DB = "state_5.sqlite"
STATE_DB_GLOB = "state_*.sqlite"
# What of the home's `.claude.json` a new account gets, so that its first session asks neither for the
# theme nor for trust in a directory trusted already. Everything else there is the account's.
CLAUDE_SHARED_KEYS = ("hasCompletedOnboarding", "lastOnboardingVersion", "theme", "mcpServers", "autoUpdates",
                      "installMethod", "bypassPermissionsModeAccepted")
CLAUDE_TRUST_KEYS = ("hasTrustDialogAccepted", "hasClaudeMdExternalIncludesApproved",
                     "hasClaudeMdExternalIncludesWarningShown", "allowedTools", "enabledMcpjsonServers",
                     "disabledMcpjsonServers", "mcpServers")
CLAUDE_IDENTITY_KEYS = ("oauthAccount", "userID")
SOCKET_PATH_MAX = 107  # bytes of a Unix socket's path on Linux
# Codex lets a thread go 60 s after its last terminal left, and ends its background commands then.
RELEASE_TIMEOUT_S = 180.0
SERVER_START_TIMEOUT_S = 60.0


def parse_account(text: str) -> tuple[str, str]:
    """`<provider>/<label>` as its two parts."""
    m = ACCOUNT_RE.fullmatch(text) if isinstance(text, str) else None
    if m is None:
        raise UsageError(f"invalid account {text!r}: <provider>/<label>, each of lower-case letters, digits and '-', "
                         f"at most 32 characters")
    return m.group(1), m.group(2)


def account_for(cli: str, text: str) -> str:
    """The account a member on `cli` is given as `text`, its label or `<provider>/<label>`."""
    provider, label = parse_account(text if "/" in text else f"{cli}/{text}")
    if label == NO_ACCOUNT:
        raise UsageError(f"{NO_ACCOUNT!r} is no account's label: it means the home's own login")
    if provider != cli:
        raise UsageError(f"account {provider}/{label} does not serve {cli}: give one of {cli}")
    if provider not in HOME_ENV:
        raise UsageError(f"{cli} has no accounts yet (only {', '.join(HOME_ENV)})")
    return f"{provider}/{label}"


def _read_json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return {}
    return data if isinstance(data, dict) else {}


def _write_private(path: Path, data: Mapping[str, Any]) -> None:
    atomic_write_text(path, json.dumps(data, indent=2))
    path.chmod(0o600)


def _running_claude() -> list[int]:
    """The processes of Claude Code on this host."""
    out = subprocess.run(["ps", "-eo", "pid=,comm="], capture_output=True, text=True, check=False).stdout
    rows = (line.split(None, 1) for line in out.splitlines())
    return [int(r[0]) for r in rows if len(r) == 2 and os.path.basename(r[1].strip()) == "claude"]


class Accounts:
    """The accounts of this machine, as this container sees them."""

    def __init__(self, config: DasteamConfig, *, home: Path | None = None, container: bool | None = None) -> None:
        raw = config.accounts.get("root")
        self._root = Path(raw).expanduser() if isinstance(raw, str) and raw else None
        self.home = home or Path.home()
        self._container = is_container() if container is None else container

    @property
    def enabled(self) -> bool:
        return self._root is not None and self._container

    @property
    def root(self) -> Path:
        if not self._container:
            raise UsageError("accounts are for containers: on this host the CLIs keep the user's own login")
        if self._root is None or not self._root.is_absolute():
            raise UsageError("no accounts here: set [accounts] root = \"/a/directory\" in config.toml, on a disk all "
                             "containers of the machine share")
        return self._root

    # -- where things are -------------------------------------------------------------------

    def login_dir(self, account: str) -> Path:
        provider, label = parse_account(account)
        return self.root / provider / label

    def login_file(self, account: str) -> Path:
        return self.login_dir(account) / LOGIN_FILE[parse_account(account)[0]]

    def config_dir(self, account: str) -> Path:
        """The directory the CLI is pointed at."""
        provider, label = parse_account(account)
        return self.home / VIEWS / provider / label if provider == "codex" else self.login_dir(account)

    def env(self, account: str) -> dict[str, str]:
        return {HOME_ENV[parse_account(account)[0]]: str(self.config_dir(account))}

    def is_ours(self, path: str) -> bool:
        """Whether `path` is in an account's directory."""
        bases = [self.home / VIEWS, *([self._root] if self._root else [])]
        return any(Path(path).is_relative_to(b) for b in bases)

    def socket(self, account: str) -> Path:
        return self.config_dir(account) / "app-server-control" / "app-server-control.sock"

    def names(self) -> list[str]:
        root = self.root
        return [f"{p}/{d.name}" for p in HOME_ENV for d in sorted((root / p).glob("*"))
                if d.is_dir() and ACCOUNT_RE.fullmatch(f"{p}/{d.name}")]

    # -- the default ------------------------------------------------------------------------

    def _default_file(self, provider: str) -> Path:
        return self.home / VIEWS / f"{provider}.default"

    def default(self, provider: str) -> str | None:
        """The account of sessions without one in this container, when the home's login became one."""
        if not self.enabled or provider not in HOME_ENV:
            return None
        try:
            account = self._default_file(provider).read_text(encoding="utf-8").strip()
        except OSError:
            return None
        return account if ACCOUNT_RE.fullmatch(account) else None

    def default_env(self) -> dict[str, str]:
        """The variables that point the CLIs at this container's default accounts."""
        return {k: v for p in HOME_ENV if (a := self.default(p)) for k, v in self.env(a).items()}

    # -- the directories --------------------------------------------------------------------

    def build(self, account: str) -> list[str]:
        """Make or repair `account`'s directory in this container; what it could not link, as text. A
        real file where a link belongs is left alone (a session may have it open) and named."""
        provider, _ = parse_account(account)
        login, config = self.login_dir(account), self.config_dir(account)
        if provider == "codex" and len(os.fsencode(self.socket(account))) > SOCKET_PATH_MAX:
            raise UsageError(f"{account}: the path of its server's socket is longer than {SOCKET_PATH_MAX} bytes: use a "
                             f"shorter label")
        for d in (self.root, login.parent, login, config.parent, config):
            d.mkdir(mode=0o700, parents=True, exist_ok=True)
        source = self.home / HOME_DIR[provider]
        for name in NEEDED_DIRS[provider]:
            (source / name).mkdir(parents=True, exist_ok=True)
        names = {p.name for p in source.iterdir()}
        if provider == "codex":
            self._link(config / "auth.json", login / "auth.json")
            if not any(source.glob(STATE_DB_GLOB)):
                names.add(STATE_DB)
        wrong = [f"{config / n} is not a link to {source / n}" for n in sorted(names)
                 if n not in PRIVATE[provider] and not NEVER_LINKED.search(n) and not self._link(config / n, source / n)]
        if provider == "codex":  # a newer Codex makes a database of another name
            wrong += [f"{p} is not a link into {source}" for p in sorted(config.glob(STATE_DB_GLOB))
                      if not p.is_symlink() and p.name not in names]
        return wrong

    @staticmethod
    def _link(link: Path, target: Path) -> bool:
        """Make `link` point at `target`; False when something else than a link is there. A link to
        another place is another container's, whose home has another path: replacing it would break it there."""
        if link.is_symlink():
            if (there := os.readlink(link)) == str(target):
                return True
            raise UsageError(f"{link} points at {there}, not at {target}: the containers that share an accounts root need "
                             f"one home path (remove the link if no container uses it)")
        elif link.exists():
            return False
        try:
            link.symlink_to(target)
        except FileExistsError:  # made by another start of a session
            return link.is_symlink()
        return True

    def _share_claude_settings(self, account: str, cwd: str | None) -> None:
        """Give `account`'s `.claude.json` what it lacks of the home's shared settings and, for `cwd`,
        of the trust given there."""
        have, path = _read_json(self.home / ".claude.json"), self.login_dir(account) / ".claude.json"
        mine = _read_json(path)
        if path.exists() and not mine:
            return  # unreadable, or being written: never replaced by less
        new = {k: have[k] for k in CLAUDE_SHARED_KEYS if k in have and k not in mine}
        trusted = (have.get("projects") or {}).get(cwd) if cwd else None
        projects = mine.get("projects") or {}
        if isinstance(trusted, dict) and trusted.get("hasTrustDialogAccepted") and \
                not (projects.get(cwd) or {}).get("hasTrustDialogAccepted"):
            share = {k: trusted[k] for k in CLAUDE_TRUST_KEYS if k in trusted}
            new["projects"] = {**projects, cwd: {**(projects.get(cwd) or {}), **share}}
        if new:
            _write_private(path, {**mine, **new})

    def prepare(self, account: str, cwd: str | None = None) -> dict[str, str]:
        """Make `account` ready for a session in `cwd` here; the variables its CLI needs. Refused when
        it is not signed in, or a file its conversations depend on is not the shared one. Another
        file that is no longer the shared one, as a program that writes by renaming leaves it, is a
        warning on stderr."""
        provider, _ = parse_account(account)
        if not self.signed_in(account):
            raise UsageError(f"{account} is not signed in on this machine: {self.login_command(account)}")
        wrong = self.build(account)
        needed = (*NEEDED_DIRS[provider], "state_")
        if broken := [w for w in wrong if Path(w.split(" ", 1)[0]).name.startswith(needed)]:
            raise UsageError(f"{account}: {broken[0]}: its conversations would not be the shared ones; end its "
                             f"sessions, move that away, and try again")
        if wrong:
            names = ", ".join(Path(w.split(" ", 1)[0]).name for w in wrong)
            print(f"dasteam accounts: {account} has its own copy of {names}, not the one in the home "
                  f"(`dasteam accounts create {account}` says where)", file=sys.stderr, flush=True)
        if provider == "claude":
            self._share_claude_settings(account, cwd)
        return self.env(account)

    def reading_env(self, account: str) -> dict[str, str]:
        """The variables that point a CLI at `account` to ask for its limits, its directory made."""
        if not self.signed_in(account):
            raise UsageError("not signed in")
        self.build(account)
        return self.env(account)

    def state(self) -> dict[str, Any]:
        """What this container's bridge publishes of its accounts (`managed/limits.py`): each with whether
        it has a login, and `who`, the same for two logins of one account (`_identity`: a hash of the
        provider's ids; None when the login does not tell); and the default accounts."""
        rows = []
        for a in self.names():
            provider = a.split("/")[0]
            who = self._identity(provider, self.login_file(a), self.login_dir(a) / ".claude.json")
            rows.append({"account": a, "signed_in": self.signed_in(a), "who": who[:16] if who else None})
        return {"accounts": rows, "default": {p: a for p in HOME_ENV if (a := self.default(p))}}

    def build_for(self, transcript: str | None) -> None:
        """Codex records a thread's file by the path of the directory it started in: make that
        directory here when `transcript` is in an account's, so that the thread is found."""
        base = self.home / VIEWS / "codex"
        if self.enabled and transcript and Path(transcript).is_relative_to(base):
            account = f"codex/{Path(transcript).relative_to(base).parts[0]}"
            if ACCOUNT_RE.fullmatch(account):
                self.build(account)

    # -- logins -----------------------------------------------------------------------------

    def signed_in(self, account: str) -> bool:
        """Whether `account` has a login here; not whether the provider still accepts it."""
        return self._has_login(parse_account(account)[0], self.login_file(account))

    @staticmethod
    def _has_login(provider: str, path: Path) -> bool:
        data = _read_json(path)
        if provider == "claude":
            return bool((data.get("claudeAiOauth") or {}).get("accessToken"))
        return bool(data.get("OPENAI_API_KEY") or (data.get("tokens") or {}).get("access_token"))

    @staticmethod
    def _identity(provider: str, login: Path, claude_json: Path) -> str | None:
        """A hash that is the same for two logins of one account; never printed."""
        if provider == "claude":
            who = _read_json(claude_json).get("oauthAccount") or {}
            parts = [who.get("accountUuid"), who.get("organizationUuid")]
        else:
            tokens = _read_json(login).get("tokens") or {}
            parts = [tokens.get("login_owner_id"), tokens.get("account_id")]
        return hashlib.sha256(json.dumps(parts).encode()).hexdigest() if all(parts) else None

    def login_command(self, account: str) -> str:
        """What the user runs to sign `account` in: DasTeam never does."""
        provider, _ = parse_account(account)
        argv = "claude auth login" if provider == "claude" else "codex login --device-auth"
        return f"run `{HOME_ENV[provider]}={self.config_dir(account)} {argv}`"

    def create(self, account: str) -> dict[str, Any]:
        """Make `account`'s directory, without a login."""
        provider, _ = parse_account(account)
        wrong = self.build(account)
        if provider == "claude":
            self._share_claude_settings(account, None)
        return {"account": account, "signed_in": self.signed_in(account), "problems": wrong}

    def adopt(self, account: str, *, force: bool = False, running: Callable[[], list[int]] = _running_claude) -> dict[str, Any]:
        """Make the login of this container's home the login of `account`.

        Codex's file moves and a link stays, so the home goes on working. Claude Code would replace
        such a link, and two files with one login sign each other out: its login moves, and the account
        becomes the default of this container's sessions. A Claude session already running loses its
        login when it next renews it, so the move is refused while one runs, unless `force`."""
        provider, _ = parse_account(account)
        source, to = self.home / HOME_DIR[provider] / LOGIN_FILE[provider], self.login_file(account)
        claude_json = self.home / ".claude.json"
        if provider == "codex" and source.is_symlink() and self.is_ours(os.readlink(source)):
            raise Conflict(f"this container's {provider} login is an account's already")
        if not self._has_login(provider, source):
            raise NotFound(f"no {provider} login in {source.parent} to adopt")
        mine = self._identity(provider, source, claude_json)
        same = next((a for a in self.names() if mine and a.startswith(f"{provider}/") and self.signed_in(a) and mine ==
                     self._identity(provider, self.login_file(a), self.login_dir(a) / ".claude.json")), None)
        if same is not None and same != account:
            raise Conflict(f"this login is the account {same} already")
        if same == account:  # another container of the machine brought it: one login serves both
            self.build(account)
            return {"account": account, "moved": False, "default": self._make_default(provider, account)}
        if self.signed_in(account):
            raise Conflict(f"{account} has another login already: choose another label")
        if provider == "claude" and not force and (pids := running()):
            raise Conflict(f"Claude sessions running in this container ({len(pids)}) would be signed out when they "
                           f"next renew their login: end them first, or --force and restart them after")
        self.build(account)
        part = to.with_name(f"{to.name}.part")
        shutil.copyfile(source, part)
        part.chmod(0o600)
        if provider == "claude":
            self._share_claude_settings(account, None)
            path, have = to.parent / ".claude.json", _read_json(claude_json)
            _write_private(path, {**_read_json(path), **{k: have[k] for k in CLAUDE_IDENTITY_KEYS if k in have}})
        os.replace(part, to)
        source.unlink()
        if provider == "codex":
            source.symlink_to(to)
        return {"account": account, "moved": True, "default": self._make_default(provider, account)}

    def _make_default(self, provider: str, account: str) -> bool:
        """Codex's home keeps its login (a link), and with it its server: it needs no default."""
        if provider == "codex":
            return False
        self._default_file(provider).parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        atomic_write_text(self._default_file(provider), f"{account}\n")
        return True

    def check(self, account: str, cwd: str | None = None, *,
              trust: Callable[..., list[dict[str, str]]] | None = None) -> None:
        """Refuse unless a session in `cwd` can run on `account` here. Codex trusts a hook by the path
        of its file, so an account's hooks need the user's approval once, and without it a member gets
        no mail."""
        env = self.prepare(account, cwd)
        if parse_account(account)[0] != "codex":
            return
        if trust is None:
            from .adapters.codex import hook_trust as trust
        try:
            hooks = trust(Path(cwd or self.home), env={**os.environ, **env})
        except ServiceUnavailable as e:
            raise UsageError(f"{account}: {e}") from None
        if any(h["state"] not in ("trusted", "managed") for h in hooks):
            raise UsageError(f"{account}: Codex does not trust dasteam's hooks there yet: run "
                             f"`{HOME_ENV['codex']}={self.config_dir(account)} codex` once and approve them (`/hooks`)")

    # -- Codex's servers --------------------------------------------------------------------

    def start_server(self, account: str, env: Mapping[str, str]) -> None:
        """Start `account`'s shared Codex server in this container unless it runs. `env` names no
        member: the server runs the tool commands of every session on the account."""
        argv = ["codex", "app-server", "daemon", "start"]
        try:
            res = subprocess.run(argv, env={**env, **self.env(account)}, cwd=self.home,
                                 stdin=subprocess.DEVNULL, capture_output=True, text=True, timeout=SERVER_START_TIMEOUT_S, check=False)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise UsageError(f"{account}: its Codex server did not start: {type(e).__name__}") from None
        if res.returncode != 0:
            last = (res.stderr or res.stdout).strip().splitlines()[-1:] or ["no output"]
            raise UsageError(f"{account}: its Codex server did not start: {last[0].strip()[:200]}")

    def wait_released(self, thread: str, account: str | None, *, say: Callable[[str], None],
                      loaded: Callable[[str, Path], bool] | None = None, timeout_s: float = RELEASE_TIMEOUT_S,
                      poll_s: float = 2.0) -> None:
        """Wait until no other Codex server of this container has `thread` open: one server writes a
        thread, and another shows it read-only. `account`: the one it is to run on, None for the home's."""
        if loaded is None:
            from .adapters.codex import thread_loaded as loaded
        base = self.home / VIEWS / "codex"
        servers = {None: self.home / HOME_DIR["codex"] / "app-server-control" / "app-server-control.sock",
                   **{f"codex/{d.name}": d / "app-server-control" / "app-server-control.sock" for d in base.glob("*")}}
        servers.pop(account, None)
        deadline, said = time.monotonic() + timeout_s, False
        for name, sock in servers.items():
            while loaded(thread, sock):
                if time.monotonic() >= deadline:
                    raise UsageError(f"the Codex server of {name or 'the home'} still has the conversation open after "
                                     f"{timeout_s:.0f} s (a turn in progress, or another terminal): end that, then start again")
                if not said:
                    say(f"waiting for the Codex server of {name or 'the home'} to let the conversation go (about a minute)")
                    said = True
                time.sleep(poll_s)


# -- the command ----------------------------------------------------------------------------


def add_parser(sub: Any) -> None:
    pa = sub.add_parser("accounts", help="the provider accounts of this machine (docs/accounts.md)")
    cmds = pa.add_subparsers(dest="accounts_cmd", required=True)
    cmds.add_parser("list", help="each account and whether it is signed in here")
    for cmd, what in (("create", "make an account's directory, and say how to sign it in"),
                      ("adopt", "make the login of this container's home the login of an account"),
                      ("check", "whether a session can run on an account here (what another host asks)")):
        p = cmds.add_parser(cmd, help=what)
        p.add_argument("account", help="<provider>/<label>, such as claude/work")
        if cmd == "adopt":
            p.add_argument("--force", action="store_true", help="also while Claude sessions run, which then need a restart")
        if cmd == "check":
            p.add_argument("--cwd", help="the session's working directory")


def run(args: argparse.Namespace, config: DasteamConfig) -> int:
    acc, cmd = Accounts(config), args.accounts_cmd
    try:
        if cmd == "list":
            rows = [{"account": a, "signed_in": acc.signed_in(a), "default": acc.default(a.split("/")[0]) == a}
                    for a in acc.names()]
            lines = [f"{r['account']}: {'signed in' if r['signed_in'] else 'not signed in'}"
                     + (", default in this container" if r["default"] else "") for r in rows]
            out: Any = rows
            text = "\n".join(lines) or "no accounts (`dasteam accounts create claude/<label>`)"
        else:
            account = account_for(args.account.split("/")[0], args.account)
            if cmd == "create":
                out = acc.create(account)
                text = "\n".join([f"{account}: {acc.config_dir(account)}", *out["problems"],
                                  "signed in" if out["signed_in"] else f"to sign in, {acc.login_command(account)}"])
            elif cmd == "adopt":
                out = acc.adopt(account, force=args.force)
                text = (f"{account}: " + ("has this container's login now" if out["moved"] else "is signed in already; its "
                                          "login serves this container too")
                        + (", and is the default of its sessions: restart `dasteam serve` and the Claude members"
                           if out["default"] else ""))
            else:
                acc.check(account, args.cwd)
                out, text = {"account": account, "ready": True}, f"{account}: ready"
    except (UsageError, NotFound, Conflict, OSError) as e:
        print(f"dasteam accounts: {e}", file=sys.stderr)
        return EX_USAGE if isinstance(e, UsageError) and cmd != "check" else 1
    print(json.dumps(out) if args.json else text)
    return 0
