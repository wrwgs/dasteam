# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`scripts/create-workspace`: a self-contained single-machine workspace (docs/workspace.md).

Everything a team needs is under one directory: clones of its repositories and of dasteam, the
store, the queue's git server and checkouts, a Python environment, and the hooks, skills and settings
the agent CLIs read from the directory a session starts in. The user's home configuration is not
changed. Running it again keeps what exists and adds what is missing.
"""

from __future__ import annotations

import argparse
import json
import re
import shlex
import subprocess
import sys
import tomllib
from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path

from ..adapters.install import _link_bins, install_project
from ..platform.metrics import HostSampler
from ..util import UsageError, atomic_write_text

CHECKOUT = Path(__file__).resolve().parents[3]  # the dasteam checkout this code runs from
DATA_DIRS = ("state", "git", "work", "worktrees")
RESERVED = frozenset({*DATA_DIRS, "dasteam", "venv"})
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*")
ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*")
DEFAULT_PORT = 8765

AGENTS_MD = """\
# This workspace

- Each repository is a directory here. Before working in one, read its `AGENTS.md` or `CLAUDE.md` and follow it.
- Start sessions in this directory. Put additional Git worktrees in `worktrees/`.
- Run builds and tests through `queue`, as the `queue` skill describes.
- Do not modify `dasteam/`, `venv/`, `env.sh` or `state/config.toml`: they run this workspace.
"""


@dataclass(frozen=True)
class Repo:
    name: str    # its directory in the workspace
    source: str  # what `git clone` takes: a URL or an absolute path

    @property
    def local(self) -> bool:
        return self.source.startswith("/")


def parse_repo(spec: str) -> Repo:
    """`[NAME=]SOURCE`: a Git URL, a local path (starting with `/`, `./`, `../` or `~`), or
    `OWNER/REPO` on GitHub."""
    head, sep, rest = spec.partition("=")
    name, source = (head, rest) if sep and NAME.fullmatch(head) else ("", spec)
    if source.startswith(("/", "./", "../", "~")) or source in (".", ".."):
        source = str(Path(source).expanduser().resolve())
    elif re.fullmatch(r"[\w.-]+/[\w.-]+", source):
        source = f"https://github.com/{source}.git"
    elif "://" not in source and not re.match(r"[^/\s]+:[^\s]", source):
        raise UsageError(f"{spec}: not a repository; give a Git URL, OWNER/REPO, or a path starting with / or ./")
    name = name or re.split(r"[/:]", source.rstrip("/"))[-1].removesuffix(".git")
    if not NAME.fullmatch(name):
        raise UsageError(f"{spec}: cannot name its directory {name!r}; give NAME={source}")
    if name in RESERVED:
        raise UsageError(f"{spec}: the workspace uses the directory {name}/ itself; give another NAME={source}")
    return Repo(name, source)


def parse_repos(specs: Iterable[str]) -> list[Repo]:
    repos = [parse_repo(s) for s in specs]
    names = [r.name for r in repos]
    if dup := next((n for n in names if names.count(n) > 1), None):
        raise UsageError(f"two repositories are named {dup}; rename one with NAME=SOURCE")
    return repos


def parse_env(items: Iterable[str]) -> dict[str, str]:
    env = {}
    for item in items:
        key, sep, value = item.partition("=")
        if not sep or not ENV_NAME.fullmatch(key) or "\n" in value:
            raise UsageError(f"--env {item}: give NAME=VALUE on one line")
        if key in ("DASTEAM_HOME", "PATH"):
            raise UsageError(f"--env {key}: the workspace sets it itself")
        env[key] = value
    return env


def git(*args: str) -> str:
    proc = subprocess.run(["git", *args], stdout=subprocess.PIPE, text=True)  # its messages reach the user
    if proc.returncode:
        raise UsageError(f"git {args[2] if args[0] == '-C' else args[0]} failed (exit {proc.returncode})")
    return proc.stdout.strip()


def upstream(checkout: Path) -> str | None:
    """The URL of `checkout`'s `origin`, if it has one."""
    proc = subprocess.run(["git", "-C", str(checkout), "config", "--get", "remote.origin.url"],
                          capture_output=True, text=True)
    return proc.stdout.strip() or None


def clone(source: str, dest: Path, *, checkout: bool = True) -> None:
    """Clone `source`. A clone of a local checkout gets that checkout's own `origin`, so it
    pushes and fetches where the original does."""
    git("clone", "--quiet", *([] if checkout else ["--no-checkout"]), "--", source, str(dest))
    if source.startswith("/") and (url := upstream(Path(source))):
        git("-C", str(dest), "remote", "set-url", "origin", url)


def _keep_or_write(path: Path, text: str) -> str:
    if path.exists():
        return f"kept {path}"
    path.parent.mkdir(parents=True, exist_ok=True)
    atomic_write_text(path, text)
    return f"wrote {path}"


def config_toml(root: Path, *, listen: str | None, mem_total_gib: float) -> str:
    def q(value: object) -> str:
        return json.dumps(str(value), ensure_ascii=False)  # a TOML basic string too

    # The queue's defaults keep 8 GiB free and evict below 4, more than a small machine can spare.
    reserve = 8.0 if mem_total_gib >= 32 else max(1.0, round(mem_total_gib / 4, 1))
    text = f"""\
# A single-machine workspace: no `url`, so the store is this directory's own state.db.
[machine]
remote = {q(root / "git")}
checkouts = {q(root / "work")}

[queues.default]
git_root = {q(root / "git")}
target_cpu = 0.8
mem_reserve_gib = {reserve}
mem_kill_gib = {reserve / 2}

[queues.default.worker]
checkout_limit = 2
"""
    return text + (f"\n[web]\nlisten = {q(listen)}\n" if listen else "")


def env_sh(root: Path, env: Mapping[str, str]) -> str:
    exports = "".join(f"export {k}={shlex.quote(v)}\n" for k, v in env.items())
    return f"""\
# Source this in every terminal that runs dasteam or an agent of this workspace.
VIRTUAL_ENV_DISABLE_PROMPT=1
. {shlex.quote(str(root / "venv" / "bin" / "activate"))}
unset DASTEAM_URL DASTEAM_TOKEN
export DASTEAM_HOME={shlex.quote(str(root / "state"))}
{exports}
# Add what your repositories need below, such as a toolchain's directory on the search path.
"""


def claude_settings(root: Path, env: Mapping[str, str], *, sandbox: bool) -> str:
    settings: dict[str, object] = {"env": {"DASTEAM_HOME": str(root / "state"), **env}}
    if sandbox:
        # The daemons run this code and configuration outside the sandbox, so agents may not write it.
        deny = ["./dasteam", "./venv", "./env.sh", "./state/config.toml"]
        settings["sandbox"] = {"enabled": True, "filesystem": {"denyWrite": deny}}
    return json.dumps(settings, indent=2, ensure_ascii=False) + "\n"


def link_repo_skills(root: Path, repo: str) -> list[str]:
    """Link the skills `repo` ships into the workspace's own skill directories: a session starts in the
    workspace, not in the repository. A name already taken keeps its skill."""
    actions = []
    for src in (Path(repo, ".agents", "skills"), Path(repo, ".claude", "skills")):
        for skill in sorted(p for p in (root / src).glob("*") if (p / "SKILL.md").is_file()):
            for top in (".agents", ".claude"):
                dst = root / top / "skills" / skill.name
                if not dst.is_symlink() and not dst.exists():
                    dst.symlink_to(Path("..", "..", src, skill.name))
                    actions.append(f"skill {skill.name}: linked {dst}")
                elif dst.resolve() != skill.resolve():
                    actions.append(f"skill {skill.name} of {repo} not linked: {dst} is another skill")
    return actions


def write_claude_md(root: Path, repos: Iterable[str]) -> str:
    """Claude Code reads `CLAUDE.md`, not `AGENTS.md`: import the workspace's and each repository's."""
    path = root / "CLAUDE.md"
    old = path.read_text(encoding="utf-8") if path.exists() else ""
    wanted = ["@AGENTS.md"]
    for repo in repos:
        if page := next((p for p in ("CLAUDE.md", "AGENTS.md") if (root / repo / p).is_file()), None):
            wanted.append(f"@{repo}/{page}")
    missing = [w for w in wanted if w not in old.splitlines()]
    if not missing:
        return f"kept {path}"
    lead = old + ("\n" if old and not old.endswith("\n") else "")
    atomic_write_text(path, lead + "\n".join(missing) + "\n")
    return f"{'updated' if old else 'wrote'} {path}"


def _venv(root: Path, *, psutil: bool) -> list[str]:
    venv, actions = root / "venv", []
    python = venv / "bin" / "python"
    if not (venv / "bin" / "activate").is_file():
        cmd = [sys.executable, "-m", "venv", *([] if psutil else ["--without-pip"]), str(venv)]
        if subprocess.run(cmd).returncode:
            raise UsageError(f"could not create {venv} (on Debian and Ubuntu, install python3-venv)")
        actions.append(f"created {venv}")
    if psutil and subprocess.run([str(python), "-c", "import psutil"], capture_output=True).returncode:
        if subprocess.run([str(python), "-m", "pip", "install", "--quiet", "--disable-pip-version-check", "psutil>=5.9"]).returncode:
            raise UsageError("could not install psutil, which the queue's worker needs on macOS; run this again")
        actions.append("installed psutil")
    return actions + _link_bins(venv / "bin", root / "dasteam" / "bin")


def _outside_store(home: Path) -> str | None:
    """The `url` of the user's own configuration, which would point this workspace at another store."""
    path = home / ".config" / "dasteam" / "config.toml"
    try:
        return str(tomllib.loads(path.read_text(encoding="utf-8")).get("url") or "") or None
    except (OSError, ValueError):
        return None


def create(root: Path, repos: Sequence[Repo], env: Mapping[str, str], *, port: int = DEFAULT_PORT,
           container: bool = False, psutil: bool | None = None) -> list[str]:
    """Create or complete the workspace `root`; the lines that say what was done. `container`:
    the container is the boundary, so the CLIs get no sandbox and the page listens for the
    published port. `psutil`: whether to install it (default: on macOS, which needs it)."""
    if url := _outside_store(Path.home()):
        raise UsageError(f"~/.config/dasteam/config.toml sets url = {url!r}: the workspace would use that store; "
                         "remove it first")
    if root.exists() and not root.is_dir():
        raise UsageError(f"{root} is not a directory")
    if root.is_dir() and any(root.iterdir()) and not (root / "state").is_dir() and not (root / "dasteam").is_dir():
        raise UsageError(f"{root} is not empty and not a workspace")
    actions = []
    for name in DATA_DIRS:
        (root / name).mkdir(parents=True, exist_ok=True)
    for repo in (Repo("dasteam", str(CHECKOUT)), *repos):
        dest = root / repo.name
        if (dest / ".git").exists():
            actions.append(f"kept {dest}")
        elif dest.exists():
            raise UsageError(f"{dest} exists and is not a Git checkout")
        else:
            clone(repo.source, dest)
            actions.append(f"cloned {repo.source} -> {dest}")
    if not (root / "dasteam" / "bin" / "dasteam").is_file():
        raise UsageError(f"{root / 'dasteam'} is not a dasteam checkout")
    actions += _venv(root, psutil=sys.platform == "darwin" if psutil is None else psutil)

    listen = f"0.0.0.0:{port}" if container else f"127.0.0.1:{port}" if port != DEFAULT_PORT else None
    total = HostSampler().sample().mem_total_gib
    env_path = root / "env.sh"
    if env and env_path.exists():
        actions.append(f"--env not applied: {env_path} exists; edit it and .claude/settings.local.json")
    actions += [
        _keep_or_write(root / "state" / "config.toml", config_toml(root, listen=listen, mem_total_gib=total)),
        _keep_or_write(env_path, env_sh(root, env)),
        _keep_or_write(root / ".claude" / "settings.local.json", claude_settings(root, env, sandbox=not container)),
        _keep_or_write(root / "AGENTS.md", AGENTS_MD),
        write_claude_md(root, [r.name for r in repos]),
        *install_project(root, root / "dasteam"),
    ]
    for repo in repos:
        actions += link_repo_skills(root, repo.name)
    return actions


def topic_name(name: str) -> str:
    """A team name from a workspace's name."""
    return re.sub(r"[^a-z0-9_-]+", "-", name.lower()).strip("-") or "team"


def next_steps(root: Path) -> str:
    team = topic_name(root.name)
    here = shlex.quote(str(root))
    return f"""
Next, in your own terminal:

  cd {here} && . ./env.sh
  dasteam up
  msg topic create {team} --desc "What the team works on"
  dasteam managed create --team {team}
  dasteam managed add Hermes --cli claude --role manager --cwd {here}
  dasteam managed attach Hermes

{root / "dasteam" / "docs" / "workspace.md"} explains each step."""


def add_common_arguments(p: argparse.ArgumentParser) -> None:
    p.add_argument("repos", nargs="+", metavar="REPO",
                   help="[NAME=]SOURCE: a Git URL, OWNER/REPO on GitHub, or a local path (/..., ./..., ~...)")
    p.add_argument("--env", action="append", default=[], metavar="NAME=VALUE",
                   help="a variable the repositories need; {root} in VALUE is the workspace (repeatable)")
    p.add_argument("--port", type=int, default=DEFAULT_PORT, help="the dashboard's port (default: %(default)s)")


def check_port(port: int) -> int:
    if not 1 <= port <= 65535:
        raise UsageError(f"--port {port}: give 1 to 65535")
    return port


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="create-workspace", description="Create a self-contained dasteam workspace.")
    p.add_argument("dir", metavar="DIR", help="the workspace's directory, created when missing")
    add_common_arguments(p)
    p.add_argument("--container", action="store_true", help=argparse.SUPPRESS)  # inside create-docker-workspace's
    args = p.parse_args(argv)
    try:
        root = Path(args.dir).expanduser().resolve()
        env = {k: v.replace("{root}", str(root)) for k, v in parse_env(args.env).items()}
        for line in create(root, parse_repos(args.repos), env, port=check_port(args.port), container=args.container):
            print(line)
    except (UsageError, OSError) as e:
        print(f"create-workspace: {e}", file=sys.stderr)
        return 1
    if not args.container:
        print(next_steps(root))
    return 0
