# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`scripts/create-docker-workspace`: the workspace of `create.py` inside one Docker container
(docs/docker-workspace.md).

The container holds everything: the agent CLIs, the daemons, the queue's jobs, and, in two named
volumes, the workspace (`/work`) and the user's home with the CLIs' logins. Only the dashboard's port
is published, on localhost. The repositories are cloned on the host, with the host's Git
credentials, and copied in: no credential enters the container.
"""

from __future__ import annotations

import argparse
import re
import subprocess
import sys
import tempfile
from collections.abc import Sequence
from pathlib import Path

from ..util import UsageError
from .create import CHECKOUT, Repo, add_common_arguments, check_port, clone, parse_env, parse_repos, topic_name

IMAGE = "dasteam-workspace"
ROOT = "/work"
USER = "node"
HOME = f"/home/{USER}"


def docker(*args: str, quiet: bool = False) -> str:
    """Run `docker ARGS`; its output, or a UsageError when it fails."""
    try:
        proc = subprocess.run(["docker", *args], stdout=subprocess.PIPE,
                              stderr=subprocess.PIPE if quiet else None, text=True)
    except FileNotFoundError:
        raise UsageError("no `docker` command: install Docker") from None
    if proc.returncode:
        why = f": {proc.stderr.strip()}" if quiet else ""
        raise UsageError(f"docker {args[0]} failed (exit {proc.returncode}){why}")
    return proc.stdout.strip()


def volumes(name: str) -> tuple[str, str]:
    return f"{name}-work", f"{name}-home"


def check_unused(name: str) -> None:
    """Refuse a name whose container or volumes exist: they may hold work."""
    if name in docker("ps", "--all", "--format", "{{.Names}}", quiet=True).splitlines():
        raise UsageError(f"a container named {name} exists; start it with `docker start {name}`, or choose another name")
    taken = set(docker("volume", "ls", "--quiet", quiet=True).splitlines()) & set(volumes(name))
    if taken:
        raise UsageError(f"the volume {sorted(taken)[0]} exists and may hold work; remove it yourself or choose another name")


def run_args(name: str, *, port: int, memory: str | None, cpus: str | None) -> list[str]:
    work, home = volumes(name)
    return [
        "run", "--detach", "--init", "--name", name, "--hostname", name,
        "--security-opt", "writable-cgroups=true", "--cgroupns", "private",
        "--stop-timeout", "30",
        "--publish", f"127.0.0.1:{port}:{port}",
        "--volume", f"{work}:{ROOT}", "--volume", f"{home}:{HOME}",
        *(["--memory", memory, "--memory-swap", memory] if memory else []),
        *(["--cpus", cpus] if cpus else []),
        IMAGE,
    ]


def copy_in(name: str, repos: Sequence[Repo]) -> None:
    """Clone each of `repos` on the host without its files, copy the clone in and check it out there:
    file modes, symbolic links and names that differ only in case are then Linux's."""
    with tempfile.TemporaryDirectory(prefix="dasteam-workspace-") as tmp:
        for repo in repos:
            print(f"cloning {repo.source}", flush=True)
            clone(repo.source, Path(tmp, repo.name), checkout=False)
            dest = f"{ROOT}/{repo.name}"
            docker("cp", "--quiet", str(Path(tmp, repo.name)), f"{name}:{dest}")
            docker("exec", "--user", "root", name, "chown", "-R", f"{USER}:{USER}", dest)
            # First forget what the host's Git recorded of the host's file system.
            script = ('for k in core.ignorecase core.precomposeunicode; do git config --unset "$k"; done; '
                      "git checkout --quiet --force")
            docker("exec", "--user", USER, "--workdir", dest, name, "sh", "-c", script)


def create(name: str, repos: Sequence[Repo], *, env: Sequence[str], port: int, memory: str | None,
           cpus: str | None) -> None:
    docker("version", "--format", "{{.Server.Version}}", quiet=True)
    check_unused(name)
    print(f"building the image {IMAGE} (several minutes the first time)", flush=True)
    docker("build", "--quiet", "--tag", IMAGE, str(CHECKOUT / "docker"))
    try:
        docker(*run_args(name, port=port, memory=memory, cpus=cpus))
        copy_in(name, [Repo("dasteam", str(CHECKOUT)), *repos])
        # The clones are in place, so their sources only give the names.
        print(docker("exec", "--user", USER, "--env", f"HOME={HOME}", name,
                     "python3", f"{ROOT}/dasteam/scripts/create-workspace", ROOT, "--container",
                     "--port", str(port), *(a for e in env for a in ("--env", e)),
                     *(f"{r.name}=https://unused.invalid/{r.name}" for r in repos)), flush=True)
        docker("restart", name)  # its entrypoint now sets up cgroups and starts the daemons
    except BaseException:
        work, home = volumes(name)
        print(f"create-docker-workspace: incomplete; to start over: docker rm --force {name}; "
              f"docker volume rm {work} {home}", file=sys.stderr)
        raise


def next_steps(name: str, port: int) -> str:
    team = topic_name(name)
    return f"""
The daemons are starting; the dashboard is http://localhost:{port}/. Next, open a shell in the workspace:

  docker exec -it -u {USER} {name} bash -l

and in it log in to the CLIs you use, then create the team:

  gh auth login          # to fetch and push private repositories
  claude                 # log in, then exit; likewise codex and agy
  msg topic create {team} --desc "What the team works on"
  dasteam managed create --team {team}
  dasteam managed add Hermes --cli claude --role manager --cwd {ROOT}
  dasteam managed attach Hermes

{CHECKOUT / "docs" / "docker-workspace.md"} explains each step."""


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(prog="create-docker-workspace",
                                description="Create a dasteam workspace that runs entirely in one Docker container.")
    p.add_argument("name", metavar="NAME", help="the container's name; its volumes are NAME-work and NAME-home")
    add_common_arguments(p)
    p.add_argument("--memory", help="the container's memory limit, such as 24g (default: Docker's)")
    p.add_argument("--cpus", help="the container's CPU limit, such as 8 (default: Docker's)")
    args = p.parse_args(argv)
    try:
        if not re.fullmatch(r"[a-z0-9][a-z0-9-]{0,62}", args.name):
            raise UsageError(f"{args.name}: use lowercase letters, digits and hyphens")
        repos = parse_repos(args.repos)
        parse_env(args.env)
        create(args.name, repos, env=args.env, port=check_port(args.port), memory=args.memory, cpus=args.cpus)
    except (UsageError, OSError) as e:
        print(f"create-docker-workspace: {e}", file=sys.stderr)
        return 1
    print(next_steps(args.name, args.port))
    return 0
