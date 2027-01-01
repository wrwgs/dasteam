# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Project queue manifest (`queue.toml`) discovery, resolution, and recipe compilation."""

from __future__ import annotations

import json
import os
import posixpath
import re
import shlex
import subprocess
import tomllib
from collections.abc import Collection, Mapping
from pathlib import Path
from typing import Any

from ..config import QueueConfig
from ..util import UsageError
from .checks import SubmitRule, parse_submit_rules
from .manifest import validate_manifest

VAR_RE = re.compile(r"\$\{([A-Za-z_][A-Za-z0-9_]*)\}")
# The one line for a `queue.toml` with `[services]`: a retired key, accepted and ignored (a
# `queue.toml` is versioned with its project, and the queue runs old commits of it)
SERVICES_IGNORED = ("queue.toml [services] is ignored: a shared service belongs to the machine, whose worker "
                    "starts it from the machine's config ([queues.<queue>.services.<name>])")


def discover_queue_file(start: Path | None = None) -> Path | None:
    env_g = os.environ.get("QUEUE_FILE")
    if env_g:
        p = Path(env_g).expanduser().resolve()
        return p if p.is_file() else None
    cur = (start or Path.cwd()).resolve()
    for d in (cur, *cur.parents):
        cand = d / "queue.toml"
        if cand.is_file():
            return cand
        if (d / ".git").exists():
            break
    return None


def _interpolate(val: Any, env_map: dict[str, str], *, strict: bool = True) -> Any:
    if isinstance(val, str):
        def _repl(m: re.Match[str]) -> str:
            k = m.group(1)
            if k in env_map:
                return env_map[k]
            if strict:
                raise UsageError(f"queue.toml variable ${{{k}}} is not set in environment")
            return m.group(0)

        return VAR_RE.sub(_repl, val)
    if isinstance(val, list):
        return [_interpolate(x, env_map, strict=strict) for x in val]
    if isinstance(val, dict):
        return {k: _interpolate(v, env_map, strict=strict) for k, v in val.items()}
    return val


def parse_queue_only(raw: Any, source: str) -> list[str]:
    """Validate `[hooks]` in a `queue.toml` and return its `queue_only` command patterns.

    Each entry is split with `shlex.split` and must start with a command token, not `...`.
    The wildcard token `...` matches zero or more intervening tokens after the command.
    """
    if raw is None:
        return []
    if not isinstance(raw, dict):
        raise UsageError(f"{source}: [hooks] must be a table")
    unknown = sorted(set(raw) - {"queue_only"})
    if unknown:
        raise UsageError(f"{source}: [hooks] unknown key(s) {', '.join(unknown)} (allowed: queue_only)")
    items = raw.get("queue_only")
    if items is None:
        return []
    if not isinstance(items, list):
        raise UsageError(f"{source}: [hooks] queue_only must be a list of non-empty strings")
    out: list[str] = []
    for i, entry in enumerate(items):
        if not isinstance(entry, str) or not entry.strip():
            raise UsageError(f"{source}: [hooks] queue_only[{i}] must be a non-empty string")
        text = entry.strip()
        try:
            tokens = shlex.split(text)
        except ValueError as e:
            raise UsageError(f"{source}: [hooks] queue_only[{i}] is not valid shell tokens: {e}") from e
        if not tokens or tokens[0] == "...":
            raise UsageError(f"{source}: [hooks] queue_only[{i}] must start with a command, not '...'")
        out.append(text)
    return out


class QueueGraph:
    """Loaded `queue.toml` capable of compiling recipes/nodes into a Job Manifest."""

    def __init__(self, path: Path, raw: dict[str, Any]) -> None:
        self.path = path.resolve()
        self.raw = raw
        self.project: str = str(raw.get("project") or self.path.parent.name)
        self.queue_name: str = str(raw.get("queue") or self.project or "default")
        self.env_spec: dict[str, Any] = dict(raw.get("env") or {})
        # Notes for every job submitted under this file (`queue submit`, `queue run`).
        self.notes: list[str] = [SERVICES_IGNORED] if "services" in raw else []
        self.defaults: dict[str, Any] = dict(raw.get("defaults") or {})
        self.nodes: dict[str, dict[str, Any]] = dict(raw.get("nodes") or {})
        self.generators: dict[str, dict[str, Any]] = dict(raw.get("generators") or {})
        self.recipes: dict[str, dict[str, Any]] = dict(raw.get("recipes") or {})
        # Checked for every shard submitted under this file (`queue submit`, `queue run`).
        self.submit_rules: list[SubmitRule] = parse_submit_rules(raw.get("submit"), str(self.path))
        self.queue_only: list[str] = parse_queue_only(raw.get("hooks"), str(self.path))
        self.repositories: dict[str, str] = self._parse_repositories(raw.get("repositories"))
        # The file of the workspace's tree that names the commit a second repository must be at.
        self.repository_pins: dict[str, str] = {
            str(n): posixpath.normpath(e["pin"]) for n, e in (raw.get("repositories") or {}).items() if "pin" in e}

    def _parse_repositories(self, raw: Any) -> dict[str, str]:
        """`[repositories] <name> = { env = "<VAR>" }`: the job's second repositories, each named
        by one of the project's variables (`project_env_names`), by name. At submit each becomes
        a commit of its own (`source.snapshot`), checked out beside the workspace's on a worker.
        With `pin = "<path>"` (`repository_pins`; relative to the root of the workspace's checkout)
        it must be at the commit that file names (`source.snapshot_repositories`)."""
        if raw is None:
            return {}
        if not isinstance(raw, dict):
            raise UsageError(f"{self.path}: [repositories] must be a table")
        names = set(self.project_env_names())
        out: dict[str, str] = {}
        for name, entry in raw.items():
            var = entry.get("env") if isinstance(entry, dict) else None
            if not re.fullmatch(r"[A-Za-z0-9._-]+", str(name)) or name in (".", ".."):
                raise UsageError(f"{self.path}: [repositories] name {name!r} is no ref component")
            if not isinstance(var, str) or not {"env"} <= set(entry) <= {"env", "pin"}:
                raise UsageError(f"{self.path}: [repositories] {name} must be {{ env = \"<VAR>\" }}, "
                                 "with an optional pin = \"<path>\"")
            pin = entry.get("pin", "file")
            if not isinstance(pin, str) or not pin or posixpath.normpath(pin).split("/")[0] in ("", ".", ".."):
                raise UsageError(f"{self.path}: [repositories] {name}: pin must be a file's path relative to the "
                                 f"root of the workspace's checkout, not {pin!r}")
            if var not in names:
                raise UsageError(f"{self.path}: [repositories] {name} names {var}, which [env] does not declare "
                                 "(required or optional)")
            out[str(name)] = var
        return out

    @classmethod
    def load(cls, path: str | Path) -> QueueGraph:
        p = Path(path).expanduser().resolve()
        if not p.is_file():
            raise UsageError(f"queue.toml not found: {p}")
        with p.open("rb") as f:
            raw = tomllib.load(f)
        if not isinstance(raw, dict):
            raise UsageError(f"invalid queue.toml: {p}")
        return cls(p, raw)

    def project_env_names(self) -> list[str]:
        """The variables the project declares as its own: `[env]` `required` and `optional`."""
        return [str(k) for k in (*(self.env_spec.get("required") or []), *(self.env_spec.get("optional") or []))]

    def carry_project_env(self, manifest: dict[str, Any], submitter_env: Mapping[str, str]) -> None:
        """Give each shard of the validated `manifest` the project's variables as its submitter has
        them (a shard's environment, docs/queue.md, "Jobs, shards and manifests"): a value the
        shard's own `env` states stays; else the submitter's value, when set and not empty; else
        the name goes to the shard's `unset_env`, and the shard runs without it, whatever the host
        that runs it has."""
        names = self.project_env_names()
        for sh in manifest["shards"]:
            env = sh.setdefault("env", {})
            absent = []
            for name in names:
                if name in env:
                    continue
                if submitter_env.get(name):
                    env[name] = str(submitter_env[name])
                else:
                    absent.append(name)
            if absent:
                sh["unset_env"] = absent

    def resolve_env(self, overrides: dict[str, str] | None = None) -> dict[str, str]:
        env_map: dict[str, str] = {}
        src = {**os.environ, **(overrides or {})}
        for k in self.env_spec.get("required") or []:
            k_s = str(k)
            if k_s not in src or not src[k_s]:
                raise UsageError(
                    f"queue.toml ({self.project!r}) requires environment variable {k_s}"
                )
            env_map[k_s] = src[k_s]
        for k in self.env_spec.get("optional") or []:
            k_s = str(k)
            if k_s in src and src[k_s]:
                env_map[k_s] = src[k_s]
        for k, v in (overrides or {}).items():
            env_map[str(k)] = str(v)
        return env_map

    def _collect_node_closure(self, targets: list[str]) -> list[str]:
        visited: set[str] = set()
        order: list[str] = []

        def _visit(nid: str, stack: set[str]) -> None:
            if nid in stack:
                raise UsageError(f"cycle detected in queue.toml at node {nid!r}")
            if nid in visited:
                return
            if nid not in self.nodes:
                raise UsageError(f"unknown queue.toml node {nid!r}")
            stack.add(nid)
            for dep in self.nodes[nid].get("after") or []:
                _visit(str(dep), stack)
            stack.remove(nid)
            visited.add(nid)
            order.append(nid)

        for t in targets:
            _visit(t, set())
        return order

    def compile_target(
        self,
        target: str,
        *,
        params: dict[str, str] | None = None,
        env_overrides: dict[str, str] | None = None,
        queue_cfg: QueueConfig | None = None,
        check_paths: bool = True,
        history_lookup: Any = None,
        label: str | None = None,
        capabilities: Collection[str] | None = None,
    ) -> tuple[dict[str, Any], list[str]]:
        """Compile a recipe, generator, or static node name into a validated Job Manifest."""
        return validate_manifest(
            self.compile_raw(target, params=params, env_overrides=env_overrides, capabilities=capabilities),
            base_dir=self.path.parent,
            queue_cfg=queue_cfg,
            check_paths=check_paths,
            history_lookup=history_lookup,
            label=label,
            capabilities=capabilities,
        )

    def compile_raw(
        self,
        target: str,
        *,
        params: dict[str, str] | None = None,
        env_overrides: dict[str, str] | None = None,
        capabilities: Collection[str] | None = None,
    ) -> dict[str, Any]:
        """Compile a recipe, generator, or static node name into the Job Manifest it submits
        (not validated: `compile_target` validates it)."""
        env_map = self.resolve_env(env_overrides)
        # QUEUE_TOML_DIR: this file's directory, so a recipe can name scripts kept beside it.
        full_env = {**os.environ, "QUEUE_TOML_DIR": str(self.path.parent), **env_map}
        cwd_base_raw = self.defaults.get("cwd_base") or str(self.path.parent)
        workspace = str(_interpolate(cwd_base_raw, full_env))

        node_targets: list[str] = []
        gen_name: str | None = None
        label = f"{self.project}:{target}"
        extra: dict[str, Any] = {}

        if target in self.recipes:
            rec = self.recipes[target]
            node_targets = [str(n) for n in (rec.get("nodes") or [])]
            gen_name = rec.get("generator")
            if rec.get("label"):
                label = str(rec["label"])
            if "persistent_tree" in rec:  # retired: the manifest ignores it with a note
                extra["persistent_tree"] = rec["persistent_tree"]
        elif target in self.generators:
            gen_name = target
        elif target in self.nodes:
            node_targets = [target]
        else:
            avail = sorted(set(self.recipes) | set(self.generators) | set(self.nodes))
            raise UsageError(f"unknown queue.toml target {target!r} (available: {', '.join(avail)})")

        gen_after: list[str] = []
        if gen_name:
            if gen_name not in self.generators:
                raise UsageError(f"unknown queue.toml generator {gen_name!r}")
            gen_after = [str(n) for n in (self.generators[gen_name].get("after") or [])]
            for dep in gen_after:
                if dep not in node_targets:
                    node_targets.append(dep)

        closure = self._collect_node_closure(node_targets)
        default_block = {
            k: _interpolate(v, full_env)
            for k, v in self.defaults.items()
            if k != "cwd_base"
        }

        shards: list[dict[str, Any]] = []
        for nid in closure:
            raw_n = _interpolate(self.nodes[nid], full_env)
            sh = dict(raw_n)
            sh["id"] = nid
            shards.append(sh)

        # Invoke dynamic generator if requested
        if gen_name:
            gen = _interpolate(self.generators[gen_name], full_env)
            cmd = list(gen.get("cmd") or [])
            if not cmd:
                raise UsageError(f"generator {gen_name!r} has empty cmd")
            allowed_params = set(str(x) for x in (gen.get("params") or []))
            gen_env = dict(full_env)
            if capabilities is not None:
                gen_env["QUEUE_CAPABILITIES"] = ",".join(sorted(capabilities))
            for pk, pv in (params or {}).items():
                if allowed_params and pk not in allowed_params:
                    raise UsageError(
                        f"generator {gen_name!r}: unknown param {pk!r} (allowed: {', '.join(sorted(allowed_params))})"
                    )
                cmd.extend([f"--{pk}", str(pv)])
                gen_env[f"QUEUE_PARAM_{pk.upper()}"] = str(pv)
            proc = subprocess.run(
                cmd,
                cwd=workspace,
                env=gen_env,
                capture_output=True,
                text=True,
                check=False,
            )
            if proc.returncode != 0:
                err = (proc.stderr or proc.stdout).strip().splitlines()[:3]
                raise UsageError(f"generator {gen_name!r} failed (rc={proc.returncode}): {' | '.join(err)}")
            try:
                gen_out = json.loads(proc.stdout)
            except json.JSONDecodeError as e:
                raise UsageError(f"generator {gen_name!r} emitted invalid JSON: {e}") from e
            gen_shards = gen_out.get("shards", gen_out) if isinstance(gen_out, dict) else gen_out
            if not isinstance(gen_shards, list) or not gen_shards:
                raise UsageError(f"generator {gen_name!r} emitted no shards")
            for gsh in gen_shards:
                sh = dict(gsh)
                if gen_after:
                    existing_after = list(sh.get("after") or [])
                    if not existing_after:
                        sh["after"] = list(gen_after)
                shards.append(sh)

        return {
            "version": 1,
            "label": label,
            "workspace": workspace,
            "env": env_map,
            "defaults": default_block,
            "shards": shards,
            **extra,
        }

    def summary(self) -> dict[str, Any]:
        return {
            "project": self.project,
            "queue": self.queue_name,
            "path": str(self.path),
            "recipes": sorted(self.recipes.keys()),
            "generators": sorted(self.generators.keys()),
            "nodes": sorted(self.nodes.keys()),
            "required_env": list(self.env_spec.get("required") or []),
        }
