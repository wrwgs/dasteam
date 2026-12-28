# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Cross-platform & shared-prefix installer (`dasteam install`).

Supports a single shared installation point (`--prefix` / `$DASTEAM_PREFIX`) across
containers or hosts:
  <prefix>/
    lib/dasteam/    (copied package, or symlink to repo src/dasteam with --editable)
    skills/{team,queue}/
    bin/{dasteam,msg,queue,dasteam-archive-send}   (portable Python 3 launchers)

Each container (or native home) then links `~/.local/bin/*`, CLI skills, and Stop hooks
to `<prefix>` via `<prefix>/bin/dasteam install --bin-dir ~/.local/bin --cli all`.
"""

from __future__ import annotations

import json
import os
import shlex
import shutil
import stat
import sys
from pathlib import Path
from typing import Any

from ..util import UsageError, atomic_write_text
from .base import SUPPORTED_CLIS
from .compaction_hook import COMPACTION_HOOK_CLIS
from .md_files_hook import MD_HOOK_CLIS, md_files_command
from .subagent_guard import LAUNCH_TOOLS, guard_command

LAUNCHERS: dict[str, tuple[str, str]] = {
    "dasteam": ("dasteam.cli", "main"),
    "msg": ("dasteam.msg.cli", "main"),
    "queue": ("dasteam.queue.cli", "main"),
    # The forced command of the workers' ssh key (`restrict,command="dasteam-archive-send"`).
    "dasteam-archive-send": ("dasteam.queue.archive_send", "main"),
}

SKILL_NAMES: tuple[str, ...] = ("team", "queue")


def _find_source_roots() -> tuple[Path, Path]:
    """Locate (pkg_parent_dir, skills_dir) from either a repo checkout or a shared <prefix>."""
    pkg_dir = Path(__file__).resolve().parents[1]  # .../dasteam
    lib_root = pkg_dir.parent                      # .../src or .../<prefix>/lib
    for parent in (lib_root, *lib_root.parents):
        cand = parent / "skills"
        if (cand / "team" / "SKILL.md").is_file():
            return lib_root, cand
    raise FileNotFoundError("could not locate dasteam skills/ directory")


def _detect_running_prefix() -> Path | None:
    """Detect shared install root from either `<repo>/src/dasteam` (live checkout) or `<prefix>/lib/dasteam`."""
    pkg_dir = Path(__file__).resolve().parents[1]
    parent_dir = pkg_dir.parent
    if parent_dir.name in ("lib", "src"):
        root = parent_dir.parent
        if (root / "bin" / "dasteam").exists() and (root / "skills").is_dir():
            return root
    return None


def _render_launcher(module: str, func: str) -> str:
    return (
        "#!/usr/bin/env python3\n"
        '"""Portable dasteam shared-prefix launcher."""\n'
        "import sys\n"
        "from pathlib import Path\n"
        "PREFIX = Path(__file__).resolve().parent.parent\n"
        "LIB = PREFIX / 'lib'\n"
        "if str(LIB) not in sys.path:\n"
        "    sys.path.insert(0, str(LIB))\n"
        f"from {module} import {func}\n"
        f"if __name__ == '__main__':\n"
        f"    {func}()\n"
    )


def _sync_tree_or_link(src: Path, dst: Path, *, editable: bool, dry_run: bool) -> str:
    src_res = src.resolve()
    if editable:
        if dst.is_symlink() and dst.resolve() == src_res:
            return f"already linked {dst} -> {src_res}"
        if not dry_run:
            dst.parent.mkdir(parents=True, exist_ok=True)
            if dst.is_symlink() or dst.is_file():
                dst.unlink()
            elif dst.is_dir():
                shutil.rmtree(dst)
            dst.symlink_to(src_res)
        return f"linked {dst} -> {src_res}"

    if not dry_run:
        dst.parent.mkdir(parents=True, exist_ok=True)
        tmp = dst.with_name(f".{dst.name}.tmp.{os.getpid()}")
        if tmp.exists() or tmp.is_symlink():
            shutil.rmtree(tmp) if tmp.is_dir() and not tmp.is_symlink() else tmp.unlink()
        shutil.copytree(
            src_res,
            tmp,
            ignore=shutil.ignore_patterns("__pycache__", "*.pyc", "*.pyo"),
        )
        if dst.is_symlink() or dst.is_file():
            dst.unlink()
        elif dst.is_dir():
            shutil.rmtree(dst)
        tmp.replace(dst)
    return f"copied {src_res} -> {dst}"


def stage_shared_prefix(
    prefix: Path,
    *,
    editable: bool = False,
    dry_run: bool = False,
) -> list[str]:
    """Populate/update a shared installation point `<prefix>/{lib,skills,bin}`."""
    prefix = prefix.expanduser().resolve()
    lib_root, src_skills = _find_source_roots()
    src_pkg = lib_root / "dasteam"
    actions: list[str] = []

    dst_pkg = prefix / "lib" / "dasteam"
    dst_skills = prefix / "skills"
    dst_bin = prefix / "bin"

    # Avoid self-overwriting if invoked directly from the same prefix
    if dst_pkg.resolve(strict=False) != src_pkg.resolve():
        actions.append("pkg: " + _sync_tree_or_link(src_pkg, dst_pkg, editable=editable, dry_run=dry_run))
    else:
        actions.append(f"pkg: already at {dst_pkg}")

    if dst_skills.resolve(strict=False) != src_skills.resolve():
        actions.append("skills: " + _sync_tree_or_link(src_skills, dst_skills, editable=editable, dry_run=dry_run))
    else:
        actions.append(f"skills: already at {dst_skills}")

    if not dry_run:
        dst_bin.mkdir(parents=True, exist_ok=True)
    for name, (mod, fn) in LAUNCHERS.items():
        lp = dst_bin / name
        content = _render_launcher(mod, fn)
        if not dry_run:
            atomic_write_text(lp, content)
            mode = lp.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH
            lp.chmod(mode)
        actions.append(f"bin {name}: {lp}")

    return actions


def _link_bins(bin_dir: Path, src_bin_dir: Path, *, dry_run: bool = False) -> list[str]:
    actions: list[str] = []
    bin_dir = bin_dir.expanduser()
    if not dry_run:
        bin_dir.mkdir(parents=True, exist_ok=True)
    for name in LAUNCHERS:
        src = (src_bin_dir / name).resolve()
        dst = bin_dir / name
        if dst.resolve(strict=False) == src:
            actions.append(f"bin {name}: already linked ({dst})")
            continue
        if not dry_run:
            if dst.is_symlink() or dst.is_file():
                dst.unlink()
            dst.symlink_to(src)
        actions.append(f"bin {name}: linked {dst} -> {src}")
    return actions


def _link_skills(target_skills_dir: Path, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions: list[str] = []
    if not dry_run:
        target_skills_dir.mkdir(parents=True, exist_ok=True)
    for name in SKILL_NAMES:
        src = (src_skills / name).resolve()
        dst = target_skills_dir / name
        if dst.is_symlink() and dst.resolve() == src:
            actions.append(f"skill {name}: already linked ({dst})")
            continue
        if not dry_run:
            if dst.is_symlink() or dst.is_file():
                dst.unlink()
            elif dst.is_dir():
                shutil.rmtree(dst)
            dst.symlink_to(src)
        actions.append(f"skill {name}: linked {dst} -> {src}")
    return actions


def _load_json(path: Path, *, strict: bool = False) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        if isinstance(obj, dict):
            return obj
    except (OSError, ValueError) as e:
        if strict:
            raise UsageError(f"cannot read hook configuration {path}: {e}") from e
    if strict:
        raise UsageError(f"hook configuration {path} must be a JSON object")
    return {}


def _write_json_preserving_symlink(path: Path, data: dict[str, Any]) -> None:
    """Write JSON atomically without replacing a shared config symlink with a local file."""
    target = path.resolve(strict=False) if path.is_symlink() else path
    atomic_write_text(target, json.dumps(data, indent=2) + "\n")


def _upsert_stop_hook(
    stop_list: list[Any],
    *,
    cli: str,
    hook_cmd: str,
    entry_name: str | None = None,
    event: str = "stop",
    matcher: str | None = None,
    condition: str | None = None,
) -> str:
    """Insert or update a dasteam hook in-place (avoids duplicates when switching to shared prefix).
    `matcher` (tool names) and `condition` (Claude Code's `if`) say which tool calls a new hook runs for."""
    suffix = f"hook {event} {cli}"
    bin_cmd = hook_cmd.removesuffix(f" {suffix}")
    for entry in stop_list:
        if not isinstance(entry, dict):
            continue
        for h in entry.get("hooks") or []:
            if isinstance(h, dict) and isinstance(h.get("command"), str):
                cmd = h["command"]
                if "dasteam" not in cmd or suffix not in cmd:
                    continue
                # A hand-written wrapper around the same binary (e.g. one that exits 0 when
                # the checkout is missing) is kept as is; another binary is repointed.
                if cmd == hook_cmd or bin_cmd in cmd:
                    return "unchanged"
                h["command"] = hook_cmd
                return "updated"
    handler: dict[str, Any] = {"type": "command", "command": hook_cmd, "timeout": 10}
    if condition:
        handler["if"] = condition
    new_entry: dict[str, Any] = {"hooks": [handler]}
    if matcher:
        new_entry = {"matcher": matcher, **new_entry}
    if entry_name:
        new_entry = {"name": entry_name, **new_entry}
    stop_list.append(new_entry)
    return "added"


def _upsert_subagent_hooks(cfg: dict[str, Any], cli: str, bin_cmd: str) -> list[str]:
    """Insert or update the SubagentStart and SubagentStop hooks that register sub-agents."""
    hooks = cfg.setdefault("hooks", {})
    return [
        _upsert_stop_hook(
            hooks.setdefault(key, []), cli=cli, hook_cmd=f"{bin_cmd} hook {event} {cli}", event=event
        )
        for key, event in (("SubagentStart", "subagent-start"), ("SubagentStop", "subagent-stop"))
    ]


def _install_hooks_json(
    cli: str, hooks_p: Path, skills_dir: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False
) -> list[str]:
    """Link the skills into `skills_dir` and put the hooks of `cli` (Claude Code or Codex, which share
    one format) into `hooks_p`."""
    actions = _link_skills(skills_dir, src_skills, dry_run=dry_run)
    cfg = _load_json(hooks_p)
    stop_list = cfg.setdefault("hooks", {}).setdefault("Stop", [])
    status = _upsert_stop_hook(stop_list, cli=cli, hook_cmd=f"{bin_cmd} hook stop {cli}")
    statuses = [status, *_upsert_subagent_hooks(cfg, cli, bin_cmd)]
    if cli == "claude":  # `if` keeps the hook from starting for a command without rm
        guard = _upsert_stop_hook(cfg["hooks"].setdefault("PreToolUse", []), cli=cli, event="pre-tool-use",
                                  hook_cmd=f"{bin_cmd} hook pre-tool-use {cli}", matcher="Bash",
                                  condition="Bash(rm *)")
        statuses.append(guard)
        actions.append(f"{cli} PreToolUse hook {guard} in {hooks_p}")
    if cli in COMPACTION_HOOK_CLIS:
        compact_entries: list[tuple[str, str, str | None]] = [("SessionStart", "compact", "compact")]
        if cli == "claude":
            compact_entries.append(("PreCompact", "precompact", None))
        compact_entries.append(("PostCompact", "postcompact", None))
        for key, event, matcher in compact_entries:
            st = _upsert_stop_hook(
                cfg["hooks"].setdefault(key, []),
                cli=cli,
                event=event,
                hook_cmd=f"{bin_cmd} hook {event} {cli}",
                matcher=matcher,
            )
            statuses.append(st)
            actions.append(f"{cli} {key} hook {st} in {hooks_p}")
    if cli in LAUNCH_TOOLS:
        guard = _upsert_stop_hook(cfg["hooks"].setdefault("PreToolUse", []), cli=cli, event="subagent-guard",
                                  hook_cmd=guard_command(bin_cmd, cli), matcher="*")
        statuses.append(guard)
        actions.append(f"{cli} sub-agent guard {guard} in {hooks_p}")
    if cli in MD_HOOK_CLIS:
        md_matcher = "Write|Edit|Read" if cli == "claude" else "*"
        md_status = _upsert_stop_hook(cfg["hooks"].setdefault("PostToolUse", []), cli=cli, event="md-files",
                                      hook_cmd=md_files_command(bin_cmd, cli), matcher=md_matcher)
        statuses.append(md_status)
        actions.append(f"{cli} PostToolUse md-files hook {md_status} in {hooks_p}")
    if any(st != "unchanged" for st in statuses) and not dry_run:
        _write_json_preserving_symlink(hooks_p, cfg)
    actions.append(f"{cli} Stop hook {status} in {hooks_p}")
    actions.append(f"{cli} SubagentStart/SubagentStop hooks {'/'.join(statuses[1:3])} in {hooks_p}")
    if cli == "codex":
        actions.append("codex skips a new or changed hook until you trust it: start codex and review them (or /hooks); "
                       "`dasteam hook trust codex` tells which it runs")
    return actions


def _install_claude(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    return _install_hooks_json("claude", home / ".claude" / "settings.json", home / ".claude" / "skills",
                               bin_cmd, src_skills, dry_run=dry_run)


def _install_codex(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    return _install_hooks_json("codex", home / ".codex" / "hooks.json", home / ".codex" / "skills",
                               bin_cmd, src_skills, dry_run=dry_run)


def _install_grok(grok_home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    hooks_p = grok_home / "hooks" / "dasteam.json"
    cfg = _load_json(hooks_p, strict=True)
    hooks = cfg.setdefault("hooks", {})
    if not isinstance(hooks, dict) or not isinstance(stop_list := hooks.setdefault("Stop", []), list):
        raise UsageError(f"hook configuration {hooks_p} requires a hooks object and a Stop list")
    status = _upsert_stop_hook(stop_list, cli="grok", hook_cmd=f"{bin_cmd} hook stop grok")
    actions = _link_skills(grok_home / "skills", src_skills, dry_run=dry_run)
    if status != "unchanged" and not dry_run:
        _write_json_preserving_symlink(hooks_p, cfg)
    actions.append(f"grok Stop hook {status} in {hooks_p}")
    return actions


def _is_agy_stop_hook(h: Any) -> bool:
    cmd = h.get("command") if isinstance(h, dict) else None
    return isinstance(cmd, str) and ("dasteam" in cmd or "mailbox-stop-hook" in cmd) and cmd.rstrip().endswith("agy")


def _drop_agy_hook(path: Path, *, dry_run: bool = False) -> list[str]:
    """Remove dasteam's agy Stop hook from `path`, keeping everything else there."""
    if not path.exists():
        return []
    cfg = _load_json(path)
    group = cfg.get("mailbox-stop")
    if not isinstance(group, dict) or not any(_is_agy_stop_hook(h) for h in group.get("Stop") or []):
        return []
    group["Stop"] = [h for h in group.get("Stop") or [] if not _is_agy_stop_hook(h)]
    if not group["Stop"]:
        del group["Stop"]
    if not group:
        del cfg["mailbox-stop"]
    if not dry_run:
        _write_json_preserving_symlink(path, cfg)
    return [f"agy Stop hook removed from {path} (agy does not run hooks from there)"]


def _install_agy(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions = _link_skills(home / ".gemini" / "config" / "skills", src_skills, dry_run=dry_run)
    # agy runs the hooks of its global customization root (`~/.gemini/config/`). It still lists
    # those of the older `~/.gemini/antigravity-cli/hooks.json` but never runs them, so the
    # entry is moved from there.
    actions += _drop_agy_hook(home / ".gemini" / "antigravity-cli" / "hooks.json", dry_run=dry_run)
    return actions + _upsert_agy_hook(home / ".gemini" / "config" / "hooks.json", bin_cmd, dry_run=dry_run)


def _upsert_agy_flat_handler(handlers: list[Any], *, suffix: str, hook_cmd: str, bin_cmd: str,
                             match_legacy: bool = False) -> str:
    """Insert or update a flat agy handler entry (Stop, SessionStart) in-place."""
    for h in handlers:
        if isinstance(h, dict) and isinstance(h.get("command"), str):
            cmd = h["command"]
            is_ours = (
                ("dasteam" in cmd and suffix in cmd)
                or (match_legacy and _is_agy_stop_hook(h))
            )
            if not is_ours:
                continue
            if cmd == hook_cmd or bin_cmd in cmd:
                return "unchanged"
            h["command"] = hook_cmd
            return "updated"
    handlers.append({"type": "command", "command": hook_cmd, "timeout": 10})
    return "added"


def _upsert_agy_hook(hooks_p: Path, bin_cmd: str, *, dry_run: bool = False) -> list[str]:
    """Insert or update dasteam's agy Stop, SessionStart, PreInvocation, PreToolUse, and PostToolUse hooks."""
    cfg = _load_json(hooks_p)
    stop_group = cfg.setdefault("mailbox-stop", {})
    if not isinstance(stop_group, dict):
        stop_group = {}
        cfg["mailbox-stop"] = stop_group
    stop_list = stop_group.setdefault("Stop", [])
    stop_status = _upsert_agy_flat_handler(
        stop_list, suffix="hook stop agy", hook_cmd=f"{bin_cmd} hook stop agy", bin_cmd=bin_cmd, match_legacy=True
    )

    sub_group = cfg.setdefault("dasteam-subagent", {})
    if not isinstance(sub_group, dict):
        sub_group = {}
        cfg["dasteam-subagent"] = sub_group
    start_list = sub_group.setdefault("SessionStart", [])
    start_status = _upsert_agy_flat_handler(
        start_list, suffix="hook subagent-start agy", hook_cmd=f"{bin_cmd} hook subagent-start agy", bin_cmd=bin_cmd
    )
    guard_status = _upsert_stop_hook(
        sub_group.setdefault("PreToolUse", []),
        cli="agy",
        event="subagent-guard",
        hook_cmd=guard_command(bin_cmd, "agy"),
        matcher="*",
    )
    post_status = _upsert_stop_hook(
        sub_group.setdefault("PostToolUse", []),
        cli="agy",
        event="subagent-stop",
        hook_cmd=f"{bin_cmd} hook subagent-stop agy",
        matcher="manage_subagents",
    )

    compact_group = cfg.setdefault("dasteam-compaction", {})
    if not isinstance(compact_group, dict):
        compact_group = {}
        cfg["dasteam-compaction"] = compact_group
    pre_inv_list = compact_group.setdefault("PreInvocation", [])
    compact_status = _upsert_agy_flat_handler(
        pre_inv_list, suffix="hook compact agy", hook_cmd=f"{bin_cmd} hook compact agy", bin_cmd=bin_cmd
    )

    if any(st != "unchanged" for st in (stop_status, start_status, guard_status, post_status, compact_status)) and not dry_run:
        _write_json_preserving_symlink(hooks_p, cfg)
    return [
        f"agy Stop hook {stop_status} in {hooks_p}",
        f"agy SessionStart hook {start_status} in {hooks_p}",
        f"agy sub-agent guard {guard_status} in {hooks_p}",
        f"agy PostToolUse subagent-stop hook {post_status} in {hooks_p}",
        f"agy PreInvocation compact hook {compact_status} in {hooks_p}",
    ]


def install_project(project: Path, checkout: Path) -> list[str]:
    """Wire the CLIs that read a project's own configuration (Claude Code, Codex, agy) to the
    dasteam `checkout` inside `project`, leaving the user's home configuration alone. A session
    started in `project` gets the hooks and skills. Codex and agy share `.agents/skills`."""
    bin_cmd, skills = shlex.quote(str(checkout / "bin" / "dasteam")), checkout / "skills"
    shared = project / ".agents" / "skills"
    return [
        *_install_hooks_json("claude", project / ".claude" / "settings.json", project / ".claude" / "skills",
                             bin_cmd, skills),
        *_install_hooks_json("codex", project / ".codex" / "hooks.json", shared, bin_cmd, skills),
        *_upsert_agy_hook(project / ".agents" / "hooks.json", bin_cmd),
    ]


def _resolve_dasteam_bin(prefix: Path | None) -> str:
    if prefix is not None:
        return shlex.quote(str((prefix / "bin" / "dasteam").resolve()))
    found = shutil.which("dasteam")
    if found:
        return shlex.quote(found)
    return f"{shlex.quote(sys.executable)} -m dasteam.cli"


def install_cli_integrations(
    targets: list[str],
    *,
    prefix: str | Path | None = None,
    bin_dir: str | Path | None = None,
    editable: bool = False,
    home_dir: Path | None = None,
    dry_run: bool = False,
) -> list[str]:
    """Install/update optional shared `--prefix` and wire local bin links, skills, and Stop hooks."""
    home = (home_dir or Path.home()).expanduser()
    actions: list[str] = []

    raw_prefix = prefix or os.environ.get("DASTEAM_PREFIX")
    active_prefix: Path | None = None

    if raw_prefix:
        active_prefix = Path(raw_prefix).expanduser().resolve()
        actions.extend(stage_shared_prefix(active_prefix, editable=editable, dry_run=dry_run))
        src_skills = active_prefix / "skills"
    else:
        running_prefix = _detect_running_prefix()
        if running_prefix is not None:
            active_prefix = running_prefix
            src_skills = running_prefix / "skills"
        else:
            _, src_skills = _find_source_roots()

    if active_prefix is not None and bin_dir is not None:
        actions.extend(_link_bins(Path(bin_dir), active_prefix / "bin", dry_run=dry_run))

    bin_cmd = _resolve_dasteam_bin(active_prefix)
    expanded = SUPPORTED_CLIS if "all" in targets else targets
    for t in expanded:
        if t == "claude":
            actions.extend(_install_claude(home, bin_cmd, src_skills, dry_run=dry_run))
        elif t == "codex":
            actions.extend(_install_codex(home, bin_cmd, src_skills, dry_run=dry_run))
        elif t == "agy":
            actions.extend(_install_agy(home, bin_cmd, src_skills, dry_run=dry_run))
        elif t == "grok":
            grok_home = os.environ.get("GROK_HOME") if home_dir is None else None
            root = Path(grok_home).expanduser() if grok_home else home / ".grok"
            actions.extend(_install_grok(root, bin_cmd, src_skills, dry_run=dry_run))
    return actions
