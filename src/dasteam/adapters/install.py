"""Cross-platform installer (`dasteam install`) wiring skills & Stop hooks for Claude, Codex, and agy."""

from __future__ import annotations

import json
import shutil
import sys
from pathlib import Path
from typing import Any

from ..util import atomic_write_text


def _repo_skills_dir() -> Path:
    # Works from editable source tree or installed package
    here = Path(__file__).resolve()
    for parent in here.parents:
        cand = parent / "skills"
        if (cand / "team" / "SKILL.md").is_file():
            return cand
    raise FileNotFoundError("could not locate dasteam skills/ directory")


def _dasteam_bin() -> str:
    found = shutil.which("dasteam")
    if found:
        return found
    return f"{sys.executable} -m dasteam.cli"


def _link_skills(target_skills_dir: Path, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions: list[str] = []
    if not dry_run:
        target_skills_dir.mkdir(parents=True, exist_ok=True)
    for name in ("team", "queue"):
        src = src_skills / name
        dst = target_skills_dir / name
        if dst.is_symlink() and dst.resolve() == src.resolve():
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


def _load_json(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    try:
        obj = json.loads(path.read_text(encoding="utf-8"))
        return obj if isinstance(obj, dict) else {}
    except Exception:
        return {}


def _install_claude(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions = _link_skills(home / ".claude" / "skills", src_skills, dry_run=dry_run)
    settings_p = home / ".claude" / "settings.json"
    cfg = _load_json(settings_p)
    hooks = cfg.setdefault("hooks", {})
    stop_list = hooks.setdefault("Stop", [])
    hook_cmd = f"{bin_cmd} hook stop claude"
    already = any(
        isinstance(e, dict)
        and any(isinstance(h, dict) and h.get("command") == hook_cmd for h in (e.get("hooks") or []))
        for e in stop_list
    )
    if not already:
        stop_list.append({"hooks": [{"type": "command", "command": hook_cmd, "timeout": 10}]})
        if not dry_run:
            atomic_write_text(settings_p, json.dumps(cfg, indent=2) + "\n")
        actions.append(f"claude Stop hook added to {settings_p}")
    else:
        actions.append(f"claude Stop hook already present in {settings_p}")
    return actions


def _install_codex(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions = _link_skills(home / ".codex" / "skills", src_skills, dry_run=dry_run)
    hooks_p = home / ".codex" / "hooks.json"
    cfg = _load_json(hooks_p)
    # Codex requires top-level "hooks" wrapper
    hooks = cfg.setdefault("hooks", {})
    stop_list = hooks.setdefault("Stop", [])
    hook_cmd = f"{bin_cmd} hook stop codex"
    already = any(
        isinstance(e, dict)
        and any(isinstance(h, dict) and h.get("command") == hook_cmd for h in (e.get("hooks") or []))
        for e in stop_list
    )
    if not already:
        stop_list.append({"hooks": [{"type": "command", "command": hook_cmd, "timeout": 10}]})
        if not dry_run:
            atomic_write_text(hooks_p, json.dumps(cfg, indent=2) + "\n")
        actions.append(f"codex Stop hook added to {hooks_p}")
    else:
        actions.append(f"codex Stop hook already present in {hooks_p}")
    return actions


def _install_agy(home: Path, bin_cmd: str, src_skills: Path, *, dry_run: bool = False) -> list[str]:
    actions = _link_skills(home / ".gemini" / "config" / "skills", src_skills, dry_run=dry_run)
    hooks_p = home / ".gemini" / "antigravity-cli" / "hooks.json"
    cfg = _load_json(hooks_p)
    hook_cmd = f"{bin_cmd} hook stop agy"
    hooks_map = cfg.setdefault("hooks", {})
    stop_list = hooks_map.setdefault("Stop", [])
    already = any(
        isinstance(e, dict)
        and any(isinstance(h, dict) and h.get("command") == hook_cmd for h in (e.get("hooks") or []))
        for e in stop_list
    )
    if not already:
        stop_list.append(
            {"name": "dasteam-mailbox-stop", "hooks": [{"type": "command", "command": hook_cmd, "timeout": 10}]}
        )
        if not dry_run:
            atomic_write_text(hooks_p, json.dumps(cfg, indent=2) + "\n")
        actions.append(f"agy Stop hook added to {hooks_p}")
    else:
        actions.append(f"agy Stop hook already present in {hooks_p}")
    return actions


def install_cli_integrations(
    targets: list[str],
    *,
    home_dir: Path | None = None,
    dry_run: bool = False,
) -> list[str]:
    home = (home_dir or Path.home()).expanduser()
    src_skills = _repo_skills_dir()
    bin_cmd = _dasteam_bin()
    expanded = ["claude", "codex", "agy"] if "all" in targets else targets
    actions: list[str] = []
    for t in expanded:
        if t == "claude":
            actions.extend(_install_claude(home, bin_cmd, src_skills, dry_run=dry_run))
        elif t == "codex":
            actions.extend(_install_codex(home, bin_cmd, src_skills, dry_run=dry_run))
        elif t == "agy":
            actions.extend(_install_agy(home, bin_cmd, src_skills, dry_run=dry_run))
    return actions
