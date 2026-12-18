"""Tier-1 plans and guarded removal of scratch build output.

Planning consumes the per-directory facts recorded by ``scratch_report.scan_tree``; it never walks
build output again. Applying revalidates every safety condition live, then removes one directory at
a time through directory file descriptors without following symlinks or crossing a mount.
"""

from __future__ import annotations

import json
import os
import stat
import subprocess
import time
from pathlib import Path
from typing import Any

from . import scratch_report
from .config import DasteamConfig
from .scratch_report import BuildRules, fmt_size

PLAN_VERSION = 1
DEFAULT_MIN_AGE_S = 24 * 3600


class GuardSkip(Exception):
    """A live condition changed after planning: skip this item, never force removal."""


def _owns(row: dict[str, Any], caller: str) -> bool:
    key = str(row.get("owner_key") or "").lower()
    caller = caller.lower()
    return bool(key) and (key == caller or key.startswith(caller + "."))


def authorization(row: dict[str, Any], caller: str) -> str | None:
    """None when caller may plan/apply this tree, otherwise the reason it may not."""
    if _owns(row, caller):
        return None
    if row.get("state") == "ended":
        answerer = row.get("answerer")
        if not answerer:
            return "ended owner has no answerer: set [scratch] answerer in config.toml"
        if str(answerer).lower() == caller.lower():
            return None
        return f"ended owner is answered by {answerer}"
    owner = row.get("owner") or "no registered owner"
    teams = ", ".join(row.get("teams") or []) or "no team"
    return f"owned by {owner} ({teams}); only its owner or an ended owner's answerer may clean it"


def make_plan(config: DasteamConfig, rows: list[dict[str, Any]], caller: str, *, tier: int = 1,
              min_age_s: float = DEFAULT_MIN_AGE_S, now: float | None = None) -> dict[str, Any]:
    """A dry-run tier-1 plan from snapshot rows. Exclusions stay visible with their reasons."""
    if tier != 1:
        raise ValueError("only tier 1 is implemented")
    if config.scratch_root is None:
        raise ValueError("[scratch] root is not configured")
    if min_age_s < 0:
        raise ValueError("minimum age cannot be negative")
    now = time.time() if now is None else now
    items: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []
    totals: dict[str, dict[str, int]] = {}
    for row in rows:
        tree = row["tree"]
        facts = row.get("facts")
        if facts is None or "build_outputs" not in facts:
            excluded.append({"tree": tree, "path": "", "owner": row.get("owner"),
                             "reason": "not in a snapshot with per-build-directory facts; run msg scratch report --fresh"})
            continue
        reason = "tree is in use: " + row["in_use"] if row.get("in_use") else authorization(row, caller)
        for build in facts["build_outputs"]:
            why = reason
            newest = max(float(build.get("newest_mtime") or 0), float(build.get("newest_ctime") or 0))
            if why is None and (dependents := build.get("dependents") or []):
                why = scratch_report.dependent_reason(dependents[0])
            if why is None and now - newest < min_age_s:
                why = f"younger than the minimum age ({newest:.3f} newest mtime/ctime)"
            base = {"tree": tree, "path": build["path"], "owner": row.get("owner"),
                    "bytes": int(build.get("apparent") or 0), "frees": int(build.get("frees") or 0)}
            if why is not None:
                excluded.append({**base, "reason": why})
                continue
            item = {**base, "device": int(build["device"]), "inode": int(build["inode"]),
                    "rule": build["rule"], "plan_time": now}
            items.append(item)
            owner = str(row.get("owner") or "-")
            total = totals.setdefault(owner, {"directories": 0, "bytes": 0, "frees": 0})
            total["directories"] += 1
            total["bytes"] += item["bytes"]
            total["frees"] += item["frees"]
    scan_entries = max((int((r.get("facts") or {}).get("dependent_scan_entries") or 0) for r in rows), default=0)
    return {"version": PLAN_VERSION, "tier": 1, "root": str(config.scratch_root), "caller": caller,
            "created_at": now, "min_age_s": min_age_s, "items": items, "excluded": excluded,
            "totals": totals, "dependent_scan": {"entries": scan_entries, "source": "snapshot"}}


def write_plan(plan: dict[str, Any], path: Path) -> None:
    """Write the caller's plan atomically; apply accepts only this file's recorded caller."""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(path.name + f".tmp-{os.getpid()}")
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(plan, f, indent=2, sort_keys=True)
            f.write("\n")
        os.replace(tmp, path)
    finally:
        if os.path.lexists(tmp):
            os.unlink(tmp)


def render_plan(plan: dict[str, Any]) -> str:
    """A table of planned removals and an explicit list of exclusions."""
    rows = [("owner", "tree", "path", "rule", "bytes", "frees>=", "directories")]
    grouped: dict[tuple[str, str, str, str], list[int]] = {}
    for item in plan["items"]:
        key = (str(item.get("owner") or "-"), item["tree"], item["path"], item["rule"])
        pair = grouped.setdefault(key, [0, 0])
        pair[0] += item["bytes"]
        pair[1] += item["frees"]
    for (owner, tree, path, rule), (nbytes, frees) in sorted(grouped.items()):
        rows.append((owner, tree, path, rule, fmt_size(nbytes), fmt_size(frees), "1"))
    widths = [max(len(str(row[i])) for row in rows) for i in range(len(rows[0]))]
    lines = ["  ".join(str(cell).ljust(width) for cell, width in zip(row, widths)) for row in rows]
    lines.append(f"Planned: {len(plan['items'])} directories, "
                 f"{fmt_size(sum(i['bytes'] for i in plan['items']))} apparent, "
                 f"frees >= {fmt_size(sum(i['frees'] for i in plan['items']))}")
    scan = plan.get("dependent_scan") or {}
    lines.append(f"Dependent scan: {int(scan.get('entries') or 0)} entries from the snapshot; "
                 "no extra walk at plan")
    for owner, total in sorted(plan["totals"].items()):
        lines.append(f"  {owner}: {total['directories']} directories, {fmt_size(total['bytes'])} apparent, "
                     f"frees >= {fmt_size(total['frees'])}")
    if plan["excluded"]:
        lines.append("Excluded (listed, never planned):")
        lines.extend(f"  {e['tree']}/{e.get('path') or ''}: {e['reason']}" for e in plan["excluded"])
    return "\n".join(lines)


def _item_path(root: Path, item: dict[str, Any]) -> tuple[Path, str]:
    tree, relpath = str(item.get("tree") or ""), str(item.get("path") or "")
    if not tree or tree in (".", "..") or os.path.basename(tree) != tree or os.path.isabs(tree):
        raise GuardSkip("invalid tree name in plan")
    if os.path.isabs(relpath):
        raise GuardSkip("absolute build path in plan")
    rel = os.path.normpath(os.path.join(tree, relpath))
    if rel == ".." or rel.startswith(".." + os.sep) or rel.split(os.sep, 1)[0] != tree:
        raise GuardSkip("build path leaves its planned tree")
    return root / rel, rel


def _live_directory_state(path: Path, device: int) -> tuple[float, float, tuple[float, float]]:
    """Newest mtime/ctime and the root's own times; no symlink is followed and no mount is entered."""
    try:
        root_st = os.lstat(path)
    except FileNotFoundError as e:
        raise GuardSkip("already absent") from e
    if not stat.S_ISDIR(root_st.st_mode) or stat.S_ISLNK(root_st.st_mode):
        raise GuardSkip("not a real directory (a symlink is never followed)")
    if root_st.st_dev != device:
        raise GuardSkip("device changed since the plan")
    newest_mtime, newest_ctime = root_st.st_mtime, root_st.st_ctime
    stack = [path]
    while stack:
        directory = stack.pop()
        try:
            with os.scandir(directory) as entries:
                for entry in entries:
                    st = entry.stat(follow_symlinks=False)
                    newest_mtime = max(newest_mtime, st.st_mtime)
                    newest_ctime = max(newest_ctime, st.st_ctime)
                    if stat.S_ISDIR(st.st_mode):
                        if st.st_dev != device:
                            raise GuardSkip(f"another device below it: {entry.path}")
                        stack.append(Path(entry.path))
        except OSError as e:
            raise GuardSkip(f"cannot revalidate directory: {e.strerror}") from e
    return newest_mtime, newest_ctime, (root_st.st_mtime, root_st.st_ctime)


def live_dependents(root: Path, targets: list[tuple[str, str]]) -> tuple[dict[tuple[str, str], dict[str, Any]], int]:
    """One bounded whole-root lstat/readlink walk for every planned build directory."""
    try:
        root_st = os.lstat(root)
    except OSError as e:
        raise GuardSkip(f"dependent scan could not inspect the scratch root: {e.strerror}") from e
    if stat.S_ISLNK(root_st.st_mode) or not stat.S_ISDIR(root_st.st_mode):
        raise GuardSkip("dependent scan root is a symlink or not a directory")
    real_root = os.path.realpath(root)
    builds = {os.path.realpath(root / tree / path): (tree, path) for tree, path in targets}
    matches: dict[tuple[str, str], list[dict[str, Any]]] = {}
    entries = 0
    stack = [(str(root), "")]
    while stack:
        directory, rel = stack.pop()
        try:
            with os.scandir(directory) as it:
                found = list(it)
        except OSError as e:
            where = rel or "."
            raise GuardSkip(f"dependent scan could not inspect {where}: {e.strerror}") from e
        for entry in found:
            entries += 1
            erel = entry.name if not rel else os.path.join(rel, entry.name)
            try:
                st = entry.stat(follow_symlinks=False)
            except OSError as e:
                raise GuardSkip(f"dependent scan could not inspect {erel}: {e.strerror}") from e
            refs, error = scratch_report.entry_references(entry.path, erel, st)
            if error is not None:
                raise GuardSkip(f"dependent scan could not inspect {error}")
            ref_tree, _, ref_path = erel.partition(os.sep)
            ref_path = ref_path or "."
            for ref in refs:
                current = ref["target"]
                if current != real_root and not current.startswith(real_root + os.sep):
                    continue
                while current != real_root and current.startswith(real_root + os.sep):
                    found_build = builds.get(current)
                    if found_build is not None:
                        build_tree, build_path = found_build
                        inside_own = build_path == "." or ref_path == build_path \
                            or ref_path.startswith(build_path + os.sep)
                        if ref_tree != build_tree or not inside_own:
                            matches.setdefault((build_tree, build_path), []).append(
                                {"tree": ref_tree, **ref, "path": ref_path})
                    parent = os.path.dirname(current)
                    if parent == current:
                        break
                    current = parent
            if stat.S_ISDIR(st.st_mode):
                stack.append((entry.path, erel))
    return ({key: sorted(rs, key=lambda r: (r["tree"], r["path"], r.get("entry") or ""))[0]
             for key, rs in matches.items()}, entries)


def open_files_below(path: Path, proc: Path = Path("/proc")) -> list[str]:
    """Processes holding an open file below path, read from /proc without signalling anything."""
    prefix = str(path).rstrip(os.sep) + os.sep
    found: list[str] = []
    try:
        pids = [pid for pid in os.listdir(proc) if pid.isdigit()]
    except OSError:
        return found
    for pid in pids:
        try:
            fds = os.listdir(proc / pid / "fd")
        except OSError:
            continue
        for fd in fds:
            try:
                opened = os.readlink(proc / pid / "fd" / fd)
            except OSError:
                continue
            if opened.startswith(prefix):
                found.append(f"pid {pid} holds {opened} open")
                break
    return found


def lower_priority() -> None:
    """Run removal in this CLI process at idle CPU and I/O priority, never in the dispatcher."""
    try:
        current = os.nice(0)
        if current < 19:
            os.nice(19 - current)
    except OSError:
        pass
    try:
        subprocess.run(["ionice", "-c3", "-p", str(os.getpid())], capture_output=True, timeout=10)
    except (OSError, subprocess.SubprocessError):
        pass


def _open_dir_at(parent_fd: int, name: str) -> int:
    return os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent_fd)


def _empty_open_dir(fd: int, device: int) -> None:
    with os.scandir(fd) as entries:
        entries = list(entries)
    for entry in entries:
        st = os.stat(entry.name, dir_fd=fd, follow_symlinks=False)
        if stat.S_ISDIR(st.st_mode):
            if st.st_dev != device:
                raise GuardSkip(f"another device below it: {entry.name}")
            child = _open_dir_at(fd, entry.name)
            try:
                _empty_open_dir(child, device)
            finally:
                os.close(child)
            os.rmdir(entry.name, dir_fd=fd)
        else:
            os.unlink(entry.name, dir_fd=fd)


def _remove_open_dir(root_fd: int, parent_fd: int, name: str, device: int) -> None:
    """Empty and unlink an already-open directory, fd-relative and without following symlinks."""
    _empty_open_dir(root_fd, device)
    os.rmdir(name, dir_fd=parent_fd)


def _remove_secure(root: Path, rel: str, device: int, inode: int, root_times: tuple[float, float]) -> None:
    """Open every path component with O_NOFOLLOW, recheck the planned inode, then remove by dirfd."""
    parts = rel.split(os.sep)
    parent_fd = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    fds = [parent_fd]
    try:
        for part in parts[:-1]:
            parent_fd = _open_dir_at(parent_fd, part)
            fds.append(parent_fd)
        root_fd = _open_dir_at(parent_fd, parts[-1])
        try:
            st = os.fstat(root_fd)
            if (st.st_dev, st.st_ino) != (device, inode):
                raise GuardSkip("device/inode changed while opening the directory")
            if (st.st_mtime, st.st_ctime) != root_times:
                raise GuardSkip("directory changed during revalidation")
            _remove_open_dir(root_fd, parent_fd, parts[-1], device)
        finally:
            os.close(root_fd)
    finally:
        for fd in reversed(fds):
            os.close(fd)


def _log_result(config: DasteamConfig, result: dict[str, Any]) -> None:
    config.logs_dir.mkdir(parents=True, exist_ok=True)
    with (config.logs_dir / "scratch-clean.jsonl").open("a", encoding="utf-8") as log:
        log.write(json.dumps(result, sort_keys=True) + "\n")


def apply_plan(config: DasteamConfig, plan: dict[str, Any], caller: str, states: list[dict[str, Any]],
               store: Any) -> list[dict[str, Any]]:
    """Apply a caller-written tier-1 plan item by item. Every guard failure is a skip, never force."""
    if plan.get("version") != PLAN_VERSION or plan.get("tier") != 1:
        raise ValueError("not a tier-1 scratch plan")
    if config.scratch_root is None or plan.get("root") != str(config.scratch_root):
        raise ValueError("the plan's scratch root does not match [scratch] root")
    if str(plan.get("caller") or "").lower() != caller.lower():
        raise PermissionError(f"plan was written by {plan.get('caller') or 'nobody'}, not {caller}")
    lower_priority()
    root = config.scratch_root
    by_agent = {a["agent"]: a for a in states}
    rules = BuildRules(config.scratch_build)
    results: list[dict[str, Any]] = []
    items = plan.get("items")
    if not isinstance(items, list):
        raise ValueError("plan items are not a list")
    targets: list[tuple[str, str]] = []
    for item in items:
        try:
            _item_path(root, item)
            targets.append((str(item["tree"]), str(item["path"])))
        except (GuardSkip, KeyError, TypeError):
            pass  # the item's ordinary validation below reports its invalid plan entry
    dependents: dict[tuple[str, str], dict[str, Any]] = {}
    dependent_entries = 0
    dependent_error = None
    if targets:
        try:
            dependents, dependent_entries = live_dependents(root, targets)
        except GuardSkip as e:
            dependent_error = str(e)
    for number, item in enumerate(items, 1):
        result = {"time": time.time(), "caller": caller, "tree": item.get("tree"), "path": item.get("path"),
                  "status": "skipped", "bytes_freed": 0, "dependent_scan_entries": dependent_entries}
        try:
            path, rel = _item_path(root, item)
            st = os.lstat(path)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                raise GuardSkip("path is a symlink or not a directory")
            device, inode = int(item["device"]), int(item["inode"])
            if (st.st_dev, st.st_ino) != (device, inode):
                raise GuardSkip("device/inode changed since the plan (directory was replaced)")
            if rules.matching_rule(str(path)) is None:
                raise GuardSkip("no longer matched by a build-output rule")
            newest_mtime, newest_ctime, root_times = _live_directory_state(path, device)
            newest = max(newest_mtime, newest_ctime)
            now = time.time()
            if now - newest < float(plan["min_age_s"]):
                raise GuardSkip(f"modified within the minimum age (newest mtime/ctime {newest:.3f})")
            row = {"tree": item["tree"], **scratch_report.owner_info(item["tree"], by_agent,
                                                                     config.scratch_answerer)}
            if why := authorization(row, caller):
                raise GuardSkip(why)
            if why := scratch_report.in_use_now(store, root).get(item["tree"]):
                raise GuardSkip("tree is in use: " + why)
            if held := open_files_below(path):
                raise GuardSkip(held[0])
            if dependent_error is not None:
                raise GuardSkip(dependent_error)
            dependent = dependents.get((str(item["tree"]), str(item["path"])))
            if dependent is not None:
                raise GuardSkip(scratch_report.dependent_reason(dependent))
            _remove_secure(root, rel, device, inode, root_times)
            result.update({"status": "removed", "reason": "", "bytes_freed": int(item.get("frees") or 0)})
        except FileNotFoundError:
            result["reason"] = "already absent"
        except GuardSkip as e:
            result["reason"] = str(e)
        except OSError as e:
            result["reason"] = f"removal failed: {e.strerror or e}"
        except (KeyError, TypeError, ValueError) as e:
            result["reason"] = f"invalid plan item: {e}"
        results.append(result)
        _log_result(config, result)
        print(f"[{number}/{len(items)}] {result['status']} {item.get('tree')}/{item.get('path')}: "
              + (f"frees >= {fmt_size(result['bytes_freed'])}" if result["status"] == "removed"
                 else result["reason"]), flush=True)
    return results
