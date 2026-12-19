"""Tier-1 plans and guarded removal of scratch build output.

Planning consumes the per-directory facts recorded by ``scratch_report.scan_tree``; it never walks
build output again. Applying revalidates every safety condition live, then removes one directory at
a time through directory file descriptors without following symlinks or crossing a mount.
"""

from __future__ import annotations

import hashlib
import json
import os
import stat
import subprocess
import tempfile
import time
from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

from . import scratch_report
from .config import DasteamConfig
from .scratch_report import BuildRules, fmt_size

PLAN_VERSION = 1
DEFAULT_MIN_AGE_S = 24 * 3600
REMOTE_TIMEOUT_S = 60


class GuardSkip(Exception):
    """A live condition changed after planning: skip this item, never force removal."""


# The checkout facts tier-2 preservation rests on. `_tier2_eligibility` (with `_remote_problem` and
# `_archive_spec`) reads a checkout only through `_PreservationFacts`, which refuses every other key, and
# apply compares the planned and the live checkouts on exactly these keys. Scan bookkeeping (the reuse
# `key`, whose remote-ref digest moves with every fetch in a shared repository) is not among them.
PRESERVATION_FACTS = ("path", "kind", "facts_version", "error", "answer", "sides", "head", "branch",
                      "branch_tips", "tracked", "untracked", "ignored_non_build", "stash", "unpushed",
                      "landed", "pr", "hosts")


class _PreservationFacts(Mapping[str, Any]):
    """A checkout's facts restricted to PRESERVATION_FACTS; reading any other key is a programming error."""

    def __init__(self, checkout: Mapping[str, Any]) -> None:
        self._facts = {k: checkout[k] for k in PRESERVATION_FACTS if k in checkout}

    @staticmethod
    def _known(key: object) -> None:
        if key not in PRESERVATION_FACTS:
            raise AssertionError(f"tier-2 preservation read {key!r}, which is not in PRESERVATION_FACTS")

    def __getitem__(self, key: str) -> Any:
        self._known(key)
        return self._facts[key]

    def __contains__(self, key: object) -> bool:
        self._known(key)
        return key in self._facts

    def __iter__(self) -> Iterator[str]:
        return iter(self._facts)

    def __len__(self) -> int:
        return len(self._facts)


def preservation_facts(checkouts: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """The checkouts as apply compares them: each restricted to PRESERVATION_FACTS, in JSON form."""
    return json.loads(json.dumps([dict(_PreservationFacts(c)) for c in checkouts], sort_keys=True))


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
    """A dry-run tier-1 or tier-2 plan. Exclusions stay visible with their reasons."""
    if tier == 2:
        return _make_tier2_plan(config, rows, caller, min_age_s=min_age_s, now=now)
    if tier != 1:
        raise ValueError("only tiers 1 and 2 are implemented")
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


def _archive_spec(config: DasteamConfig, tree: str, checkout: Mapping[str, Any]) -> dict[str, Any]:
    assert config.scratch_archive is not None
    digest = hashlib.sha256((tree + "\0" + checkout["path"]).encode()).hexdigest()
    directory = config.scratch_archive / tree / digest
    archive_root = os.path.realpath(config.scratch_archive)
    scratch_root = os.path.realpath(config.scratch_root) if config.scratch_root is not None else ""
    if scratch_root and (archive_root == scratch_root or archive_root.startswith(scratch_root + os.sep)):
        raise ValueError("[scratch] archive must be outside the scratch root")
    return {"tree": tree, "checkout": checkout["path"], "head": checkout["head"],
            "branch": checkout.get("branch"), "branch_tips": dict(checkout.get("branch_tips") or {}),
            "kind": checkout["kind"], "bundle": str(directory / "tree.bundle"),
            "metadata": str(directory / "restore.json")}


def _git_remote(directory: Path, *args: str) -> tuple[int, str]:
    """Run one git command that may reach a server: no prompts, no terminal, bounded time."""
    env = {**os.environ, "GIT_TERMINAL_PROMPT": "0"}
    try:
        r = subprocess.run(["git", "--no-optional-locks", "-C", str(directory), *args], capture_output=True,
                           text=True, timeout=REMOTE_TIMEOUT_S, env=env, stdin=subprocess.DEVNULL,
                           start_new_session=True)
    except (OSError, subprocess.SubprocessError) as e:
        return 1, str(e)
    return r.returncode, r.stdout if r.returncode == 0 else (r.stderr.strip().splitlines() or [""])[-1][:200]


def _remote_problem(path: Path, checkout: Mapping[str, Any]) -> str | None:
    """None when the servers still hold every commit this checkout's remote preservation rests on.

    `unpushed == 0` reads the local remote-tracking refs, which go stale: a branch deleted or
    force-pushed on the server since the last fetch still counts as pushed, and a clone whose HEAD is
    landed may hold other branches that are not. Each commit tip of the checkout (HEAD of a worktree,
    every local branch of a clone) other than a HEAD that is landed or a merged pull request's head,
    and that is not already an ancestor of a remote's default branch, needs a remote-tracking ref
    containing it whose server still has a branch at exactly the tracking ref's commit, checked with
    `git ls-remote`. Otherwise (no such ref, the ref is gone or moved, or the server cannot be reached)
    the answer is the reason a verified bundle is needed. A checkout whose tips are all landed or
    ancestors of a remote default branch costs no `ls-remote`.
    """
    tips = {str(checkout["head"])} if checkout.get("kind") == "worktree" else \
        {str(tip) for tip in (checkout.get("branch_tips") or {}).values()} | {str(checkout["head"])}
    if checkout.get("landed") or checkout.get("pr"):
        tips.discard(str(checkout["head"]))
    if not tips:
        return None
    rc, names = scratch_report._git(str(path), "remote")
    remotes = sorted(names.split(), key=len, reverse=True) if rc == 0 else []
    rc, defaults = scratch_report._git(str(path), "for-each-ref", "--format=%(refname)", "refs/remotes/*/HEAD")
    default_refs = defaults.split() if rc == 0 else []
    served: dict[tuple[str, str], tuple[str | None, str | None]] = {}  # (remote, ref) -> (error, tip)
    for tip in sorted(tips):
        if any(scratch_report._git(str(path), "merge-base", "--is-ancestor", tip, ref)[0] == 0
               for ref in default_refs):
            continue
        rc, listing = scratch_report._git(str(path), "for-each-ref", "--contains", tip,
                                          "--format=%(refname) %(objectname)", "refs/remotes")
        if rc != 0:
            return f"remote-tracking refs holding {tip[:10]} are unreadable"
        problems: list[str] = []
        for line in listing.splitlines():
            if len(line.split()) != 2:
                continue
            refname, oid = line.split()
            rest = refname[len("refs/remotes/"):]
            remote = next((r for r in remotes if rest.startswith(r + "/")), None)
            if remote is None or rest == remote + "/HEAD":
                continue
            name = rest[len(remote) + 1:]
            if (remote, name) not in served:
                rc, out = _git_remote(path, "ls-remote", remote, "refs/heads/" + name)
                found = {ln.split("\t", 1)[1]: ln.split("\t", 1)[0] for ln in out.splitlines() if "\t" in ln}
                served[(remote, name)] = (out or "ls-remote failed", None) if rc != 0 \
                    else (None, found.get("refs/heads/" + name))
            error, server_tip = served[(remote, name)]
            if error is not None:
                problems.append(f"{remote} cannot be reached ({error})")
            elif server_tip is None:
                problems.append(f"{remote}/{name} is gone from the server")
            elif server_tip != oid:
                problems.append(f"{remote}/{name} moved on the server since the last fetch")
            else:
                break
        else:
            return f"commit {tip[:10]} is not confirmed on a server: " + \
                ("; ".join(dict.fromkeys(problems)) or "no remote-tracking branch holds it")
    return None


def _tier2_eligibility(config: DasteamConfig, row: dict[str, Any], min_age_s: float,
                       now: float) -> tuple[str | None, str | None, list[dict[str, Any]]]:
    """Return (rule, exclusion reason, archive requirements) for one snapshot row."""
    tree = row["tree"]
    facts = row.get("facts")
    if facts is None:
        return None, "not in the snapshot; run msg scratch report --fresh", []
    if row.get("in_use"):
        return None, "tree is in use: " + row["in_use"], []
    if dependents := facts.get("dependents") or []:
        return None, scratch_report.dependent_reason(dependents[0]), []
    newest = float(facts.get("newest_mtime") or 0)
    if now - newest < min_age_s:
        return None, f"younger than the minimum age ({newest:.3f} newest age-counted mtime)", []
    verdict = row.get("verdict")
    if verdict not in ("landed", "build-output-only", "unlanded-work"):
        return None, str(row.get("reason") or f"verdict {verdict or 'unknown'} is not whole-tree removable"), []
    if facts.get("other_files"):
        return None, "other files are never hidden by a bundle: " + str(row.get("reason") or ""), []
    # One rule for every verdict: the verdict `landed` rests on HEAD and on `unpushed == 0`, which reads
    # the local, possibly stale remote-tracking refs, so the checkouts of a landed tree are checked
    # per commit tip exactly as those of a tree with unlanded work.
    archives: list[dict[str, Any]] = []
    problems: list[str] = []
    for recorded in facts.get("checkouts") or []:
        checkout = _PreservationFacts(recorded)
        where = checkout.get("path") or "."
        if checkout.get("facts_version") != scratch_report.CHECKOUT_FACTS_VERSION:
            return None, f"{where}: checkout facts predate the running code; run msg scratch report --fresh", []
        if "answer" in checkout:
            sides = checkout.get("sides") or []
            if checkout["answer"].get("error") or not all(s.get("exact") and s.get("landed") for s in sides):
                return None, f"{where}: identified side is not landed; a bundle cannot preserve it", []
            continue
        if checkout.get("kind") not in ("worktree", "clone"):
            return None, f"{where}: checkout kind {checkout.get('kind')} cannot be preserved", []
        if checkout.get("error"):
            return None, f"{where}: {checkout['error']}", []
        for key, label in (("tracked", "tracked changes"), ("untracked", "untracked files"),
                           ("ignored_non_build", "ignored files that are not build output")):
            if checkout.get(key):
                return None, f"{where}: {checkout[key]} {label}", []
        if checkout.get("stash") or checkout.get("hosts"):
            return None, str(row.get("reason") or f"{where}: stash or foreign worktrees"), []
        if not checkout.get("head") or (checkout.get("unpushed") or 0) < 0:
            return None, f"{where}: commit preservation is unknown", []
        # Every commit tip of the checkout (all local branches of a clone, not only its HEAD) must be
        # landed on a remote default branch or confirmed on a server; anything else needs a bundle.
        problem = _remote_problem(path_for_checkout(config.scratch_root, tree, checkout), checkout)
        if problem is not None:
            problems.append(f"{where}: {problem}")
            archives.append(_archive_spec(config, tree, checkout) if config.scratch_archive is not None
                            else {"checkout": where})
    if archives and config.scratch_archive is None:
        return None, f"{problems[0]}; set [scratch] archive for verified bundles", []
    if archives:
        return "verified-bundle", None, archives
    return (verdict if verdict != "unlanded-work" else "preserved-remotes"), None, []


def _make_tier2_plan(config: DasteamConfig, rows: list[dict[str, Any]], caller: str, *,
                     min_age_s: float, now: float | None) -> dict[str, Any]:
    if config.scratch_root is None:
        raise ValueError("[scratch] root is not configured")
    if min_age_s < 0:
        raise ValueError("minimum age cannot be negative")
    now = time.time() if now is None else now
    items: list[dict[str, Any]] = []
    excluded: list[dict[str, Any]] = []
    totals: dict[str, dict[str, int]] = {}
    exclusion_verdicts: dict[str, dict[str, int]] = {}
    for row in rows:
        tree = row["tree"]
        facts = row.get("facts") or {}
        why = authorization(row, caller)
        rule, reason, archives = _tier2_eligibility(config, row, min_age_s, now)
        if why is not None:
            reason = why
        base = {"tree": tree, "path": "", "owner": row.get("owner"),
                "bytes": sum(int(v) for v in (facts.get("apparent") or {}).values()),
                "frees": int(facts.get("frees") or 0)}
        if reason is not None or rule is None:
            excluded.append({**base, "reason": reason or "not eligible"})
            bucket = exclusion_verdicts.setdefault(str(row.get("verdict") or "not-snapshotted"),
                                                   {"trees": 0, "bytes": 0, "frees": 0})
            bucket["trees"] += 1
            bucket["bytes"] += base["bytes"]
            bucket["frees"] += base["frees"]
            continue
        try:
            st = os.lstat(config.scratch_root / tree)
        except OSError as e:
            excluded.append({**base, "reason": f"cannot inspect the tree at plan time: {e.strerror}"})
            continue
        if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
            excluded.append({**base, "reason": "tree is a symlink or not a directory"})
            continue
        items.append({**base, "path": ".", "device": int(st.st_dev), "inode": int(st.st_ino),
                      "rule": rule, "plan_time": now, "created_verdict": row.get("verdict"),
                      "newest_mtime": float(facts.get("newest_mtime") or 0),
                      "checkouts": json.loads(json.dumps(facts.get("checkouts") or [])),
                      "archives": archives})
        owner = str(row.get("owner") or "-")
        total = totals.setdefault(owner, {"directories": 0, "bytes": 0, "frees": 0})
        total["directories"] += 1
        total["bytes"] += base["bytes"]
        total["frees"] += base["frees"]
    scan_entries = max((int((r.get("facts") or {}).get("dependent_scan_entries") or 0) for r in rows), default=0)
    return {"version": PLAN_VERSION, "tier": 2, "root": str(config.scratch_root), "caller": caller,
            "created_at": now, "min_age_s": min_age_s, "items": items, "excluded": excluded,
            "totals": totals, "exclusion_verdicts": exclusion_verdicts,
            "dependent_scan": {"entries": scan_entries, "source": "snapshot"}}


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
    noun = "trees" if plan.get("tier") == 2 else "directories"
    lines.append(f"Planned: {len(plan['items'])} {noun}, "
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
    root_device = root_st.st_dev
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
                                {"tree": ref_tree, **ref, "path": ref_path, "whole_tree": build_path == "."})
                    parent = os.path.dirname(current)
                    if parent == current:
                        break
                    current = parent
            if stat.S_ISDIR(st.st_mode) and st.st_dev == root_device:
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


def _git_required(directory: Path, *args: str) -> str:
    rc, out = scratch_report._git(str(directory), *args)
    if rc != 0:
        raise GuardSkip(f"git {args[0]} failed: {out}")
    return out.strip()


def _archive_refs(spec: dict[str, Any]) -> dict[str, str]:
    refs = dict(spec.get("branch_tips") or {}) if spec.get("kind") == "clone" else {}
    if spec.get("kind") == "worktree" and spec.get("branch"):
        refs[str(spec["branch"])] = str(spec["head"])
    if spec["head"] not in refs.values():
        refs["HEAD"] = str(spec["head"])
    return refs


def _sha256(path: Path) -> str:
    digest = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def _verify_bundle_restore(directory: Path, bundle: Path, spec: dict[str, Any]) -> None:
    """A bundle is preservation only after an independent clone contains every expected ref."""
    with tempfile.TemporaryDirectory(prefix=".restore-", dir=directory) as tmp:
        restored = Path(tmp) / "repo"
        _git_required(directory, "clone", "--no-checkout", "--quiet", str(bundle), str(restored))
        _git_required(restored, "bundle", "verify", str(bundle))
        listed = _git_required(directory, "bundle", "list-heads", str(bundle))
        heads = {line.split(None, 1)[1]: line.split(None, 1)[0]
                 for line in listed.splitlines() if len(line.split(None, 1)) == 2}
        for ref, expected in _archive_refs(spec).items():
            full_ref = ref if ref == "HEAD" or ref.startswith("refs/") else "refs/heads/" + ref
            if heads.get(full_ref) != expected:
                raise GuardSkip(f"bundle restore ref {full_ref} is not the expected {expected}")
        _git_required(restored, "cat-file", "-e", f"{spec['head']}^{{commit}}")


def _ensure_archive(config: DasteamConfig, item: dict[str, Any], spec: dict[str, Any],
                    checkout: dict[str, Any]) -> dict[str, Any]:
    expected = _archive_spec(config, item["tree"], checkout)
    if spec != expected:
        raise GuardSkip("archive plan does not match the live checkout")
    bundle, metadata = Path(spec["bundle"]), Path(spec["metadata"])
    directory = bundle.parent
    if metadata.parent != directory:
        raise GuardSkip("archive bundle and metadata paths differ")
    directory.mkdir(parents=True, exist_ok=True)
    if not bundle.exists():
        fd, tmp_name = tempfile.mkstemp(prefix=".bundle-", dir=directory)
        os.close(fd)
        tmp = Path(tmp_name)
        tmp.unlink()
        try:
            args = ["bundle", "create", str(tmp)]
            if checkout["kind"] == "clone":
                args.append("--branches")
            for ref in _archive_refs(spec):
                if checkout["kind"] == "worktree" or ref == "HEAD":
                    args.append(ref if ref == "HEAD" or ref.startswith("refs/") else "refs/heads/" + ref)
            if "HEAD" not in args:
                args.append("HEAD")
            path = path_for_checkout(config.scratch_root, item["tree"], checkout)
            _git_required(path, *args)
            _verify_bundle_restore(directory, tmp, spec)
            try:
                os.link(tmp, bundle)  # install atomically without replacing an existing archive
                tmp.unlink()
            except FileExistsError:
                pass
        finally:
            if tmp.exists():
                tmp.unlink()
    if not bundle.is_file() or bundle.is_symlink():
        raise GuardSkip("archive bundle is not a regular file")
    try:
        _verify_bundle_restore(directory, bundle, spec)
    except GuardSkip as e:
        raise GuardSkip(f"bundle restore verification failed: {e}") from e
    record = {**spec, "version": 1, "sha256": _sha256(bundle), "bytes": bundle.stat().st_size,
              "verified_restore": True, "refs": _archive_refs(spec)}
    tmp_meta = metadata.with_name(metadata.name + f".tmp-{os.getpid()}")
    fd = os.open(tmp_meta, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(record, f, indent=2, sort_keys=True)
            f.write("\n")
        os.replace(tmp_meta, metadata)
    finally:
        if tmp_meta.exists():
            tmp_meta.unlink()
    return record


def path_for_checkout(root: Path | None, tree: str, checkout: Mapping[str, Any]) -> Path:
    if root is None:
        raise GuardSkip("scratch root is not configured")
    path, _rel = _item_path(root, {"tree": tree, "path": checkout.get("path") or "."})
    return path


def _remove_registered_worktrees(root: Path, item: dict[str, Any]) -> None:
    """Remove each registered worktree through git and prune its administrative entry.

    Branches are never deleted: a worktree's branch lives in its common git directory, often the
    owner's repository outside the scratch root, where it is tracked and where it keeps its commits.
    """
    checkouts = [c for c in item.get("checkouts") or [] if c.get("kind") == "worktree"]
    prepared: list[tuple[Path, str]] = []
    for checkout in checkouts:
        path = path_for_checkout(root, item["tree"], checkout)
        common = _git_required(path, "rev-parse", "--path-format=absolute", "--git-common-dir")
        if not common or not os.path.isdir(common):
            raise GuardSkip("worktree common git directory is unavailable")
        prepared.append((path, common))
    for path, common in prepared:
        _git_required(root, "--git-dir", common, "worktree", "remove", str(path))
    for common in sorted({common for _path, common in prepared}):
        _git_required(root, "--git-dir", common, "worktree", "prune")


def _apply_tier2(config: DasteamConfig, plan: dict[str, Any], caller: str, states: list[dict[str, Any]],
                 store: Any, root: Path, by_agent: dict[str, Any]) -> list[dict[str, Any]]:
    items = plan.get("items")
    if not isinstance(items, list):
        raise ValueError("plan items are not a list")
    targets: list[tuple[str, str]] = []
    for item in items:
        try:
            _item_path(root, item)
            targets.append((str(item["tree"]), "."))
        except (GuardSkip, KeyError, TypeError):
            pass
    dependents: dict[tuple[str, str], dict[str, Any]] = {}
    dependent_entries = 0
    dependent_error = None
    if targets:
        try:
            dependents, dependent_entries = live_dependents(root, targets)
        except GuardSkip as e:
            dependent_error = str(e)
    results: list[dict[str, Any]] = []
    for number, item in enumerate(items, 1):
        result = {"time": time.time(), "caller": caller, "tree": item.get("tree"), "path": ".",
                  "status": "skipped", "bytes_freed": 0, "dependent_scan_entries": dependent_entries,
                  "tier": 2, "archives": []}
        try:
            path, rel = _item_path(root, item)
            if item.get("path") not in ("", "."):
                raise GuardSkip("a tier-2 item must name its whole tree")
            st = os.lstat(path)
            if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
                raise GuardSkip("tree is a symlink or not a directory")
            device, inode = int(item["device"]), int(item["inode"])
            if (st.st_dev, st.st_ino) != (device, inode):
                raise GuardSkip("device/inode changed since the plan (tree was replaced)")
            row = {"tree": item["tree"], **scratch_report.owner_info(item["tree"], by_agent,
                                                                     config.scratch_answerer)}
            if why := authorization(row, caller):
                raise GuardSkip(why)
            if why := scratch_report.in_use_now(store, root).get(item["tree"]):
                raise GuardSkip("tree is in use: " + why)
            if held := open_files_below(path):
                raise GuardSkip(held[0])
            _live_directory_state(path, device)  # rejects a mount before git or unlink touches the tree
            if item.get("checkouts") is None:
                raise GuardSkip("invalid plan item: checkout state is missing")
            facts = scratch_report.scan_tree(path, config)
            if preservation_facts(item["checkouts"]) != preservation_facts(facts.get("checkouts") or []):
                raise GuardSkip("checkout heads or git state changed since the plan")
            verdict, reason = scratch_report.verdict(facts, None)
            if item.get("created_verdict") != verdict:
                raise GuardSkip(f"tree verdict changed since the plan ({verdict}: {reason})")
            live_row = {**row, "facts": facts, "verdict": verdict, "reason": reason, "in_use": None}
            rule, why, archives = _tier2_eligibility(config, live_row, float(plan["min_age_s"]), time.time())
            if why is not None:
                raise GuardSkip(why)
            if rule != item.get("rule") or archives != item.get("archives"):
                raise GuardSkip("preservation rule or archive requirements changed since the plan")
            if dependent_error is not None:
                raise GuardSkip(dependent_error)
            dependent = dependents.get((str(item["tree"]), "."))
            if dependent is not None:
                raise GuardSkip(scratch_report.dependent_reason(dependent))
            by_checkout = {c["path"]: c for c in facts.get("checkouts") or []}
            for spec in archives:
                result["archives"].append(_ensure_archive(config, item, spec, by_checkout[spec["checkout"]]))
            _remove_registered_worktrees(root, item)
            try:
                remaining = os.lstat(path)
            except FileNotFoundError:
                remaining = None
            if remaining is not None:
                if (remaining.st_dev, remaining.st_ino) != (device, inode):
                    raise GuardSkip("tree was replaced while its worktrees were removed")
                _remove_secure(root, rel, device, inode, (remaining.st_mtime, remaining.st_ctime))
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
        print(f"[{number}/{len(items)}] {result['status']} {item.get('tree')}: "
              + (f"frees >= {fmt_size(result['bytes_freed'])}" if result["status"] == "removed"
                 else result["reason"]), flush=True)
    return results


def apply_plan(config: DasteamConfig, plan: dict[str, Any], caller: str, states: list[dict[str, Any]],
               store: Any) -> list[dict[str, Any]]:
    """Apply a caller-written tier-1 or tier-2 plan. Every guard failure is a skip, never force."""
    if plan.get("version") == PLAN_VERSION and plan.get("tier") == 2:
        if config.scratch_root is None or plan.get("root") != str(config.scratch_root):
            raise ValueError("the plan's scratch root does not match [scratch] root")
        if str(plan.get("caller") or "").lower() != caller.lower():
            raise PermissionError(f"plan was written by {plan.get('caller') or 'nobody'}, not {caller}")
        lower_priority()
        return _apply_tier2(config, plan, caller, states, store, config.scratch_root,
                            {a["agent"]: a for a in states})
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
