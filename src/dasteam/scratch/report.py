# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""A sized report of the scratch trees under `[scratch] root` (see `dasteam.scratch` for owners):
what each tree holds, what removing it alone frees, its git state and a verdict. Nothing here
removes, moves or renames anything; git runs with `--no-optional-locks`.

The walk (`scan_tree`) is one `lstat` pass per tree. It sorts every entry into a class by rule,
never by a tree's or an owner's name:
- build output: a directory holding a `CACHEDIR.TAG` with the standard signature, or one named
  by `[[scratch.build]]` beside its sibling manifest (`.lake` beside a lakefile, `target` beside
  `Cargo.toml`, ...; `__pycache__` anywhere);
- sources: inside a checkout, a directory at depth <= 3 with `.git` (a file: linked worktree; a
  directory: clone) or holding an identifier's marker (`[[scratch.identifier]]`), whose command
  names the checkouts (sides) and the metadata of that directory;
- metadata: what an identifier names as its own;
- other: everything else (logs, results, patches, notes, evidence).

Sizes: `apparent` counts each link's allocated blocks. `frees` is what removing the tree alone
returns, a lower bound: an inode counts only when all its links are inside the tree (else its
bytes are `linked elsewhere`), and of its extents (FIEMAP, unprivileged) only those no other
file references; shared extents (`shared`) are freed with their last referrer, which needs
`CAP_SYS_ADMIN` to count and is not counted.

The walk writes a snapshot (`snapshot_path`); `dasteam scratch report` reads it and decides the
verdicts with the live owner states and the live in-use set (job manifests, and processes of
this host). Git state and an identifier's answer are reused from the previous snapshot while
their keys (HEAD, index mtime, fetch state, newest ctime of the checkout's non-build entries)
are unchanged; merged pull request heads are looked up once per repository per walk."""

from __future__ import annotations

import fcntl
import hashlib
import heapq
import json
import os
import re
import shlex
import stat
import struct
import subprocess
import time
import urllib.parse
from collections.abc import Callable, Iterable
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .. import scratch
from ..config import DasteamConfig, ScratchIdentifier
from ..util import fmt_ts, host_name

SNAPSHOT_VERSION = 2
# The version of what a checkout's facts record (`git_state`, an identifier's answer and sides). Every
# checkout carries it as `facts_version`; a walk reuses a previous checkout's facts only at this version,
# and a tier-2 plan accepts only facts at this version. Bump it whenever a checkout records a new fact
# or records one differently.
CHECKOUT_FACTS_VERSION = 1
CHECKOUT_DEPTH = 3
CACHEDIR_SIGNATURE = b"Signature: 8a477f597d28d172789f06886806bc55"
LARGEST_KEPT = 50
LARGEST_SHOWN = 3
GIT_TIMEOUT_S = 300
IDENTIFIER_TIMEOUT_S = 600
VERDICTS = ("in-use", "unlanded-work", "unknown", "landed", "build-output-only")

_FS_IOC_FIEMAP = 0xC020660B
_FIEMAP_EXTENT_LAST = 0x1
_FIEMAP_EXTENT_SHARED = 0x2000
_FIEMAP_BATCH = 256


def extents(path: str) -> list[tuple[int, bool]] | None:
    """The extents of a regular file as (length, shared), by FIEMAP; None when the filesystem
    or the file's permissions do not allow it."""
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    out: list[tuple[int, bool]] = []
    try:
        start = 0
        while True:
            buf = bytearray(32 + 56 * _FIEMAP_BATCH)
            struct.pack_into("QQIIII", buf, 0, start, 0xFFFFFFFFFFFFFFFF, 0, 0, _FIEMAP_BATCH, 0)
            try:
                fcntl.ioctl(fd, _FS_IOC_FIEMAP, buf, True)
            except OSError:
                return None
            n = struct.unpack_from("I", buf, 20)[0]
            last = False
            for i in range(n):
                logical, _phys, length, _r1, _r2, flags = struct.unpack_from("QQQQQI", buf, 32 + 56 * i)
                out.append((length, bool(flags & _FIEMAP_EXTENT_SHARED)))
                start = logical + length
                last = last or bool(flags & _FIEMAP_EXTENT_LAST)
            if n < _FIEMAP_BATCH or last:
                return out
    finally:
        os.close(fd)


def has_cap_sys_admin() -> bool:
    """Whether this process could count shared extents' referrers (btrfs `LOGICAL_INO`)."""
    try:
        for line in Path("/proc/self/status").read_text(encoding="utf-8").splitlines():
            if line.startswith("CapEff:"):
                return bool(int(line.split()[1], 16) >> 21 & 1)
    except (OSError, ValueError, IndexError):
        pass
    return False


# ---------------------------------------------------------------------------------------------
# Build output by rule


@dataclass
class BuildRules:
    rules: list[tuple[str, tuple[str, ...]]]

    def names(self, names: set[str]) -> set[str]:
        """The entries of a directory listing `names` that are build output by their name."""
        return {n for n, beside in self.rules if n in names and (not beside or any(b in names for b in beside))}

    @staticmethod
    def tagged(dir_path: str) -> bool:
        """A directory that declares itself a cache (`CACHEDIR.TAG`, standard signature)."""
        try:
            with open(os.path.join(dir_path, "CACHEDIR.TAG"), "rb") as f:
                return f.read(len(CACHEDIR_SIGNATURE)) == CACHEDIR_SIGNATURE
        except OSError:
            return False

    def matching_rule(self, path: str) -> str | None:
        """The rule that makes this directory build output, or None."""
        if self.tagged(path):
            return "CACHEDIR.TAG"
        parent, name = os.path.dirname(path), os.path.basename(path)
        try:
            siblings = set(os.listdir(parent))
        except OSError:
            return None
        for rule_name, beside in self.rules:
            if name == rule_name and (not beside or any(b in siblings for b in beside)):
                return name + (f" beside {'/'.join(beside)}" if beside else "")
        return None

    def is_build_path(self, path: str, top: str) -> bool:
        """Whether `path` (below `top`) is build output or inside build output by rule."""
        rel = os.path.relpath(path.rstrip("/"), top)
        if rel.startswith(".."):
            return False
        cur = top
        for part in [p for p in rel.split(os.sep) if p and p != "."]:
            parent, cur = cur, os.path.join(cur, part)
            if not os.path.isdir(cur) or os.path.islink(cur):
                return False
            try:
                siblings = set(os.listdir(parent))
            except OSError:
                return False
            if self.names(siblings) & {part} or self.tagged(cur):
                return True
        return False


# ---------------------------------------------------------------------------------------------
# Git state


def _git(d: str, *args: str) -> tuple[int, str]:
    """Exit code and stdout; on failure, the last line of stderr instead."""
    try:
        r = subprocess.run(["git", "--no-optional-locks", "-C", d, *args], capture_output=True, text=True,
                           timeout=GIT_TIMEOUT_S)
    except (OSError, subprocess.SubprocessError) as e:
        return 1, str(e)
    return r.returncode, r.stdout if r.returncode == 0 else (r.stderr.strip().splitlines() or [""])[-1][:200]


def _mtime(p: str) -> float:
    try:
        return os.stat(p).st_mtime
    except OSError:
        return 0.0


@dataclass
class RunCache:
    """What one walk looks up once: default-branch trees per (repository, ref) and merged pull
    request heads per GitHub repository."""

    default_trees: dict[tuple[str, str], set[str]] = field(default_factory=dict)
    pr_heads: dict[str, dict[str, int] | None] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)


def git_key(d: str, newest_ctime: float) -> list[Any] | None:
    """The key under which a checkout's git state is reused: HEAD, the index's mtime, the remote-tracking
    refs of its repository (a digest of their names and objects: a push moves one without touching
    FETCH_HEAD or packed-refs, and pushing is what moves a commit off "on no remote"), and the
    newest ctime of its non-build entries (from the walk)."""
    rc, out = _git(d, "rev-parse", "HEAD", "--git-dir")
    lines = out.split()
    if rc != 0 or len(lines) < 2:
        return None
    head, gdir = lines[0], os.path.join(d, lines[1])
    rc, refs = _git(d, "for-each-ref", "--format=%(refname) %(objectname)", "refs/remotes")
    if rc != 0:
        return None
    return [head, _mtime(os.path.join(gdir, "index")), hashlib.sha256(refs.encode()).hexdigest(), newest_ctime]


def git_state(d: str, kind: str, top: str, rules: BuildRules, cache: RunCache) -> dict[str, Any]:
    """The git facts of the checkout at `d` (`kind` worktree or clone; `top` the tree)."""
    out: dict[str, Any] = {"head": None, "branch": None, "branch_tips": {}, "tracked": 0, "untracked": 0,
                           "ignored_non_build": 0, "unpushed": 0, "stash": False, "landed": None,
                           "remotes": [], "hosts": []}
    rc, head = _git(d, "rev-parse", "-q", "--verify", "HEAD")
    out["head"] = head.strip() or None if rc == 0 else None
    rc, br = _git(d, "symbolic-ref", "-q", "--short", "HEAD")
    out["branch"] = br.strip() or None if rc == 0 else None
    rc, st = _git(d, "status", "--porcelain=v1", "-z", "--untracked-files=normal", "--ignored=traditional")
    if rc != 0:
        out["error"] = f"git status failed: {st}"
        return out
    recs = st.split("\0")
    i = 0
    while i < len(recs):
        rec = recs[i]
        i += 1
        if len(rec) < 4:
            continue
        code, path = rec[:2], rec[3:]
        if code == "??":
            out["untracked"] += 1
        elif code == "!!":
            if not rules.is_build_path(os.path.join(d, path), d):
                out["ignored_non_build"] += 1
        else:
            out["tracked"] += 1
            if "R" in code or "C" in code:
                i += 1  # with -z a rename's or copy's source path follows as a record of its own
    rng = ["HEAD"] if kind == "worktree" else ["--branches"]
    rc, n = _git(d, "rev-list", "--count", *rng, "--not", "--remotes")
    out["unpushed"] = int(n.strip()) if rc == 0 and n.strip().isdigit() else -1
    if kind == "worktree" and out["branch"]:
        out["branch_tips"] = {out["branch"]: out["head"]}
    elif kind == "clone":
        rc, refs = _git(d, "for-each-ref", "--format=%(refname:short) %(objectname)", "refs/heads")
        if rc == 0:
            out["branch_tips"] = {ln.split(None, 1)[0]: ln.split(None, 1)[1]
                                  for ln in refs.splitlines() if len(ln.split(None, 1)) == 2}
        out["stash"] = _git(d, "rev-parse", "-q", "--verify", "refs/stash")[0] == 0
        rc, wl = _git(d, "worktree", "list", "--porcelain")
        if rc == 0:
            paths = [ln[9:] for ln in wl.splitlines() if ln.startswith("worktree ")]
            real_top = os.path.realpath(top)
            top_n = real_top + os.sep
            root_n = os.path.dirname(real_top) + os.sep
            # the trees (or, outside the root, the paths) holding worktrees of this repository
            out["hosts"] = sorted({p[len(root_n):].split(os.sep, 1)[0] if p.startswith(root_n) else p
                                   for p in (os.path.realpath(x) for x in paths[1:])
                                   if not (p + os.sep).startswith(top_n) and os.path.isdir(p)})
    rc, urls = _git(d, "config", "--get-regexp", r"^remote\..*\.url$")
    out["remotes"] = sorted({ln.split(None, 1)[1] for ln in urls.splitlines() if " " in ln}) if rc == 0 else []
    if out["head"]:
        out["landed"] = _landed(d, out["head"], clean=not (out["tracked"] or out["untracked"] or out["ignored_non_build"]),
                                cache=cache)
    return out


def _landed(d: str, head: str, *, clean: bool, cache: RunCache) -> str | None:
    """`ancestor` when HEAD is an ancestor of a remote's default branch (`refs/remotes/<r>/HEAD`),
    `tree` when a clean checkout's HEAD tree is the tree of a commit there, else None."""
    rc, refs = _git(d, "for-each-ref", "--format=%(refname) %(objectname)", "refs/remotes/*/HEAD")
    defaults = [ln.split() for ln in refs.splitlines() if len(ln.split()) == 2] if rc == 0 else []
    for ref, _oid in defaults:
        if _git(d, "merge-base", "--is-ancestor", head, ref)[0] == 0:
            return "ancestor"
    if not clean or not defaults:
        return None
    rc, tree = _git(d, "rev-parse", "-q", "--verify", f"{head}^{{tree}}")
    rc2, common = _git(d, "rev-parse", "--path-format=absolute", "--git-common-dir")
    if rc != 0 or rc2 != 0:
        return None
    for ref, oid in defaults:
        key = (common.strip(), oid)
        if key not in cache.default_trees:
            rc, trees = _git(d, "log", "--format=%T", oid)
            cache.default_trees[key] = set(trees.split()) if rc == 0 else set()
        if tree.strip() in cache.default_trees[key]:
            return "tree"
    return None


_GITHUB = re.compile(r"github\.com[:/]([^/\s]+)/([^/\s]+?)(?:\.git)?/?$")


def github_repo(url: str) -> str | None:
    m = _GITHUB.search(url)
    return f"{m.group(1)}/{m.group(2)}" if m else None


def merged_pr_heads(repo: str) -> dict[str, int] | None:
    """Head commit -> number of the last 1000 merged pull requests of a GitHub repository (one
    `gh` call); None when `gh` cannot tell."""
    try:
        r = subprocess.run(["gh", "pr", "list", "-R", repo, "--state", "merged", "--json", "headRefOid,number",
                            "--limit", "1000"], capture_output=True, text=True, timeout=120)
    except (OSError, subprocess.SubprocessError):
        return None
    if r.returncode != 0:
        return None
    try:
        return {str(p["headRefOid"]): int(p["number"]) for p in json.loads(r.stdout or "[]")}
    except (ValueError, KeyError, TypeError):
        return None


def merged_pr(heads_of: Callable[[str], dict[str, int] | None], c: dict[str, Any], cache: RunCache) -> int | None:
    """The merged pull request whose head is the checkout's HEAD (squash merges), if any."""
    if not c.get("head"):
        return None
    for url in c.get("remotes") or []:
        repo = github_repo(url)
        if repo is None:
            continue
        if repo not in cache.pr_heads:
            cache.pr_heads[repo] = heads_of(repo)
            if cache.pr_heads[repo] is None:
                cache.notes.append(f"merged pull requests of {repo} unknown (gh failed)")
        if (n := (cache.pr_heads[repo] or {}).get(c["head"])) is not None:
            return n
    return None


# ---------------------------------------------------------------------------------------------
# Identifiers


def identify(ident: ScratchIdentifier, d: str) -> dict[str, Any]:
    """Run an identifier on directory `d`. Its answer is JSON: a list of sides, or an object
    with `sides` (and optional `metadata`); each side `{path, commit, exact, landed, metadata}`,
    paths relative to `d` or absolute. Returns `{sides: [...], metadata: [...]}` with paths
    relative to `d`, or `{error}`."""
    argv = [a.replace("{dir}", d) for a in shlex.split(ident.command)]
    try:
        r = subprocess.run(argv, capture_output=True, text=True, timeout=IDENTIFIER_TIMEOUT_S)
    except (OSError, subprocess.SubprocessError) as e:
        return {"error": f"identifier failed: {e}"}
    if r.returncode != 0:
        return {"error": "identifier failed: " + ((r.stderr.strip().splitlines() or [f"exit {r.returncode}"])[-1])[:200]}
    try:
        ans = json.loads(r.stdout)
    except ValueError:
        return {"error": "identifier answered no JSON"}
    sides = ans if isinstance(ans, list) else (ans.get("sides") if isinstance(ans, dict) else None)
    if not isinstance(sides, list):
        return {"error": "identifier answered no sides"}
    meta = list(ans.get("metadata") or []) if isinstance(ans, dict) else []

    def rel(p: Any) -> str | None:
        p = os.path.normpath(os.path.join(d, str(p)))
        r = os.path.relpath(p, d)
        return None if r.startswith("..") else r

    out_sides = []
    for s in sides:
        if not isinstance(s, dict) or rel(s.get("path", "")) is None:
            return {"error": "identifier answered a side outside its directory"}
        out_sides.append({"path": rel(s["path"]), "commit": s.get("commit"), "exact": s.get("exact") is True,
                          "landed": s.get("landed") is True})
        meta.extend(s.get("metadata") or [])
    metadata = sorted({m for m in (rel(x) for x in meta) if m is not None and m != "."})
    return {"sides": out_sides, "metadata": metadata}


# ---------------------------------------------------------------------------------------------
# References which make build output a dependency of another directory


def _is_alternates(path: str) -> bool:
    return os.path.basename(path) == "alternates" and os.path.basename(os.path.dirname(path)) == "info" \
        and os.path.basename(os.path.dirname(os.path.dirname(path))) == "objects"


def _is_worktree_gitdir(path: str) -> bool:
    return os.path.basename(path) == "gitdir" \
        and os.path.basename(os.path.dirname(os.path.dirname(path))) == "worktrees"


def _read_reference_file(path: str) -> str:
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as f:
        data = f.read(1024 * 1024 + 1)
    if len(data) > 1024 * 1024:
        raise OSError("reference file is too large")
    return os.fsdecode(data)


def _git_config_references(path: str, rel: str, text: str) -> list[dict[str, str]]:
    """Local remote URLs (including the bundle a checkout clones and fetches from) are dependencies."""
    refs = []
    remote = False
    for raw in text.splitlines():
        line = raw.strip()
        if line.startswith("[") and line.endswith("]"):
            remote = line[1:].split(None, 1)[0].lower() == "remote"
            continue
        if not remote:
            continue
        match = re.match(r"url\s*=\s*(.*)$", line, re.IGNORECASE)
        if not match:
            continue
        try:
            words = shlex.split(match.group(1), comments=True, posix=True)
        except ValueError:
            continue
        if not words:
            continue
        url = words[0]
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme == "file":
            if parsed.netloc not in ("", "localhost"):
                continue
            target = urllib.parse.unquote(parsed.path)
        elif parsed.scheme or re.match(r"^[^/]+@[^:]+:", url):
            continue
        else:
            target = os.path.expanduser(url)
            if not os.path.isabs(target):
                target = os.path.join(os.path.dirname(os.path.dirname(path)), target)
        refs.append({"path": rel, "kind": "bundle", "entry": url, "target": os.path.realpath(target)})
    return refs


def entry_references(path: str, rel: str, st: os.stat_result) -> tuple[list[dict[str, str]], str | None]:
    """Resolved targets named by symlinks and git dependency files; never traverse through either."""
    if stat.S_ISLNK(st.st_mode):
        try:
            os.readlink(path)
            return [{"path": rel, "kind": "symlink", "target": os.path.realpath(path)}], None
        except OSError:
            return [], rel
    if not stat.S_ISREG(st.st_mode):
        return [], None
    try:
        if _is_alternates(path):
            refs = []
            # Git resolves a relative alternate against its object database (objects/), not info/.
            object_dir = os.path.dirname(os.path.dirname(path))
            for entry in _read_reference_file(path).splitlines():
                if entry:
                    refs.append({"path": rel, "kind": "alternates", "entry": entry,
                                 "target": os.path.realpath(os.path.join(object_dir, entry))})
            return refs, None
        if os.path.basename(path) == ".git":
            text = _read_reference_file(path).strip()
            if text.startswith("gitdir:"):
                entry = text[len("gitdir:"):].strip()
                return [{"path": rel, "kind": "worktree", "entry": entry,
                         "target": os.path.realpath(os.path.join(os.path.dirname(path), entry))}], None
        if _is_worktree_gitdir(path):
            entry = _read_reference_file(path).strip()
            return [{"path": rel, "kind": "worktree", "entry": entry,
                     "target": os.path.realpath(os.path.join(os.path.dirname(path), entry))}], None
        if os.path.basename(path) == "config" and os.path.basename(os.path.dirname(path)) == ".git":
            return _git_config_references(path, rel, _read_reference_file(path)), None
    except OSError:
        return [], rel
    return [], None


def dependent_reason(ref: dict[str, Any]) -> str:
    where = f"{ref['tree']}/{ref['path']}"
    if ref.get("kind") == "unreadable":
        return f"dependent scan could not inspect {where}"
    entry = f" entry {ref['entry']}" if ref.get("kind") in ("alternates", "worktree", "bundle") else ""
    target = "tree" if ref.get("whole_tree") else "build directory"
    return f"dependent {where}{entry} resolves into the {target} ({ref['target']})"


def annotate_dependents(root: Path, trees: dict[str, dict[str, Any]]) -> None:
    """Match retained references against every snapshotted build directory and whole tree."""
    real_root = os.path.realpath(root)
    builds: dict[str, tuple[str, dict[str, Any]]] = {}
    errors: list[dict[str, str]] = []
    entries = 0
    for tree, facts in trees.items():
        facts["dependents"] = []
        entries += int(facts.get("walk_entries") or 0)
        errors.extend({"tree": tree, "path": p, "kind": "unreadable", "target": ""}
                      for p in facts.get("dependent_scan_errors") or [])
        for build in facts.get("build_outputs") or []:
            build["dependents"] = []
            real = os.path.realpath(root / tree / build["path"])
            builds[real] = (tree, build)
    for (tree, build) in builds.values():
        build["dependents"].extend(errors)
    for facts in trees.values():
        facts["dependents"].extend({**e, "whole_tree": True} for e in errors)
    for tree, facts in trees.items():
        for ref in facts.get("references") or []:
            target = ref["target"]
            if target != real_root and not target.startswith(real_root + os.sep):
                continue
            current = target
            while current != real_root and current.startswith(real_root + os.sep):
                found = builds.get(current)
                if found is not None:
                    build_tree, build = found
                    if tree != build_tree or not _within(ref["path"], build["path"]):
                        build["dependents"].append({"tree": tree, **ref})
                parent = os.path.dirname(current)
                if parent == current:
                    break
                current = parent
            prefix = real_root + os.sep
            if target.startswith(prefix):
                target_tree = target[len(prefix):].split(os.sep, 1)[0]
                if target_tree != tree and target_tree in trees:
                    trees[target_tree]["dependents"].append({"tree": tree, **ref, "whole_tree": True})
    for facts in trees.values():
        facts["dependent_scan_entries"] = entries
        facts["dependents"] = sorted(facts["dependents"],
                                     key=lambda r: (r["tree"], r["path"], r.get("entry") or ""))
        for build in facts.get("build_outputs") or []:
            build["dependents"] = sorted(build["dependents"],
                                         key=lambda r: (r["tree"], r["path"], r.get("entry") or ""))


# ---------------------------------------------------------------------------------------------
# The walk


@dataclass
class _Checkout:
    rel: str
    kind: str  # worktree | clone | the identifier's kind
    newest_ctime: float = 0.0
    ident: ScratchIdentifier | None = None
    # identified directories: non-build bytes/files per directory (depth <= CHECKOUT_DEPTH below it)
    agg: dict[str, list[float]] = field(default_factory=dict)


def _within(rel: str, base: str) -> bool:
    return base == "." or rel == base or rel.startswith(base + os.sep)


def counts_for_age(rel: str, st: os.stat_result) -> bool:
    """Hardlinked files and shared git pack files cannot make a whole tree newly active."""
    if st.st_nlink > 1:
        return False
    parts = rel.split(os.sep)
    return not any(parts[i:i + 3] == [".git", "objects", "pack"] for i in range(len(parts) - 2))


def scan_tree(path: Path, config: DasteamConfig, previous: dict[str, Any] | None = None,
              cache: RunCache | None = None,
              heads_of: Callable[[str], dict[str, int] | None] | None = None) -> dict[str, Any]:
    """Walk one tree and return its facts (see the module doc). `previous`: its facts from the
    last snapshot, whose git states and identifier answers are reused while their keys hold."""
    t0 = time.time()
    cache = cache if cache is not None else RunCache()
    rules = BuildRules(config.scratch_build)
    top = str(path)
    apparent = {"build": 0, "sources": 0, "metadata": 0, "other": 0}
    frees = {"build": 0, "rest": 0}
    shared = linked_elsewhere = unmapped = files = 0
    other_files = unreadable = 0
    newest_mtime = 0.0
    links: dict[tuple[int, int], list[Any]] = {}  # (dev, ino) -> [seen, nlink, blocks, build?]
    largest: list[tuple[int, str]] = []  # min-heap of other (or pending) files
    checkouts: list[_Checkout] = []
    build_outputs: list[dict[str, Any]] = []
    references: list[dict[str, str]] = []
    dependent_scan_errors: list[str] = []
    walk_entries = 0

    def new_build(st: os.stat_result, rel: str, rule: str) -> int:
        build_outputs.append({
            "path": rel, "device": st.st_dev, "inode": st.st_ino, "rule": rule,
            "newest_mtime": st.st_mtime, "newest_ctime": st.st_ctime,
            "apparent": 0, "frees": 0, "shared": 0, "linked_elsewhere": 0, "unmapped": 0,
        })
        return len(build_outputs) - 1

    def sized(st: os.stat_result, p: str, build: bool, build_idx: int | None = None) -> None:
        nonlocal shared, unmapped
        b = st.st_blocks * 512
        if not b:
            return
        bucket = "build" if build else "rest"
        ext = extents(p) if stat.S_ISREG(st.st_mode) else []
        if ext is None:
            free, sh = b, 0
            unmapped += b
            if build_idx is not None:
                build_outputs[build_idx]["unmapped"] += b
        else:
            total = sum(ln for ln, _ in ext)
            shared_bytes = sum(ln for ln, s in ext if s)
            # Scale extent lengths to allocated blocks (tails, compression). Inline data goes with the inode.
            sh = b * shared_bytes // total if total else 0
            free = b - sh
            shared += sh
            if build_idx is not None:
                build_outputs[build_idx]["shared"] += sh
        frees[bucket] += free
        if build_idx is not None:
            build_outputs[build_idx]["frees"] += free

    # Stack items: (dir, rel, class, checkout index, depth, build-root index).
    initial_cls, initial_build = "other", None
    try:
        top_st = os.lstat(top)
        top_rule = rules.matching_rule(top) if stat.S_ISDIR(top_st.st_mode) else None
    except OSError:
        top_st = top_rule = None
    if top_st is not None and top_rule is not None:
        initial_cls = "build"
        initial_build = new_build(top_st, ".", top_rule)
        b = top_st.st_blocks * 512
        apparent["build"] += b
        build_outputs[initial_build]["apparent"] += b
        sized(top_st, top, True, initial_build)

    stack: list[tuple[str, str, str, int, int, int | None]] = [
        (top, ".", initial_cls, -1, 0, initial_build)]
    while stack:
        d, rel, cls, co, depth, build_idx = stack.pop()
        if cls != "build" and depth <= CHECKOUT_DEPTH and cls != "git":
            found = None
            if os.path.lexists(os.path.join(d, ".git")):
                found = _Checkout(rel=rel, kind="worktree" if os.path.isfile(os.path.join(d, ".git")) else "clone")
            else:
                for ident in config.scratch_identifiers:
                    if os.path.isfile(os.path.join(d, ident.marker)):
                        found = _Checkout(rel=rel, kind=ident.kind, ident=ident)
                        break
            if found is not None:
                checkouts.append(found)
                co = len(checkouts) - 1
                cls = "sources" if found.ident is None else "pending"
        try:
            with os.scandir(d) as it:
                ents = list(it)
        except OSError:
            unreadable += 1
            dependent_scan_errors.append(rel)
            continue
        names = {e.name for e in ents}
        build_names = rules.names(names) if cls != "build" else set()
        for e in ents:
            walk_entries += 1
            erel = e.name if rel == "." else os.path.join(rel, e.name)
            try:
                st = e.stat(follow_symlinks=False)
            except OSError:
                unreadable += 1
                dependent_scan_errors.append(erel)
                continue
            refs, error = entry_references(e.path, erel, st)
            references.extend(refs)
            if error is not None:
                dependent_scan_errors.append(error)
            ecls = cls
            ebuild = build_idx
            is_dir = stat.S_ISDIR(st.st_mode)
            if cls == "sources" and e.name == ".git":
                ecls = "git"
                ebuild = None
            elif cls != "build" and is_dir and cls != "git":
                rule = rules.matching_rule(e.path) if e.name in build_names else (
                    "CACHEDIR.TAG" if rules.tagged(e.path) else None)
                if rule is not None:
                    ecls = "build"
                    ebuild = new_build(st, erel, rule)
            build = ecls == "build"
            if ebuild is not None:
                rec = build_outputs[ebuild]
                rec["newest_mtime"] = max(rec["newest_mtime"], st.st_mtime)
                rec["newest_ctime"] = max(rec["newest_ctime"], st.st_ctime)
            if not build and co >= 0 and ecls != "git":
                c = checkouts[co]
                c.newest_ctime = max(c.newest_ctime, st.st_ctime)
            if is_dir:
                b = st.st_blocks * 512
                if ecls == "pending":
                    checkouts[co].agg.setdefault(_agg_key(erel, checkouts[co].rel), [0, 0])[0] += b
                else:
                    apparent[_bucket(ecls)] += b
                if ebuild is not None:
                    build_outputs[ebuild]["apparent"] += b
                sized(st, e.path, build, ebuild)
                stack.append((e.path, erel, ecls, co, depth + 1, ebuild))
                continue
            files += 1
            b = st.st_blocks * 512
            if not build and counts_for_age(erel, st):
                newest_mtime = max(newest_mtime, st.st_mtime)
            if ecls == "pending":
                c = checkouts[co]
                key = _agg_key(os.path.dirname(erel), c.rel)
                a = c.agg.setdefault(key, [0, 0])
                a[0] += b
                a[1] += 1
            elif ecls == "other":
                other_files += 1
                apparent["other"] += b
            else:
                apparent[_bucket(ecls)] += b
            if ebuild is not None:
                build_outputs[ebuild]["apparent"] += b
            if ecls in ("other", "pending") and b:
                item = (b, erel)
                if len(largest) < LARGEST_KEPT:
                    heapq.heappush(largest, item)
                elif item > largest[0]:
                    heapq.heapreplace(largest, item)
            if stat.S_ISREG(st.st_mode) and st.st_nlink > 1:
                k = (st.st_dev, st.st_ino)
                seen = links.get(k)
                if seen is not None:
                    seen[0] += 1
                    seen[4].add(ebuild)
                    continue
                links[k] = [1, st, build, e.path, {ebuild}]
                continue
            sized(st, e.path, build, ebuild)
    for seen, st, build, p, where in links.values():
        all_inside = seen >= st.st_nlink
        build_ids = {b for b in where if b is not None}
        sole_build = next(iter(build_ids)) if all_inside and len(where) == 1 and len(build_ids) == 1 else None
        if all_inside:
            # The whole-tree figure counts an inode whose every link is in this tree. A single build
            # directory's figure counts it only when every link is in that directory alone.
            sized(st, p, build, sole_build)
        else:
            linked_elsewhere += st.st_blocks * 512
        if sole_build is None:
            for build_idx in build_ids:
                build_outputs[build_idx]["linked_elsewhere"] += st.st_blocks * 512

    prev_cos = {(c.get("path"), c.get("kind")): c for c in (previous or {}).get("checkouts") or []}
    out_cos: list[dict[str, Any]] = []
    git_paths = {c.rel for c in checkouts if c.ident is None}
    for c in checkouts:
        d = top if c.rel == "." else os.path.join(top, c.rel)
        prev = prev_cos.get((c.rel, c.kind))
        if prev is not None and prev.get("facts_version") != CHECKOUT_FACTS_VERSION:
            prev = None  # recorded by older code: never reused
        if c.ident is None:
            key = git_key(d, c.newest_ctime)
            if prev is not None and key is not None and prev.get("key") == key:
                facts = {k: v for k, v in prev.items() if k != "pr"}
            else:
                facts = {"path": c.rel, "kind": c.kind, "key": key, "facts_version": CHECKOUT_FACTS_VERSION,
                         **git_state(d, c.kind, top, rules, cache)}
            if not facts.get("landed"):
                facts["pr"] = merged_pr(heads_of or merged_pr_heads, facts, cache)
            out_cos.append(facts)
            continue
        key = [c.ident.command, _mtime(os.path.join(d, c.ident.marker)), c.newest_ctime]
        if prev is not None and prev.get("key") == key:
            ans = prev.get("answer") or {}
        else:
            ans = identify(c.ident, d)
        # sides that are git checkouts are decided by their git state
        sides = [s for s in ans.get("sides") or [] if _join(c.rel, s["path"]) not in git_paths]
        meta = ans.get("metadata") or []
        for akey, (b, n) in c.agg.items():
            if any(_within(akey, s["path"]) for s in sides):
                apparent["sources"] += int(b)
            elif any(_within(akey, m) for m in meta):
                apparent["metadata"] += int(b)
            else:
                apparent["other"] += int(b)
                other_files += int(n)
        out_cos.append({"path": c.rel, "kind": c.kind, "key": key, "facts_version": CHECKOUT_FACTS_VERSION,
                        "answer": ans,
                        "sides": [{**s, "path": _join(c.rel, s["path"])} for s in sides]})
        c.agg.clear()

    # the largest other files, those under identified sides or metadata dropped
    claimed: list[str] = []
    for f in out_cos:
        claimed.extend(s["path"] for s in f.get("sides") or [])
        claimed.extend(_join(f["path"], m) for m in (f.get("answer") or {}).get("metadata") or [])
    shown = [(b, p) for b, p in sorted(largest, reverse=True)
             if not any(_within(p, x) for x in claimed)][:LARGEST_SHOWN]

    kind = "plain"
    if any(c["path"] == "." for c in out_cos):
        kind = next(c["kind"] for c in out_cos if c["path"] == ".")
    elif out_cos:
        kind = "container"
    return {
        "tree": path.name, "scanned_at": time.time(), "seconds": round(time.time() - t0, 2), "kind": kind,
        "device": int(top_st.st_dev) if top_st is not None else None,
        "inode": int(top_st.st_ino) if top_st is not None else None,
        "files": files, "apparent": apparent, "frees": frees["build"] + frees["rest"], "frees_build": frees["build"],
        "shared": shared, "linked_elsewhere": linked_elsewhere, "unmapped": unmapped,
        "newest_mtime": newest_mtime, "other_files": other_files + unreadable, "unreadable": unreadable,
        "other_largest": [[p, b] for b, p in shown], "checkouts": out_cos,
        "build_outputs": sorted(build_outputs, key=lambda b: b["path"]),
        "references": references, "dependent_scan_errors": sorted(dependent_scan_errors),
        "walk_entries": walk_entries, "dependent_scan_entries": walk_entries,
    }


def _bucket(cls: str) -> str:
    return {"build": "build", "sources": "sources", "git": "sources", "pending": "other"}.get(cls, "other")


def _agg_key(dir_rel: str, base: str) -> str:
    """A file's directory below identified directory `base`, cut to CHECKOUT_DEPTH levels."""
    sub = os.path.relpath(dir_rel or ".", base)
    parts = [p for p in sub.split(os.sep) if p not in ("", ".")][:CHECKOUT_DEPTH]
    return os.path.join(*parts) if parts else "."


def _join(base: str, rel: str) -> str:
    return os.path.normpath(rel if base == "." else os.path.join(base, rel))


# ---------------------------------------------------------------------------------------------
# Snapshot


def snapshot_path(config: DasteamConfig) -> Path:
    return config.home / "scratch-snapshot.json"


def load_snapshot(config: DasteamConfig) -> dict[str, Any] | None:
    try:
        snap = json.loads(snapshot_path(config).read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if not isinstance(snap, dict) or snap.get("version") != SNAPSHOT_VERSION or snap.get("root") != str(config.scratch_root):
        return None
    annotate_dependents(Path(str(config.scratch_root)), snap.get("trees") or {})
    return snap


class WalkBusy(Exception):
    """Another walk of this home's scratch root is running (one walker at a time)."""


def refresh(config: DasteamConfig, trees: Iterable[str] | None = None,
            heads_of: Callable[[str], dict[str, int] | None] | None = None) -> dict[str, Any]:
    """Walk `trees` (None: every tree under the root) and write the snapshot, keeping the other
    trees' facts. One walker at a time per home (a lock file); raises WalkBusy."""
    root = config.scratch_root
    assert root is not None
    config.home.mkdir(parents=True, exist_ok=True)
    lock = open(config.home / "scratch-snapshot.lock", "w")
    try:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except OSError as e:
            raise WalkBusy(str(snapshot_path(config))) from e
        snap = load_snapshot(config) or {"version": SNAPSHOT_VERSION, "root": str(root), "trees": {}}
        names = scratch.entries(root) if trees is None else [t for t in trees if t in set(scratch.entries(root))]
        cache = RunCache()
        t0 = time.time()
        for name in names:
            snap["trees"][name] = scan_tree(root / name, config, snap["trees"].get(name), cache, heads_of)
        if trees is None:
            snap["trees"] = {n: snap["trees"][n] for n in names}
        annotate_dependents(root, snap["trees"])
        snap.update({"host": host_name().split(".", 1)[0], "walked_at": time.time(),
                     "walk_seconds": round(time.time() - t0, 1), "walked": len(names),
                     "cap_sys_admin": has_cap_sys_admin(), "notes": cache.notes})
        tmp = snapshot_path(config).with_suffix(".tmp")
        tmp.write_text(json.dumps(snap), encoding="utf-8")
        os.replace(tmp, snapshot_path(config))
        return snap
    finally:
        lock.close()


# ---------------------------------------------------------------------------------------------
# In use, owners, verdicts


# Where this host's processes are listed (Linux); none on macOS.
PROC = Path("/proc")


class ProcessesUnseen(PermissionError):
    """This host's processes cannot be listed: what uses a tree is unknown, so nothing is planned
    or removed."""


def process_ids(proc: Path | None = None) -> list[str]:
    """The pids in `proc` (default `PROC`); `ProcessesUnseen` when it cannot be listed (macOS has
    no /proc), never an empty list in its place."""
    proc = PROC if proc is None else proc
    try:
        return [p for p in os.listdir(proc) if p.isdigit()]
    except OSError as e:
        raise ProcessesUnseen(f"cannot list this host's processes in {proc} ({e.strerror or e}): scratch "
                              "cleanup refuses where it cannot see what uses a tree") from None


def processes_visible(proc: Path | None = None) -> bool:
    """Whether this host's processes can be listed from `proc`; False where scratch report/plan/apply refuse."""
    try:
        process_ids(proc)
        return True
    except ProcessesUnseen:
        return False


def processes_using(root: Path, proc: Path | None = None) -> set[str]:
    """The trees under `root` that a process of this host has its cwd or an open file in."""
    proc = PROC if proc is None else proc
    prefix = str(root).rstrip("/") + "/"
    used: set[str] = set()
    me = str(os.getpid())
    pids = [p for p in process_ids(proc) if p != me]
    for pid in pids:
        paths: list[str] = []
        try:
            paths.append(os.readlink(proc / pid / "cwd"))
        except OSError:
            pass
        try:
            fds = os.listdir(proc / pid / "fd")
        except OSError:
            fds = []
        for fd in fds:
            try:
                paths.append(os.readlink(proc / pid / "fd" / fd))
            except OSError:
                pass
        for p in paths:
            if p.startswith(prefix):
                used.add(p[len(prefix):].split("/", 1)[0])
    return used


def owner_info(name: str, states: dict[str, dict[str, Any]], answerer: str | None) -> dict[str, Any]:
    """Owner, its state (`active`, `ended`: retired or a finished sub-agent, `left`: gone to come
    back, `none`: named after no agent), its teams, and who answers for the tree: the owner while
    active, else its parent while active, else `[scratch] answerer`."""
    o = scratch.owner(name, states)
    if o is None:
        return {"owner": None, "state": "none", "teams": [], "answerer": answerer}
    st = states[o]
    finished_sub = not st.get("parent") and len(name) > len(o) and name[len(o)] == "."
    if st["state"] == "active" and not finished_sub:
        state = "active"
    elif st["state"] == "retired" and not st.get("parent") and not finished_sub:
        state = "left"
    else:
        state = "ended"
    chain = [o] if not finished_sub else []
    parent = st.get("parent") or (o if finished_sub else None)
    if parent:
        chain.append(str(parent).lower())
    ans = next((states[a]["agent_disp"] for a in chain if a in states and states[a]["state"] == "active"), None)
    return {"owner": st["agent_disp"] + (name[len(o):].split("-", 1)[0] if finished_sub else ""),
            "owner_key": o, "state": state, "teams": st.get("topics") or [],
            "answerer": ans or answerer}


def verdict(facts: dict[str, Any], in_use: str | None) -> tuple[str, str]:
    """The tree's verdict and its first reason (rules in order, first match wins)."""
    if in_use:
        return "in-use", in_use
    reasons: list[str] = []
    for c in facts.get("checkouts") or []:
        where = c["path"]
        if "answer" in c:
            if c["answer"].get("error"):
                reasons.append(f"{where}: {c['answer']['error']}")
            for s in c.get("sides") or []:
                if not (s.get("exact") and s.get("landed")):
                    reasons.append(f"{s['path']}: identified side is not exactly a landed commit"
                                   + (f" ({'changed' if not s.get('exact') else 'commit not landed'})"))
            continue
        if c.get("error"):
            reasons.append(f"{where}: {c['error']}")
        for k, label in (("tracked", "tracked changes"), ("untracked", "untracked files"),
                         ("ignored_non_build", "ignored files that are not build output")):
            if c.get(k):
                reasons.append(f"{where}: {c[k]} {label}")
        if (c.get("unpushed") or 0) > 0:
            reasons.append(f"{where}: {c['unpushed']} commits on no remote")
        elif (c.get("unpushed") or 0) < 0:
            reasons.append(f"{where}: unpushed commits unknown")
        if c.get("stash"):
            reasons.append(f"{where}: a stash")
        if not c.get("head"):
            reasons.append(f"{where}: no commit")
        elif not c.get("landed") and not c.get("pr"):
            reasons.append(f"{where}: HEAD {str(c['head'])[:10]} neither landed nor a merged PR's head"
                           + ("" if c.get("branch") else " (detached)"))
        if c.get("hosts"):
            reasons.append(f"{where}: hosts worktrees of {scratch.listing(c['hosts'], 3)}")
    if reasons:
        return "unlanded-work", reasons[0] + (f" (+{len(reasons) - 1} more)" if len(reasons) > 1 else "")
    if facts.get("other_files"):
        largest = ", ".join(f"{p} {fmt_size(b)}" for p, b in facts.get("other_largest") or [])
        extra = f"; {facts['unreadable']} unreadable" if facts.get("unreadable") else ""
        return "unknown", f"{facts['other_files']} other files, {fmt_size(facts['apparent']['other'])}" + \
            (f" (largest: {largest})" if largest else "") + extra
    if facts.get("checkouts"):
        return "landed", "every checkout landed and clean; nothing else but build output and metadata"
    return "build-output-only", "no checkout; nothing but build output"


def fmt_size(b: float) -> str:
    for unit, size in (("T", 1 << 40), ("G", 1 << 30), ("M", 1 << 20), ("K", 1 << 10)):
        if b >= size:
            return f"{b / size:.1f}{unit}"
    return f"{int(b)}B"


def rows(snap: dict[str, Any], config: DasteamConfig, states: list[dict[str, Any]], used: dict[str, str],
         owner: str | None = None) -> list[dict[str, Any]]:
    """One row per tree under the root (live listing; facts from the snapshot)."""
    root = config.scratch_root
    assert root is not None
    by = {a["agent"]: a for a in states}
    out = []
    for name in scratch.entries(root):
        info = owner_info(name, by, config.scratch_answerer)
        if owner is not None:
            key = owner.lower()
            ok = info.get("owner_key")
            if not ok or not (ok == key or ok.startswith(key + ".")):
                continue
        facts = (snap.get("trees") or {}).get(name)
        row: dict[str, Any] = {"tree": name, **info, "in_use": used.get(name)}
        if facts is None:
            row.update({"verdict": None, "reason": "not in the snapshot (run with --fresh)"})
        else:
            v, why = verdict(facts, used.get(name))
            row.update({"verdict": v, "reason": why, "facts": facts})
        out.append(row)
    return out


def in_use_now(store: Any, root: Path) -> dict[str, str]:
    """Tree -> why it is in use: a queued or running job's manifest, or a process of this host."""
    used = {t: "named by a queued or running job" for t in scratch.in_use(store, root)}
    for t in processes_using(root):
        used.setdefault(t, f"a process on {host_name().split('.', 1)[0]} uses it")
    return used


def render(snap: dict[str, Any], rs: list[dict[str, Any]], config: DasteamConfig, now: float) -> str:
    lines = []
    host = snap.get("host") or "?"
    lines.append(f"Scratch trees under {config.scratch_root}: walked on {host} "
                 f"{fmt_ts(snap.get('walked_at'), config.timezone)} "
                 f"({snap.get('walk_seconds', 0)} s for {snap.get('walked', 0)} trees); "
                 f"in use: job manifests and processes of this host only.")
    hdr = ("tree", "owner", "kind", "apparent", "frees>=", "shared", "build", "sources", "other", "age", "verdict: reason")
    table = [hdr]
    totals: dict[str, list[float]] = {}
    for r in rs:
        f = r.get("facts")
        own = (r.get("owner") or "-") + ("" if r["state"] in ("active", "none") else f" ({r['state']})")
        if f is None:
            table.append((r["tree"], own, "?", "", "", "", "", "", "", "", f"?: {r['reason']}"))
            continue
        a = f["apparent"]
        tot = totals.setdefault(r["verdict"], [0, 0, 0])
        tot[0] += 1
        tot[1] += sum(a.values())
        tot[2] += f["frees"]
        age = _age(now - f["newest_mtime"]) if f.get("newest_mtime") else "-"
        table.append((r["tree"], own, f["kind"], fmt_size(sum(a.values())), fmt_size(f["frees"]), fmt_size(f["shared"]),
                      fmt_size(a["build"]), fmt_size(a["sources"]), fmt_size(a["other"] + a["metadata"]), age,
                      f"{r['verdict']}: {r['reason']}"))
    widths = [max(len(str(row[i])) for row in table) for i in range(len(hdr) - 1)]
    for row in table:
        lines.append("  ".join(str(c).ljust(w) for c, w in zip(row[:-1], widths)) + "  " + str(row[-1]))
    lines.append("By verdict: " + "; ".join(f"{v} {int(totals[v][0])} trees, {fmt_size(totals[v][1])} apparent, "
                                             f"frees >= {fmt_size(totals[v][2])}" for v in VERDICTS if v in totals))
    ended = [r for r in rs if r["state"] == "ended"]
    if ended:
        lines.append(f"Trees of ended owners: {len(ended)}; answered by their active parent, else by "
                     f"{config.scratch_answerer or 'nobody ([scratch] answerer is not set)'}.")
    cap = "CAP_SYS_ADMIN is missing" if not snap.get("cap_sys_admin") else "not counted by this report"
    lines.append(f"Sizes are lower bounds: frees >= counts extents no other file references; shared extents are "
                 f"freed only with their last referrer, whose count needs btrfs LOGICAL_INO ({cap}); bytes "
                 f"hardlinked from outside a tree (e.g. a build cache) free nothing. Sums over trees are lower "
                 f"bounds of removing them together.")
    for n in snap.get("notes") or []:
        lines.append(f"Note: {n}")
    return "\n".join(lines)


def _age(s: float) -> str:
    s = max(0.0, s)
    return f"{int(s // 3600)}h" if s < 2 * 86400 else f"{int(s // 86400)}d"
