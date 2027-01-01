# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""A worker's checkout pools: the trees a job with a commit (`source`) runs in on a remote host.

A worker runs every shard in a checkout of its job's commit, fetched from the git server its
machine's config names (`[machine] remote`), under `--checkouts DIR`. Under `DIR/.checkouts/` it keeps, per project, a local bare mirror
(`<project>.git`), fetched from `<remote>/<project>.git`, and a pool of worktrees of that mirror
(`<project>/<id>/`). The table `DIR/.checkouts.json` is written under a file lock, by the runner
that prepares a checkout and by the worker that releases one; per checkout a second lock
serialises its preparation and what changes its index (`_tree_locked`; the runs that only read it,
to make a result, look for undeclared writes or find their declared paths clean, share it). After
its preparation no network step holds it: results to apply are fetched before it, and a result is
pushed after it.

- Lease: a checkout is of one source identity and build recipe (`tree`, as the dispatcher names it:
  `scheduler.checkout_key`), and every job of both on the host that returns no results runs in it
  (`share`): such a job's first shard joins the leased checkout of that name when there is one. A
  job keeps the checkout it holds until it ends, by whatever name it was leased. A job whose
  writers return results changes its tree, so its checkout is its own. Otherwise the job's first shard on the host (`sync`) fetches the commit (only
  the objects the mirror lacks) and leases the ready checkout of the project that holds the
  outputs it relies on (`need_keys`: build keys done in that checkout since it was last switched,
  `keys`), else the one with the fewest files differing from the commit (ties: the most recently
  used), else adds one; a lease that relies on outputs no checkout holds raises. A build's key is
  recorded on each checkout its outputs lie in, the workspace's and its second repositories'
  (`note_key`); when one of them loses it (switched to other sources, a lease that may change its
  sources, evicted), the others lose it too, since its outputs are no longer whole. A checkout is
  switched only when no job holds it. Each prepared checkout's commit has a
  `refs/dasteam/checkouts/<id>` ref in the mirror, so the next fetch can negotiate from what the
  host actually holds even when the server has swept its own refs. The number of checkouts leased
  at once is the number of jobs of the project the host runs at once; `limit` bounds the ready ones of each project.
  A job with second repositories (`source.py`) holds one lease more per repository, of that
  repository's project, keyed by the job and the repository's name, and released with the job's;
  each is had as the workspace's is, by a name of its own (`scheduler.repository_keys`: the
  repository's tree and the builds rooted in it), so jobs at different commits of the workspace
  share it, and one that starts while it is still being prepared waits for it; a repository that
  other shards work in goes by the workspace's name. One taken for another name drops its keys.
- Prepare: a reused checkout is switched with `checkout --force --detach <commit>` and cleaned
  with `clean -ffd`: tracked writes and untracked files of the last job go, ignored files (build
  outputs: `.lake`, `target`) stay, so the next build is incremental. A new one is a
  `worktree add --detach`. Later shards of the job reuse the checkout once it is prepared; a
  shard sent without `sync` runs only in the checkout its job's shards ran in, at its commit.
- Fetch: under the project's fetch lock; a failed fetch is run once more before the checkout
  cannot be had (the server's gc may replace a pack a fetch over a network filesystem reads).
- Collection: the worker's collection thread runs git's garbage collection of each mirror in the
  foreground under the project's fetch lock (`gc`), so it never runs beside a fetch.
- Release: when the job is no longer listed by the dispatcher and runs nothing here, it leaves
  its checkout, which goes back to `ready` once no job holds it; one whose preparation did not
  finish is evicted, as are the
  ready ones over `limit` per project: first one whose name another checkout has too, then the
  least recently used. Eviction renames the tree to `DIR/.trash-co-*`,
  which the worker removes off its heartbeat, and prunes the mirror's worktree records.
- Quarantine: a checkout that cannot be used (`broken`: git cannot open its repository, or cannot
  read its status) is removed at once (`quarantine`), as an evicted one is, whatever its lease:
  no shard is placed in it again, and the job leases another where its shards still need one.
- The mirror's worktree records change one at a time (`worktree add`, `worktree prune`, under
  `_worktrees_locked`): checkouts of one mirror are added at once by the shards that start
  together, and a prune would remove the record of another's add in progress.
"""

from __future__ import annotations

import fcntl
import json
import os
import time
import uuid
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Callable, Iterable, Iterator

from ..util import atomic_write_text
from .gittree import GitError, gc_auto, git, git_env, is_transient_transport_error, remote_env, retry_transport
from .source import project_url

DIR = ".checkouts"
TABLE = ".checkouts.json"
CHECKOUT_REFS = "refs/dasteam/checkouts/"


class CheckoutError(Exception):
    """A job's checkout cannot be prepared or is not the one its job's shards ran in."""


class KeysGone(CheckoutError):
    """No checkout holds the build outputs a job relies on here any more (`need_keys`): the one
    that held them was switched since its worker reported them. A miss: they are built here."""


def _valid_name(value: object, n: int) -> bool:
    return isinstance(value, str) and len(value) <= n and value.isalnum()


def broken(top: str | os.PathLike[str]) -> str | None:
    """Why the checkout at `top` cannot be used, None when it can: git cannot open its repository
    (its `.git` file points to no repository: the mirror's record of it is gone, or the mirror),
    or cannot read its status (a corrupt index). A fault of the checkout, whatever ran in it:
    asked after a shard's writes did not come back, to tell it from a result that is refused (too
    large, a push rejected), which leaves both answers as they are."""
    for what, args in (("repository", ("rev-parse", "--git-dir")), ("status", ("status", "--porcelain=v1"))):
        try:
            git("-C", str(top), *args)
        except GitError as e:
            return f"git {what}: {e}"
    return None


class CheckoutPool:
    """The checkouts under `root/.checkouts` (module docstring)."""

    def __init__(self, root: str | Path, url: str, limit: int, token: str | None = None) -> None:
        self.root = Path(root)
        self.dir = self.root / DIR
        self.table = self.root / TABLE
        self.url = url.rstrip("/")
        self.limit = max(0, int(limit))
        self.token = token  # the store server's, for an http(s) `url` (`gittree.remote_env`)
        # For the log only: the seconds spent so far waiting for locks (`lock_s`), fetching (`fetch_s`)
        # and moving checkouts to a commit (`switch_s`).
        self.spent: dict[str, float] = {}

    @contextmanager
    def _spend(self, step: str) -> Iterator[None]:
        """Add the time within it to `spent[step]`."""
        start = time.monotonic()
        try:
            yield
        finally:
            self.spent[step] = self.spent.get(step, 0.0) + time.monotonic() - start

    def _flock(self, fd: int, how: int) -> None:
        with self._spend("lock_s"):
            fcntl.flock(fd, how)

    # -- the table ---------------------------------------------------------------------------
    def _read(self) -> list[dict[str, Any]]:
        try:
            rows = json.loads(self.table.read_text(encoding="utf-8")).get("checkouts")
        except (OSError, ValueError, AttributeError):
            return []
        return [r for r in rows if isinstance(r, dict) and isinstance(r.get("id"), str)] if isinstance(rows, list) else []

    @contextmanager
    def _locked(self) -> Iterator[list[dict[str, Any]]]:
        """The table's rows under its lock; written back when changed."""
        self.dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.root / f"{TABLE}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            self._flock(fd, fcntl.LOCK_EX)
            rows = self._read()
            before = json.dumps(rows)
            yield rows
            if json.dumps(rows) != before:
                atomic_write_text(self.table, json.dumps({"checkouts": rows}))
        finally:
            os.close(fd)

    def rows(self) -> list[dict[str, Any]]:
        """The table's rows, to read only: without its lock, since a write replaces the file whole."""
        return self._read()

    @contextmanager
    def _tree_locked(self, cid: str, *, shared: bool = False) -> Iterator[None]:
        """Checkout `cid`'s lock: exclusive for what changes its index or its commit, `shared` for
        what only reads them. Who waits for it holds its gate, which every other takes first, so
        that a stream of readers does not keep a writer out."""
        fds: list[int] = []
        try:
            for name in (f"{cid}.gate", f"{cid}.lock"):
                fds.append(os.open(self.dir / name, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644))
            gate, lock = fds
            self._flock(gate, fcntl.LOCK_EX)
            self._flock(lock, fcntl.LOCK_SH if shared else fcntl.LOCK_EX)
            fcntl.flock(gate, fcntl.LOCK_UN)
            yield
        finally:
            for fd in fds:
                os.close(fd)

    # -- the mirror of a project -------------------------------------------------------------
    def mirror(self, project: str) -> Path:
        """The local bare mirror of `project`, created on first use, under the project's fetch
        lock: the first shards of jobs of a project on a host start at once, and two `git init`
        of one directory fail each other."""
        if not _valid_name(project, 64):
            raise CheckoutError(f"invalid project name {project!r}")
        path = self.dir / f"{project}.git"
        if not (path / "HEAD").is_file():
            with self._fetch_locked(project):
                if not (path / "HEAD").is_file():
                    git("init", "--quiet", "--bare", str(path))
        return path

    def fetch(self, project: str, commit: str) -> Path:
        """Fetch `commit` of `project` into its mirror unless it is there; the mirror. A failed
        fetch is run once more before its error is raised: a fetch is idempotent, and one that
        read the server over a network filesystem while the server's gc replaced a pack fails
        once (`ESTALE`, a missing pack) and succeeds when run again."""
        if not _valid_name(commit, 64):
            raise CheckoutError(f"invalid commit {commit!r}")
        mirror = self.mirror(project)
        with self._fetch_locked(project), self._spend("fetch_s"):
            try:
                git("--git-dir", str(mirror), "cat-file", "-e", f"{commit}^{{commit}}")
            except GitError:
                url = project_url(self.url, project)
                fetch = ("--git-dir", str(mirror), "fetch", "--quiet", "--no-tags", "--no-write-fetch-head", url, commit)
                env = git_env(**remote_env(url, self.token))
                try:
                    retry_transport(lambda: git(*fetch, env=env))
                except GitError as e:
                    if is_transient_transport_error(str(e)):
                        raise
                    retry_transport(lambda: git(*fetch, env=env))
        return mirror

    @contextmanager
    def _fetch_locked(self, project: str) -> Iterator[None]:
        """The lock that serializes the fetches into the mirror of `project` and its garbage
        collection (`gc`)."""
        self.dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.dir / f"{project}.fetch.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            self._flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    @contextmanager
    def _worktrees_locked(self, mirror: Path) -> Iterator[None]:
        """The lock that serializes the changes to the worktree records of `mirror` (`worktree add`
        and `worktree prune`): a prune removes the record of an add in progress, whose checkout
        does not exist yet, and that add then fails."""
        fd = os.open(self.dir / f"{mirror.name}.worktrees.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            self._flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def gc(self, log: Callable[[str], None]) -> None:
        """Git's automatic garbage collection (`gittree.gc_auto`) of each project's mirror, in the
        foreground under the project's fetch lock, with one line to `log` per mirror: its elapsed
        time and outcome. The checkouts are worktrees of the mirror and hold no objects of their
        own; their `HEAD`s and indexes keep what they use."""
        for mirror in sorted(self.dir.glob("*.git")):
            project = mirror.name[:-len(".git")]
            if not _valid_name(project, 64) or not (mirror / "HEAD").is_file():
                continue
            with self._fetch_locked(project):
                log(gc_auto(mirror))

    def _differing(self, mirror: Path, a: str | None, b: str) -> int:
        """The number of files that differ between commits `a` and `b` (a checkout never prepared
        differs in all of them)."""
        if not a:
            return 1 << 62
        try:
            out = git("--git-dir", str(mirror), "diff-tree", "-r", "-z", "--name-only", "--no-renames", a, b)
        except GitError:
            return 1 << 62
        return sum(1 for p in out.split(b"\0") if p)

    # -- lease, prepare, release -------------------------------------------------------------
    def prepare(self, job: str, project: str, commit: str, *, sync: bool, repository: str = "",
                tree: str | None = None, share: bool = False, need_keys: Iterable[str] = ()) -> tuple[Path, str]:
        """The checkout job `job` runs in, at `commit` (`tree`: its source identity and build recipe),
        and how it was had: `reused` (prepared by an earlier shard of the job), `shared` (the leased
        checkout of that `tree`, prepared for another job; `share`: the job returns no results),
        `switched` (a ready checkout moved to the commit) or `added` (module docstring). A job holds
        one checkout of its workspace's commit (`repository` "") and one of each of its second
        repositories' (`repository` its name), each its own lease, left with the job's.
        `need_keys`: the build keys whose outputs the job relies on here. Raises `CheckoutError`
        or `GitError`."""
        what = f"job {job}" if not repository else f"job {job}'s repository {repository}"
        need = set(need_keys)
        if sync:
            mirror = self.fetch(project, commit)
        else:
            mirror = self.mirror(project)
        with self._locked() as rows:
            row = next((r for r in rows if _leased(r, job, repository)), None)
            if row is None:
                if not sync:
                    raise CheckoutError(f"{what} holds no checkout on this host")
                joined = next((r for r in rows if share and tree and _shares(r, project, repository, tree)
                               and need <= set(r.get("keys") or [])), None)
                if joined is not None and not joined.get("ready_for"):
                    # Of a second repository, and still being prepared for another job: this one waits
                    # for that under the checkout's lock below, and prepares it if that failed.
                    joined["jobs"] = [*_jobs(joined), job]
                    joined["commits"] = {**(joined.get("commits") or {}), job: commit}
                    row = joined
                elif joined is not None:
                    joined["jobs"] = [*_jobs(joined), job]
                    joined["commits"] = {**(joined.get("commits") or {}), job: commit}
                    joined["last_used"] = time.time()
                    return Path(joined["path"]), "shared"
            if row is None:
                # Outputs relied on are those of a checkout of this `tree`: in another one a build of
                # another recipe may have replaced them since, and the lease drops its keys.
                ready = [r for r in rows if r.get("state") == "ready" and r.get("project") == project
                         and (not need or r.get("tree") == tree) and need <= set(r.get("keys") or [])]
                if need and not ready:
                    raise KeysGone(f"no checkout on this host holds the outputs {what} relies on")
                ready.sort(key=lambda r: (r.get("tree") != tree, self._differing(mirror, r.get("prepared"), commit),
                                          -float(r.get("last_used") or 0)))
                if ready:
                    row = ready[0]
                else:
                    cid = uuid.uuid4().hex[:16]
                    row = {"id": cid, "project": project, "path": str(self.dir / project / cid), "prepared": None}
                    rows.append(row)
                # What the job's shards did to it (`results`): the results applied, the shards that
                # ran in it and the undeclared writes reported, for this lease only, each by job.
                row.pop("job", None)
                row.update(state="leased", jobs=[job], commits={job: commit}, share=bool(share and tree),
                           repository=repository, commit=commit, last_used=time.time(), ready_for=None,
                           applied=[], runs={}, undeclared=[], declared={})
                # A checkout's keys name outputs of exactly its `tree`: outputs of other sources are
                # none of these, and a lease that may change its sources (one whose writers return
                # results, `share` false) holds none, at its lease and at its release.
                if row.get("tree") != tree or not row["share"]:
                    _forget(rows, row)
                row["tree"] = tree
            elif _commit_of(row, job) != commit:
                raise CheckoutError(f"{what} holds a checkout of {_commit_of(row, job)}, not {commit}")
            elif row.get("prepared") is not None and row.get("ready_for"):
                return Path(row["path"]), "reused"  # nothing left to do, so nothing to wait for
            path = Path(row["path"])
            cid = row["id"]
        with self._tree_locked(cid):
            with self._locked() as rows:
                cur = next((r for r in rows if r["id"] == cid), {})
                # Prepared within this lease (`ready_for`: by which of its jobs): one it joined, or
                # one an earlier shard of the job prepared.
                if _leased(cur, job, repository) and cur.get("prepared") is not None and cur.get("ready_for"):
                    return path, "reused"
                if not sync:
                    raise CheckoutError(f"the checkout of {what} was not prepared at {commit}")
                fresh = not (path / ".git").exists()
                cur["prepared"] = None  # an interruption from here on evicts it at release
            if fresh:
                path.parent.mkdir(parents=True, exist_ok=True)
                with self._worktrees_locked(mirror), self._spend("switch_s"):
                    git("--git-dir", str(mirror), "worktree", "prune")
                    git("--git-dir", str(mirror), "worktree", "add", "--quiet", "--force", "--detach", str(path), commit)
                how = "added"
            else:
                with self._spend("switch_s"):
                    git("-C", str(path), "checkout", "--quiet", "--force", "--detach", commit)
                    git("-C", str(path), "clean", "-ffdq")
                how = "switched"
            # Keep an advertised 'have' for exactly as long as this checkout holds its commit.
            git("--git-dir", str(mirror), "update-ref", f"{CHECKOUT_REFS}{cid}", commit)
            with self._locked() as rows:
                cur = next((r for r in rows if r["id"] == cid), None)
                if cur is None or not _leased(cur, job, repository):
                    raise CheckoutError(f"the checkout of {what} was released while it was prepared")
                cur.update(prepared=commit, ready_for=job)
            return path, how

    @contextmanager
    def job_lock(self, job: str, *, shared: bool = False) -> Iterator[str]:
        """The id of the checkout job `job` holds here, under that checkout's lock: the lock its
        preparation holds, so that a result applied to it, or made of it (`shared`: many at once),
        sees no other shard of the job change its index (`results`). Raises `CheckoutError`."""
        cid = next((str(r["id"]) for r in self.rows() if _leased(r, job, "")), None)
        if cid is None:
            raise CheckoutError(f"job {job} holds no checkout on this host")
        with self._tree_locked(cid, shared=shared):
            yield cid

    def lease_record(self, cid: str) -> dict[str, Any]:
        """The lease fields of checkout `cid` (`applied`, `runs`, `undeclared`, `declared`)."""
        row = next((r for r in self.rows() if r["id"] == cid), {})
        return {k: row.get(k) for k in ("applied", "runs", "undeclared", "declared")}

    def applied(self, job: str) -> set[str]:
        """The results applied to the checkout job `job` holds here."""
        return {str(c) for r in self.rows() if _leased(r, job, "") for c in r.get("applied") or []}

    def note(self, cid: str, *, applied: list[str] | None = None, run: tuple[str, float, float | None] | None = None,
             undeclared: list[str] | None = None, declared: tuple[str, list[str]] | None = None) -> list[str]:
        """Record on checkout `cid`'s lease: results now applied to it, a shard's run (its start,
        and its end once it ended; `runner._run_name` names the shard with its job), undeclared writes
        reported (once per lease, by the shard that found them first), and a job's declared writes
        (`declared`: no undeclared write of any job holding it). Returns those of `undeclared`
        that no shard reported before."""
        new: list[str] = []
        with self._locked() as rows:
            row = next((r for r in rows if r["id"] == cid), None)
            if row is None:
                return new
            if applied:
                row["applied"] = [*(row.get("applied") or []), *applied]
            if run is not None:
                row["runs"] = {**(row.get("runs") or {}), run[0]: [run[1], run[2]]}
            if undeclared:
                seen = set(row.get("undeclared") or [])
                new = [p for p in undeclared if p not in seen]
                row["undeclared"] = [*(row.get("undeclared") or []), *new]
            if declared is not None:
                row["declared"] = {**(row.get("declared") or {}), declared[0]: list(declared[1])}
        return new

    def note_key(self, job: str, repositories: list[str], key: str) -> None:
        """Record build key `key`, whose outputs are now in the checkouts job `job` holds of
        `repositories` ("" its workspace's, else a second repository's name), on each of them,
        kept until one of them loses it (module docstring): on all or, when the job does not hold
        each of them as a shared lease (one whose writers return results holds no keys), on none."""
        with self._locked() as rows:
            held = [r for repo in repositories for r in rows if _leased(r, job, repo) and r.get("share")]
            if not repositories or len(held) != len(repositories):
                return
            ids = [str(r["id"]) for r in held]
            for row in held:
                if key not in (row.get("keys") or []):
                    row["keys"] = [*(row.get("keys") or []), key]
                others = [c for c in ids if c != row["id"]]
                if others:  # where else its outputs lie: they lose it with this one (`_forget`)
                    row["key_with"] = {**(row.get("key_with") or {}), key: others}

    def keys(self) -> list[str]:
        """The build keys whose outputs a job may use here: those of the ready checkouts and of the
        leased ones it may join (`share`)."""
        return sorted({k for r in self.rows() if r.get("state") == "ready" or (r.get("state") == "leased" and r.get("share"))
                       for k in r.get("keys") or []})

    def keys_by_checkout(self) -> dict[str, list[str]]:
        """`keys`, by what their checkout is of (`tree`): a job uses those of its own only."""
        got: dict[str, set[str]] = {}
        for r in self.rows():
            if r.get("tree") and (r.get("state") == "ready" or (r.get("state") == "leased" and r.get("share"))):
                got.setdefault(str(r["tree"]), set()).update(str(k) for k in r.get("keys") or [])
        return {t: sorted(ks) for t, ks in sorted(got.items()) if ks}

    def leases(self) -> dict[str, str]:
        """What the checkout of its workspace each sharing job holds here is of (`tree`), by job,
        from its lease on, prepared or not."""
        return {j: str(r["tree"]) for r in self.rows() if r.get("state") == "leased" and r.get("share")
                and r.get("tree") and not r.get("repository") for j in _jobs(r)}

    def repository_leases(self) -> dict[str, dict[str, str]]:
        """What the checkout of each second repository a job holds here was leased as (`tree`), by job
        and the repository's name, shared or not."""
        got: dict[str, dict[str, str]] = {}
        for r in self.rows():
            if r.get("state") == "leased" and r.get("repository"):
                for j in _jobs(r):
                    got.setdefault(j, {})[str(r["repository"])] = str(r.get("tree") or "")
        return got

    def release(self, keep_jobs: set[str], now: float) -> None:
        """Return the checkouts of jobs not in `keep_jobs` to `ready` (one never prepared for its
        job is evicted), and evict ready ones over the limit, which is per project: those whose
        `tree` another checkout of the project has too, then the least recently used."""
        gone: list[dict[str, Any]] = []
        with self._locked() as rows:
            for row in [r for r in rows if r.get("state") == "leased"]:
                left = [j for j in _jobs(row) if j in keep_jobs]
                if left == _jobs(row):
                    continue
                if left:  # the others it is shared with still hold it
                    row["jobs"] = left
                    row["commits"] = {j: c for j, c in (row.get("commits") or {}).items() if j in left}
                    continue
                if not row.get("ready_for") or row.get("prepared") is None:
                    _forget(rows, row)
                    rows.remove(row)
                    gone.append(row)
                else:
                    row.pop("job", None)
                    if not row.get("share"):  # its sources may have changed: of no known tree, no keys
                        _forget(rows, row)
                        row["tree"] = None
                    row.update(state="ready", jobs=[], commits={}, share=False, repository=None, ready_for=None,
                               last_used=now)
            ready = sorted((r for r in rows if r.get("state") == "ready"), key=lambda r: float(r.get("last_used") or 0))
            for project in {r.get("project") for r in ready}:
                mine = [r for r in ready if r.get("project") == project]
                while len(mine) > self.limit:
                    trees = [r.get("tree") for r in rows if r.get("project") == project and r.get("tree")]
                    # Of two of one `tree`, first the one that holds no build outputs.
                    row = next((r for r in sorted(mine, key=lambda r: bool(r.get("keys")))
                                if trees.count(r.get("tree")) > 1), mine[0])
                    mine.remove(row)
                    _forget(rows, row)
                    rows.remove(row)
                    gone.append(row)
        self._discard(gone)

    def quarantine(self, cid: str) -> list[str]:
        """Remove checkout `cid`, which cannot be used (`broken`), whatever its lease: its row goes
        with the outputs its keys name, its tree is renamed for the worker to delete, and the
        mirror forgets it, as for an evicted one (`release`). The jobs that held it; none when
        the table does not hold it. It waits for the shards that read or change the checkout."""
        with self._tree_locked(cid):
            with self._locked() as rows:
                row = next((r for r in rows if r["id"] == cid), None)
                if row is None:
                    return []
                _forget(rows, row)
                rows.remove(row)
        self._discard([row])
        return _jobs(row)

    def _discard(self, gone: list[dict[str, Any]]) -> None:
        """The trees of rows no longer in the table: renamed for the worker to delete, their locks,
        their `CHECKOUT_REFS` ref and the mirror's records of their worktrees gone."""
        for row in gone:
            try:
                os.rename(row["path"], self.root / f".trash-co-{row['id']}-{os.urandom(4).hex()}")
            except FileNotFoundError:
                pass
            for name in ("lock", "gate"):
                (self.dir / f"{row['id']}.{name}").unlink(missing_ok=True)
            try:
                mirror = self.mirror(str(row.get("project")))
            except CheckoutError:
                continue
            # Pruning administrative worktree records and dropping the negotiating ref are
            # independent: a prune failure must not retain a ref for an evicted checkout.
            try:
                git("--git-dir", str(mirror), "update-ref", "-d", f"{CHECKOUT_REFS}{row['id']}")
            except GitError:
                pass
            try:
                with self._worktrees_locked(mirror):
                    git("--git-dir", str(mirror), "worktree", "prune")
            except GitError:
                pass

    def snapshots(self) -> dict[str, str]:
        """The commit of each prepared, leased checkout of a job's workspace, by job (for the
        dispatcher): each job holding it, at its own commit of the checkout's identity."""
        return {str(j): str(_commit_of(r, j)) for r in self.rows()
                if r.get("state") == "leased" and not r.get("repository") and r.get("prepared")
                and r.get("ready_for") for j in _jobs(r)}

    def summary(self) -> dict[str, Any]:
        """For the worker's state (`queue workers`)."""
        rows = self.rows()
        return {"url": self.url, "limit": self.limit, "checkouts": len(rows),
                "ready": sum(1 for r in rows if r.get("state") == "ready")}


def _forget(rows: list[dict[str, Any]], row: dict[str, Any]) -> None:
    """Checkout `row` no longer holds the outputs its keys name: they go from it, and from the
    other checkouts each was recorded on with it (`key_with`), whose outputs are no longer whole."""
    gone = {str(k): [str(c) for c in (row.get("key_with") or {}).get(k) or []] for k in row.get("keys") or []}
    row["keys"] = []
    row.pop("key_with", None)
    for key, others in gone.items():
        for other in rows:
            if other["id"] in others and key in (other.get("keys") or []):
                other["keys"] = [k for k in other["keys"] if k != key]
                other["key_with"] = {k: v for k, v in (other.get("key_with") or {}).items() if k != key}
                if not other["key_with"]:
                    other.pop("key_with")


def _jobs(row: dict[str, Any]) -> list[str]:
    """The jobs holding checkout `row` (a table from before shared checkouts names one, `job`)."""
    jobs = row.get("jobs")
    if isinstance(jobs, list):
        return [str(j) for j in jobs]
    return [str(row["job"])] if row.get("job") else []


def _commit_of(row: dict[str, Any], job: str) -> Any:
    """The commit job `job` holds checkout `row` at (of the checkout's identity)."""
    return (row.get("commits") or {}).get(job, row.get("commit"))


def _leased(row: dict[str, Any], job: Any, repository: str) -> bool:
    """Whether `row` is a lease job `job` holds of its checkout of `repository` ("" its workspace's)."""
    return row.get("state") == "leased" and job in _jobs(row) and str(row.get("repository") or "") == repository


def _shares(row: dict[str, Any], project: str, repository: str, tree: str) -> bool:
    """Whether a job of `tree` (source identity and build recipe) that returns no results may join
    leased checkout `row`: it is of the same, prepared, and held only by such jobs."""
    return (row.get("state") == "leased" and bool(row.get("share")) and row.get("tree") == tree
            and row.get("project") == project and str(row.get("repository") or "") == repository
            and (bool(repository) or (row.get("prepared") is not None and bool(row.get("ready_for")))))
