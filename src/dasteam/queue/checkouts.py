"""A worker's checkout pools: the trees a job with a commit (`source`) runs in on a remote host.

A worker runs every shard in a checkout of its job's commit, fetched from the git server its
machine's config names (`[machine] remote`), under `--checkouts DIR`. Under `DIR/.checkouts/` it keeps, per project, a local bare mirror
(`<project>.git`), fetched from `<remote>/<project>.git`, and a pool of worktrees of that mirror
(`<project>/<id>/`). The table `DIR/.checkouts.json` is written under a file lock, by the runner
that prepares a checkout and by the worker that releases one; per checkout a second lock
serialises its preparation.

- Lease: the job's first shard on the host (`sync`) fetches the commit (only the objects the
  mirror lacks) and leases the ready checkout of the project with the fewest files differing from
  the commit (ties: the most recently used), else adds one. Each prepared checkout's commit has a
  `refs/dasteam/checkouts/<id>` ref in the mirror, so the next fetch can negotiate from what the
  host actually holds even when the server has swept its own refs. The number of checkouts leased
  at once is the number of jobs of the project the host runs at once; `limit` bounds ready ones.
  A job with second repositories (`source.py`) holds one lease more per repository, of that
  repository's project, keyed by the job and the repository's name, and released with the job's.
- Prepare: a reused checkout is switched with `checkout --force --detach <commit>` and cleaned
  with `clean -ffd`: tracked writes and untracked files of the last job go, ignored files (build
  outputs: `.lake`, `target`) stay, so the next build is incremental. A new one is a
  `worktree add --detach`. Later shards of the job reuse the checkout once it is prepared; a
  shard sent without `sync` runs only in the checkout its job's shards ran in, at its commit.
- Fetch: under the project's fetch lock; a failed fetch is run once more before the checkout
  cannot be had (the server's gc may replace a pack a fetch over a network filesystem reads).
- Collection: the worker's collection thread runs git's garbage collection of each mirror in the
  foreground under the project's fetch lock (`gc`), so it never runs beside a fetch.
- Release: when the job is no longer listed by the dispatcher and runs nothing here, its
  checkout goes back to `ready`; one whose preparation did not finish is evicted, as are the
  least recently used ready ones over `limit`. Eviction renames the tree to `DIR/.trash-co-*`,
  which the worker removes off its heartbeat, and prunes the mirror's worktree records.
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
from typing import Any, Callable, Iterator

from ..util import atomic_write_text
from .gittree import GitError, gc_auto, git
from .source import project_url

DIR = ".checkouts"
TABLE = ".checkouts.json"
CHECKOUT_REFS = "refs/dasteam/checkouts/"


class CheckoutError(Exception):
    """A job's checkout cannot be prepared or is not the one its job's shards ran in."""


def _valid_name(value: object, n: int) -> bool:
    return isinstance(value, str) and len(value) <= n and value.isalnum()


class CheckoutPool:
    """The checkouts under `root/.checkouts` (module docstring)."""

    def __init__(self, root: str | Path, url: str, limit: int) -> None:
        self.root = Path(root)
        self.dir = self.root / DIR
        self.table = self.root / TABLE
        self.url = url.rstrip("/")
        self.limit = max(0, int(limit))

    # -- the table ---------------------------------------------------------------------------
    @contextmanager
    def _locked(self) -> Iterator[list[dict[str, Any]]]:
        """The table's rows under its lock; written back when changed."""
        self.dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.root / f"{TABLE}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            try:
                rows = json.loads(self.table.read_text(encoding="utf-8")).get("checkouts")
            except (OSError, ValueError, AttributeError):
                rows = []
            rows = [r for r in rows if isinstance(r, dict) and isinstance(r.get("id"), str)] if isinstance(rows, list) else []
            before = json.dumps(rows)
            yield rows
            if json.dumps(rows) != before:
                atomic_write_text(self.table, json.dumps({"checkouts": rows}))
        finally:
            os.close(fd)

    def rows(self) -> list[dict[str, Any]]:
        with self._locked() as rows:
            return [dict(r) for r in rows]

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
        with self._fetch_locked(project):
            try:
                git("--git-dir", str(mirror), "cat-file", "-e", f"{commit}^{{commit}}")
            except GitError:
                fetch = ("--git-dir", str(mirror), "fetch", "--quiet", "--no-tags", "--no-write-fetch-head",
                         project_url(self.url, project), commit)
                try:
                    git(*fetch)
                except GitError:
                    git(*fetch)
        return mirror

    @contextmanager
    def _fetch_locked(self, project: str) -> Iterator[None]:
        """The lock that serializes the fetches into the mirror of `project` and its garbage
        collection (`gc`)."""
        self.dir.mkdir(parents=True, exist_ok=True)
        fd = os.open(self.dir / f"{project}.fetch.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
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
            fcntl.flock(fd, fcntl.LOCK_EX)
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
    def prepare(self, job: str, project: str, commit: str, *, sync: bool, repository: str = "") -> tuple[Path, str]:
        """The checkout job `job` runs in, at `commit`, and how it was had: `reused` (prepared by
        an earlier shard of the job), `switched` (a ready checkout moved to the commit) or `added`
        (module docstring). A job holds one checkout of its workspace's commit (`repository` "")
        and one of each of its second repositories' (`repository` its name), each its own lease,
        released with the job's. Raises `CheckoutError` or `GitError`."""
        what = f"job {job}" if not repository else f"job {job}'s repository {repository}"
        if sync:
            mirror = self.fetch(project, commit)
        else:
            mirror = self.mirror(project)
        with self._locked() as rows:
            row = next((r for r in rows if _leased(r, job, repository)), None)
            if row is None:
                if not sync:
                    raise CheckoutError(f"{what} holds no checkout on this host")
                ready = [r for r in rows if r.get("state") == "ready" and r.get("project") == project]
                ready.sort(key=lambda r: (self._differing(mirror, r.get("prepared"), commit),
                                          -float(r.get("last_used") or 0)))
                if ready:
                    row = ready[0]
                else:
                    cid = uuid.uuid4().hex[:16]
                    row = {"id": cid, "project": project, "path": str(self.dir / project / cid), "prepared": None}
                    rows.append(row)
                # What the job's shards did to it (`results`): the results applied, the shards that
                # ran in it and the undeclared writes reported, for this lease only.
                row.update(state="leased", job=job, repository=repository, commit=commit, last_used=time.time(),
                           applied=[], runs={}, undeclared=[])
            elif row.get("commit") != commit:
                raise CheckoutError(f"{what} holds a checkout of {row.get('commit')}, not {commit}")
            path = Path(row["path"])
            cid = row["id"]
        fd = os.open(self.dir / f"{cid}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            with self._locked() as rows:
                cur = next((r for r in rows if r["id"] == cid), {})
                if cur.get("job") == job and cur.get("prepared") == commit and cur.get("ready_for") == job:
                    return path, "reused"
                if not sync:
                    raise CheckoutError(f"the checkout of {what} was not prepared at {commit}")
                fresh = not (path / ".git").exists()
                cur["prepared"] = None  # an interruption from here on evicts it at release
            if fresh:
                path.parent.mkdir(parents=True, exist_ok=True)
                with self._worktrees_locked(mirror):
                    git("--git-dir", str(mirror), "worktree", "prune")
                    git("--git-dir", str(mirror), "worktree", "add", "--quiet", "--force", "--detach", str(path), commit)
                how = "added"
            else:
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
        finally:
            os.close(fd)

    @contextmanager
    def job_lock(self, job: str) -> Iterator[str]:
        """The id of the checkout job `job` holds here, under that checkout's lock: the lock its
        preparation holds, so that a result applied to it, or made of it, sees no other shard of
        the job change its index (`results`). Raises `CheckoutError`."""
        cid = next((str(r["id"]) for r in self.rows() if _leased(r, job, "")), None)
        if cid is None:
            raise CheckoutError(f"job {job} holds no checkout on this host")
        fd = os.open(self.dir / f"{cid}.lock", os.O_RDWR | os.O_CREAT | os.O_CLOEXEC, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield cid
        finally:
            os.close(fd)

    def lease_record(self, cid: str) -> dict[str, Any]:
        """The lease fields of checkout `cid` (`applied`, `runs`, `undeclared`)."""
        with self._locked() as rows:
            row = next((r for r in rows if r["id"] == cid), {})
            return {k: row.get(k) for k in ("applied", "runs", "undeclared")}

    def note(self, cid: str, *, applied: list[str] | None = None, run: tuple[str, float, float | None] | None = None,
             undeclared: list[str] | None = None) -> None:
        """Record on checkout `cid`'s lease: results now applied to it, a shard's run (its start,
        and its end once it ended), undeclared writes reported."""
        with self._locked() as rows:
            row = next((r for r in rows if r["id"] == cid), None)
            if row is None:
                return
            if applied:
                row["applied"] = [*(row.get("applied") or []), *applied]
            if run is not None:
                row["runs"] = {**(row.get("runs") or {}), run[0]: [run[1], run[2]]}
            if undeclared:
                row["undeclared"] = [*(row.get("undeclared") or []), *undeclared]

    def release(self, keep_jobs: set[str], now: float) -> None:
        """Return the checkouts of jobs not in `keep_jobs` to `ready` (one never prepared for its
        job is evicted), and evict the least recently used ready ones over the limit."""
        gone: list[dict[str, Any]] = []
        with self._locked() as rows:
            for row in [r for r in rows if r.get("state") == "leased" and r.get("job") not in keep_jobs]:
                if row.get("ready_for") != row.get("job") or row.get("prepared") != row.get("commit"):
                    rows.remove(row)
                    gone.append(row)
                else:
                    row.update(state="ready", job=None, repository=None, ready_for=None, last_used=now)
            ready = sorted((r for r in rows if r.get("state") == "ready"), key=lambda r: float(r.get("last_used") or 0))
            while ready and len(ready) > self.limit:
                row = ready.pop(0)
                rows.remove(row)
                gone.append(row)
        for row in gone:
            try:
                os.rename(row["path"], self.root / f".trash-co-{row['id']}-{os.urandom(4).hex()}")
            except FileNotFoundError:
                pass
            (self.dir / f"{row['id']}.lock").unlink(missing_ok=True)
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
        """The commit of each prepared, leased checkout of a job's workspace, by job (for the dispatcher)."""
        return {str(r["job"]): str(r["commit"]) for r in self.rows()
                if _leased(r, r.get("job"), "") and r.get("ready_for") == r.get("job")
                and r.get("prepared") == r.get("commit")}

    def summary(self) -> dict[str, Any]:
        """For the worker's state (`queue workers`)."""
        rows = self.rows()
        return {"url": self.url, "limit": self.limit, "checkouts": len(rows),
                "ready": sum(1 for r in rows if r.get("state") == "ready")}


def _leased(row: dict[str, Any], job: Any, repository: str) -> bool:
    """Whether `row` is the lease of job `job`'s checkout of `repository` ("" its workspace's)."""
    return row.get("state") == "leased" and row.get("job") == job and str(row.get("repository") or "") == repository
