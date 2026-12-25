# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""GitHub watches mail members on pull request changes and workflow run completion.

`msg run watch` delivers the terminal conclusion even on the first poll.

`msg pr watch` registers a pull request; `dasteam monitor` polls the registered ones with
conditional requests (an unchanged answer is a free `304`) and mails the watching member
when one of these events happens:

- state changed: merged, closed, reopened, marked ready for review, converted to draft
- head changed: a push to the head branch
- merge conflict
- review submitted
- check failed: a check run or commit status on the head commit failed, labeled required
  (blocks merging; without required checks every check counts) or optional
- all required checks passed: every check the base branch requires (branch protection or
  rulesets) passed on the head commit; without required checks, every check that ran

A pull request or run is read once per poll however many members watch it: its watches are
claimed together, and each gets the events since its own last snapshot.

The events are the ones `gh event listen` can deliver or derive, so the polling can later be
replaced by it. The first poll of a watch only records the current state: earlier events are
not replayed. A merged or closed pull request ends its watches.

Every response carries the token's REST quota (`X-RateLimit-Remaining`, `-Reset`), which other
users of the token share. Below `quota_floor` calls left the watches are polled less often, in
proportion, until the quota resets; with none left, not at all until then (`GitHubWatcher.quota`).

With a call log directory (`[monitor] github_call_log`, or `GITHUB_CALL_LOG_DIR`) the client
appends one JSON line per request to `daemon-<host>.jsonl` there: the path, the status (a `304`
does not count against the quota), the quota's `Remaining`, `Used` and `Reset` as the response
gave them, and the pull request or run it serves with the ids of its watches. `dasteam github-usage` reads it beside the `gh` wrapper's
`<host>.jsonl` files in the same directory.
"""

from __future__ import annotations

from dataclasses import dataclass, field
import json
import math
import os
import re
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path
from typing import Any, Callable, Mapping

from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import ServiceUnavailable, StoreBusy, StoreUnavailable, UsageError, host_name, validate_repo

API = "https://api.github.com"
PAGE = 100  # items per page, GitHub's maximum
POLL_INTERVAL_S = 60.0  # seconds between polls of a watch, by default
QUOTA_FLOOR = 500  # REST calls left below which the watches are polled less often, by default
SENDER = "dasteam.github"


def configured_interval(monitor: Mapping[str, Any], explicit: float | None) -> float:
    """Seconds between polls of a watch: `explicit` (`--github-interval`), else `[monitor]
    github_interval_s`, else POLL_INTERVAL_S. A configured value must be a positive number,
    or it is a config error naming the key."""
    if explicit is not None:
        return explicit
    value = monitor.get("github_interval_s")
    if value is None:
        return POLL_INTERVAL_S
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value) or value <= 0:
        raise UsageError(f"[monitor] github_interval_s must be a positive number of seconds, not {value!r}")
    return float(value)

# Check outcomes as GitHub counts them for required checks: these pass, these fail; anything
# else (queued, in progress, cancelled, stale, pending) is neither.
PASS_CONCLUSIONS = frozenset({"success", "neutral", "skipped"})
FAIL_CONCLUSIONS = frozenset({"failure", "timed_out", "startup_failure", "action_required"})
FAIL_STATUS_STATES = frozenset({"failure", "error"})
# Version of the CI bookkeeping in a watch's snapshot; another version is re-recorded silently.
CI_VERSION = 2
# Version of the parts a snapshot holds; a snapshot of another version is read again in full.
# Version 4 records the page sizes of each list (`pages`).
SNAPSHOT_VERSION = 4

_PR_URL_RE = re.compile(r"^https?://(?:www\.)?github\.com/([^/\s]+/[^/\s]+)/pull/(\d+)(?:[/?#].*)?$")
_PR_SHORT_RE = re.compile(r"^([^/\s#]+/[^/\s#]+)#(\d+)$")

# (status, etag, json body) for a GET of an API path, sending `If-None-Match: etag` when given.
Fetch = Callable[[str, "str | None"], "tuple[int, str | None, Any]"]


class GitHubError(Exception):
    """GitHub could not be asked or refused: no credentials, network, HTTP error (`code`)."""

    def __init__(self, message: str, code: int | None = None) -> None:
        super().__init__(message)
        self.code = code


class PullRequestNotFound(GitHubError):
    """The pull request does not exist or the credentials cannot see it."""


@dataclass
class PollResult:
    """Outcome of one `GitHubWatcher.poll()` pass, attributed to each watch's topic."""

    sent: list[dict[str, Any]] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)
    errors_by_topic: dict[str, list[str]] = field(default_factory=dict)
    error_kinds_by_topic: dict[str, set[str]] = field(default_factory=dict)
    polled_topics: set[str] = field(default_factory=set)


def parse_pr_ref(ref: str) -> tuple[str, int]:
    """`https://github.com/owner/name/pull/N` or `owner/name#N` -> (owner/name lowercased, N)."""
    ref = (ref or "").strip()
    m = _PR_URL_RE.match(ref) or _PR_SHORT_RE.match(ref)
    if not m:
        raise UsageError(f"not a GitHub pull request: {ref!r} (use its URL or owner/name#N)")
    return validate_repo(m.group(1)), int(m.group(2))


def parse_run_ref(ref: str) -> tuple[str, int]:
    """Accept an Actions run URL or owner/repo#RUN_ID."""
    ref = ref.strip()
    match = re.fullmatch(r"https?://github\.com/([^/\s]+/[^/\s]+)/actions/runs/(\d+)/?(?:[?#].*)?", ref)
    match = match or _PR_SHORT_RE.fullmatch(ref)
    if not match or len(match[2]) > 19 or not 0 < int(match[2]) <= 2**63 - 1:
        raise UsageError("use a GitHub Actions run URL or owner/repo#RUN_ID")
    return validate_repo(match[1]), int(match[2])


def pr_url(repo: str, number: int) -> str:
    return f"https://github.com/{repo}/pull/{number}"


def call_log_file(log_dir: str | Path) -> Path:
    """The file this host's daemon requests are logged to in `log_dir`."""
    return Path(log_dir) / f"daemon-{host_name()}.jsonl"


class GitHubClient:
    """Minimal REST client over `urllib`; the token comes from `GH_TOKEN`/`GITHUB_TOKEN` or `gh auth token`.

    With `log_dir`, each request appends one line to `call_log_file(log_dir)` (a failed write is
    ignored: logging never changes a request)."""

    def __init__(self, *, timeout_s: float = 20.0, log_dir: str | Path | None = None) -> None:
        self.timeout_s = timeout_s
        self._token: str | None = None
        # (calls left, epoch seconds of the reset) of the token's REST quota, from the last
        # response that carried them; None before the first.
        self.rate: tuple[int, float] | None = None
        self.log_file: Path | None = call_log_file(log_dir) if log_dir else None
        # What the requests serve now (the pull request or run being polled, and the ids of
        # its watches), logged with each request.
        self.serving = ""
        self.watch_ids: list[int] = []

    def _log(self, path: str, etag: str | None, status: int | None, headers: Any) -> None:
        if self.log_file is None:
            return

        def header(name: str) -> int | None:
            try:
                return int(headers.get(name)) if headers is not None and headers.get(name) is not None else None
            except (TypeError, ValueError):
                return None

        rec = {
            "t": round(time.time(), 3), "host": host_name(), "path": path, "status": status,
            "conditional": etag is not None, "remaining": header("X-RateLimit-Remaining"),
            "used": header("X-RateLimit-Used"), "reset": header("X-RateLimit-Reset"), "serving": self.serving,
            "watches": list(self.watch_ids),
        }
        try:
            self.log_file.parent.mkdir(parents=True, exist_ok=True)
            with self.log_file.open("a", encoding="utf-8") as f:
                f.write(json.dumps(rec) + "\n")
        except OSError:
            pass

    def _note_rate(self, headers: Any) -> None:
        remaining, reset = headers.get("X-RateLimit-Remaining"), headers.get("X-RateLimit-Reset")
        if remaining is None or reset is None:
            return
        try:
            self.rate = (int(remaining), float(reset))
        except ValueError:
            pass

    def _get_token(self) -> str:
        if self._token:
            return self._token
        token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
        if not token:
            try:
                out = subprocess.run(
                    ["gh", "auth", "token"], capture_output=True, text=True, timeout=15, check=False
                )
            except (OSError, subprocess.SubprocessError) as e:
                raise GitHubError(f"no GitHub credentials: `gh auth token` failed ({e})") from e
            token = out.stdout.strip() if out.returncode == 0 else ""
            if not token:
                raise GitHubError("no GitHub credentials: run `gh auth login` or set GH_TOKEN")
        self._token = token
        return token

    def credentials_error(self) -> str | None:
        """None when a token is available, else why not."""
        try:
            self._get_token()
            return None
        except GitHubError as e:
            return str(e)

    def get(self, path: str, etag: str | None) -> tuple[int, str | None, Any]:
        req = urllib.request.Request(API + path)
        req.add_header("Accept", "application/vnd.github+json")
        req.add_header("X-GitHub-Api-Version", "2022-11-28")
        req.add_header("User-Agent", "dasteam-monitor")
        req.add_header("Authorization", f"Bearer {self._get_token()}")
        if etag:
            req.add_header("If-None-Match", etag)
        answered = False
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                answered = True
                self._note_rate(resp.headers)
                self._log(path, etag, resp.status, resp.headers)
                return resp.status, resp.headers.get("ETag"), json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as e:
            if e.headers is not None:
                self._note_rate(e.headers)
            self._log(path, etag, e.code, e.headers)
            e.close()
            if e.code == 304:
                return 304, etag, None
            raise GitHubError(f"GitHub {e.code} for {path}", code=e.code) from e
        except (urllib.error.URLError, OSError, ValueError) as e:
            if not answered:
                self._log(path, etag, None, None)  # no answer: not known to count
            raise GitHubError(f"GitHub request failed for {path}: {e}") from e


def fetch_snapshot(
    get: Fetch, repo: str, number: int, old: dict[str, Any] | None, etags: dict[str, str]
) -> tuple[dict[str, Any], dict[str, str]]:
    """The pull request's state, reviews, head checks (check runs and commit statuses) and the
    base branch's required checks, asking only for what changed.

    A part GitHub answers `304` for is taken from `old`; an ETag is sent only for a part
    `old` holds, so a first poll always reads everything. A list is read page by page, each
    page with its own ETag (`checks`, `checks:2`, ...); the snapshot records each page's size
    (`pages`), so a page answered `304` is taken from the old list and an unchanged long list
    costs no counted call."""
    old = old or {}
    # Parts kept by older code lack fields: read everything again (the old parts still serve
    # as the previous state for events).
    have_parts = old.get("v") == SNAPSHOT_VERSION
    etags = dict(etags) if have_parts else {}
    old_pages: dict[str, Any] = dict(old.get("pages") or {}) if have_parts else {}
    new_pages: dict[str, Any] = {}

    def part(key: str, path: str, have: Any, distill: Callable[[Any], Any]) -> Any:
        """One resource of a single page."""
        have = have if have_parts else None
        status, tag, body = get(path, etags.get(key) if have is not None else None)
        if status == 304 and have is not None:
            return have
        if tag:
            etags[key] = tag
        else:
            etags.pop(key, None)
        return distill(body)

    def listing(key: str, path: str, have: list[Any] | None, raw: Callable[[Any], list[Any]],
                total_of: Callable[[Any], int | None], keep: Callable[[list[Any]], list[Any]]) -> list[Any]:
        """A list resource, page by page: `raw` gives a page's items, `keep` what is kept of
        them, `total_of` the item count the first page states (None: read until a short page).
        A page answered `304` is taken from `have` (the list kept last time) by the recorded
        page sizes (`[raw items, kept items]` each)."""
        rec = old_pages.get(key) if have is not None and have_parts else None
        sizes_old: list[list[int]] = list((rec or {}).get("sizes") or [])
        if sum(k for _, k in sizes_old) != len(have or []):
            sizes_old = []  # not a record of this list: read it in full
        out: list[Any] = []
        sizes: list[list[int]] = []
        total: int | None = None
        page = 1
        while page <= 30:
            tag_key = key if page == 1 else f"{key}:{page}"
            cached = page <= len(sizes_old)
            status, tag, body = get(path if page == 1 else f"{path}&page={page}",
                                    etags.get(tag_key) if cached else None)
            if status == 304 and cached:
                raw_n, kept_n = sizes_old[page - 1]
                at = sum(k for _, k in sizes_old[: page - 1])
                got = list((have or [])[at:at + kept_n])
                if page == 1:
                    total = (rec or {}).get("total")
            else:
                items = raw(body)
                raw_n, got = len(items), keep(items)
                if page == 1:
                    total = total_of(body)
            if tag:
                etags[tag_key] = tag
            else:
                etags.pop(tag_key, None)
            out.extend(got)
            sizes.append([raw_n, len(got)])
            seen = sum(r for r, _ in sizes)
            if raw_n == 0 or (seen >= total if total is not None else raw_n < PAGE):
                break
            page += 1
        for stale in [k for k in etags if k.startswith(f"{key}:") and int(k.split(":", 1)[1]) > page]:
            etags.pop(stale)
        new_pages[key] = {"total": total, "sizes": sizes}
        return out

    def of_pr(read: Callable[[], Any]) -> Any:
        """A part of the pull request itself: a 404 means the PR is gone or invisible."""
        try:
            return read()
        except GitHubError as e:
            if e.code == 404:
                raise PullRequestNotFound(f"{repo}#{number}", code=404) from e
            raise

    def same(key: str, field: str, value: Any) -> Any:
        """`old[key]` if it was read for the same head commit or base branch, else None."""
        have = old.get(key)
        return have if (have or {}).get(field) == value else None

    pr = of_pr(lambda: part(
        "pr",
        f"/repos/{repo}/pulls/{number}",
        old.get("pr"),
        lambda d: {
            "state": d["state"],
            "merged": bool(d.get("merged") or d.get("merged_at")),
            "draft": bool(d.get("draft")),
            "head": d["head"]["sha"],
            "base": d["base"]["ref"],
            "head_ref": d["head"]["ref"],  # the branch a PR stacked on this one merges into
            # Stacked: it merges into another branch than the repository's default (another PR's).
            "stacked": d["base"]["ref"] != ((d["base"].get("repo") or {}).get("default_branch") or d["base"]["ref"]),
            "mergeable_state": d.get("mergeable_state"),
            "title": str(d.get("title") or ""),
        },
    ))
    reviews = of_pr(lambda: listing(
        "reviews",
        f"/repos/{repo}/pulls/{number}/reviews?per_page={PAGE}",
        old.get("reviews") if have_parts else None,
        lambda b: b,
        lambda _: None,
        lambda items: [
            {"id": r["id"], "user": (r.get("user") or {}).get("login", "?"), "state": r.get("state", "")}
            for r in items
            if r.get("state") != "PENDING"
        ],
    ))
    head, base = pr["head"], pr["base"]
    have_checks = same("checks", "sha", head)
    checks = {"sha": head, "runs": of_pr(lambda: listing(
        "checks",
        f"/repos/{repo}/commits/{head}/check-runs?per_page={PAGE}",
        have_checks["runs"] if have_checks else None,
        lambda b: b.get("check_runs", []),
        lambda b: int(b.get("total_count") or 0),
        lambda items: [
            {"id": r["id"], "name": r.get("name", "?"), "status": r.get("status"), "conclusion": r.get("conclusion")}
            for r in items
        ],
    ))}
    have_statuses = same("statuses", "sha", head)
    statuses = {"sha": head, "items": of_pr(lambda: listing(
        "statuses",
        f"/repos/{repo}/commits/{head}/status?per_page={PAGE}",
        have_statuses["items"] if have_statuses else None,
        lambda b: b.get("statuses", []),
        lambda b: int(b.get("total_count") or 0),
        lambda items: [{"id": st["id"], "context": st.get("context", "?"), "state": st.get("state")} for st in items],
    ))}

    def required_part(key: str, path: str, names: Callable[[Any], list[str]]) -> dict[str, Any]:
        """Required check names from one source; a source the token cannot read requires none."""
        try:
            return part(key, path, same(key, "base", base), lambda d: {"base": base, "names": sorted(set(names(d)))})
        except GitHubError as e:
            if e.code in (403, 404):
                etags.pop(key, None)
                return {"base": base, "names": []}
            raise

    protection = required_part(
        "protection",
        f"/repos/{repo}/branches/{base}",
        lambda d: ((d.get("protection") or {}).get("required_status_checks") or {}).get("contexts") or [],
    )
    rules = required_part(
        "rules",
        f"/repos/{repo}/rules/branches/{base}",
        lambda d: [
            c.get("context", "")
            for rule in d
            if rule.get("type") == "required_status_checks"
            for c in (rule.get("parameters") or {}).get("required_status_checks", [])
        ],
    )
    return {
        "v": SNAPSHOT_VERSION, "pr": pr, "reviews": reviews, "checks": checks, "statuses": statuses,
        "protection": protection, "rules": rules, "pages": new_pages, "ci": old.get("ci"),
    }, etags


def pr_display_state(snapshot: dict[str, Any] | None) -> dict[str, bool] | None:
    """What a dashboard shows of a watched PR, or None before its first poll: `draft`,
    `failed` (a required check failed on the head; without required checks any check),
    `passed` (all required checks passed), `pending` (neither yet: a required check has no
    passing result; without required checks, a check is still running) and `stacked` (it
    merges into another PR's branch)."""
    if not snapshot or not snapshot.get("pr"):
        return None
    pr, ci = snapshot["pr"], snapshot.get("ci") or {}
    on_head = ci.get("sha") == pr.get("head")
    failed = on_head and ci.get("verdict") == "failed"
    passed = on_head and ci.get("verdict") == "passed"
    pending = False
    if not failed and not passed and snapshot.get("checks"):
        checks = head_checks(snapshot)
        required = set((snapshot.get("protection") or {}).get("names", [])) | set((snapshot.get("rules") or {}).get("names", []))
        if required:
            pending = any(checks.get(n, {}).get("state") != "pass" for n in required)
        else:
            pending = any(c["state"] == "wait" for c in checks.values())
    return {"draft": bool(pr.get("draft")), "failed": failed, "passed": passed, "pending": pending, "stacked": bool(pr.get("stacked"))}


def _label(pr: dict[str, Any]) -> str:
    if pr["merged"]:
        return "merged"
    if pr["state"] == "closed":
        return "closed"
    return "draft" if pr["draft"] else "open"


_TRANSITIONS = {
    ("open", "draft"): "converted to draft",
    ("draft", "open"): "marked ready for review",
    ("closed", "open"): "reopened",
    ("closed", "draft"): "reopened",
}


def head_checks(snap: dict[str, Any]) -> dict[str, dict[str, str]]:
    """The latest result of each check on the head commit, by name: `{"key", "state"}` with
    state `pass`, `fail` or `wait`. Check runs and commit statuses count alike; a rerun
    (a newer run of the same name) replaces the earlier one."""
    head = snap["pr"]["head"]
    out: dict[str, dict[str, str]] = {}
    if snap["checks"]["sha"] == head:
        for r in sorted(snap["checks"]["runs"], key=lambda r: r["id"]):
            done = r["status"] == "completed"
            state = "pass" if done and r["conclusion"] in PASS_CONCLUSIONS else "fail" if done and r["conclusion"] in FAIL_CONCLUSIONS else "wait"
            out[r["name"]] = {"key": f"run:{r['id']}", "state": state}
    if (snap.get("statuses") or {}).get("sha") == head:
        for st in snap["statuses"]["items"]:
            state = "pass" if st["state"] == "success" else "fail" if st["state"] in FAIL_STATUS_STATES else "wait"
            out[st["context"]] = {"key": f"status:{st['id']}", "state": state}
    return out


def diff_events(old: dict[str, Any] | None, new: dict[str, Any]) -> tuple[list[str], dict[str, Any], bool]:
    """(events since `old`, `new` with its CI bookkeeping, whether the PR is merged or closed).

    - required / optional check failed: each check result newly seen failing (a rerun that
      fails again counts); without required checks every check counts as required.
    - all required checks passed, once per head commit (again after a later failure): every
      required check exists on the head and its latest result passes. Without required
      checks, every check that ran must pass, seen in two polls in a row, since checks of
      later workflows and apps can appear after the first ones finish."""
    pr = new["pr"]
    head = pr["head"]
    checks = head_checks(new)
    required = sorted(set(new["protection"]["names"]) | set(new["rules"]["names"]))
    failing = {c["key"]: name for name, c in checks.items() if c["state"] == "fail"}
    if required:
        all_pass = all(checks.get(name, {}).get("state") == "pass" for name in required)
    else:
        all_pass = bool(checks) and all(c["state"] == "pass" for c in checks.values())
    sig = sorted(c["key"] for c in checks.values())

    baseline = {"v": CI_VERSION, "sha": head, "failed": sorted(failing), "verdict": "passed" if all_pass else None, "pending": None}
    old_ci = (old or {}).get("ci") or {}
    if old_ci.get("sha") != head:
        ci = {"v": CI_VERSION, "sha": head, "failed": [], "verdict": None, "pending": None}
    elif old_ci.get("v") != CI_VERSION:
        ci = baseline  # kept by older code in another form: record the current state, report nothing
    else:
        ci = dict(old_ci)
    events: list[str] = []

    if old is None:
        return events, {**new, "ci": baseline}, _label(pr) in ("merged", "closed")

    before, now = _label(old["pr"]), _label(pr)
    if before != now:
        events.append(_TRANSITIONS.get((before, now), now))
    if old["pr"]["head"] != head:
        events.append(f"new head {head[:8]}")
    if pr.get("mergeable_state") == "dirty" and old["pr"].get("mergeable_state") != "dirty" and now in ("open", "draft"):
        events.append("has a merge conflict")
    seen = {r["id"] for r in old["reviews"]}
    for r in new["reviews"]:
        if r["id"] not in seen:
            events.append(f"review by {r['user']}: {r['state'].lower().replace('_', ' ')}")

    new_fail = sorted({failing[k] for k in failing if k not in set(ci["failed"])})
    ci["failed"] = sorted(set(ci["failed"]) | set(failing))
    # Without required checks every check counts as required.
    req_fail = [n for n in new_fail if n in required] if required else new_fail
    opt_fail = [n for n in new_fail if n not in req_fail]
    for label, names in (("required check failed", req_fail), ("optional check failed", opt_fail)):
        if names:
            more = f" (+{len(names) - 3} more)" if len(names) > 3 else ""
            events.append(f"{label}: {', '.join(names[:3])}{more}")
    if req_fail:
        ci["verdict"] = "failed"  # a later all-pass (a rerun) is reported again
    if not all_pass:
        ci["pending"] = None
    elif ci["verdict"] != "passed":
        if required:
            events.append(f"all required checks passed ({len(required)})")
            ci["verdict"], ci["pending"] = "passed", None
        elif ci.get("pending") == sig:
            events.append(f"all checks passed ({len(sig)}; the branch requires none)")
            ci["verdict"], ci["pending"] = "passed", None
        else:
            ci["pending"] = sig
    return events, {**new, "ci": ci}, _label(pr) in ("merged", "closed")


class GitHubWatcher:
    """Polls the due watches once per call; `dasteam monitor` calls it every check."""

    def __init__(
        self,
        store: LocalStore | RemoteStore,
        *,
        interval_s: float = POLL_INTERVAL_S,
        fetch: Fetch | None = None,
        credentials: Callable[[], str | None] | None = None,
        rate: Callable[[], "tuple[int, float] | None"] | None = None,
        quota_floor: int = QUOTA_FLOOR,
        clock: Callable[[], float] = time.time,
        call_log: str | Path | None = None,
    ) -> None:
        self.store = store
        self.interval_s = float(interval_s)
        client = GitHubClient(log_dir=call_log)
        self.client = client
        self.fetch: Fetch = fetch or client.get
        # The token's REST quota as the last response gave it (`GitHubClient.rate`).
        self.rate: Callable[[], tuple[int, float] | None] = rate or ((lambda: None) if fetch else (lambda: client.rate))
        self.quota_floor = int(quota_floor)
        self.clock = clock
        # Decided once at start: without a token this monitor never polls (restart it after logging in).
        self.credentials_error: str | None = (credentials or ((lambda: None) if fetch else client.credentials_error))()
        self.check_interval_s = 30.0  # how often the monitor calls poll_once; set by TeamMonitor.run
        self.service_name = f"github:{host_name()}:{os.getpid()}"

    def warn_if_unusable(self) -> None:
        if self.credentials_error:
            print(
                f"dasteam monitor: WARNING: {self.credentials_error}; restart with credentials "
                "to poll GitHub pull requests and workflow runs",
                file=sys.stderr,
                flush=True,
            )

    def _report(self) -> None:
        """Tell `msg pr watch` that this monitor runs and whether it can poll."""
        self.store.report_service(
            name=self.service_name,
            data={
                "host": host_name(),
                "pid": os.getpid(),
                "credentials": self.credentials_error is None,
                "run_watches": True,
                "error": self.credentials_error,
                "interval_s": self.interval_s,
            },
            fresh_s=3 * self.check_interval_s + 30.0,
        )

    def _mail(self, w: dict[str, Any], title: str, lines: list[str]) -> dict[str, Any] | None:
        ref = f"{w['repo']}#{w['number']}"
        body = "\n".join([f"{ref}: {title}".rstrip(": "), pr_url(w["repo"], w["number"]), *lines])
        # Resolved now: a watcher that has gone is represented (a sub-agent by its parent).
        to = self.store.route_recipients(topic=w["topic"], agents=[w["agent_disp"]])["to"]
        if not to:
            print(f"dasteam monitor: nobody in {w['topic']} receives the mail of {w['agent_disp']}'s watch", file=sys.stderr, flush=True)
            return None
        return self.store.send_message(
            topic=w["topic"],
            sender=SENDER,
            to=to,
            kind="github",
            subject=f"PR {ref} " + "; ".join(lines)[:160],
            body=body,
        )

    def _poll_pr(
        self,
        ws: list[dict[str, Any]],
        errors: list[str],
        errors_by_topic: dict[str, list[str]] | None = None,
        error_kinds_by_topic: dict[str, set[str]] | None = None,
    ) -> list[dict[str, Any]]:
        """Poll one pull request for all its watches `ws`; returns the mail sent.

        The pull request is read once, against the snapshot and ETags of one watch (any
        snapshot serves: a part answered `304` equals that watch's part, so the result is the
        current state either way); each watch then gets the events since its own last snapshot
        and records the shared one, so after one poll all watches of a pull request hold the
        same ETags. A watch's trouble is added to `errors` and does not stop the others."""
        base = next((w for w in ws if (w["snapshot"] or {}).get("v") == SNAPSHOT_VERSION),
                    next((w for w in ws if w["snapshot"]), ws[0]))
        try:
            snap, etags = fetch_snapshot(self.fetch, base["repo"], base["number"], base["snapshot"], base["etags"])
        except PullRequestNotFound:
            snap = None
        sent: list[dict[str, Any]] = []
        for w in ws:
            try:
                if snap is None:
                    self.store.delete_pr_watch(watch_id=w["id"])
                    sent.extend(m for m in [self._mail(w, "", ["not found or not visible with these credentials; watch removed"])] if m)
                else:
                    sent.extend(self._deliver_pr(w, snap, etags))
            except (StoreBusy, StoreUnavailable):
                raise
            except Exception as e:  # one watch's trouble must not stop the others
                err = f"{w['repo']}#{w['number']} ({w['agent_disp']}): {type(e).__name__}: {e}"
                errors.append(err)
                if errors_by_topic is not None and w.get("topic"):
                    topic = str(w["topic"])
                    errors_by_topic.setdefault(topic, []).append(err)
                    if error_kinds_by_topic is not None:
                        error_kinds_by_topic.setdefault(topic, set()).add("pr")
        return sent

    def _deliver_pr(self, w: dict[str, Any], snap: dict[str, Any], etags: dict[str, str]) -> list[dict[str, Any]]:
        """Mail watch `w` the events from its last snapshot to `snap` and record `snap`."""
        events, snap, closed = diff_events(w["snapshot"], snap)
        if w["snapshot"] is None and closed:
            events = [f"already {_label(snap['pr'])}; watch removed"]
        elif closed:
            events.append("watch removed")
        if closed and snap["pr"]["merged"]:
            ref = f"{w['repo']}#{w['number']}"
            done = self.store.close_tasks_for_pr(pr=ref, actor=SENDER, note=f"done: PR {ref} merged")
            if done:
                events.append("done: " + ", ".join(f"task #{t}" for t in done))
        # Mail first, then record: a monitor killed in between mails the event again
        # after its restart rather than losing it.
        sent = [m for m in [self._mail(w, snap["pr"]["title"], events)] if m] if events else []
        if closed:
            self.store.delete_pr_watch(watch_id=w["id"])
        else:
            self.store.save_pr_watch(watch_id=w["id"], snapshot=snap, etags=etags)
        return sent

    def _poll_runs(
        self,
        ws: list[dict[str, Any]],
        errors: list[str],
        errors_by_topic: dict[str, list[str]] | None = None,
        error_kinds_by_topic: dict[str, set[str]] | None = None,
    ) -> list[dict[str, Any]]:
        """Poll one workflow run for all its watches `ws`; returns the mail sent.

        The run is read once, with the ETag of a watch that holds one: a `304` means the run
        is as that watch last saw it, still running (a completed run's watches are gone). Each
        watch then records the shared state, or gets the completion mail; a watch's trouble
        is added to `errors` and does not stop the others."""
        base = next((w for w in ws if w["etags"].get("run")), ws[0])
        repo, run_id = base["repo"], base["number"]
        url = f"https://github.com/{repo}/actions/runs/{run_id}"
        snapshot: dict[str, Any] | None = None
        etags: dict[str, str] = {}
        result: str | None = None
        try:
            status, etag, run = self.fetch(f"/repos/{repo}/actions/runs/{run_id}", base["etags"].get("run"))
        except GitHubError as e:
            if e.code != 404:
                raise
            result = f"run {run_id} not found or inaccessible"
        else:
            if status == 304:
                snapshot, etags = base["snapshot"], base["etags"]
            elif run["id"] != run_id:
                raise GitHubError(f"unexpected workflow run ID for {url}")
            elif run["status"] != "completed" or not run.get("conclusion"):
                snapshot, etags = {"status": run["status"]}, ({"run": etag} if etag else {})
            else:
                result = (f"{run.get('name') or 'Workflow'} run {run_id}: {run['conclusion']} "
                          f"({run.get('head_branch') or 'detached'} @ {run['head_sha'][:8]})")
        sent: list[dict[str, Any]] = []
        for w in ws:
            try:
                if result is not None:
                    sent.extend(self._deliver_run(w, result, url))
                elif snapshot is not None and (w["snapshot"], w["etags"]) != (snapshot, etags):
                    self.store.save_github_watch(kind="run", watch_id=w["id"], snapshot=snapshot, etags=etags)
            except (StoreBusy, StoreUnavailable):
                raise
            except Exception as e:  # one watch's trouble must not stop the others
                err = f"{repo}#{run_id} ({w['agent_disp']}): {type(e).__name__}: {e}"
                errors.append(err)
                if errors_by_topic is not None and w.get("topic"):
                    topic = str(w["topic"])
                    errors_by_topic.setdefault(topic, []).append(err)
                    if error_kinds_by_topic is not None:
                        error_kinds_by_topic.setdefault(topic, set()).add("run")
        return sent

    def _deliver_run(self, w: dict[str, Any], result: str, url: str) -> list[dict[str, Any]]:
        """Mail watch `w` the run's end; the mail removes the watch (once: a stale claim cannot deliver twice)."""
        to = self.store.route_recipients(topic=w["topic"], agents=[w["agent_disp"]])["to"]
        if not to:
            raise GitHubError(f"no recipient for {w['agent_disp']} in {w['topic']}")
        mail = self.store.send_message(topic=w["topic"], sender=SENDER, to=to, kind="github",
                                       subject=result, body=f"{result}\n{url}", run_watch_id=w["id"])
        return [mail] if mail else []

    def quota(self) -> tuple[int, float] | None:
        """(calls left, reset) of the token's REST quota while it is below the floor and resets
        later; None otherwise (also before the first response)."""
        rate = self.rate()
        if rate is None:
            return None
        remaining, reset = rate
        return rate if remaining < self.quota_floor and reset > self.clock() else None

    def interval_now(self) -> float | None:
        """Seconds between polls of a watch now; None: paused until the quota resets. Below the
        floor the interval grows as the calls left shrink (`interval * floor / left`), never
        past the reset, after which the full quota is back."""
        low = self.quota()
        if low is None:
            return self.interval_s
        remaining, reset = low
        if remaining <= 0:
            return None
        stretched = self.interval_s * self.quota_floor / remaining
        return max(self.interval_s, min(stretched, reset - self.clock()))

    def poll(self) -> PollResult:
        """Poll due PR and workflow run watches, attributing errors and polled topics per team."""
        result = PollResult()
        self._report()
        if self.credentials_error:
            return result
        interval = self.interval_now()
        if interval is None:
            return result
        # A watch due within half a monitor check counts as due now; otherwise timing jitter
        # would often push it to the next check and double the interval.
        due_s = max(0.0, interval - self.check_interval_s / 2)
        for kind in ("pr", "run"):
            # The store claims every watch of a due pull request or run together.
            groups: dict[tuple[str, int], list[dict[str, Any]]] = {}
            for w in self.store.claim_github_watches(kind=kind, interval_s=due_s):
                groups.setdefault((w["repo"], w["number"]), []).append(w)
            for (repo, number), ws in groups.items():
                if self.interval_now() is None:
                    return result  # the quota ran out: the rest waits for the reset
                topics = list(dict.fromkeys(str(w["topic"]) for w in ws if w.get("topic")))
                result.polled_topics.update(topics)
                self.client.serving = f"{kind} {repo}#{number} " + ",".join(w["agent_disp"] for w in ws)
                self.client.watch_ids = [w["id"] for w in ws]
                try:
                    poll = self._poll_pr if kind == "pr" else self._poll_runs
                    result.sent.extend(poll(ws, result.errors, result.errors_by_topic, result.error_kinds_by_topic))
                except (StoreBusy, StoreUnavailable):
                    raise
                except Exception as e:  # one pull request's trouble must not stop the others
                    err = f"{repo}#{number}: {type(e).__name__}: {e}"
                    result.errors.append(err)
                    for topic in topics:
                        result.errors_by_topic.setdefault(topic, []).append(err)
                        result.error_kinds_by_topic.setdefault(topic, set()).add(kind)
                finally:
                    self.client.serving, self.client.watch_ids = "", []
        return result

    def poll_once(self) -> tuple[list[dict[str, Any]], list[str]]:
        """(messages sent, errors). Errors leave the watch to the next interval."""
        result = self.poll()
        return result.sent, result.errors


def require_poller(store: LocalStore | RemoteStore, *, kind: str = "pr") -> None:
    """Raise ServiceUnavailable unless a running `dasteam monitor` can poll GitHub."""
    services = store.current_services(prefix="github:")
    if kind == "run" and not any(svc.get("run_watches") for svc in services):
        raise ServiceUnavailable("no monitor supports GitHub Actions run watches; start or restart the updated monitor. No watch was added")
    if kind == "run":
        services = [svc for svc in services if svc.get("run_watches")]
    if any(svc.get("credentials") for svc in services):
        return
    if services:
        svc = services[0]
        raise ServiceUnavailable(
            f"the `dasteam monitor` on {svc.get('host')} (pid {svc.get('pid')}) cannot poll GitHub "
            f"({svc.get('error')} on that host; restart the monitor after logging in). No watch was added"
        )
    raise ServiceUnavailable(
        "no `dasteam monitor` is polling GitHub pull requests, so a watch would never fire. Start one "
        "where `gh` is logged in (`dasteam up serve`) or ask the operator to. No watch was added"
    )
