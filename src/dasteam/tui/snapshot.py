# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""What `dasteam top` shows, gathered once as plain JSON-serializable data.

The terminal view (`top.py`) lays it out to the terminal size; the web view (`web.py`) sends
it to the browser. Neither gathers anything itself, so the two cannot drift apart.
"""

from __future__ import annotations

from collections import deque
from dataclasses import asdict
from typing import Any

from ..config import DasteamConfig
from ..daemon.github import pr_display_state, pr_url
from ..machine_names import MachineNames, display_names
from ..managed.sessions import published_sessions
from ..managed.tokens import token_rows
from ..msg.service import capacity_text, down_tag, format_message_headline, stale_status_minutes
from ..offers import count_running_by_offer, find_offer_key
from ..platform.metrics import DiskSpace, HostMetrics, HostSampler, machine_metric_fields
from ..prices import _model_id
from ..queue import blocked
from ..queue.eventlog import outcome_log_path
from ..queue.scheduler import PRIO_RANK, effective_prio
from ..queue.model_status import panel
from ..queue.outcomes import OutcomeScore
from ..queue.train_status import StatusReader, status_path
from ..queue.worker import WORKER_STALE_S
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import fmt_ts, now_ts

# Message bodies longer than this are cut in a snapshot; the web view fetches the rest.
# A job is shown without its manifest, and its shards with these fields only.
SHARD_FIELDS = ("shard_id", "state", "attempts", "exit_code", "peak_gib", "cpu_s", "started_at", "ended_at", "blocked_why",
                "attempt_host", "instance_of", "tree")
REMOTE_HOST_PREFIX = "worker:"
BODY_PREVIEW = 600


_OLD_DAEMON_SAID: set[str] = set()  # the stores whose daemon has no machine names, said once each


def _pin(job: dict[str, Any], names: MachineNames) -> dict[str, Any] | None:
    """The job's pin (`{"host", "reason"}`) with the host by its current name (`machine_at` at
    the job's creation, like the worker label; the stored pin stays as written); None without one."""
    pin = (job.get("manifest") or {}).get("pin")
    if not pin:
        return None
    return {**pin, "host": names.machine_at(str(pin["host"]), float(job["created_at"]))}


def _shard_worker(sh: dict[str, Any], names: MachineNames) -> str | None:
    """The machine of a shard's latest attempt by its current name (`machine_at` at the attempt's
    start), None without a worker."""
    host = str(sh.get("attempt_host") or "")
    if not host.startswith(REMOTE_HOST_PREFIX):
        return None
    return names.machine_at(host[len(REMOTE_HOST_PREFIX) :], float(sh.get("started_at") or 0.0))


# Roster order within a team: by role, then by name (a stable list, not by last activity).
ROLE_ORDER = ("architect", "manager", "developer", "reviewer", "operator", "member")


# Roster states that represent a live session now (from `store.who()`).
ACTIVE_STATES = ("listening", "alive")


def _sorted_counts(counts: dict[str, int]) -> list[dict[str, Any]]:
    return [{"model": m, "count": n} for m, n in sorted(counts.items(), key=lambda kv: (-kv[1], kv[0]))]


def _model_counts_with_offers(
    counts: dict[str, int],
    member_counts: dict[str, int],
    members: list[tuple[str, dict[str, int]]],
    subs_by_parent: dict[str, list[str | None]],
) -> list[dict[str, Any]]:
    allowed_by_key: dict[str, int] = {}
    used_by_key: dict[str, int] = {}
    for m_key, offers in members:
        pos = {k: int(v) for k, v in offers.items() if not isinstance(v, bool) and int(v) > 0}
        if not pos:
            continue
        used = count_running_by_offer(pos, subs_by_parent.get(m_key, ()))
        for k, cap in pos.items():
            allowed_by_key[k] = allowed_by_key.get(k, 0) + cap
            used_by_key[k] = used_by_key.get(k, 0) + used.get(k, 0)
    if not allowed_by_key:
        return _sorted_counts(counts)
    matched: set[str] = set()
    rows: list[dict[str, Any]] = []
    for m, n in counts.items():
        k = find_offer_key(allowed_by_key, m)
        if k is not None:
            matched.add(k)
            rows.append({
                "model": m,
                "count": n,
                "members": member_counts.get(m, 0),
                "subagents": used_by_key.get(k, 0),
                "allowed": allowed_by_key[k],
            })
        else:
            rows.append({"model": m, "count": n})
    for k, cap in allowed_by_key.items():
        if k not in matched:
            rows.append({
                "model": k,
                "count": 0,
                "members": 0,
                "subagents": used_by_key.get(k, 0),
                "allowed": cap,
            })
    rows.sort(key=lambda r: (-r["count"], r["model"]))
    return rows


def active_model_counts(roster: list[dict[str, Any]], topics: set[str] | None = None) -> dict[str, Any]:
    """Counts of currently active members and sub-agents per model (without effort suffix),
    in total and per team (`topics`: lowercase topic slugs to include, or None for all).

    Active = `state in ("listening", "alive")` from `store.who()` (a live listener heartbeat,
    or a heartbeat within `who_stale_s`, or a queued/running queue job). Silent, done, and
    retired sessions are excluded. Model names are normalized via `prices._model_id`; missing
    models are counted as `"unknown"`. Models covered by a shown active member's sub-agent
    allowance (`offers`) also carry `members`, `subagents`, and `allowed` (using `offers.py`
    matching); an allowance key with no active model still gets a row with `count: 0`.
    """
    total: dict[str, int] = {}
    total_members: dict[str, int] = {}
    by_team: dict[str, dict[str, int]] = {}
    by_team_members: dict[str, dict[str, int]] = {}
    members_total: list[tuple[str, dict[str, int]]] = []
    members_by_team: dict[str, list[tuple[str, dict[str, int]]]] = {}
    subs_total: dict[str, list[str | None]] = {}
    subs_by_team: dict[str, dict[str, list[str | None]]] = {}
    for r in roster:
        if r.get("state") not in ACTIVE_STATES:
            continue
        raw_model = str(r.get("model") or "").strip()
        model = _model_id(raw_model) if raw_model and raw_model != "?" else "unknown"
        if not model:
            model = "unknown"
        r_topics = [t for t in dict.fromkeys(str(t).lower() for t in (r.get("topics") or []) if t)
                    if topics is None or t in topics]
        if topics is not None and not r_topics:
            continue
        total[model] = total.get(model, 0) + 1
        parent = str(r.get("parent") or "").strip().lower()
        if parent:
            subs_total.setdefault(parent, []).append(r.get("model"))
        else:
            total_members[model] = total_members.get(model, 0) + 1
            offers = r.get("offers")
            if isinstance(offers, dict) and offers:
                m_key = str(r.get("agent_key") or r.get("agent") or "").strip().lower()
                members_total.append((m_key, offers))
        for t in r_topics:
            tc = by_team.setdefault(t, {})
            tc[model] = tc.get(model, 0) + 1
            if parent:
                subs_by_team.setdefault(t, {}).setdefault(parent, []).append(r.get("model"))
            else:
                tm = by_team_members.setdefault(t, {})
                tm[model] = tm.get(model, 0) + 1
                offers = r.get("offers")
                if isinstance(offers, dict) and offers:
                    m_key = str(r.get("agent_key") or r.get("agent") or "").strip().lower()
                    members_by_team.setdefault(t, []).append((m_key, offers))
    return {
        "total": _model_counts_with_offers(total, total_members, members_total, subs_total),
        "by_team": {
            t: _model_counts_with_offers(
                by_team[t],
                by_team_members.get(t, {}),
                members_by_team.get(t, []),
                subs_by_team.get(t, {}),
            )
            for t in sorted(by_team)
        },
    }


def order_roster(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Members grouped by team (their first topic), then by role (`ROLE_ORDER`) and name, each
    followed by its sub-agents by name; sub-agents whose parent is not listed come last."""
    rank = {r: i for i, r in enumerate(ROLE_ORDER)}

    def key(r: dict[str, Any]) -> tuple[str, int, str]:
        return ((r.get("topics") or [""])[0], rank.get(str(r.get("role") or "member"), len(rank)), str(r["agent"]).lower())

    tops = sorted((r for r in rows if not r.get("parent")), key=key)
    subs = sorted((r for r in rows if r.get("parent")), key=lambda r: str(r["agent"]).lower())
    keys = {r["agent_key"] for r in tops}
    out: list[dict[str, Any]] = []
    for t in tops:
        out.append(t)
        out.extend(s for s in subs if s["parent"] == t["agent_key"])
    out.extend(s for s in subs if s["parent"] not in keys)
    return out


def job_order(job: dict[str, Any]) -> tuple[bool, int, float, str]:
    """The order of the snapshot's jobs (the web page and `top` show them in it):
    (not running, effective priority rank, created_at, id). Running jobs (any shard running)
    come before waiting ones; within each, high before medium before low by `effective_prio`
    (a high job awaiting or denied an architect's approval counts as medium), then the oldest
    first, then the id. Nothing measured (CPU, memory) is in the key: a row moves only when a
    job starts or stops running, its effective priority changes (an approval), or a job is
    submitted or ends."""
    return (not job["running"], PRIO_RANK.get(job["eff_prio"], PRIO_RANK["medium"]),
            float(job["created_at"]), str(job["id"]))


def _add_delivered(acc: dict[str, Any] | None, last_tick: dict[str, Any], now: float) -> dict[str, Any] | None:
    """Add a queue's delivered work over its trailing window (from its dispatcher's last tick) to
    `acc`: `rated_s`, `unrated_s` and `window_s` (None when the queues' windows differ). A last
    tick older than its window delivered nothing in the window that ends now."""
    d = last_tick.get("delivered")
    if not isinstance(d, dict) or now - float(last_tick.get("t") or 0.0) > float(d.get("window_s") or 0.0):
        return acc
    rated, unrated, window_s = float(d.get("rated_s") or 0.0), float(d.get("unrated_s") or 0.0), d.get("window_s")
    if acc is None:
        return {"window_s": window_s, "rated_s": rated, "unrated_s": unrated}
    return {"window_s": acc["window_s"] if acc["window_s"] == window_s else None,
            "rated_s": acc["rated_s"] + rated, "unrated_s": acc["unrated_s"] + unrated}


# The outcome log's scores and the trainer's status of each queue, kept between snapshots of a
# long-running view (the dashboard, `dasteam top`) so a refresh reads only what was appended to
# the log (see `OutcomeScore`) and the status file only when it changed (`StatusReader`).
_SCORES: dict[str, OutcomeScore] = {}
_STATUS: dict[str, StatusReader] = {}


def model_status(config: DasteamConfig, queue_name: str, model: dict[str, Any], now: float,
                 names: MachineNames) -> dict[str, Any]:
    """The predictor's info `model` (from the dispatcher's last tick) with the model's accuracy
    from the queue's outcome log (`accuracy`: `outcomes.summarize`, None while it has scored nothing
    in the last day; `hourly`: `outcomes.hourly`), the trainer's status file (`training`, None
    without one) and the panel in plain words (`panel`: `model_status.panel`); the log's machines
    read through the machine names `names` (a change of them reads the log again)."""
    path = outcome_log_path(config.logs_dir, queue_name)
    score = _SCORES.get(str(path))
    if score is None or score.names != names:
        score = _SCORES[str(path)] = OutcomeScore(path, names)
    spath = status_path(config.home, queue_name)
    reader = _STATUS.get(str(spath))
    if reader is None:
        reader = _STATUS[str(spath)] = StatusReader(spath)
    training = reader()
    summary = score.summary(now, born=(training or {}).get("born"))
    out = {**model, "accuracy": summary if any(summary.values()) else None, "hourly": score.hourly(),
           "training": training}
    out["panel"] = panel(model, summary, score.hourly(), training, score.live_since(), now, config.timezone)
    return out


def mem_used_gib(m: HostMetrics) -> float:
    """Used memory without reclaimable slab, through the shared worker/host publication builder."""
    return machine_metric_fields(m, None)["mem_used_gib"]


def pr_children(prs: dict[int, dict[str, Any] | None]) -> dict[int, list[int]]:
    """For each watched PR, the watched PRs stacked on it (merging into its head branch), lowest first."""
    by_head: dict[str, int] = {}
    for n in sorted(prs):
        head = ((prs[n] or {}).get("pr") or {}).get("head_ref")
        if head:
            by_head.setdefault(head, n)
    children: dict[int, list[int]] = {}
    for n in sorted(prs):
        pr = (prs[n] or {}).get("pr") or {}
        p = by_head.get(pr.get("base")) if pr.get("stacked") else None
        if p is not None and p != n:
            children.setdefault(p, []).append(n)
    return children


def pr_stacks(prs: dict[int, dict[str, Any] | None]) -> list[list[int]]:
    """Watched PRs of one repository as stack chains, bottom first: a stacked PR follows the
    watched PR whose head branch it merges into. Of several PRs stacked on one, the lowest
    continues the chain and the others start their own. Chains are ordered by their first PR."""
    children = pr_children(prs)
    has_parent = {k for kids in children.values() for k in kids}
    chains: list[list[int]] = []
    placed: set[int] = set()
    starts = sorted(n for n in prs if n not in has_parent)
    while len(placed) < len(prs):
        if not starts:  # a cycle (branches renamed meanwhile): break it at its lowest PR
            starts = [min(n for n in prs if n not in placed)]
        chain, n = [], starts.pop(0)
        while n is not None and n not in placed:
            chain.append(n)
            placed.add(n)
            kids = [k for k in children.get(n, []) if k not in placed]
            starts = sorted(starts + kids[1:])
            n = kids[0] if kids else None
        if chain:
            chains.append(chain)
    return sorted(chains, key=lambda c: c[0])


def parse_pr_links(value: Any) -> str | dict[str, str] | None:
    providers = ("github", "graphite")
    if isinstance(value, str) and value.lower() in providers:
        return value.lower()
    if isinstance(value, dict) and all(isinstance(v, str) and v.lower() in providers for v in value.values()):
        return {k.lower(): v.lower() for k, v in value.items()}
    return None


def pr_groups(watches: list[dict[str, Any]], pr_links: str | dict[str, str] = "github") -> list[dict[str, Any]]:
    """Watched PRs by repository (`label`: without the owner unless that is ambiguous), each as
    stack chains of `{number, url, state, title, agents, topics}` (for one line of text; `topics`
    are the teams watching the PR) and as `trees`
    (each PR with the PRs stacked on it as `children`). A PR's state comes from its most
    recently polled watch; `stacked` stays only on a PR whose base is not watched (in a chain:
    on its first PR)."""
    latest: dict[tuple[str, int], dict[str, Any]] = {}
    agents: dict[tuple[str, int], set[str]] = {}
    teams: dict[tuple[str, int], set[str]] = {}
    for pw in watches:
        key = (pw["repo"], pw["number"])
        teams.setdefault(key, set()).add(str(pw.get("topic") or ""))
        agents.setdefault(key, set()).add(str(pw.get("agent_disp") or pw.get("agent") or ""))
        if key not in latest or pw.get("polled_at", 0) > latest[key].get("polled_at", 0):
            latest[key] = pw
    by_repo: dict[str, dict[int, dict[str, Any] | None]] = {}
    for (repo, number), pw in latest.items():
        by_repo.setdefault(repo, {})[number] = pw.get("snapshot")
    names = [r.split("/", 1)[1] for r in by_repo]
    groups: list[dict[str, Any]] = []
    pr_links = parse_pr_links(pr_links) or "github"
    for repo in sorted(by_repo):
        short = repo.split("/", 1)[1]
        provider = pr_links.get(repo.lower(), pr_links.get(short.lower())) if isinstance(pr_links, dict) else pr_links
        use_graphite = provider == "graphite"
        chains = []
        for chain in pr_stacks(by_repo[repo]):
            items = []
            for i, n in enumerate(chain):
                snap = by_repo[repo][n]
                state = pr_display_state(snap)
                if state and i > 0:
                    state = {**state, "stacked": False}
                items.append({
                    "number": n,
                    "url": f"https://app.graphite.com/github/pr/{repo}/{n}" if use_graphite else pr_url(repo, n),
                    "state": state,
                    "title": str(((snap or {}).get("pr") or {}).get("title") or ""),
                    "agents": sorted(a for a in agents[(repo, n)] if a),
                    "topics": sorted(t for t in teams[(repo, n)] if t),
                })
            chains.append(items)
        children = pr_children(by_repo[repo])
        stacked_on = {k for kids in children.values() for k in kids}
        info = {pr["number"]: pr for chain in chains for pr in chain}

        def tree(n: int, seen: frozenset[int]) -> dict[str, Any]:
            pr = dict(info[n])
            if n in stacked_on and pr["state"]:
                pr["state"] = {**pr["state"], "stacked": False}
            pr["children"] = [tree(k, seen | {n}) for k in children.get(n, []) if k not in seen]
            return pr

        roots = sorted(n for n in by_repo[repo] if n not in stacked_on) or sorted(by_repo[repo])[:1]
        groups.append({"repo": repo, "label": short if names.count(short) == 1 else repo, "chains": chains,
                       "trees": [tree(n, frozenset()) for n in roots]})
    return groups


def _backpressure_glyph(host: dict[str, Any]) -> dict[str, Any]:
    """A host's backpressure with its glyph and words from the blocked-reason table (`blocked.BLOCKED`),
    for the page to show the glyph; a reason outside the table keeps its name only."""
    bp = host.get("backpressure")
    if bp in blocked.BLOCKED:
        host["backpressure_glyph"], host["backpressure_words"] = blocked.BLOCKED[bp]
    return host


# A remote worker whose heartbeats stopped keeps its chip (marked offline) this long after its last
# one, so its card still opens; the load series of the cards cover the same hour.
OFFLINE_SHOWN_S = 3600.0
# What an offline machine's card keeps: what does not change between heartbeats. Its last live
# values (CPU, memory, shards, backpressure) would read as current, so they go.
OFFLINE_KEYS = ("name", "queue", "host", "containment", "cores_effective", "capabilities")


def worker_states(store: LocalStore | RemoteStore, queue_name: str) -> dict[str, tuple[dict[str, Any], float]]:
    """Each remote worker's last heartbeat (`worker:<name>:state`) with the time it was written."""
    out: dict[str, tuple[dict[str, Any], float]] = {}
    for row in store.list_queue_meta(queue_name, prefix="worker:"):
        parts = str(row.get("key") or "").split(":")
        val = row.get("value")
        if len(parts) == 3 and parts[2] == "state" and isinstance(val, dict):
            out[parts[1]] = (val, float(row.get("updated_at") or val.get("t") or 0.0))
    return out


def _offline(entry: dict[str, Any], seen_t: float | None) -> dict[str, Any]:
    return {**{k: entry[k] for k in OFFLINE_KEYS if entry.get(k) is not None}, "online": False, "seen_t": seen_t}


def remote_machines(lt: dict[str, Any], states: dict[str, tuple[dict[str, Any], float]], queue_name: str,
                    now: float) -> list[dict[str, Any]]:
    """The remote workers' chip and card data, by name: the dispatcher's summary of each worker it
    counts online (`last_tick.workers`) with what the worker's own last heartbeat (`states`) adds:
    its host name, its machine, cores, swap, throttling, its shards' memory and its free memory (headroom), the
    capabilities it lacks and why, and the heartbeat's time. A worker whose heartbeat is older
    than `WORKER_STALE_S`, or that the dispatcher does not list, is offline (`_offline`); it is
    left out `OFFLINE_SHOWN_S` after its last heartbeat, and one the dispatcher does not list yet
    (a fresh heartbeat) waits for its next tick."""
    out: list[dict[str, Any]] = []
    listed = {str(k): v for k, v in (lt.get("workers") or {}).items() if isinstance(v, dict)}
    for name in sorted(set(listed) | set(states)):
        state, seen_t = states.get(name, ({}, None))
        stale = seen_t is not None and now - seen_t > WORKER_STALE_S
        entry: dict[str, Any] = {"name": name, "queue": queue_name, **listed.get(name, {})}
        for k in ("host", "machine", "cores_effective", "cpu_busy_pct", "runq", "busy_cores",
              "mem_used_gib", "mem_total_gib", "mem_slab_gib", "mem_kernel_slab_gib", "disk_free_bytes", "disk_total_bytes", "disk_summary",
              "swap_out_mib_s",
              "throttled_cores", "queue_priv_gib", "mem_headroom_gib", "thermal", "fans"):
            if state.get(k) is not None:
                entry[k] = state[k]
        if entry.get("containment") is None and state.get("containment") is not None:
            entry["containment"] = state["containment"]
        if state.get("commit"):
            entry["commit"] = state["commit"]
        # Only publish pool counts, never the checkout source URL.
        co = state.get("checkouts")
        if isinstance(co, dict) and all(isinstance(co.get(k), int) for k in ("ready", "checkouts", "limit")):
            entry["checkouts"] = {k: co[k] for k in ("ready", "checkouts", "limit")}
        caps = state.get("capabilities")
        if name in listed and not stale:
            if isinstance(entry.get("capabilities"), list) and isinstance(caps, dict) and caps.get("absent"):
                entry["capabilities_absent"] = {str(k): str(v) for k, v in sorted(caps["absent"].items())}
            out.append({**_backpressure_glyph(entry), "online": True, "seen_t": seen_t})
        elif seen_t is not None and now - seen_t <= OFFLINE_SHOWN_S and (stale or name in listed):
            if entry.get("capabilities") is None and isinstance(caps, dict):
                entry["capabilities"] = sorted(str(c) for c in caps.get("has") or [])
            out.append(_offline(entry, seen_t))
    return out


def machine_jobs(machines: list[dict[str, Any]], jobs: list[dict[str, Any]],
                 states: dict[str, dict[str, tuple[dict[str, Any], float]]]) -> None:
    """Add to each online machine the jobs running on it (`jobs`, in the snapshot's job order):
    id, label, shards there, measured cores there (`cpu_by_host`, as the job rows) and memory, the
    worker's units' (its heartbeat, `states`). O(machines x jobs + units)."""
    worker_mem: dict[tuple[str, str], float] = {}  # (job, worker) -> GiB
    for m in machines:
        if m.get("online"):
            state = states.get(m["queue"], {}).get(m["name"], ({}, None))[0]
            for u in (state.get("units") or {}).values():
                if isinstance(u, dict) and u.get("alive", True) and u.get("job_id"):
                    jid, g = str(u["job_id"]), float(u.get("mem_gib") or 0.0)
                    worker_mem[(jid, m["name"])] = worker_mem.get((jid, m["name"]), 0.0) + g
    for m in machines:
        if not m.get("online"):
            continue
        rows = []
        for j in jobs:
            if str(j.get("queue_name") or "default") != m["queue"]:
                continue
            n = int((j.get("workers") or {}).get(m["name"], 0))
            mem = worker_mem.get((j["id"], m["name"])) if n else None
            if n:
                rows.append({"id": j["id"], "label": j.get("label"), "shards": n,
                             "cores": (j.get("cpu_by_host") or {}).get(m["name"]), "mem_gib": mem})
        m["jobs"] = rows


class MachineSeries:
    """The last hour of each machine's queue CPU (`cpu_meas`) and memory available, for the
    machine cards: a bounded ring buffer in the web process. A point is the mean of the snapshot
    samples in one step of `STEP_S` seconds; a machine keeps at most `SLOTS` points (an hour), and
    one without a sample for that long is dropped. Per snapshot the work is O(machines); when a
    step ends, the published series is rebuilt, O(machines x SLOTS), and it holds the same.
    Only ended steps are published, so the series changes once per step (the page receives a
    changed section only). Lost when the web process restarts: `since` says from when it holds."""

    STEP_S = 30.0
    SLOTS = 120

    def __init__(self, since: float) -> None:
        self.since = since
        self._open: dict[tuple[str, str], list[float]] = {}  # (queue, name) -> [step, cpu, n, mem, n, swap, n]
        self._ring: dict[tuple[str, str], deque[tuple[int, float | None, float | None]]] = {}
        self._out: dict[str, Any] = self._publish(int(since // self.STEP_S))

    def add(self, now: float, machines: list[dict[str, Any]]) -> dict[str, Any]:
        """Take one snapshot's samples of the online machines; the series as published."""
        step = int(now // self.STEP_S)
        for m in machines:
            if not m.get("online"):
                continue
            acc = self._open.setdefault((str(m["queue"]), str(m["name"])), [step, 0.0, 0, 0.0, 0, 0.0, 0])
            if acc[0] != step:
                self._close(acc, (str(m["queue"]), str(m["name"])))
                acc[:] = [step, 0.0, 0, 0.0, 0, 0.0, 0]
            for i, k in ((1, "cpu_meas"), (3, "mem_avail_gib"), (5, "swap_out_mib_s")):
                if m.get(k) is not None:
                    acc[i] += float(m[k])
                    acc[i + 1] += 1
        ended = [key for key, acc in self._open.items() if acc[0] != step]
        for key in ended:
            self._close(self._open.pop(key), key)
        if ended or step != self._out["step"]:
            self._out = self._publish(step)
        return self._out

    def _close(self, acc: list[float], key: tuple[str, str]) -> None:
        ring = self._ring.setdefault(key, deque(maxlen=self.SLOTS))
        ring.append((int(acc[0]), acc[1] / acc[2] if acc[2] else None, acc[3] / acc[4] if acc[4] else None,
                     acc[5] / acc[6] if acc[6] else None))

    def _publish(self, step: int) -> dict[str, Any]:
        """The ended steps of the last hour, oldest first, by queue and machine: `cpu`, `mem`, and
        `swap` from a machine's first kept step to the last ended one (`end_t`), None where it had no
        sample; at most `SLOTS` each."""
        first = step - self.SLOTS
        machines: dict[str, dict[str, Any]] = {}
        for key in list(self._ring):
            ring = self._ring[key]
            kept = [p for p in ring if p[0] >= first]
            if not kept:
                del self._ring[key]
                continue
            at = {p[0]: p for p in kept}
            steps = range(kept[0][0], step)
            machines.setdefault(key[0], {})[key[1]] = {
                "cpu": [None if s not in at or at[s][1] is None else round(at[s][1], 2) for s in steps],
                "mem": [None if s not in at or at[s][2] is None else round(at[s][2], 2) for s in steps],
                "swap": [None if s not in at or at[s][3] is None else round(at[s][3], 2) for s in steps],
            }
        return {"step": step, "step_s": self.STEP_S, "slots": self.SLOTS, "end_t": step * self.STEP_S,
                "since": self.since, "machines": machines}


def shape_messages(msgs: list[dict[str, Any]], config: DasteamConfig, *, bodies: bool) -> list[dict[str, Any]]:
    """Messages as the dashboard shows them: a headline and local time, the body cut at BODY_PREVIEW."""
    out_list = []
    for msg in msgs:
        out = {k: v for k, v in msg.items() if k != "body"}
        out["headline"] = format_message_headline(msg, config.timezone)
        out["time"] = fmt_ts(msg.get("created_at"), config.timezone, include_date=False)
        if bodies:
            body = str(msg.get("body") or "")
            out["body"] = body[:BODY_PREVIEW]
            out["body_cut"] = len(body) > BODY_PREVIEW
        out_list.append(out)
    return out_list


def collect(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    sampler: HostSampler,
    *,
    queue_name: str | None = None,
    topics: list[str] | None = None,
    include_all: bool = False,
    job_limit: int = 50,
    alert_limit: int = 50,
    msg_limit: int = 30,
    tasks: bool = False,
    bodies: bool = False,
    mail_as: str | None = None,
) -> dict[str, Any]:
    """One snapshot. Jobs come in `job_order` (running first, then priority, then age); messages oldest
    first; `tasks` adds the open tasks and `bodies` the message bodies (cut at BODY_PREVIEW);
    `mail_as` fills `questions` (`owner_questions`): the open questions asked of that name, in any
    team."""
    m = sampler.sample(0.0)
    now = now_ts()
    jobs = store.list_jobs(queue_name=queue_name, active_only=True, limit=job_limit)
    roster = store.who(topic=topics[0] if topics and len(topics) == 1 else None, include_all=include_all)
    alerts = store.list_alerts(open_only=True, limit=alert_limit, topics=topics, include_dismissed=False)
    msgs = store.recent_messages(topics=topics, limit=msg_limit)
    slugs = {t.lower() for t in topics} if topics else None
    watches = [pw for pw in store.list_pr_watches() if slugs is None or pw["topic"] in slugs]

    # Live per-job CPU (measured, in cores, by host), memory, and the workers' capacity, by name,
    # from the dispatchers' last ticks.
    job_cpu: dict[str, dict[str, float]] = {}
    job_mem: dict[str, float] = {}
    workers: list[dict[str, Any]] = []
    states: dict[str, dict[str, tuple[dict[str, Any], float]]] = {}  # queue -> worker -> last heartbeat
    delivered: dict[str, Any] | None = None
    model: dict[str, Any] | None = None
    qnames = {str(j.get("queue_name") or "default") for j in jobs}
    qnames.add(queue_name or "default")
    if queue_name is None:  # every configured queue: a machine of an idle one is shown too
        qnames.update(config.queues)
    for qn in sorted(qnames):
        try:
            lt = store.get_queue_meta(queue_name=qn, key="last_tick") or {}
            for jid, by_host in (lt.get("job_cpu_by_host") or {}).items():
                acc = job_cpu.setdefault(str(jid), {})
                for host, c in by_host.items():
                    acc[str(host)] = acc.get(str(host), 0.0) + float(c)
            for jid, g in (lt.get("job_mem_gib") or {}).items():
                job_mem[str(jid)] = float(g)
            states[qn] = worker_states(store, qn)
            workers.extend(remote_machines(lt, states[qn], qn, now))
            delivered = _add_delivered(delivered, lt, now)
            if qn == (queue_name or "default") and isinstance(lt.get("model"), dict):
                model = dict(lt["model"])
        except Exception:
            pass
    # This machine's services, as its worker measures them (`last_tick.workers`).
    services_gib = sum(sum(float(g) for g in (w.get("services_mem_gib") or {}).values())
                       for w in workers if w.get("online") and w.get("machine") == config.machine.name)
    names = display_names(store, "dasteam top", _OLD_DAEMON_SAID)
    if model is not None:
        model = model_status(config, queue_name or "default", model, now, names)
    # Local servers as reported by every container's guards (listeners and the dispatcher).
    try:
        local_gib = sum(
            float(g) for rep in store.current_services(prefix="local:") for g in (rep.get("local_mem_gib") or {}).values()
        )
    except Exception:
        local_gib = 0.0

    ranked: list[dict[str, Any]] = []
    for j in jobs:
        run_s = [s for s in j["shards"] if s["state"] == "running"]
        # Measured CPU by host, largest first; a job without running shards uses none.
        cpu_by_host = dict(sorted(job_cpu.get(j["id"], {}).items(), key=lambda hc: -hc[1])) if run_s else {}
        cpu_cores = sum(cpu_by_host.values())
        # Current memory from the dispatcher's last tick; the recorded peak until it reports.
        mem = job_mem.get(j["id"], sum(float(s.get("peak_gib") or 0.0) for s in run_s))
        j_workers: dict[str, int] = {}
        for s in run_s:
            wn = _shard_worker(s, names)
            if wn:
                j_workers[wn] = j_workers.get(wn, 0) + 1
        kinds = {str(sp.get("id")): sp.get("kind") or "task" for sp in ((j.get("manifest") or {}).get("shards") or [])}
        ranked.append({
            **{k: v for k, v in j.items() if k != "manifest"},
            "shards": [{**{k: s.get(k) for k in SHARD_FIELDS}, "worker": _shard_worker(s, names),
                        "kind": kinds.get(str(s.get("instance_of") or s.get("shard_id")), "task")} for s in j["shards"]],
            "cpu_cores": cpu_cores, "cpu_by_host": cpu_by_host, "mem_gib": mem, "running": len(run_s),
            # The class it runs in (a high job awaiting approval runs as medium), and whether it
            # holds its host (its approval is then the exclusive one).
            "eff_prio": effective_prio(j),
            "exclusive": any((sp.get("pools") or {}).get("exclusive", 0) > 0
                             for sp in ((j.get("manifest") or {}).get("shards") or [])),
            "workers": j_workers,
            # Its pin (`{"host", "reason"}`), None when it has none: the page marks it.
            "pin": _pin(j, names),
            "done": sum(1 for s in j["shards"] if s["state"] == "done"),
            "ready": sum(1 for s in j["shards"] if s["state"] == "ready"),
            "waits": [{"why": r, "label": blocked.label(r), "glyph": blocked.describe(r)[0], "words": blocked.describe(r)[1]}
                      for r in blocked.job_reasons(j["shards"])],
        })
    ranked.sort(key=job_order)
    machine_jobs(workers, ranked, states)

    # Teams that still have a member who has not left or retired: a finished team's tasks and
    # alerts stay in the store but are not shown.
    # Topics archived with `msg topic archive`: their mails stay in the feed and searchable, but the
    # page's team selector leaves them out.
    archived = sorted(t["name"] for t in store.list_topics(include_archived=True) if t.get("archived_at") is not None)
    live = {t for r in roster if r.get("state") not in ("done", "retired") for t in (r.get("topics") or [])}

    session_mem, _ = published_sessions(store)
    used = mem_used_gib(m)
    shards_gib = sum(job_mem.values())
    mem = None
    if job_mem or services_gib or local_gib:
        mem = {"shards": shards_gib, "services": services_gib, "local": local_gib,
               "rest": max(0.0, used - shards_gib - services_gib - local_gib)}

    disk = DiskSpace.sample(config.home)
    snap: dict[str, Any] = {
        "t": now,
        "host": {**asdict(m), **machine_metric_fields(m, disk), "machine_name": config.machine.name},
        "queue": {
            "name": queue_name,
            "running": sum(j["running"] for j in ranked),
            "ready": sum(j["ready"] for j in ranked),
            "mem": mem,
            "workers": workers,
            "delivered": delivered,
            "model": model,
        },
        "jobs": ranked,
        "prs": pr_groups(watches, config.web.get("pr_links", "github")),
        "roster": [{**r, "stale_min": stale_status_minutes(r, now), "down_text": down_tag(r, config.timezone).strip() or None,
                    "capacity": capacity_text(r),
                    # A managed member's session by its cgroup (`managed/sessions.py`), None without one.
                    "session_mem": next((session_mem[t, r["agent_key"]] for t in r.get("topics") or []
                                         if (t, r["agent_key"]) in session_mem), None)}
                   for r in order_roster(roster)],
        "alerts": [a for a in alerts if not a.get("topic") or a["topic"] in live],
        "archived_topics": archived,
        # The tokens the managed members spent and what they cost at list prices (`managed/tokens.py`).
        "tokens": [{**r, "model_id": _model_id(r["model"] or "")}  # the name `active_models` counts by
                   for r in token_rows(store, config.levels, config.prices, slugs)],
        # Active model instance counts (members + sub-agents with a live session), total and per team.
        "active_models": active_model_counts(roster, slugs),
        "messages": shape_messages(msgs, config, bodies=bodies),
    }
    if tasks:
        snap["tasks"] = [t for t in store.list_tasks(states=["backlog", "open"]) if t["topic"] in live]
    snap["questions"] = owner_questions(store, config, mail_as) if mail_as else []
    return snap


def owner_questions(store: LocalStore | RemoteStore, config: DasteamConfig, owner: str) -> list[dict[str, Any]]:
    """The open questions asked of `owner`, oldest first, as the dashboard shows them: each whole
    (a question is at most `inline_body_limit` bytes), with its state, its exchange (`thread`) and
    local times. Few are open, and the store selects them by state and their replies by thread,
    so this is O(open questions and their replies)."""
    keys = ("id", "topic", "asker", "asker_key", "subject", "text", "options", "task_id", "created_at", "state")
    return [{**{k: q[k] for k in keys}, "time": fmt_ts(q["created_at"], config.timezone, include_date=True),
             "thread": [{**e, "time": fmt_ts(e["created_at"], config.timezone, include_date=False)} for e in q["thread"]]}
            for q in store.owner_questions(to=owner)]


def host_metrics(snap: dict[str, Any]) -> HostMetrics:
    """The snapshot's host metrics as the dataclass the header formatting takes."""
    fields = {k: v for k, v in snap["host"].items() if k in HostMetrics.__dataclass_fields__}
    return HostMetrics(**fields)
