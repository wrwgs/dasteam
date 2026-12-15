"""What `dasteam top` shows, gathered once as plain JSON-serializable data.

The terminal view (`top.py`) lays it out to the terminal size; the web view (`web.py`) sends
it to the browser. Neither gathers anything itself, so the two cannot drift apart.
"""

from __future__ import annotations

from dataclasses import asdict
from typing import Any

from ..config import DasteamConfig
from ..daemon.github import pr_display_state, pr_url
from ..msg.service import capacity_text, down_tag, format_message_headline, stale_status_minutes
from ..platform.metrics import DiskSpace, HostMetrics, HostSampler
from ..queue import blocked
from ..queue.eventlog import shadow_log_path
from ..queue.scheduler import LOCAL_HOST, PRIO_RANK, effective_prio
from ..queue.model_status import panel
from ..queue.shadow import ShadowScore
from ..queue.train_status import StatusReader, status_path
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import fmt_ts, now_ts

# Message bodies longer than this are cut in a snapshot; the web view fetches the rest.
# A job is shown without its manifest, and its shards with these fields only.
SHARD_FIELDS = ("shard_id", "state", "attempts", "exit_code", "peak_gib", "cpu_s", "started_at", "ended_at", "blocked_why",
                "attempt_host", "instance_of", "tree")
REMOTE_HOST_PREFIX = "worker:"
BODY_PREVIEW = 600


def _shard_worker(sh: dict[str, Any]) -> str | None:
    host = str(sh.get("attempt_host") or "")
    return host[len(REMOTE_HOST_PREFIX) :] if host.startswith(REMOTE_HOST_PREFIX) else None


# Roster order within a team: by role, then by name (a stable list, not by last activity).
ROLE_ORDER = ("architect", "manager", "developer", "reviewer", "operator", "member")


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


# The shadow log's scores and the trainer's status of each queue, kept between snapshots of a
# long-running view (the dashboard, `dasteam top`) so a refresh reads only what was appended to
# the log (see `ShadowScore`) and the status file only when it changed (`StatusReader`).
_SCORES: dict[str, ShadowScore] = {}
_STATUS: dict[str, StatusReader] = {}


def model_status(config: DasteamConfig, queue_name: str, model: dict[str, Any], now: float) -> dict[str, Any]:
    """The predictor's info `model` (from the dispatcher's last tick) with the model's accuracy
    from the queue's shadow log (`accuracy`: `shadow.summarize`, None while it has scored nothing
    in the last day; `hourly`: `shadow.hourly`), the trainer's status file (`training`, None
    without one) and the panel in plain words (`panel`: `model_status.panel`)."""
    path = shadow_log_path(config.logs_dir, queue_name)
    score = _SCORES.get(str(path))
    if score is None:
        score = _SCORES[str(path)] = ShadowScore(path)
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
    """Used memory without reclaimable slab: total minus headroom minus slab (see `_mem_tag`)."""
    return max(0.0, m.mem_total_gib - m.mem_headroom_gib - (m.mem_slab_gib or 0.0))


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
    `mail_as` adds `mail`: the messages that name sent or received, in any team, and fills
    `questions` (`owner_questions`): the open questions asked of that name, in any team."""
    m = sampler.sample(0.0)
    now = now_ts()
    jobs = store.list_jobs(queue_name=queue_name, active_only=True, limit=job_limit)
    roster = store.who(topic=topics[0] if topics and len(topics) == 1 else None, include_all=include_all)
    alerts = store.list_alerts(open_only=True, limit=alert_limit, topics=topics, include_dismissed=False)
    msgs = store.recent_messages(topics=topics, limit=msg_limit)
    slugs = {t.lower() for t in topics} if topics else None
    watches = [pw for pw in store.list_pr_watches() if slugs is None or pw["topic"] in slugs]

    # Live per-job CPU (measured, in cores, by host), memory, and the hosts' capacity (the local
    # host first, then the remote workers) from the dispatchers' last ticks.
    job_cpu: dict[str, dict[str, float]] = {}
    local_names: dict[str, str] = {}
    job_mem: dict[str, float] = {}
    services_gib = 0.0
    local_shards_gib: float | None = None
    workers: list[dict[str, Any]] = []
    delivered: dict[str, Any] | None = None
    model: dict[str, Any] | None = None
    qnames = {str(j.get("queue") or "default") for j in jobs}
    qnames.add(queue_name or "default")
    for qn in sorted(qnames):
        try:
            lt = store.get_queue_meta(queue_name=qn, key="last_tick") or {}
            for jid, by_host in (lt.get("job_cpu_by_host") or {}).items():
                acc = job_cpu.setdefault(str(jid), {})
                for host, c in by_host.items():
                    acc[str(host)] = acc.get(str(host), 0.0) + float(c)
            for jid, g in (lt.get("job_mem_gib") or {}).items():
                job_mem[str(jid)] = float(g)
            if "local_shards_mem_gib" in lt:
                local_shards_gib = (local_shards_gib or 0.0) + float(lt["local_shards_mem_gib"])
            services_gib += sum(float(g) for g in (lt.get("services_mem_gib") or {}).values())
            local = lt.get("local")
            if isinstance(local, dict) and local.get("name"):
                local_names[qn] = str(local["name"])
                workers.append(_backpressure_glyph({**local, "name": str(local["name"]), "queue": qn, "local": True}))
            for wname, wst in sorted((lt.get("workers") or {}).items()):
                if isinstance(wst, dict):
                    workers.append(_backpressure_glyph({"name": str(wname), "queue": qn, **wst, "local": False}))
            delivered = _add_delivered(delivered, lt, now)
            if qn == (queue_name or "default") and isinstance(lt.get("model"), dict):
                model = dict(lt["model"])
        except Exception:
            pass
    if model is not None:
        model = model_status(config, queue_name or "default", model, now)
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
        local_run = 0
        for s in run_s:
            wn = _shard_worker(s)
            if wn:
                j_workers[wn] = j_workers.get(wn, 0) + 1
            else:
                local_run += 1
        kinds = {str(sp.get("id")): sp.get("kind") or "task" for sp in ((j.get("manifest") or {}).get("shards") or [])}
        ranked.append({
            **{k: v for k, v in j.items() if k != "manifest"},
            "shards": [{**{k: s.get(k) for k in SHARD_FIELDS}, "worker": _shard_worker(s),
                        "kind": kinds.get(str(s.get("instance_of") or s.get("shard_id")), "task")} for s in j["shards"]],
            "cpu_cores": cpu_cores, "cpu_by_host": cpu_by_host, "mem_gib": mem, "running": len(run_s),
            # The class it runs in (a high job awaiting approval runs as medium), and whether it
            # holds its host (its approval is then the exclusive one).
            "eff_prio": effective_prio(j),
            "exclusive": any((sp.get("pools") or {}).get("exclusive", 0) > 0
                             for sp in ((j.get("manifest") or {}).get("shards") or [])),
            "local_running": local_run,
            # What the dashboard calls the local host (None before its dispatcher reports one).
            "local_name": local_names.get(str(j.get("queue") or "default")),
            # The host the job is placed on (`jobs.host`), the dispatcher's by its name
            "placed_on": (local_names.get(str(j.get("queue") or "default")) or config.queue_local_name)
            if j.get("host") == LOCAL_HOST else j.get("host"),
            "workers": j_workers,
            "done": sum(1 for s in j["shards"] if s["state"] == "done"),
            "ready": sum(1 for s in j["shards"] if s["state"] == "ready"),
            "waits": [{"why": r, "glyph": blocked.describe(r)[0], "words": blocked.describe(r)[1]}
                      for r in blocked.job_reasons(j["shards"])],
        })
    ranked.sort(key=job_order)

    # Teams that still have a member who has not left or retired: a finished team's tasks and
    # alerts stay in the store but are not shown.
    live = {t for r in roster if r.get("state") not in ("done", "retired") for t in (r.get("topics") or [])}

    used = mem_used_gib(m)
    shards_gib = local_shards_gib if local_shards_gib is not None else sum(job_mem.values())
    mem = None
    if job_mem or services_gib or local_gib or local_shards_gib:
        mem = {"shards": shards_gib, "services": services_gib, "local": local_gib,
               "rest": max(0.0, used - shards_gib - services_gib - local_gib)}

    disk = DiskSpace.sample(config.home)
    snap: dict[str, Any] = {
        "t": now,
        "host": {**asdict(m), "mem_used_gib": used,
                 "disk_free_bytes": disk.free if disk else None, "disk_total_bytes": disk.total if disk else None,
                 "disk_summary": disk.summary() if disk else None},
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
                    "capacity": capacity_text(r)}
                   for r in order_roster(roster)],
        "alerts": [a for a in alerts if not a.get("topic") or a["topic"] in live],
        "messages": shape_messages(msgs, config, bodies=bodies),
    }
    if mail_as:
        snap["mail"] = {"as": mail_as, "messages": shape_messages(store.mail_of(agent=mail_as, limit=msg_limit),
                                                                  config, bodies=True)}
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
