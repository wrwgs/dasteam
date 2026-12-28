# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Reusable deterministic multi-tick build-withdrawal churn replay harness.

Drives `dasteam.queue.scheduler.plan()` over multi-tick worker capacity timelines while
mirroring `Dispatcher._ask_builds`, `Dispatcher._withdraw_builds`, and (by default)
calling the real `Dispatcher._fetch_from`.

Designed to measure build-ask / withdrawal churn across both synthetic scenarios
(S1a, S1b, S2a, S2b, S3) and sanitized real-derived worker capacity traces
(`tests/build_churn_trace.json`) with and without live build/pack execution.

Run directly to print the benchmark table for the current checkout:
    PYTHONPATH=src python3 tests/build_churn_harness.py [--trace PATH]
"""

from __future__ import annotations

import argparse
import copy
import json
import math
import types
from pathlib import Path
from typing import Any, Callable

from dasteam.config import QueueConfig
from dasteam.queue import scheduler as default_scheduler
from dasteam.queue.dispatcher import Dispatcher

DEFAULT_TRACE_PATH = Path(__file__).resolve().with_name("build_churn_trace.json")


def make_spec(
    sid: str,
    *,
    kind: str = "task",
    after: list[str] | None = None,
    cores: int = 1,
    expected_s: float = 10.0,
    mem_gib: float = 0.5,
    bound_outputs: bool = False,
) -> dict[str, Any]:
    s: dict[str, Any] = {
        "id": sid,
        "kind": kind,
        "after": list(after or []),
        "cmd": ["true"],
        "cwd": "/ws",
        "cores": cores,
        "mem_gib": mem_gib,
        "mem_cap_gib": None,
        "expected_s": expected_s,
        "timeout_s": None,
        "long": None,
        "writes": [f"out/{sid}"] if kind == "build" else [],
        "requires": [],
        "pools": {},
        "idempotent": True,
        "key_exact": f"k:{sid}",
        "key_family": f"k:{sid}",
        "profile": f"p:{sid}",
        "workload": None,
    }
    if bound_outputs:
        s["bound_outputs"] = True
    return s


def make_job(
    jid: str,
    specs: list[dict[str, Any]],
    *,
    done_on: dict[str, str] | None = None,
    states: dict[str, str] | None = None,
    created_at: float = 900.0,
) -> dict[str, Any]:
    states = states or {}
    done_on = done_on or {}
    shards = []
    for sp in specs:
        sid = sp["id"]
        st = states.get(
            sid,
            "done" if sid in done_on else (
                "ready" if all(
                    states.get(d, "done" if d in done_on else "pending") == "done"
                    for d in sp.get("after") or []
                ) else "pending"
            ),
        )
        shards.append({
            "shard_id": sid,
            "state": st,
            "ready_at": created_at if st == "ready" else None,
            "started_at": None,
            "ended_at": created_at if st == "done" else None,
            "attempts": 0,
            "attempt_token": None,
            "attempt_host": None,
        })
    build_hosts = [
        {
            "build_id": bid,
            "host": host,
            "state": "done",
            "run": bid,
            "source": "tree1",
            "out_bytes": 5_000_000,
            "via": None,
        }
        for bid, host in done_on.items()
    ]
    return {
        "id": jid,
        "who": "alice",
        "team": "default",
        "prio": "medium",
        "state": "running",
        "created_at": created_at,
        "started_at": created_at,
        "manifest": {
            "workspace": "/ws",
            "source": {"project": "p", "commit": "c1", "tree": "tree1", "root": "/ws"},
            "shards": specs,
        },
        "shards": shards,
        "build_hosts": build_hosts,
        "tree_unusable": [],
    }


def make_history(sched: Any, durations: dict[str, float], now: float = 1000.0) -> Any:
    rows = []
    for k, wall_s in durations.items():
        for i in range(5):
            rows.append({
                "key_exact": k,
                "key_family": k,
                "anon_gib": 0.5,
                "mean_gib": 0.25,
                "mean_cores": 1.0,
                "wall_s": wall_s,
                "exit_code": 0,
                "recorded_at": now - 100.0 + i,
            })
    return sched.History(rows)


def make_running(
    sched: Any,
    host: str,
    count: int,
    *,
    ends_in_s: float | list[float],
    cores: float = 1.0,
    now: float = 1000.0,
    prefix: str = "bg",
) -> list[Any]:
    out = []
    for i in range(count):
        rem = ends_in_s[i] if isinstance(ends_in_s, list) else ends_in_s
        out.append(sched.RunningShardView(
            job_id=f"{prefix}-{host}",
            shard_id=f"{prefix}-{i}",
            who="bg",
            team="bg",
            prio="medium",
            writes=[],
            pools={},
            bound_gib=0.5,
            typical_gib=0.5,
            mean_gib=0.25,
            mem_gib=0.25,
            counted_cores=cores,
            started_at=now - 10.0,
            expected_s=rem + 10.0,
            timeout_s=None,
            idempotent=True,
            worker=host,
        ))
    return out


def make_fetch_from(
    sched: Any,
    jobs: list[dict[str, Any]],
    running: list[Any],
    now: float,
    online: set[str],
    *,
    cancelled_pack_reusable: bool | None = None,
) -> Callable[[str, str, str], tuple[str, float | None] | None]:
    """Build a `fetch_from` callback.

    When `cancelled_pack_reusable` is None (default), delegates directly to
    `Dispatcher._fetch_from` so the harness exercises the production rule.
    Pass `True` or `False` only for isolated controls (e.g. S2b).
    """
    rem = {(r.job_id, r.shard_id): r.remaining_s(now) for r in running}
    if cancelled_pack_reusable is None:
        stub = types.SimpleNamespace(qcfg=QueueConfig(archive_transfer=True))
        online_meta = {
            name: {"archive": {"ssh": f"{name}.test"}, "platform": "sim-x86_64"}
            for name in online
        }
        fn = Dispatcher._fetch_from(stub, jobs, rem, online_meta)
        assert fn is not None
        return fn

    by_id = {j["id"]: j for j in jobs}

    def fetch_from(job_id: str, build: str, host: str) -> tuple[str, float | None] | None:
        job = by_id.get(job_id)
        if job is None:
            return None
        rows = {s["shard_id"]: s for s in job["shards"]}
        best = None
        for r in job.get("build_hosts") or []:
            if r["build_id"] != build or r["host"] == host or r["state"] != "done" or not r.get("source"):
                continue
            if r["host"] not in online:
                continue
            pack = rows.get(sched.pack_id(build, r["host"]))
            if pack is None:
                packed_in = None
            elif pack["state"] == "done":
                packed_in = 0.0
            elif pack["state"] == "running":
                packed_in = rem.get((job_id, pack["shard_id"]))
            elif pack["state"] in ("pending", "ready") or (
                cancelled_pack_reusable and pack["state"] in ("cancelled", "skipped")
            ):
                packed_in = None
            else:
                continue
            order = math.inf if packed_in is None else packed_in
            if best is None or (order, r["host"]) < (best[0], best[1]):
                best = (order, r["host"], packed_in)
        return None if best is None else (best[1], best[2])

    return fetch_from


def apply_dispatcher_builds(
    sched: Any,
    jobs: list[dict[str, Any]],
    res: Any,
    now: float,
    *,
    started_keys: set[tuple[str, str]],
    stats: dict[str, Any],
) -> None:
    """Mirror `Dispatcher._ask_builds` + `Dispatcher._withdraw_builds`."""
    by_id = {j["id"]: j for j in jobs}
    for job_id, build, host in res.host_builds:
        job = by_id[job_id]
        rows = {s["shard_id"]: s for s in job["shards"]}
        iid = sched.instance_id(build, host)
        src = res.fetch.get((job_id, build, host))
        src_row = None if src is None else next(
            (r for r in job.get("build_hosts") or [] if (r["build_id"], r["host"]) == (build, src)),
            None,
        )
        src_ident = (src_row or {}).get("source")
        src_bytes = (src_row or {}).get("out_bytes")
        if src is not None:
            pid = sched.pack_id(build, src)
            prow = rows.get(pid)
            if prow is None or prow["state"] in ("cancelled", "skipped"):
                if prow is None:
                    prow = {"shard_id": pid, "instance_of": build, "attempts": 0}
                    job["shards"].append(prow)
                    rows[pid] = prow
                prow.update(
                    state="ready",
                    ready_at=now,
                    ended_at=None,
                    attempt_token=None,
                    archive_source=src_ident,
                    archive_bytes=src_bytes,
                )
                stats["packs_asked"] += 1
                stats["by_job"].setdefault(
                    job_id, {"asked": 0, "asked_fetch": 0, "asked_build": 0, "wd_inst": 0, "wd_pack": 0},
                )
        row = rows.get(iid)
        if row is None:
            row = {"shard_id": iid, "instance_of": build, "state": "pending", "attempts": 0}
            job["shards"].append(row)
            rows[iid] = row
        elif row["state"] not in ("done", "failed", "cancelled", "skipped"):
            continue
        job["build_hosts"] = [r for r in job["build_hosts"] if (r["build_id"], r["host"]) != (build, host)]
        job["build_hosts"].append({
            "build_id": build,
            "host": host,
            "state": "pending",
            "run": iid,
            "via": None if src is None else f"fetch:{src}",
            "source": None,
            "out_bytes": None,
        })
        st = "ready" if src is None else "pending"
        row.update(
            state=st,
            ready_at=now if src is None else None,
            ended_at=None,
            attempt_token=None,
            archive_source=src_ident,
            archive_bytes=src_bytes,
        )
        stats["asked"] += 1
        stats["unique_asked"].add((job_id, build, host))
        stats["asked_by_host"][host] = stats["asked_by_host"].get(host, 0) + 1
        jstat = stats["by_job"].setdefault(
            job_id, {"asked": 0, "asked_fetch": 0, "asked_build": 0, "wd_inst": 0, "wd_pack": 0},
        )
        jstat["asked"] += 1
        if src is not None:
            stats["asked_fetch"] += 1
            jstat["asked_fetch"] += 1
        else:
            stats["asked_build"] += 1
            jstat["asked_build"] += 1

    for job in jobs:
        gone = []
        for sh in job["shards"]:
            sid, base = sh["shard_id"], sh.get("instance_of")
            if (
                not base
                or sched.APPLY_MARK in sid
                or sched.PACK_MARK in sid
                or sh["state"] not in ("pending", "ready")
                or sh.get("attempt_token")
                or (job["id"], sid) in started_keys
                or (job["id"], base, sched.instance_host(sid)) in res.wanted
            ):
                continue
            gone.append(sid)
        if gone:
            live = {
                s["shard_id"]
                for s in job["shards"]
                if s.get("instance_of")
                and s["shard_id"] not in gone
                and s["state"] not in ("done", "failed", "cancelled", "skipped")
            }
            specs = sched.shard_specs(job)
            for sh in job["shards"]:
                sid = sh["shard_id"]
                if (
                    sched.PACK_MARK in sid
                    and sh["state"] in ("pending", "ready")
                    and not sh.get("attempt_token")
                    and (job["id"], sid) not in started_keys
                    and not any(sid in ((specs.get(f) or {}).get("after") or []) for f in live)
                ):
                    gone.append(sid)
        for sid in gone:
            sh = next(s for s in job["shards"] if s["shard_id"] == sid)
            sh.update(state="cancelled", ended_at=now)
            jstat = stats["by_job"].setdefault(
                job["id"], {"asked": 0, "asked_fetch": 0, "asked_build": 0, "wd_inst": 0, "wd_pack": 0},
            )
            if sched.PACK_MARK not in sid:
                host = sched.instance_host(sid)
                base = sh["instance_of"]
                job["build_hosts"] = [r for r in job["build_hosts"] if (r["build_id"], r["host"]) != (base, host)]
                stats["withdrawn_inst"] += 1
                jstat["wd_inst"] += 1
                stats["unique_withdrawn"].add((job["id"], base, host))
            else:
                stats["withdrawn_pack"] += 1
                jstat["wd_pack"] += 1


def run_sim(
    jobs_init: list[dict[str, Any]],
    tick_workers_fn: Callable[[int, float], tuple[list[Any], list[Any]]],
    durations: dict[str, float],
    n_ticks: int,
    *,
    sched: Any = default_scheduler,
    tick_s: float = 5.0,
    start_builds_after_ticks: int = 999,
    start_non_instances: bool = False,
    allow_pack_start_fn: Callable[[int, str], bool] | None = None,
    start_build_fn: Callable[[int, str, str], bool] | None = None,
    cancelled_pack_reusable: bool | None = None,
    cfg: QueueConfig | None = None,
) -> dict[str, Any]:
    """Run `n_ticks` of planning + dispatcher build lifecycle and return churn metrics."""
    jobs = copy.deepcopy(jobs_init)
    now0 = 1000.0
    history = make_history(sched, durations, now0)
    accounts = sched.Accounts()
    cfg = cfg or QueueConfig(max_starts_per_tick=0, archive_transfer=True)

    stats: dict[str, Any] = {
        "asked": 0,
        "asked_build": 0,
        "asked_fetch": 0,
        "packs_asked": 0,
        "withdrawn_inst": 0,
        "withdrawn_pack": 0,
        "builds_started": 0,
        "packs_started": 0,
        "tasks_started": 0,
        "unique_asked": set(),
        "unique_withdrawn": set(),
        "asked_by_host": {},
        "host_flips": 0,
        "by_job": {},
    }
    prev_host: dict[tuple[str, str], str] = {}
    last_open: dict[Any, frozenset[str]] = {}
    running_job_shards: dict[tuple[str, str], tuple[str, float, float, float]] = {}

    for tick in range(n_ticks):
        now = now0 + tick * tick_s
        for key, (wh, st_at, exp_s, cores) in list(running_job_shards.items()):
            if now >= st_at + exp_s:
                running_job_shards.pop(key)
                job = next(j for j in jobs if j["id"] == key[0])
                sh = next(s for s in job["shards"] if s["shard_id"] == key[1])
                sh.update(state="done", ended_at=now)
                if sh.get("instance_of") and sched.PACK_MARK not in key[1]:
                    base = sh["instance_of"]
                    job["build_hosts"] = [r for r in job["build_hosts"] if (r["build_id"], r["host"]) != (base, wh)]
                    job["build_hosts"].append({
                        "build_id": base,
                        "host": wh,
                        "state": "done",
                        "run": key[1],
                        "source": "tree1",
                        "out_bytes": 5_000_000,
                    })
        for job in jobs:
            sched.advance_dag(job, now)

        workers, bg_running = tick_workers_fn(tick, now)
        all_running = list(bg_running)
        w_by_name = {w.name: w for w in workers}
        for (jid, sid), (wh, st_at, exp_s, cores) in running_job_shards.items():
            rv = sched.RunningShardView(
                job_id=jid,
                shard_id=sid,
                who="alice",
                team="default",
                prio="medium",
                writes=[],
                pools={},
                bound_gib=0.5,
                typical_gib=0.5,
                mean_gib=0.25,
                mem_gib=0.25,
                counted_cores=cores,
                started_at=st_at,
                expected_s=exp_s,
                timeout_s=None,
                idempotent=True,
                worker=wh,
            )
            all_running.append(rv)
            if wh in w_by_name:
                w = w_by_name[wh]
                w.running.append(rv)
                w.cpu_used += cores

        online = {w.name for w in workers}
        res = sched.plan(
            jobs=jobs,
            running=all_running,
            accounts=accounts,
            history=history,
            cfg=cfg,
            now=now,
            workers=workers,
            fetch_from=make_fetch_from(
                sched,
                jobs,
                all_running,
                now,
                online,
                cancelled_pack_reusable=cancelled_pack_reusable,
            ),
            last_open=last_open,
        )
        last_open = res.open_hosts

        for key, pl in res.placed.items():
            job = next(j for j in jobs if j["id"] == key[0])
            sh = next(s for s in job["shards"] if s["shard_id"] == key[1])
            if sh.get("instance_of"):
                continue
            h = pl.get("host")
            if h is not None:
                if key in prev_host and prev_host[key] != h:
                    stats["host_flips"] += 1
                prev_host[key] = h

        started_keys: set[tuple[str, str]] = set()
        for cand in res.starts:
            key = (cand.job_id, cand.shard_id)
            job = next(j for j in jobs if j["id"] == cand.job_id)
            sh = next(s for s in job["shards"] if s["shard_id"] == cand.shard_id)
            is_inst = bool(sh.get("instance_of"))
            is_pack = sched.PACK_MARK in cand.shard_id
            if is_pack:
                should_start = allow_pack_start_fn(tick, str(cand.worker)) if allow_pack_start_fn else False
            elif is_inst:
                if start_build_fn is not None:
                    should_start = start_build_fn(tick, cand.shard_id, str(cand.worker))
                else:
                    should_start = tick >= start_builds_after_ticks
            else:
                should_start = start_non_instances
            if should_start:
                started_keys.add(key)
                sh.update(state="running", started_at=now, attempt_token=f"tok-{tick}-{cand.shard_id}")
                est_s = durations.get(cand.spec["key_exact"], float(cand.spec["expected_s"]))
                running_job_shards[key] = (str(cand.worker), now, est_s, float(cand.spec["cores"]))
                if is_pack:
                    stats["packs_started"] += 1
                elif is_inst:
                    stats["builds_started"] += 1
                    base = sh["instance_of"]
                    old_row = next(
                        (r for r in job["build_hosts"] if (r["build_id"], r["host"]) == (base, str(cand.worker))),
                        {},
                    )
                    job["build_hosts"] = [
                        r for r in job["build_hosts"] if (r["build_id"], r["host"]) != (base, str(cand.worker))
                    ]
                    job["build_hosts"].append({
                        "build_id": base,
                        "host": str(cand.worker),
                        "state": "running",
                        "run": cand.shard_id,
                        "via": old_row.get("via"),
                    })
                else:
                    stats["tasks_started"] += 1

        apply_dispatcher_builds(sched, jobs, res, now, started_keys=started_keys, stats=stats)

    wd_total = stats["withdrawn_inst"] + stats["withdrawn_pack"]
    return {
        "asked": stats["asked"],
        "asked_fetch": stats["asked_fetch"],
        "asked_build": stats["asked_build"],
        "packs_asked": stats["packs_asked"],
        "wd_inst": stats["withdrawn_inst"],
        "wd_pack": stats["withdrawn_pack"],
        "wd_total": wd_total,
        "ratio_inst": round(stats["withdrawn_inst"] / stats["asked"], 3) if stats["asked"] else 0.0,
        "ratio_total": round(wd_total / stats["asked"], 3) if stats["asked"] else 0.0,
        "uniq_asked": len(stats["unique_asked"]),
        "builds_started": stats["builds_started"],
        "packs_started": stats["packs_started"],
        "flips": stats["host_flips"],
        "asked_by_host": dict(stats["asked_by_host"]),
        "by_job": stats["by_job"],
    }


def scenario_s1a(sched: Any = default_scheduler) -> dict[str, Any]:
    """Near-full host oscillating across `need_cores` (1 build, 12 ticks)."""
    specs = [
        make_spec("B", kind="build", expected_s=25.0, bound_outputs=True),
        make_spec("T", after=["B"], expected_s=10.0),
    ]
    jobs = [make_job("j", specs, done_on={"B": "w1"})]
    durations = {"k:B": 25.0, "k:T": 10.0}

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        w1_long = make_running(sched, "w1", 1, ends_in_s=900.0, cores=4.0, now=now, prefix="w1long")
        if tick % 2 == 0:
            w1_short = make_running(
                sched, "w1", 7, ends_in_s=[8.0, 12.0, 15.0, 18.0, 20.0, 25.0, 30.0],
                cores=1.07, now=now, prefix="w1short",
            )
        else:
            w1_short = make_running(
                sched, "w1", 6, ends_in_s=[8.0, 12.0, 15.0, 18.0, 20.0, 25.0],
                cores=1.0, now=now, prefix="w1short",
            )
        w1_run = w1_long + w1_short
        w2_run = make_running(sched, "w2", 4, ends_in_s=200.0, cores=1.0, now=now, prefix="w2bg")
        ws = [
            sched.WorkerView("w1", True, True, 12.0, sum(r.counted_cores for r in w1_run), 32.0, w1_run),
            sched.WorkerView("w2", True, True, 16.0, sum(r.counted_cores for r in w2_run), 32.0, w2_run),
        ]
        return ws, w1_run + w2_run

    return run_sim(jobs, workers_fn, durations, n_ticks=12, sched=sched)


def scenario_s1b(sched: Any = default_scheduler) -> dict[str, Any]:
    """1-tick dip on near-full host + 8-build chain (15 ticks)."""
    specs = [make_spec("B1", kind="build", expected_s=4.0, bound_outputs=True)]
    for i in range(2, 9):
        specs.append(make_spec(f"B{i}", kind="build", after=[f"B{i - 1}"], expected_s=4.0, bound_outputs=True))
    specs.append(make_spec("T", after=["B8"], expected_s=10.0))
    jobs = [make_job("j", specs, done_on={f"B{i}": "w1" for i in range(1, 9)})]
    durations = {f"k:B{i}": 4.0 for i in range(1, 9)}
    durations["k:T"] = 10.0

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        w1_long = make_running(sched, "w1", 1, ends_in_s=900.0, cores=4.0, now=now, prefix="w1long")
        if tick == 0:
            w1_short = make_running(
                sched, "w1", 7, ends_in_s=[6.0, 10.0, 14.0, 18.0, 22.0, 26.0, 30.0],
                cores=1.07, now=now, prefix="w1short",
            )
        else:
            w1_short = make_running(
                sched, "w1", 6, ends_in_s=[10.0, 14.0, 18.0, 22.0, 26.0, 30.0],
                cores=1.0, now=now, prefix="w1short",
            )
        w1_run = w1_long + w1_short
        w2_run = make_running(sched, "w2", 4, ends_in_s=80.0, cores=1.0, now=now, prefix="w2bg")
        ws = [
            sched.WorkerView("w1", True, True, 12.0, sum(r.counted_cores for r in w1_run), 32.0, w1_run),
            sched.WorkerView("w2", True, True, 16.0, sum(r.counted_cores for r in w2_run), 32.0, w2_run),
        ]
        return ws, w1_run + w2_run

    return run_sim(jobs, workers_fn, durations, n_ticks=15, sched=sched, start_builds_after_ticks=1)


def scenario_s2a(sched: Any = default_scheduler) -> dict[str, Any]:
    """Fetch amnesia on busy/idle hosts using production `Dispatcher._fetch_from` (12 ticks)."""
    specs = [
        make_spec("B", kind="build", expected_s=120.0),
        make_spec("T", after=["B"], expected_s=20.0),
    ]
    jobs = [make_job("j", specs, done_on={"B": "w1"})]
    durations = {"k:B": 120.0, "k:T": 20.0, "queue-archive:pack": 5.0, "queue-archive:fetch": 5.0}

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        w1_run = make_running(sched, "w1", 4, ends_in_s=160.0, cores=1.0, now=now, prefix="w1bg")
        ws = [
            sched.WorkerView("w1", True, True, 16.0, 4.0, 32.0, w1_run),
            sched.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
        ]
        return ws, w1_run

    return run_sim(jobs, workers_fn, durations, n_ticks=12, sched=sched, cancelled_pack_reusable=None)


def scenario_s2b(
    sched: Any = default_scheduler,
    *,
    cancelled_pack_reusable: bool | None = True,
) -> dict[str, Any]:
    """Fetch amnesia control on a full host (12 ticks).

    With `cancelled_pack_reusable=True` (isolating A1), unmodified main ping-pongs
    every tick: 12 withdrawn (6 inst + 6 pack) of 6+6 asked; after A1, 0 withdrawn
    of 1+1 asked.
    """
    specs = [
        make_spec("B", kind="build", expected_s=120.0),
        make_spec("T", after=["B"], expected_s=20.0),
    ]
    jobs = [make_job("j", specs, done_on={"B": "w1"})]
    durations = {"k:B": 120.0, "k:T": 20.0, "queue-archive:pack": 5.0, "queue-archive:fetch": 5.0}

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        w1_run = make_running(sched, "w1", 16, ends_in_s=40.0, cores=1.0, now=now, prefix="w1bg")
        ws = [
            sched.WorkerView("w1", True, True, 16.0, 16.0, 32.0, w1_run),
            sched.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
        ]
        return ws, w1_run

    return run_sim(
        jobs,
        workers_fn,
        durations,
        n_ticks=12,
        sched=sched,
        cancelled_pack_reusable=cancelled_pack_reusable,
    )


def scenario_s3(sched: Any = default_scheduler) -> dict[str, Any]:
    """Throttled source host blocking archive pack (10 ticks)."""
    specs = [
        make_spec("B", kind="build", expected_s=12.0),
        make_spec("T", after=["B"], expected_s=20.0),
    ]
    jobs = [make_job("j", specs, done_on={"B": "w1"})]
    durations = {"k:B": 12.0, "k:T": 20.0, "queue-archive:pack": 2.0, "queue-archive:fetch": 2.0}

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        if tick < 6:
            w1_run = make_running(
                sched, "w1", 6, ends_in_s=max(5.0, 35.0 - tick * 5.0), cores=2.1, now=now, prefix="w1bg",
            )
            w1_bp = "cpu_throttled"
        else:
            w1_run = []
            w1_bp = None
        ws = [
            sched.WorkerView(
                "w1", True, True, 12.0, sum(r.counted_cores for r in w1_run), 32.0, w1_run, backpressure=w1_bp,
            ),
            sched.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
        ]
        return ws, w1_run

    return run_sim(
        jobs,
        workers_fn,
        durations,
        n_ticks=10,
        sched=sched,
        start_build_fn=lambda t, sid, w: w == "w2",
        allow_pack_start_fn=lambda t, w: t >= 6,
        start_non_instances=True,
    )


def scenario_s4b(
    sched: Any = default_scheduler,
    *,
    start_builds_after_ticks: int = 1,
) -> dict[str, Any]:
    """Deep 8-build serial chain with a 1-tick genuine saturation flip on w1 (12 ticks).

    Tick 0: w1 (12 cores) is full for 70 s (> twice the 32 s chain on idle w2), so T legitimately
    places on w2. Tick 1+: w1 frees 6 cores, so T flips back to w1.
    Before PR 3 (C), tick 0 asks all 8 builds B1..B8@w2 and tick 1+ domino-unwinds them
    one hop per tick (with live builds: 4 wasted starts + 4 withdrawals; without starts:
    8 withdrawals across 8 ticks). With C, tick 0 asks only frontier B1@w2 (0 dominoes).
    """
    specs = [make_spec("B1", kind="build", expected_s=4.0, bound_outputs=True)]
    for i in range(2, 9):
        specs.append(make_spec(f"B{i}", kind="build", after=[f"B{i - 1}"], expected_s=4.0, bound_outputs=True))
    specs.append(make_spec("T", after=["B8"], expected_s=10.0))
    jobs = [make_job("j", specs, done_on={f"B{i}": "w1" for i in range(1, 9)})]
    durations = {f"k:B{i}": 4.0 for i in range(1, 9)}
    durations["k:T"] = 10.0

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        if tick == 0:
            w1_run = make_running(sched, "w1", 12, ends_in_s=70.0, cores=1.0, now=now, prefix="w1full")
        else:
            w1_run = make_running(sched, "w1", 6, ends_in_s=40.0, cores=1.0, now=now, prefix="w1half")
        ws = [
            sched.WorkerView("w1", True, True, 12.0, sum(r.counted_cores for r in w1_run), 32.0, w1_run),
            sched.WorkerView("w2", True, True, 16.0, 0.0, 32.0, []),
        ]
        return ws, w1_run

    return run_sim(
        jobs,
        workers_fn,
        durations,
        n_ticks=12,
        sched=sched,
        start_builds_after_ticks=start_builds_after_ticks,
    )


def scenario_s5(sched: Any = default_scheduler) -> dict[str, Any]:
    """3-host Cause 2 control: started chain on w2 under services_busy/cpu_throttled dips (16 ticks).

    Ticks 0-1: w1 and w3 are saturated while w2 is idle, so T places on w2 and asks + starts B1@w2.
    Ticks 2-15: unbuilt w1 and w3 become idle while w2 suffers alternating `services_busy` budget
    collapses (cpu_budget=1.0 with running work) and `cpu_throttled` backpressure dips beside
    normal recovery ticks as the 5-build chain progresses.
    Before Cause 2: T repeatedly flips off w2 onto unbuilt w1/w3, asking and withdrawing builds there.
    With Cause 2: 0 flips off w2, 0 withdrawals, and 0 asks on unbuilt w1/w3.
    """
    specs = [make_spec("B1", kind="build", expected_s=15.0, bound_outputs=True)]
    for i in range(2, 6):
        specs.append(make_spec(f"B{i}", kind="build", after=[f"B{i - 1}"], expected_s=15.0, bound_outputs=True))
    specs.append(make_spec("T", after=["B5"], expected_s=15.0))
    jobs = [make_job("j", specs, states={f"B{i}": "done" for i in range(1, 6)})]
    durations = {f"k:B{i}": 15.0 for i in range(1, 6)}
    durations["k:T"] = 15.0

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        if tick <= 1:
            w1_run = make_running(sched, "w1", 16, ends_in_s=200.0, cores=1.0, now=now, prefix="w1busy")
            w3_run = make_running(sched, "w3", 16, ends_in_s=200.0, cores=1.0, now=now, prefix="w3busy")
            w2_run: list[Any] = []
            w2_budget, w2_bp = 12.0, None
        else:
            w1_run = []
            w3_run = []
            if tick in (2, 5, 9, 13):
                # services_busy / outside_busy collapses cpu_budget while background shards run
                w2_run = make_running(sched, "w2", 3, ends_in_s=180.0, cores=1.0, now=now, prefix="w2bg")
                w2_budget, w2_bp = 1.0, None
            elif tick in (3, 7, 11):
                # cpu_throttled backpressure while shards run (finish < inf)
                w2_run = make_running(sched, "w2", 3, ends_in_s=180.0, cores=1.0, now=now, prefix="w2bg")
                w2_budget, w2_bp = 12.0, "cpu_throttled"
            else:
                w2_run = []
                w2_budget, w2_bp = 12.0, None
        ws = [
            sched.WorkerView("w1", True, True, 16.0, sum(r.counted_cores for r in w1_run), 32.0, w1_run),
            sched.WorkerView(
                "w2", True, True, w2_budget, sum(r.counted_cores for r in w2_run), 32.0, w2_run, backpressure=w2_bp,
            ),
            sched.WorkerView("w3", True, True, 16.0, sum(r.counted_cores for r in w3_run), 32.0, w3_run),
        ]
        return ws, w1_run + w2_run + w3_run

    return run_sim(
        jobs,
        workers_fn,
        durations,
        n_ticks=16,
        sched=sched,
        start_builds_after_ticks=1,
    )


def load_trace(path: Path = DEFAULT_TRACE_PATH) -> list[dict[str, dict[str, Any]]]:
    """Load a sanitized trace JSON (`{"ticks": [{"workers": {"w1": ..., "w2": ...}}, ...]}`)."""
    doc = json.loads(Path(path).read_text(encoding="utf-8"))
    if doc.get("version") != 1 or not isinstance(doc.get("ticks"), list):
        raise ValueError(f"{path}: expected version 1 trace with a ticks list")
    return [entry["workers"] for entry in doc["ticks"]]


def scenario_trace(
    trace: list[dict[str, dict[str, Any]]] | None = None,
    *,
    sched: Any = default_scheduler,
    execute_builds: bool = False,
) -> dict[str, Any]:
    """Replay a two-worker capacity trace (`w1`, `w2`) with and without live build execution."""
    if trace is None:
        trace = load_trace()

    specs_chain = [make_spec("B1", kind="build", expected_s=4.0, bound_outputs=True)]
    for i in range(2, 9):
        specs_chain.append(make_spec(
            f"B{i}", kind="build", after=[f"B{i - 1}"], expected_s=4.0, bound_outputs=(i % 2 == 0),
        ))
    specs_chain.append(make_spec("Tc", after=["B8"], expected_s=12.0))
    j_chain = make_job("j_chain", specs_chain, done_on={f"B{i}": "w1" for i in range(1, 9)})

    j_fetch = make_job(
        "j_fetch",
        [
            make_spec("BF", kind="build", expected_s=60.0),
            make_spec("Tf", after=["BF"], expected_s=15.0),
        ],
        done_on={"BF": "w1"},
    )

    j_direct = make_job(
        "j_direct",
        [
            make_spec("BD", kind="build", expected_s=15.0, bound_outputs=True),
            make_spec("Td", after=["BD"], expected_s=15.0),
        ],
        done_on={"BD": "w2"},
    )

    durations = {f"k:B{i}": 4.0 for i in range(1, 9)}
    durations.update({
        "k:Tc": 12.0,
        "k:BF": 60.0,
        "k:Tf": 15.0,
        "k:BD": 15.0,
        "k:Td": 15.0,
        "queue-archive:pack": 4.0,
        "queue-archive:fetch": 4.0,
    })

    def workers_fn(tick: int, now: float) -> tuple[list[Any], list[Any]]:
        snap = trace[tick]

        def mk(name: str, wdict: dict[str, Any]) -> tuple[Any, list[Any]]:
            budget = max(1.0, float(wdict.get("cpu_budget") or 1.0))
            used = max(0.0, float(wdict.get("cpu_used") or 0.0))
            nrun = max(0, int(wdict.get("running") or 0))
            runs: list[Any] = []
            if used > 0.1 and nrun > 0:
                if nrun == 1:
                    runs = make_running(sched, name, 1, ends_in_s=240.0, cores=used, now=now, prefix=f"tr-{name}")
                else:
                    long_c = min(used * 0.35, 4.0)
                    rem_c = max(0.0, used - long_c)
                    runs = make_running(sched, name, 1, ends_in_s=300.0, cores=long_c, now=now, prefix=f"trl-{name}")
                    k = min(nrun - 1, 8)
                    per = rem_c / k if k else 0.0
                    ends = [10.0 + 6.0 * i for i in range(k)]
                    if per > 0.05:
                        runs += make_running(sched, name, k, ends_in_s=ends, cores=per, now=now, prefix=f"trs-{name}")
            return (
                sched.WorkerView(
                    name,
                    True,
                    True,
                    budget,
                    sum(r.counted_cores for r in runs),
                    float(wdict.get("avail_room_gib") or 30.0),
                    runs,
                    backpressure=wdict.get("backpressure"),
                ),
                runs,
            )

        v1, r1 = mk("w1", snap["w1"])
        v2, r2 = mk("w2", snap["w2"])
        return [v1, v2], r1 + r2

    return run_sim(
        [j_chain, j_fetch, j_direct],
        workers_fn,
        durations,
        n_ticks=len(trace),
        sched=sched,
        start_builds_after_ticks=1 if execute_builds else 999,
        allow_pack_start_fn=(lambda t, w: True) if execute_builds else None,
    )


def format_report(results: list[tuple[str, dict[str, Any]]]) -> str:
    lines = [
        f"{'Scenario':44s} | {'asked':>5s} {'pack':>4s} | {'wd_i':>4s} {'wd_p':>4s} {'wd':>4s} | "
        f"{'wd_i/a':>6s} {'wd/a':>6s} | {'uniq':>4s} {'b_st':>4s} {'flips':>5s}",
        "-" * 108,
    ]
    for name, r in results:
        lines.append(
            f"{name:44s} | {r['asked']:5d} {r['packs_asked']:4d} | "
            f"{r['wd_inst']:4d} {r['wd_pack']:4d} {r['wd_total']:4d} | "
            f"{r['ratio_inst']:6.2f} {r['ratio_total']:6.2f} | "
            f"{r['uniq_asked']:4d} {r['builds_started']:4d} {r['flips']:5d}"
        )
    return "\n".join(lines)


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Run multi-tick build-churn replay scenarios.")
    ap.add_argument("--trace", type=Path, default=DEFAULT_TRACE_PATH, help="Sanitized trace JSON path.")
    args = ap.parse_args(argv)
    trace = load_trace(args.trace)
    results = [
        ("S1a: Near-full host (1 build, 12t)", scenario_s1a()),
        ("S1b: 1-tick dip + 8-build chain (15t)", scenario_s1b()),
        ("S2a: Fetch amnesia (real _fetch_from, 12t)", scenario_s2a()),
        ("S2b: Fetch amnesia control (reusable, 12t)", scenario_s2b()),
        ("S3 : Throttled src blocks pack (10t)", scenario_s3()),
        ("S4b: Deep 8-build chain 1-tick flip (12t)", scenario_s4b()),
        ("S4b: Deep 8-build chain flip no-exec (12t)", scenario_s4b(start_builds_after_ticks=999)),
        ("S5 : 3-host started-chain dips (16t)", scenario_s5()),
        (f"Trace ({len(trace)}t, no build exec)", scenario_trace(trace, execute_builds=False)),
        (f"Trace ({len(trace)}t, live build exec)", scenario_trace(trace, execute_builds=True)),
    ]
    print(format_report(results))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
