"""Replay the spread rule over recorded queue events, read-only.

`python3 -m dasteam.queue.spread_replay --db <state.db> --logs <event logs...> [--hours 24]`

Each job whose build closure ended in the window is classified: not eligible (its static reason,
`spread.static_reason`), not scorable (and why), or scored by the rule with the switch on. The
rebuild p90 of every other host rests only on closures recorded before the job's closure ended,
as the dispatcher would have known them.

The saving estimate, from the construction: the job's tasks after its closure took `T` seconds on
its host (closure end to last task end). A second host with the same throughput, starting its
rebuild when the closure ends and taking its p90 `r`, finishes the shared work at
`(T + r) / 2`, but no earlier than the longest of those tasks `L`, and contributes nothing when
`T <= r`; the saving is `T` less that finish. The throughput assumption is the estimate's: the
replay does not know whether the second host had room then.

It opens the store read-only (`mode=ro`) and only reads the logs (`.gz` too).
"""
from __future__ import annotations

import argparse
from dataclasses import dataclass, field
import gzip
import json
import math
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable, Iterator

from .spread import ClosureSample, SpreadSettings, closure_key, decide, rebuild_p90, static_reason


def read_events(paths: Iterable[Path]) -> list[dict[str, Any]]:
    """The events of the logs in time order; a line found in two logs (a rotated log and its
    archived copy) counts once."""
    seen: set[str] = set()
    events = []
    for path in paths:
        opener = gzip.open if path.suffix == ".gz" else open
        with opener(path, "rt", encoding="utf-8") as f:
            for line in f:
                if line in seen or not any(f'"ev":"{ev}"' in line for ev in ("build_closure", "end")):
                    continue
                seen.add(line)
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if isinstance(e, dict) and isinstance(e.get("t"), (int, float)):
                    events.append(e)
    events.sort(key=lambda e: e["t"])
    return events


def read_jobs(db: Path, ids: set[str]) -> dict[str, dict[str, Any]]:
    con = sqlite3.connect(db.resolve().as_uri() + "?mode=ro", uri=True)
    try:
        jobs = {}
        for jid in ids:
            row = con.execute("SELECT id, manifest, state FROM jobs WHERE id = ?", (jid,)).fetchone()
            if row is not None:
                jobs[row[0]] = {"id": row[0], "manifest": json.loads(row[1]), "state": row[2]}
        return jobs
    finally:
        con.close()


@dataclass
class Replay:
    begin: float
    end: float
    settings: SpreadSettings
    closures: int = 0
    not_eligible: dict[str, int] = field(default_factory=dict)
    eligible: int = 0
    not_scorable: dict[str, int] = field(default_factory=dict)
    decisions: dict[str, int] = field(default_factory=dict)
    spread: int = 0
    saved_s: float = 0.0
    rows: list[dict[str, Any]] = field(default_factory=list)

    def count(self, table: dict[str, int], reason: str) -> None:
        table[reason] = table.get(reason, 0) + 1


def task_phase(job: dict[str, Any], closure_t: float, ends: list[dict[str, Any]]) -> tuple[float, float] | str:
    """(T, L) of the job's tasks after its closure, or why there is none to score."""
    tasks = {s["id"] for s in job["manifest"].get("shards") or [] if s.get("kind") != "build"}
    final: dict[str, dict[str, Any]] = {}
    for e in ends:
        if e.get("shard") in tasks:
            final[e["shard"]] = e  # the last attempt's end
    if job.get("state") not in ("done", "failed"):
        return f"job {job.get('state')}"
    # A failed job's tasks ran as long as a done job's; a task skipped after a failure never ran.
    after = [e for e in final.values() if e["t"] > closure_t]
    if not after:
        return "no task after the closure"
    walls = [e.get("wall_s") for e in after]
    if any(type(w) not in (int, float) or not math.isfinite(w) or w <= 0 for w in walls):
        return "task wall time missing"
    return max(e["t"] for e in after) - closure_t, max(walls)


def estimated_saving(bound_s: float, longest_s: float, rebuild_s: float) -> float:
    if bound_s <= rebuild_s:
        return 0.0
    return bound_s - max((bound_s + rebuild_s) / 2, longest_s)


def replay(events: list[dict[str, Any]], jobs: dict[str, dict[str, Any]], *, begin: float, end: float,
           settings: SpreadSettings) -> Replay:
    out = Replay(begin, end, settings)
    keys = {jid: closure_key(j["manifest"]) for jid, j in jobs.items()}
    ends_by_job: dict[str, list[dict[str, Any]]] = {}
    for e in events:
        if e.get("ev") == "end":
            ends_by_job.setdefault(e.get("job"), []).append(e)
    samples: list[ClosureSample] = []
    hosts: set[str] = set()
    last: dict[str, dict[str, Any]] = {}  # each job's last closure in the window
    for e in events:
        if e.get("ev") != "build_closure":
            continue
        hosts.add(str(e.get("host")))
        if begin <= e["t"] <= end:
            last[e["job"]] = {**e, "prior": len(samples)}
        if e.get("single_host") is True and keys.get(e.get("job")) and type(e.get("elapsed_s")) in (int, float):
            samples.append(ClosureSample(e["job"], str(e["host"]), keys[e["job"]], float(e["elapsed_s"])))
    for jid, e in sorted(last.items(), key=lambda kv: kv[1]["t"]):
        out.closures += 1
        job = jobs.get(jid)
        if job is None:
            out.count(out.not_eligible, "manifest unavailable")
            continue
        why = static_reason(job)
        if why is not None:
            out.count(out.not_eligible, why)
            continue
        out.eligible += 1
        if keys.get(jid) is None:
            out.count(out.not_scorable, "build without history key")
            continue
        if e.get("single_host") is not True:
            out.count(out.not_scorable, "closure ran on two hosts")
            continue
        prior = samples[:e["prior"]]
        best: tuple[float, str, int] | None = None
        counts = {}
        for host in sorted(hosts - {str(e["host"])}):
            p90, n = rebuild_p90(prior, host=host, closure=keys[jid], min_samples=settings.min_samples)
            counts[host] = n
            if p90 is not None and (best is None or p90 < best[0]):
                best = (p90, host, n)
        if best is None:
            out.count(out.not_scorable, f"rebuild p90 unknown (fewer than {settings.min_samples} closures)")
            out.rows.append({"job": jid, "host": e["host"], "samples": counts, "decision": "unknown-rebuild"})
            continue
        phase = task_phase(job, e["t"], ends_by_job.get(jid, []))
        if isinstance(phase, str):
            out.count(out.not_scorable, phase)
            continue
        bound_s, longest_s = phase
        p90, other, n = best
        saving = estimated_saving(bound_s, longest_s, p90)
        d = decide(saving, p90, settings)
        out.count(out.decisions, d.reason)
        if d.spread:
            out.spread += 1
            out.saved_s += saving
        out.rows.append({"job": jid, "host": e["host"], "to": other, "bound_s": round(bound_s, 1),
                         "longest_s": round(longest_s, 1), "p90_s": round(p90, 1), "samples": n,
                         "saving_s": round(saving, 1), "threshold_s": round(d.threshold_s or 0.0, 1),
                         "decision": d.reason})
    return out


def table(r: Replay) -> str:
    def when(t: float) -> str:
        return time.strftime("%Y-%m-%d %H:%M %Z", time.localtime(t))
    s = r.settings
    lines = [f"Window {when(r.begin)} to {when(r.end)}; rule: saving > {s.rebuild_factor:g} x p90 + "
             f"{s.margin_s:g} s, at least {s.min_samples} closures.", "",
             "| Count | Jobs |", "|---|---:|",
             f"| Build closures ended in the window | {r.closures} |",
             f"| Not eligible | {sum(r.not_eligible.values())} |"]
    lines += [f"| - {k} | {v} |" for k, v in sorted(r.not_eligible.items())]
    lines += [f"| Eligible | {r.eligible} |", f"| - not scorable | {sum(r.not_scorable.values())} |"]
    lines += [f"| -- {k} | {v} |" for k, v in sorted(r.not_scorable.items())]
    lines += [f"| - scored | {sum(r.decisions.values())} |"]
    lines += [f"| -- {k} | {v} |" for k, v in sorted(r.decisions.items())]
    lines += [f"| Would spread | {r.spread} |", f"| Estimated saved seconds (sum) | {r.saved_s:.0f} |"]
    return "\n".join(lines) + "\n"


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__.split("\n\n")[0])
    p.add_argument("--db", type=Path, required=True, help="the queue's state.db (opened read-only)")
    p.add_argument("--logs", type=Path, nargs="+", required=True, help="event logs, .gz allowed")
    p.add_argument("--hours", type=float, default=24.0)
    p.add_argument("--end", type=float, default=None, help="window end, epoch seconds (default: now)")
    p.add_argument("--json", type=Path, default=None, help="write the per-job rows here")
    args = p.parse_args(argv)
    events = read_events(args.logs)
    end = args.end if args.end is not None else time.time()
    ids = {e["job"] for e in events if e.get("ev") == "build_closure" and isinstance(e.get("job"), str)}
    settings = SpreadSettings(enabled=True)
    r = replay(events, read_jobs(args.db, ids), begin=end - args.hours * 3600, end=end, settings=settings)
    print(table(r), end="")
    if args.json is not None:
        args.json.write_text(json.dumps({"begin": r.begin, "end": r.end, "rows": r.rows}, indent=1) + "\n")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
