"""Portable `dasteam top` live dashboard (macOS + Linux, native + container)."""

from __future__ import annotations

import shutil
import sys
import time
from typing import Any

from ..config import DasteamConfig
from ..msg.service import format_message_headline
from ..platform.metrics import HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import fmt_age, now_ts


def _cut(line: str, width: int) -> str:
    if width <= 4 or len(line) <= width:
        return line
    return line[: width - 1] + "~"


def render_frame(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    sampler: HostSampler,
    *,
    queue_name: str | None = None,
    topics: list[str] | None = None,
    include_all: bool = False,
) -> str:
    term = shutil.get_terminal_size(fallback=(110, 36))
    w, h = term.columns, term.lines
    m = sampler.sample(0.0)
    lines: list[str] = []

    env_tag = "container" if m.is_container else sys.platform
    lines.append(
        f"dasteam top [{env_tag}] | CPU {m.cpu_busy_pct:4.0f}% busy ({m.cores_effective:g}c, runq={m.runq}) | "
        f"MEM {m.mem_avail_gib:.1f}/{m.mem_total_gib:.1f}G avail | SWAP out {m.swap_out_mib_s:.1f} MiB/s [{m.pressure_level}]"
    )
    lines.append("-" * min(w, 120))

    # Queue section
    jobs = store.list_jobs(queue_name=queue_name, active_only=True, limit=12)
    running_n = sum(sum(1 for s in j["shards"] if s["state"] == "running") for j in jobs)
    queued_n = sum(sum(1 for s in j["shards"] if s["state"] == "ready") for j in jobs)
    lines.append(f"QUEUE ({queue_name or 'all'}): {len(jobs)} active jobs | {running_n} running, {queued_n} ready")
    for j in jobs[:6]:
        done_n = sum(1 for s in j["shards"] if s["state"] == "done")
        tot_n = len(j["shards"])
        run_s = [s for s in j["shards"] if s["state"] == "running"]
        peak = sum(float(s.get("peak_gib") or 0.0) for s in run_s)
        age = fmt_age(now_ts() - float(j["created_at"]))
        lines.append(
            f"  {j['id']} {j['state']:<8} {j['prio']:<6} {j['who']:<12} "
            f"{done_n}/{tot_n} R={len(run_s)} {peak:4.1f}G {age:>5}  {j['label']}"
        )
    if len(jobs) > 6:
        lines.append(f"  ... +{len(jobs) - 6} more active jobs")

    # Roster section
    roster = store.who(topic=topics[0] if topics and len(topics) == 1 else None, include_all=include_all)
    lines.append("")
    lines.append(f"TEAM ({len(roster)} shown):")
    for r in roster[:10]:
        warm = "warm" if r["cache_warm"] else "cold"
        lines.append(
            f"  {r['agent']:<16} {fmt_age(r['age_s']):>5} {r['state']:<9} "
            f"[{r['cli']}/{warm}] {r['status']}"
        )

    # Open alerts
    alerts = store.list_alerts(open_only=True, limit=3)
    if alerts:
        lines.append("")
        lines.append(f"ALERTS ({len(alerts)} open):")
        for a in alerts:
            lines.append(f"  !#{a['id']} [{a['kind']}] {a['detail']}")

    # Recent messages
    msgs = store.recent_messages(topics=topics, limit=8)
    lines.append("")
    lines.append(f"RECENT MESSAGES ({len(msgs)}):")
    for msg in reversed(msgs):
        lines.append("  " + format_message_headline(msg, config.timezone))

    clipped = [_cut(ln, w) for ln in lines[: max(10, h - 1)]]
    return "\n".join(clipped)


def run_top(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    *,
    interval_s: float = 5.0,
    once: bool = False,
    queue_name: str | None = None,
    topics: list[str] | None = None,
    include_all: bool = False,
) -> int:
    sampler = HostSampler()
    sampler.sample(0.15)
    is_tty = sys.stdout.isatty()
    try:
        while True:
            frame = render_frame(
                store, config, sampler, queue_name=queue_name, topics=topics, include_all=include_all
            )
            if is_tty and not once:
                sys.stdout.write("\033[H\033[2J")
            sys.stdout.write(frame + "\n")
            sys.stdout.flush()
            if once:
                return 0
            time.sleep(max(1.0, interval_s))
    except KeyboardInterrupt:
        return 0
