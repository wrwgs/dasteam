"""Portable `dasteam top` live dashboard (macOS + Linux, native + container)."""

from __future__ import annotations

import select
import shutil
import sys
import termios
import time
import tty
from typing import Any

from ..config import DasteamConfig
from ..msg.service import format_message_headline, format_status
from ..platform.metrics import HostMetrics, HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, fmt_age, now_ts


def _cut(text: str, width: int) -> str:
    if width <= 4 or len(text) <= width:
        return text
    return text[: width - 1] + "~"


def _pack(segments: list[str], width: int) -> list[str]:
    """Join segments with " | " into as few lines as fit `width`; a segment never splits."""
    out: list[str] = []
    for seg in segments:
        if out and len(out[-1]) + 3 + len(seg) <= width:
            out[-1] += " | " + seg
        else:
            out.append(seg)
    return out


def _mem_tag(m: HostMetrics) -> str:
    """`MEM <used>+<reclaimable slab>/<total>G`, or `MEM <used>/<total>G` without a slab counter.

    used + slab is total minus headroom, so used is total - available where available counts
    the slab. A limited cgroup's `memory.max - memory.current` charges its slab as used already;
    deriving used from headroom keeps that slab from being counted twice.
    """
    slab = m.mem_slab_gib
    used = max(0.0, m.mem_total_gib - m.mem_headroom_gib - (slab or 0.0))
    slab_s = "" if slab is None else f"+{slab:.0f}"
    return f"MEM {used:.0f}{slab_s}/{m.mem_total_gib:.0f}G"


def _header(m: HostMetrics, width: int) -> list[str]:
    """Host header packed to `width`; the pressure tag appears only when it is not normal."""
    env_tag = "container" if m.is_container else sys.platform
    pressure = "" if m.pressure_level == "normal" else f" [{m.pressure_level}]"
    return _pack(
        [
            f"dasteam top [{env_tag}]",
            f"CPU {m.cpu_busy_pct:.0f}% busy ({m.cores_effective:g}c, runq={m.runq})",
            _mem_tag(m),
            f"SWAP {m.swap_out_mib_s:.1f} MiB/s{pressure}",
        ],
        width,
    )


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
    # Name columns fit their content, up to a share of the terminal width.
    name_max = max(12, w // 4)
    m = sampler.sample(0.0)
    lines: list[str] = []

    lines.extend(_header(m, w))
    lines.append("-" * min(w, 120))

    # Queue section
    now = now_ts()
    jobs = store.list_jobs(queue_name=queue_name, active_only=True, limit=50)
    running_n = sum(sum(1 for s in j["shards"] if s["state"] == "running") for j in jobs)
    queued_n = sum(sum(1 for s in j["shards"] if s["state"] == "ready") for j in jobs)
    lines.append(f"QUEUE ({queue_name or 'all'}): {len(jobs)} active jobs | {running_n} running, {queued_n} ready")

    # Live per-job CPU% (prefer dispatcher EMA in last_tick; fallback to running shards' cpu_s/elapsed)
    job_cpu_cores: dict[str, float] = {}
    seen_queues = {str(j.get("queue") or "default") for j in jobs}
    for qn in seen_queues:
        try:
            lt = store.get_queue_meta(qn, "last_tick") or {}
            for jid, c in (lt.get("job_cpu_cores") or {}).items():
                job_cpu_cores[str(jid)] = float(c)
        except Exception:
            pass

    ranked_jobs: list[tuple[float, int, float, dict[str, Any], list[dict[str, Any]]]] = []
    for j in jobs:
        run_s = [s for s in j["shards"] if s["state"] == "running"]
        if not run_s:
            cpu_pct = 0.0
        elif j["id"] in job_cpu_cores:
            cpu_pct = 100.0 * job_cpu_cores[j["id"]]
        else:
            est_cores = sum(
                float(s.get("cpu_s") or 0.0) / max(1.0, now - float(s.get("started_at") or now))
                for s in run_s
            )
            cpu_pct = 100.0 * est_cores
        ranked_jobs.append((cpu_pct, len(run_s), float(j["created_at"]), j, run_s))

    ranked_jobs.sort(key=lambda item: (-item[0], -item[1], item[2]))
    shown_jobs = ranked_jobs[:6]
    if shown_jobs:
        who_w = min(name_max, max(len(str(item[3]["who"])) for item in shown_jobs))
        # <priority> r<running shards> s<done shards>/<total shards>
        run_strs = [f"r{len(run_s)}" for _, _, _, _, run_s in shown_jobs]
        shards_strs = [
            f"s{sum(1 for s in j['shards'] if s['state'] == 'done')}/{len(j['shards'])}"
            for _, _, _, j, _ in shown_jobs
        ]
        run_w = max(len(s) for s in run_strs)
        shards_w = max(len(s) for s in shards_strs)
        for (cpu_pct, _, _, j, run_s), run_str, sh_s in zip(shown_jobs, run_strs, shards_strs):
            peak = sum(float(s.get("peak_gib") or 0.0) for s in run_s)
            age = fmt_age(now - float(j["created_at"]))
            who_s = _cut(str(j["who"]), who_w)
            lines.append(
                f"  {cpu_pct:4.0f}% {j['prio'][0]} {run_str:<{run_w}} {sh_s:<{shards_w}} "
                f"{who_s:<{who_w}} {peak:5.1f}G {age:>5}  {j['label']}"
            )
    if len(jobs) > 6:
        lines.append(f"  ... +{len(jobs) - 6} more active jobs")

    # Roster section (aligned dynamic columns)
    roster = store.who(topic=topics[0] if topics and len(topics) == 1 else None, include_all=include_all)
    lines.append("")
    lines.append(f"TEAM ({len(roster)} shown):")
    shown_roster = roster[:12]
    if shown_roster:
        names = [("  " if r.get("parent") else "") + str(r["agent"]) for r in shown_roster]  # sub-agents indented
        name_w = min(name_max, max(len(n) for n in names))
        states = [str(r["state"]) for r in shown_roster]
        state_w = max(len(st) for st in states)
        tags = [f"[{r['cli']}/{'warm' if r['cache_warm'] else 'cold'}]" for r in shown_roster]
        tag_w = max(len(t) for t in tags)
        for r, name, st, tag in zip(shown_roster, names, states, tags):
            agent_s = _cut(name, name_w)
            lines.append(
                f"  {agent_s:<{name_w}} {fmt_age(r['age_s']):>5}  {st:<{state_w}} "
                f"{tag:<{tag_w}}  {format_status(r, now_ts())}"
            )

    # Open alerts
    alerts = store.list_alerts(open_only=True, limit=3, topics=topics)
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


def _wait_or_quit(interval_s: float, is_tty: bool) -> bool:
    """Sleep up to interval_s; return True if user pressed 'q' or Ctrl-C on TTY."""
    if not is_tty or not sys.stdin.isatty():
        time.sleep(interval_s)
        return False
    deadline = time.monotonic() + interval_s
    while True:
        rem = deadline - time.monotonic()
        if rem <= 0:
            return False
        r, _, _ = select.select([sys.stdin], [], [], min(0.25, rem))
        if r:
            ch = sys.stdin.read(1)
            if ch in ("q", "Q", "\x03"):
                return True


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
    use_alt = is_tty and not once
    old_tty = None

    try:
        if use_alt:
            sys.stdout.write("\033[?1049h\033[?25l")
            sys.stdout.flush()
            if sys.stdin.isatty():
                try:
                    old_tty = termios.tcgetattr(sys.stdin.fileno())
                    tty.setcbreak(sys.stdin.fileno())
                except Exception:
                    old_tty = None

        while True:
            try:
                frame = render_frame(
                    store, config, sampler, queue_name=queue_name, topics=topics, include_all=include_all
                )
            except StoreBusy as e:
                if once:
                    raise
                frame = f"dasteam top: store busy, retrying ({e})\n"
            if use_alt:
                sys.stdout.write("\033[H\033[J" + frame)
            else:
                sys.stdout.write(frame + "\n")
            sys.stdout.flush()
            if once:
                return 0
            if _wait_or_quit(max(1.0, interval_s), is_tty):
                return 0
    except KeyboardInterrupt:
        return 0
    finally:
        if old_tty is not None:
            try:
                termios.tcsetattr(sys.stdin.fileno(), termios.TCSADRAIN, old_tty)
            except Exception:
                pass
        if use_alt:
            sys.stdout.write("\033[?25h\033[?1049l")
            sys.stdout.flush()
