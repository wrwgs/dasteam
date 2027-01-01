# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Portable `dasteam top` live dashboard (macOS + Linux, native + container)."""

from __future__ import annotations

import os
import re
import select
import shutil
import sys
import termios
import time
import tty
import unicodedata
from dataclasses import dataclass
from typing import Any

from ..branding import BRAND_NAME, WORDMARK, config_forces_plain, use_wordmark
from ..config import DasteamConfig
from ..file_links import dashboard_base_url, linkify_terminal_refs
from ..msg.service import capacity_tag
from ..platform.metrics import HostMetrics, HostSampler
from ..queue.model_status import top_line
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, fmt_age, fmt_age_short
from .snapshot import collect, host_metrics, pr_groups


# Colour codes and OSC 8 hyperlinks (`ESC ]8;;URL ESC \\ text ESC ]8;; ESC \\`) take no columns.
_ANSI_RE = re.compile(r"\033\[[0-9;]*m|\033\]8;[^\033]*\033\\")
LINK_END = "\033]8;;\033\\"


def _char_width(ch: str) -> int:
    """Terminal cell width of one Unicode code point (0 for combining marks, 2 for East Asian Wide/Fullwidth, else 1)."""
    if unicodedata.combining(ch) or unicodedata.category(ch) in ("Mn", "Me", "Cf"):
        return 0
    return 2 if unicodedata.east_asian_width(ch) in ("W", "F") else 1


def _visible_len(text: str) -> int:
    return sum(_char_width(ch) for ch in _ANSI_RE.sub("", text))


def _pad(text: str, width: int) -> str:
    """Left-align `text` in `width` visible columns."""
    return text + " " * max(0, width - _visible_len(text))


def _cut(text: str, width: int) -> str:
    """Cut `text` to `width` visible columns, ending in "~"; colour codes take no columns."""
    if width <= 4 or _visible_len(text) <= width:
        return text
    out: list[str] = []
    seen = 0
    pos = 0
    while pos < len(text):
        m = _ANSI_RE.match(text, pos)
        if m:
            out.append(m.group())
            pos = m.end()
            continue
        ch = text[pos]
        cw = _char_width(ch)
        if seen + cw > width - 1:
            break
        out.append(ch)
        seen += cw
        pos += 1
    tail = (RESET if "\033[" in text else "") + (LINK_END if "\033]8;" in text else "")
    return "".join(out) + "~" + tail


def _pack(segments: list[str], width: int) -> list[str]:
    """Join segments with " | " into as few lines as fit `width`; a segment never splits."""
    out: list[str] = []
    for seg in segments:
        if out and _visible_len(out[-1]) + 3 + _visible_len(seg) <= width:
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


def _mem_breakdown(m: HostMetrics, shards_gib: float, services_gib: float, local_gib: float = 0.0) -> str:
    """Where the header's used memory is: the queue's running shards, its services (with what
    they run, e.g. a compile server's compilers), declared servers agents run outside the queue
    (`local`, e.g. language servers) and the rest (agents, editors, everything else)."""
    used = max(0.0, m.mem_total_gib - m.mem_headroom_gib - (m.mem_slab_gib or 0.0))
    rest = max(0.0, used - shards_gib - services_gib - local_gib)
    local_s = f", local {local_gib:.1f}G" if local_gib else ""
    return f"mem: shards {shards_gib:.1f}G, services {services_gib:.1f}G{local_s}, rest {rest:.0f}G"


def _header(m: HostMetrics, width: int, disk_summary: str | None, *, brand: str = BRAND_NAME) -> list[str]:
    """Host header packed to `width`; the pressure tag appears only when it is not normal."""
    env_tag = "container" if m.is_container else sys.platform
    pressure = "" if m.pressure_level == "normal" else f" [{m.pressure_level}]"
    return _pack(
        [
            f"{brand} top [{env_tag}]",
            f"CPU {m.cpu_busy_pct:.0f}% busy ({m.cores_effective:g}c, runq={m.runq})",
            _mem_tag(m),
            f"DISK {disk_summary or '–'}",
            f"SWAP {m.swap_out_mib_s:.1f} MiB/s{pressure}",
        ],
        width,
    )


RESET = "\033[0m"
_COLORS = {"bold": "1", "dim": "2", "red": "31", "green": "32", "yellow": "33", "blue": "34", "cyan": "36", "gray": "90"}


@dataclass(frozen=True)
class Style:
    """How `top` draws indicators: single-column Unicode glyphs and/or ANSI colour.

    Glyphs are all one column wide (no emoji, which many terminals draw two wide), so the
    columns stay aligned. The plain style is the ASCII text output."""

    glyphs: bool = False
    color: bool = False
    links: bool = False
    wordmark: bool = False

    @classmethod
    def detect(cls, stream: Any, plain: bool = False, *, config: DasteamConfig | None = None) -> "Style":
        """Glyphs when the stream is UTF-8; colour on a terminal unless NO_COLOR or TERM=dumb."""
        if plain:
            return cls()
        utf8 = "utf" in str(getattr(stream, "encoding", "") or "").lower()
        tty_ = bool(getattr(stream, "isatty", lambda: False)())
        color = tty_ and not os.environ.get("NO_COLOR") and os.environ.get("TERM", "") != "dumb"
        return cls(glyphs=utf8, color=color, links=color, wordmark=use_wordmark(stream, plain=plain, config=config))

    def brand(self) -> str:
        """Header brand: the Unicode wordmark when supported, else plain `DasTeam` (`docs/branding.md`)."""
        return WORDMARK if self.wordmark else BRAND_NAME

    def paint(self, text: str, *colors: str) -> str:
        if not self.color or not text or not colors:
            return text
        return f"\033[{';'.join(_COLORS[c] for c in colors)}m{text}{RESET}"

    def rule(self, width: int) -> str:
        return self.paint(("─" if self.glyphs else "-") * width, "dim")

    def title(self, text: str) -> str:
        return self.paint(text, "bold")

    def state(self, state: str) -> str:
        """One roster state: a glyph or two letters, coloured by how reachable the member is."""
        glyph, abbrev, color = _STATES.get(state, ("?", state[:2], ""))
        return self.paint(glyph if self.glyphs else abbrev, *([color] if color else []))

    def role(self, role: str) -> str:
        """One column for a member's role (see _ROLES)."""
        glyph, letter = _ROLES.get(role, _ROLES["member"])
        return glyph if self.glyphs else letter

    def cache(self, cli: str, warm: bool, cli_w: int = 0) -> str:
        """The CLI and its prompt cache; with glyphs the CLI is padded to `cli_w` so the marks align."""
        if not self.glyphs:
            return f"[{cli}/{'warm' if warm else 'cold'}]"
        return f"{cli:<{cli_w}} " + self.paint("▴" if warm else "▾", "yellow" if warm else "blue")

    def prio(self, job: dict[str, Any]) -> str:
        """A job's priority mark. An exclusive job holds its host, above every class: `◆`
        in red, outlined `◇` and dim while its approval is pending or denied (`x` without glyphs).
        Otherwise the class it runs in: `↑` high in red, `·` medium, `↓` low dim (its first letter)."""
        if job.get("exclusive"):
            if not self.glyphs:
                return "x"
            if job.get("approval") in ("pending", "denied", "lapsed"):
                return self.paint("◇", "red", "dim")
            return self.paint("◆", "red")
        prio = str(job["eff_prio"])
        if not self.glyphs:
            return prio[:1]
        glyph, color = {"high": ("↑", "red"), "low": ("↓", "dim")}.get(prio, ("·", ""))
        return self.paint(glyph, *([color] if color else []))

    def host(self, wk: dict[str, Any]) -> str:
        """A host's exclusive mark, after its name: `◆` in red while an exclusive shard holds it,
        outlined `◇` and dim while it drains for a waiting one (` [excl]`, ` [drain]` without glyphs)."""
        if wk.get("exclusive"):
            return self.paint("◆", "red") if self.glyphs else " [excl]"
        if wk.get("draining"):
            return self.paint("◇", "red", "dim") if self.glyphs else " [drain]"
        return ""

    def stale(self, minutes: int | None) -> str:
        if minutes is None:
            return ""
        return self.paint(f"≥{minutes}m" if self.glyphs else f"[>= {minutes}m]", "yellow") + " "

    def waits(self, waits: list[dict[str, Any]]) -> str:
        """What a job's ready shards wait for (`queue.blocked`): its glyphs in yellow, else
        `[wait=cpu,mem]`."""
        if not waits:
            return ""
        if not self.glyphs:
            return f"[wait={','.join(w.get('label') or w['why'] for w in waits)}] "
        return self.paint("".join(dict.fromkeys(w["glyph"] for w in waits)), "yellow") + " "

    def down(self, text: str | None) -> str:
        """A member's outage (`down_tag`), in red."""
        return self.paint(text, "red") + " " if text else ""

    def link(self, text: str, url: str) -> str:
        return f"\033]8;;{url}\033\\{text}{LINK_END}" if self.links else text

    def pr(self, number: int, url: str, state: dict[str, bool] | None) -> str:
        """`#N` linked to the PR: bold when ready, grey with `ᵈ` (`d`) for a draft; then the CI mark (`✓` green: all required
        checks passed, `✗` red: a required check failed, `…` yellow: pending; `+`/`!`/`~`
        without glyphs) and `↓`/`v`
        when stacked on a PR not shown before it. Without colour a draft gets the suffix `d`."""
        state = state or {}
        text = self.link(f"#{number}", url)
        if state.get("draft"):
            # A mark that does not depend on colour (grey is faint on light backgrounds).
            text = (self.paint(text, "gray") if self.color else text) + ("ᵈ" if self.glyphs else "d")
        elif state:
            text = self.paint(text, "bold")  # ready: stands out in light and dark themes
        if state.get("failed"):
            text += self.paint("✗" if self.glyphs else "!", "red")
        elif state.get("passed"):
            text += self.paint("✓" if self.glyphs else "+", "green")
        elif state.get("pending"):
            text += self.paint("…" if self.glyphs else "~", "yellow")
        if state.get("stacked"):
            text += "↓" if self.glyphs else "v"
        return text

    def alert(self) -> str:
        return self.paint("!", "red", "bold")

    def pressure(self, line: str, level: str) -> str:
        tag = f"[{level}]"
        return line.replace(tag, self.paint(tag, "red" if level == "critical" else "yellow"))


# Role -> (glyph, plain letter). Single-column shapes only: circled letters and the like are
# drawn as two-column emoji by some terminals.
_ROLES = {
    "architect": ("★", "A"),
    "manager": ("◆", "M"),
    "developer": ("·", "D"),
    "reviewer": ("◇", "R"),
    "operator": ("▫", "O"),
    "coordinator": ("◈", "C"),
    "member": (" ", "-"),  # no specific role: no mark
}

# Roster state -> (glyph, two-letter code, colour). Two letters keep the plain TEAM list narrow.
_STATES = {
    "listening": ("●", "li", "green"),
    "alive": ("○", "al", "cyan"),
    "silent": ("◌", "si", "red"),
    "done": ("✓", "dn", "dim"),
    "retired": ("✓", "rt", "dim"),
}

# Relative share of the screen rows for each list: jobs, team, alerts, messages.
# Recent messages need only a few lines; they get more only when the other lists are short.
SECTION_WEIGHTS = {"jobs": 6, "team": 12, "alerts": 3, "messages": 3}


# At most this many lines of watched pull requests; they take their rows from the queue.
PR_LINES_MAX = 3


def _pr_watch_lines(watches: list[dict[str, Any]], width: int, st: "Style | None" = None) -> list[str]:
    """Watched pull requests, one run per repository (`  myrepo: #31 ← #32 #30`), wrapped
    under its label and styled by `st`. A stacked PR follows the PR it merges into (`←`, `<-`
    without glyphs); one that is not (its base is not watched, or it is a second PR stacked on
    the same one) keeps the mark `↓`. See `snapshot.pr_groups`."""
    return _pr_lines_of(pr_groups(watches), width, st)


def _pr_lines_of(groups: list[dict[str, Any]], width: int, st: "Style | None" = None) -> list[str]:
    st = st or Style()
    arrow = " ←" if st.glyphs else " <-"
    out: list[str] = []
    for group in groups:
        label = f"  {group['label']}: "
        line, used = label, len(label)
        for chain in group["chains"]:
            for i, pr in enumerate(chain):
                tok = st.pr(pr["number"], pr["url"], pr["state"]) + (arrow if i + 1 < len(chain) else "")
                if used + _visible_len(tok) > width and used > len(label):
                    out.append(line.rstrip())
                    line, used = " " * len(label), len(label)
                line += tok + " "
                used += _visible_len(tok) + 1
        out.append(line.rstrip())
    return out


def _allocate_rows(demand: dict[str, int], weights: dict[str, int], budget: int) -> dict[str, int]:
    """Split `budget` rows between sections in proportion to `weights`, never giving a section
    more rows than it has items: rows a short section does not need go to the others. Every
    section with items gets a row before any gets a second (in `weights` order)."""
    alloc = {k: 0 for k in weights}
    for _ in range(max(0, budget)):
        open_ = [k for k in weights if alloc[k] < demand.get(k, 0)]
        if not open_:
            break
        k = min(open_, key=lambda k: alloc[k] / weights[k])
        alloc[k] += 1
    return alloc


def fmt_cores(cores: float) -> str:
    """CPU in cores with one decimal: `8.6c`."""
    return f"{float(cores):.1f}c"


def _format_workers_line(workers: list[dict[str, Any]], st: Style) -> str:
    """One run per host (the local host first): running shards, the queue's measured CPU against
    the host's CPU budget (`–` before its dispatcher measures it), memory, and its exclusive mark;
    a host whose heartbeats stopped: `offline`."""
    parts: list[str] = []
    for wk in workers:
        name = str(wk.get("name") or "")
        if wk.get("online") is False:
            parts.append(f"{st.paint('@' + name, 'cyan')} offline")
            continue
        run_n = int(wk.get("running") or 0)
        cm = wk.get("cpu_meas")
        cu = ("–" if st.glyphs else "-") if cm is None else f"{float(cm):.1f}"
        cb = float(wk.get("cpu_budget") or 0.0)
        ma = wk.get("mem_avail_gib")
        mr = wk.get("avail_room_gib")
        mem_s = ""
        if ma is not None:
            mem_s = f" {float(ma):.1f}G" + (f"({float(mr):.0f}G)" if mr is not None else "")
        bp = f" [{wk['backpressure']}]" if wk.get("backpressure") else ""
        has = wk.get("capabilities")
        has_s = f" has={','.join(has)}" if has else ""
        parts.append(f"{st.paint('@' + name, 'cyan')}{st.host(wk)} {run_n}r {cu}/{cb:.1f}c{mem_s}{bp}{has_s}")
    return "  workers: " + " | ".join(parts)


def _model_text(model: dict[str, Any] | None, now: float, width: int) -> str | None:
    """`  Model · shadowing · peak 79% · CPU 91% · time 82% within the high estimate (target 90%) · 812 runs
    scored`: the panel's one line (`model_status.top_line`), cut to the width; None without scores."""
    p = (model or {}).get("panel")
    line = top_line(p) if p else None
    return line[:width - 1] if line else None


def _delivered_text(d: dict[str, Any]) -> str:
    """`delivered 1,240 s / 5 min (+80 s unrated)`: standard shard-seconds over the trailing window."""
    w = d.get("window_s")
    per = "" if w is None else (f" / {float(w) / 60:g} min" if float(w) % 60 == 0 else f" / {float(w):g} s")
    unrated = float(d.get("unrated_s") or 0.0)
    return f"delivered {float(d.get('rated_s') or 0.0):,.0f} s{per}" + (f" (+{unrated:,.0f} s unrated)" if unrated >= 0.5 else "")


def _job_worker_tag(job: dict[str, Any], st: Style) -> str:
    """Where a job runs: `@moderato`, or on several hosts each with its running shards and
    measured CPU, `[@moderato×50 3.6c+@allegro×47 8.6c]`."""
    jw = job.get("workers") or {}
    if not jw:
        return ""
    if len(jw) == 1:
        wname = next(iter(jw))
        return st.paint(f"@{wname}", "cyan") + " "
    times = "×" if st.glyphs else "x"
    by_host = job.get("cpu_by_host") or {}
    bits = [(f"@{w}{times}{n}" if n > 1 else f"@{w}") + " " + fmt_cores(by_host.get(w, 0.0))
            for w, n in sorted(jw.items())]
    return st.paint("[" + "+".join(bits) + "]", "cyan") + " "


def render_frame(
    store: LocalStore | RemoteStore,
    config: DasteamConfig,
    sampler: HostSampler,
    *,
    queue_name: str | None = None,
    topics: list[str] | None = None,
    include_all: bool = False,
    style: Style | None = None,
) -> str:
    st = style or Style()
    dash_url = dashboard_base_url(config) if st.links else ""
    link_refs = (lambda s: linkify_terminal_refs(s, dash_url, enabled=True)) if st.links else (lambda s: s)
    term = shutil.get_terminal_size(fallback=(110, 36))
    w, h = term.columns, term.lines
    # Name columns fit their content, up to a share of the terminal width.
    name_max = max(12, w // 4)
    snap = collect(store, config, sampler, queue_name=queue_name, topics=topics, include_all=include_all,
                   job_limit=max(50, h), alert_limit=max(50, h), msg_limit=max(8, h))
    m = host_metrics(snap)
    now = snap["t"]
    brand = BRAND_NAME if (config.plain_brand and config_forces_plain(config)) else st.brand()
    header = _header(m, w, snap["host"]["disk_summary"], brand=brand)
    jobs, roster, alerts, msgs = snap["jobs"], snap["roster"], snap["alerts"], snap["messages"]

    # Fixed lines: header, rule, QUEUE title, blank + TEAM title, blank + ALERTS title (if any),
    # blank + MESSAGES title. The frame uses h - 1 lines, leaving the cursor line free.
    pr_lines = _pr_lines_of(snap["prs"], w, st)
    # Blank + title + up to PR_LINES_MAX lines, taken from the queue's rows.
    pr_rows = 2 + min(len(pr_lines), PR_LINES_MAX) if pr_lines else 0

    q = snap["queue"]
    workers = q.get("workers") or []
    worker_rows = 1 if workers else 0
    model_line = _model_text(q.get("model"), now, w)
    fixed = len(header) + 1 + 1 + worker_rows + (1 if model_line else 0) + 2 + (2 if alerts else 0) + 2
    rows = _allocate_rows(
        {"jobs": len(jobs) + pr_rows, "team": len(roster), "alerts": len(alerts), "messages": len(msgs)},
        SECTION_WEIGHTS,
        h - 1 - fixed,
    )
    pr_take = min(pr_rows, rows["jobs"]) if pr_rows and rows["jobs"] >= 3 else 0
    rows["jobs"] -= pr_take
    # A cut job list spends its last row on the "+N more" line.
    n_jobs = rows["jobs"] if rows["jobs"] >= len(jobs) else max(0, rows["jobs"] - 1)

    lines: list[str] = []
    lines.extend(st.pressure(ln, m.pressure_level) for ln in header)
    lines.append(st.rule(min(w, 120)))

    # Queue section
    mem = q["mem"]
    lines.append(
        st.title(f"QUEUE ({queue_name or 'all'}):") + f" {len(jobs)} active jobs | {q['running']} running, {q['ready']} ready"
        + (f" | {_mem_breakdown(m, mem['shards'], mem['services'], mem['local'])}" if mem else "")
        + (f" | {_delivered_text(q['delivered'])}" if q.get("delivered") else "")
    )
    if workers:
        lines.append(_format_workers_line(workers, st))
    if model_line:
        lines.append(model_line)

    shown_jobs = jobs[:n_jobs]
    if shown_jobs:
        who_w = min(name_max, max(len(str(j["who"])) for j in shown_jobs))
        # <priority> r<running shards> s<done shards>/<total shards>
        run_strs = [f"r{j['running']}" for j in shown_jobs]
        shards_strs = [f"s{j['done']}/{len(j['shards'])}" for j in shown_jobs]
        run_w = max(len(s) for s in run_strs)
        cpu_strs = [fmt_cores(j["cpu_cores"]) for j in shown_jobs]
        cpu_w = max(len(s) for s in cpu_strs)
        shards_w = max(len(s) for s in shards_strs)
        for j, cpu_s, run_str, sh_s in zip(shown_jobs, cpu_strs, run_strs, shards_strs):
            age = fmt_age(now - float(j["created_at"]))
            who_s = _cut(str(j["who"]), who_w)
            wtag = _job_worker_tag(j, st)
            lines.append(
                f"  {cpu_s:>{cpu_w}} {st.prio(j)} {run_str:<{run_w}} {sh_s:<{shards_w}} "
                f"{who_s:<{who_w}} {j['mem_gib']:5.1f}G {age:>5}  {wtag}{st.waits(j.get('waits') or [])}{link_refs(str(j['label']))}"
            )
    if rows["jobs"] and len(jobs) > n_jobs:
        lines.append(f"  ... +{len(jobs) - n_jobs} more active jobs")

    # Watched pull requests
    if pr_take:
        n_prs = sum(len(c) for g in snap["prs"] for c in g["chains"])
        lines.append("")
        lines.append(st.title(f"PR WATCHES ({n_prs}):"))
        shown_pr = pr_lines[: pr_take - 2]
        if len(shown_pr) < len(pr_lines):
            shown_pr[-1] += " ..."  # more below; the frame clips it to the width
        lines.extend(shown_pr)

    # Roster section (aligned dynamic columns)
    shown_roster = roster[: rows["team"]]
    lines.append("")
    lines.append(st.title(f"TEAM ({len(shown_roster)}/{len(roster)} shown):" if len(shown_roster) < len(roster)
                          else f"TEAM ({len(roster)} shown):"))
    if shown_roster:
        # Sub-agents indented; each name after its role mark.
        names = [("  " if r.get("parent") else "") + st.role(str(r.get("role") or "member")) + " " + str(r["agent"]) for r in shown_roster]
        name_w = min(name_max, max(len(n) for n in names))
        # Indicators are padded by their plain width: colour codes take no columns.
        states = [st.state(str(r["state"])) for r in shown_roster]
        state_w = max(_visible_len(x) for x in states)
        cli_w = max(len(str(r["cli"])) for r in shown_roster)
        tags = [st.cache(str(r["cli"]), bool(r["cache_warm"]), cli_w) for r in shown_roster]
        tag_w = max(_visible_len(t) for t in tags)
        # What each managed session holds, in a column only where a host has cgroups for them.
        mems = [f"{r['session_mem']['mem_gib']:.1f}G" if r.get("session_mem") else "" for r in shown_roster]
        mem_w = max(len(x) for x in mems)
        for r, name, state_s, tag, mem_s in zip(shown_roster, names, states, tags, mems):
            agent_s = _cut(name, name_w)
            lines.append(
                f"  {agent_s:<{name_w}} {fmt_age_short(r['age_s']):>4} {_pad(state_s, state_w)} "
                f"{_pad(tag, tag_w)}  {f'{mem_s:>{mem_w}}  ' if mem_w else ''}{st.stale(r['stale_min'])}{st.down(r.get('down_text'))}{capacity_tag(r)}{link_refs(str(r['status']))}".rstrip()
            )

    # Open alerts
    if alerts:
        lines.append("")
        lines.append(st.title(f"ALERTS ({len(alerts)} open):"))
        for a in alerts[: rows["alerts"]]:
            lines.append(f"  {st.alert()}#{a['id']} [{a['kind']}] {link_refs(str(a['detail']))}")

    # Recent messages (oldest first from the store): the newest that fit, newest on top
    shown_msgs = list(reversed(msgs[-rows["messages"]:])) if rows["messages"] else []
    lines.append("")
    lines.append(st.title(f"RECENT MESSAGES ({len(shown_msgs)}):"))
    for msg in shown_msgs:
        lines.append("  " + link_refs(str(msg["headline"])))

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
    plain: bool = False,
) -> int:
    style = Style.detect(sys.stdout, plain=plain, config=config)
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
                    store, config, sampler, queue_name=queue_name, topics=topics, include_all=include_all,
                    style=style,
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
