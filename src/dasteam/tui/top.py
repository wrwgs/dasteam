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
from dataclasses import dataclass
from typing import Any

from ..config import DasteamConfig
from ..daemon.github import pr_display_state, pr_url
from ..msg.service import format_message_headline, stale_status_minutes
from ..platform.metrics import HostMetrics, HostSampler
from ..store.client import RemoteStore
from ..store.db import LocalStore
from ..util import StoreBusy, fmt_age, fmt_age_short, now_ts


# Colour codes and OSC 8 hyperlinks (`ESC ]8;;URL ESC \\ text ESC ]8;; ESC \\`) take no columns.
_ANSI_RE = re.compile(r"\033\[[0-9;]*m|\033\]8;[^\033]*\033\\")
LINK_END = "\033]8;;\033\\"


def _visible_len(text: str) -> int:
    return len(_ANSI_RE.sub("", text))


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
    while pos < len(text) and seen < width - 1:
        m = _ANSI_RE.match(text, pos)
        if m:
            out.append(m.group())
            pos = m.end()
            continue
        out.append(text[pos])
        seen += 1
        pos += 1
    tail = (RESET if "\033[" in text else "") + (LINK_END if "\033]8;" in text else "")
    return "".join(out) + "~" + tail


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


def _mem_breakdown(m: HostMetrics, shards_gib: float, services_gib: float, local_gib: float = 0.0) -> str:
    """Where the header's used memory is: the queue's running shards, its services (with what
    they run, e.g. a compile server's compilers), declared servers agents run outside the queue
    (`local`, e.g. language servers) and the rest (agents, editors, everything else)."""
    used = max(0.0, m.mem_total_gib - m.mem_headroom_gib - (m.mem_slab_gib or 0.0))
    rest = max(0.0, used - shards_gib - services_gib - local_gib)
    local_s = f", local {local_gib:.1f}G" if local_gib else ""
    return f"mem: shards {shards_gib:.1f}G, services {services_gib:.1f}G{local_s}, rest {rest:.0f}G"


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

    @classmethod
    def detect(cls, stream: Any, plain: bool = False) -> "Style":
        """Glyphs when the stream is UTF-8; colour on a terminal unless NO_COLOR or TERM=dumb."""
        if plain:
            return cls()
        utf8 = "utf" in str(getattr(stream, "encoding", "") or "").lower()
        tty_ = bool(getattr(stream, "isatty", lambda: False)())
        color = tty_ and not os.environ.get("NO_COLOR") and os.environ.get("TERM", "") != "dumb"
        return cls(glyphs=utf8, color=color, links=color)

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

    def prio(self, prio: str) -> str:
        if not self.glyphs:
            return prio[:1]
        glyph, color = {"high": ("↑", "red"), "low": ("↓", "dim")}.get(prio, ("·", ""))
        return self.paint(glyph, *([color] if color else []))

    def stale(self, minutes: int | None) -> str:
        if minutes is None:
            return ""
        return self.paint(f"≥{minutes}m" if self.glyphs else f"[>= {minutes}m]", "yellow") + " "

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


def _pr_stacks(prs: dict[int, dict[str, Any] | None]) -> list[list[int]]:
    """Watched PRs of one repository as stack chains, bottom first: a stacked PR follows the
    watched PR whose head branch it merges into. Of several PRs stacked on one, the lowest
    continues the chain and the others start their own. Chains are ordered by their first PR."""
    by_head: dict[str, int] = {}
    for n in sorted(prs):
        head = ((prs[n] or {}).get("pr") or {}).get("head_ref")
        if head:
            by_head.setdefault(head, n)
    children: dict[int, list[int]] = {}
    has_parent: set[int] = set()
    for n in sorted(prs):
        pr = (prs[n] or {}).get("pr") or {}
        p = by_head.get(pr.get("base")) if pr.get("stacked") else None
        if p is not None and p != n:
            children.setdefault(p, []).append(n)
            has_parent.add(n)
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


def _pr_watch_lines(watches: list[dict[str, Any]], width: int, st: "Style | None" = None) -> list[str]:
    """Watched pull requests, one run per repository (`  verex: #31 ← #32 #30`), wrapped
    under its label and styled by `st`. A stacked PR follows the PR it merges into (`←`, `<-`
    without glyphs); one that is not (its base is not watched, or it is a second PR stacked on
    the same one) keeps the mark `↓`. A repository is named without its owner unless that is
    ambiguous. A PR's state comes from its most recently
    polled watch."""
    st = st or Style()
    latest: dict[tuple[str, int], dict[str, Any]] = {}
    for pw in watches:
        key = (pw["repo"], pw["number"])
        if key not in latest or pw.get("polled_at", 0) > latest[key].get("polled_at", 0):
            latest[key] = pw
    by_repo: dict[str, dict[int, dict[str, Any] | None]] = {}
    for (repo, number), pw in latest.items():
        by_repo.setdefault(repo, {})[number] = pw.get("snapshot")
    names = [r.split("/", 1)[1] for r in by_repo]
    arrow = " ←" if st.glyphs else " <-"
    out: list[str] = []
    for repo in sorted(by_repo):
        short = repo.split("/", 1)[1]
        label = f"  {short if names.count(short) == 1 else repo}: "
        line, used = label, len(label)
        for chain in _pr_stacks(by_repo[repo]):
            for i, n in enumerate(chain):
                state = pr_display_state(by_repo[repo][n])
                if state and i > 0:
                    state = {**state, "stacked": False}  # the chain shows what it is stacked on
                tok = st.pr(n, pr_url(repo, n), state) + (arrow if i + 1 < len(chain) else "")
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
    term = shutil.get_terminal_size(fallback=(110, 36))
    w, h = term.columns, term.lines
    # Name columns fit their content, up to a share of the terminal width.
    name_max = max(12, w // 4)
    m = sampler.sample(0.0)
    now = now_ts()
    header = _header(m, w)

    # Gather every list first, then size the lists to the terminal height.
    jobs = store.list_jobs(queue_name=queue_name, active_only=True, limit=max(50, h))
    roster = store.who(topic=topics[0] if topics and len(topics) == 1 else None, include_all=include_all)
    alerts = store.list_alerts(open_only=True, limit=max(50, h), topics=topics)
    msgs = store.recent_messages(topics=topics, limit=max(8, h))

    # Fixed lines: header, rule, QUEUE title, blank + TEAM title, blank + ALERTS title (if any),
    # blank + MESSAGES title. The frame uses h - 1 lines, leaving the cursor line free.
    slugs = {t.lower() for t in topics} if topics else None
    watches = [pw for pw in store.list_pr_watches() if slugs is None or pw["topic"] in slugs]
    pr_lines = _pr_watch_lines(watches, w, st)
    # Blank + title + up to PR_LINES_MAX lines, taken from the queue's rows.
    pr_rows = 2 + min(len(pr_lines), PR_LINES_MAX) if pr_lines else 0

    fixed = len(header) + 1 + 1 + 2 + (2 if alerts else 0) + 2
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
    running_n = sum(sum(1 for s in j["shards"] if s["state"] == "running") for j in jobs)
    queued_n = sum(sum(1 for s in j["shards"] if s["state"] == "ready") for j in jobs)

    # Live per-job CPU% (prefer dispatcher EMA in last_tick; fallback to running shards' cpu_s/elapsed)
    job_cpu_cores: dict[str, float] = {}
    job_mem: dict[str, float] = {}
    services_gib = 0.0
    seen_queues = {str(j.get("queue") or "default") for j in jobs}
    for qn in seen_queues:
        try:
            lt = store.get_queue_meta(qn, "last_tick") or {}
            for jid, c in (lt.get("job_cpu_cores") or {}).items():
                job_cpu_cores[str(jid)] = float(c)
            for jid, g in (lt.get("job_mem_gib") or {}).items():
                job_mem[str(jid)] = float(g)
            services_gib += sum(float(g) for g in (lt.get("services_mem_gib") or {}).values())

        except Exception:
            pass
    # Local servers as reported by every container's guards (listeners and the dispatcher).
    try:
        local_gib = sum(
            float(g) for rep in store.current_services(prefix="local:") for g in (rep.get("local_mem_gib") or {}).values()
        )
    except Exception:
        local_gib = 0.0
    lines.append(
        st.title(f"QUEUE ({queue_name or 'all'}):") + f" {len(jobs)} active jobs | {running_n} running, {queued_n} ready"
        + (f" | {_mem_breakdown(m, sum(job_mem.values()), services_gib, local_gib)}" if job_mem or services_gib or local_gib else "")
    )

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
    shown_jobs = ranked_jobs[:n_jobs]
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
            # Current memory from the dispatcher's last tick; the recorded peak until it reports.
            peak = job_mem.get(j["id"], sum(float(s.get("peak_gib") or 0.0) for s in run_s))
            age = fmt_age(now - float(j["created_at"]))
            who_s = _cut(str(j["who"]), who_w)
            lines.append(
                f"  {cpu_pct:4.0f}% {st.prio(j['prio'])} {run_str:<{run_w}} {sh_s:<{shards_w}} "
                f"{who_s:<{who_w}} {peak:5.1f}G {age:>5}  {j['label']}"
            )
    if rows["jobs"] and len(jobs) > n_jobs:
        lines.append(f"  ... +{len(jobs) - n_jobs} more active jobs")

    # Watched pull requests
    if pr_take:
        n_prs = len({(pw["repo"], pw["number"]) for pw in watches})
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
        for r, name, state_s, tag in zip(shown_roster, names, states, tags):
            agent_s = _cut(name, name_w)
            lines.append(
                f"  {agent_s:<{name_w}} {fmt_age_short(r['age_s']):>4} {_pad(state_s, state_w)} "
                f"{_pad(tag, tag_w)}  {st.stale(stale_status_minutes(r, now))}{r['status']}".rstrip()
            )

    # Open alerts
    if alerts:
        lines.append("")
        lines.append(st.title(f"ALERTS ({len(alerts)} open):"))
        for a in alerts[: rows["alerts"]]:
            lines.append(f"  {st.alert()}#{a['id']} [{a['kind']}] {a['detail']}")

    # Recent messages (oldest first from the store): the newest that fit, newest on top
    shown_msgs = list(reversed(msgs[-rows["messages"]:])) if rows["messages"] else []
    lines.append("")
    lines.append(st.title(f"RECENT MESSAGES ({len(shown_msgs)}):"))
    for msg in shown_msgs:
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
    plain: bool = False,
) -> int:
    style = Style.detect(sys.stdout, plain=plain)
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
