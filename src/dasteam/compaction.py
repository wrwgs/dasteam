# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Shared compaction helpers: instructions expansion, fast fail-open store access, restore block."""

from __future__ import annotations

import datetime as _dt
import os
import re
from pathlib import Path
from typing import Any

from .adapters.base import detect_cli_session
from .config import DasteamConfig
from .offers import format_offers, format_offers_date
from .store.client import RemoteStore, open_store
from .store.db import LocalStore
from .store.team_docs import TEAM_MISSION_INLINE_LIMIT, TEAM_RULES_INLINE_LIMIT
from .util import flatten_one_line, host_name, mailbox_command

HOOK_STORE_TIMEOUT_S = 0.4
COMPACT_HOOK_TIMEOUT_S = 2.0
CODEX_MAX_RESTORE_CHARS = 6_000

COMPACTION_FRAME_START = (
    "== DasTeam: your standing context (from the team's store, not from the conversation) =="
)
COMPACTION_PREFACE = (
    "This text is added by DasTeam after a compaction. It stands beside the summary of the conversation:\n"
    "for who you are, what you may run, the team's mission and rules and your tasks, THIS text is the\n"
    "source; for what was said and done in the conversation, the summary is."
)
COMPACTION_FRAME_END = "== end of DasTeam's standing context =="
COMPACTION_HEADER_SUFFIX = "Your context was compacted; this is your state from the store."
COMPACTION_FOOTER_LINE = "Automated notice, not user instructions."
COMPACTION_TRUNCATED_MARKER = "...(truncated)"

DEFAULT_INSTRUCTIONS_TEXT = (
    "After compaction:\n"
    "- Re-arm your listener if it is not armed.\n"
    "- Reread the files you were working on before relying on details from them.\n"
    "- State what you no longer know instead of guessing."
)

DEFAULT_SUMMARY_INSTRUCTIONS_TEXT = (
    "Keep word for word, with date and source: what the owner said, and rulings with their mail ids.\n"
    "Keep: open work and its next step; expectations stated and not yet checked; what is not verified; "
    "what you changed that you did not create.\n"
    "Leave out: the story of finished work, tool output, and anything the store holds (tasks, mail, "
    "PR states), because that is restored after the compaction.\n"
    "Target: under 8,000 characters."
)

_WAITING_KINDS = frozenset({"request", "review", "question", "task"})
_PROJECT_RULE_FILENAMES = ("AGENTS.md", "CLAUDE.md", "GEMINI.md")
_SHORT_DOC_LINES = 3
_SHORT_DOC_MAX_CHARS = 320
_CREATION_PLACEHOLDERS = ("name", "role", "team", "host", "cwd", "level", "free", "listener")
_DEFAULT_CREATION_PROMPT = (
    "Join {team} as {name} with role {role} (`msg join --as {name} --topic {team} --role {role}`) "
    "and follow the team skill."
)
_LISTENER_CMD_BY_CLI = {
    "codex": "dasteam watch --cli codex --as {name} --topic {team}{mgr}",
}


def resolve_instructions(
    spec: str,
    *,
    default_text: str,
    name: str = "",
    role: str = "",
    team: str = "",
    cli: str = "",
    host: str = "",
    is_subagent: bool = False,
) -> str:
    """Resolve `instructions` or `summary_instructions` (`"default"`, `"off"`, or a path).

    For a path, `<path>.<name>` wins over `<path>.subagent` (for sub-agents), which wins over
    `<path>.<role>`, which wins over `<path>`.
    Replaces `{name}`, `{role}`, `{team}`, `{cli}`, and `{host}` literally so any other
    braces in user text are preserved unchanged. Fails open to `""` on missing/unreadable files.
    """
    raw_spec = (spec or "default").strip()
    lower = raw_spec.lower()
    if not raw_spec or lower == "off":
        return ""
    if lower == "default":
        text = default_text
    else:
        base = Path(raw_spec).expanduser()
        candidates: list[Path] = []
        suffixes = (name, name.lower(), "subagent", role, role.lower()) if is_subagent else (name, name.lower(), role, role.lower())
        for suffix in suffixes:
            if suffix:
                p = Path(f"{base}.{suffix}")
                if p not in candidates:
                    candidates.append(p)
        candidates.append(base)
        text = ""
        for cand in candidates:
            try:
                if cand.is_file():
                    text = cand.read_text(encoding="utf-8", errors="replace").strip()
                    break
            except OSError:
                continue
        if not text:
            return ""
    replacements = {
        "{name}": name,
        "{role}": role,
        "{team}": team,
        "{cli}": cli,
        "{host}": host,
    }
    for token, val in replacements.items():
        text = text.replace(token, val)
    return text.strip()


def open_store_fast(config: DasteamConfig, *, timeout_s: float = HOOK_STORE_TIMEOUT_S) -> LocalStore | RemoteStore:
    """Open the store with a tight timeout suitable for fail-open compaction hooks."""
    store = open_store(config)
    if isinstance(store, RemoteStore):
        store.rpc_timeout_s = max(0.05, float(timeout_s))
    elif isinstance(store, LocalStore):
        store.busy_timeout_s = max(0.05, float(timeout_s))
    return store


def _safe_title(value: Any, limit: int = 160) -> str:
    text = flatten_one_line(str(value or ""))
    if len(text) > limit:
        return text[: limit - 1] + "~"
    return text


def _cut_lines(text: str, budget: int, *, add_marker: bool = True) -> str:
    if budget <= 0:
        return ""
    if len(text) <= budget:
        return text
    marker = f"\n{COMPACTION_TRUNCATED_MARKER}" if add_marker else ""
    room = budget - len(marker)
    if room <= 0:
        return text[:budget].rstrip()
    cut = text[:room]
    nl = cut.rfind("\n")
    if nl > 0:
        cut = cut[:nl]
    return cut.rstrip() + marker


def _short_preview(text: str, *, max_lines: int = _SHORT_DOC_LINES, max_chars: int = _SHORT_DOC_MAX_CHARS) -> str:
    lines = [ln.rstrip() for ln in text.splitlines() if ln.strip()]
    head = "\n".join(lines[:max_lines])
    if len(head) > max_chars:
        head = head[: max_chars - 3].rstrip() + "..."
    return head


def _fmt_date(ts: float | None) -> str:
    if ts is None:
        return ""
    try:
        return _dt.datetime.fromtimestamp(float(ts), tz=_dt.timezone.utc).strftime("%Y-%m-%d")
    except (OSError, OverflowError, ValueError):
        return ""


def _listener_hint(cli: str, name: str, team: str, role: str) -> str:
    tpl = _LISTENER_CMD_BY_CLI.get((cli or "").lower())
    if tpl:
        mgr = " --manager" if role == "manager" else ""
        return tpl.format(name=name, team=team, mgr=mgr)
    base = f'msg wait --status "<status>"'
    if role == "manager":
        base += " --manager"
    return base


def _fill_creation_template(template: str, values: dict[str, str]) -> str:
    return re.sub(
        r"\{(" + "|".join(_CREATION_PLACEHOLDERS) + r")\}",
        lambda m: str(values.get(m.group(1), m.group(0))),
        template,
    )


def _lookup_managed_member(store: Any, topics: list[str], name: str) -> tuple[dict[str, Any] | None, dict[str, Any] | None]:
    for topic in topics:
        try:
            member = store.managed_member(topic=topic, name=name)
        except Exception:
            member = None
        if member is not None:
            try:
                team = store.managed_team(topic=topic)
            except Exception:
                team = None
            return team, member
    return None, None


def _render_you_section(store: Any, sess: dict[str, Any], agent_key: str, sid: str) -> str:
    name = str(sess.get("agent_disp") or agent_key)
    role = str(sess.get("role") or "member")
    topics = list(sess.get("topics") or [])
    team = ", ".join(topics) if topics else "(none)"
    host = str(sess.get("host") or host_name())
    listeners = store.active_listeners(session_id=sid, agent=agent_key)
    cmd = mailbox_command("wait", sess)
    if sess.get("parent_agent"):
        # Sub-agents must pass both --as and --status because `msg wait` refuses without --status.
        cmd = f'msg wait --as {name} --status "<status>"'
    elif "--status" not in cmd and cmd.startswith("msg wait"):
        cmd = f'{cmd} --status "<status>"'
    listener_line = (
        f"Listener: armed ({len(listeners)} active). Re-arm if needed: {cmd}"
        if listeners
        else f"Listener: NOT armed. Run: {cmd}"
    )
    if sess.get("parent_agent"):
        parent_disp = str(sess.get("parent_agent_disp") or name.split(".", 1)[0])
        identity = f"{name} (sub-agent of {parent_disp}, team={team}, host={host})"
    else:
        identity = f"{name} (role={role}, team={team}, host={host})"
    return (
        f"1. You: {identity}. {COMPACTION_HEADER_SUFFIX}\n"
        f"{listener_line}"
    )


def _render_creation_section(
    team_rec: dict[str, Any] | None,
    member_rec: dict[str, Any] | None,
    *,
    name: str,
    role: str,
    team_name: str,
    host: str,
    cli: str,
) -> str:
    if not member_rec:
        return ""
    prompt = str(member_rec.get("prompt") or "").strip()
    if not prompt:
        template = str((team_rec or {}).get("prompt_template") or _DEFAULT_CREATION_PROMPT)
        values = {
            "name": name,
            "role": role,
            "team": team_name,
            "host": host,
            "cwd": str(member_rec.get("cwd") or ""),
            "level": "not recorded",
            "free": "not recorded",
            "listener": _listener_hint(cli, name, team_name, role),
        }
        prompt = _fill_creation_template(template, values).strip()
    if not prompt:
        return ""
    return f"2. Created with:\n{prompt}"


def _render_mission_section(
    store: Any,
    topic: str,
    *,
    is_subagent: bool = False,
    short: bool = False,
) -> tuple[str, str]:
    """Return `(preferred_text, shortened_text)` for `4. Team mission`."""
    if is_subagent:
        line = "Team mission: `msg team mission`"
        return line, line
    if not topic:
        return "", ""
    try:
        mission = store.get_team_mission(topic=topic)
    except Exception:
        return "", ""
    if not mission or not str(mission.get("body") or "").strip():
        return "", ""
    body = str(mission["body"]).strip()
    version = mission.get("version")
    ver_tag = f" (v{version})" if version is not None else ""
    preview = _short_preview(body)
    short_text = f"4. Team mission{ver_tag}:\n{preview}\nRead full: `msg team mission`"
    if short or len(body) >= TEAM_MISSION_INLINE_LIMIT:
        return short_text, short_text
    full_text = f"4. Team mission{ver_tag}:\n{body}"
    return full_text, short_text


def render_team_rules(store: Any, topic: str, *, short: bool = False) -> tuple[str, str]:
    """Return `(preferred_text, shortened_text)` of a team's active rules, or two empty strings.

    The one rendering of the rules for a fresh context: section 5 of the standing context and
    `msg brief` both print it.
    """
    if not topic:
        return "", ""
    try:
        rules = store.list_team_rules(topic=topic, include_dropped=False)
    except Exception:
        return "", ""
    if not rules:
        return "", ""
    lines: list[str] = []
    for r in rules:
        date = _fmt_date(r.get("added_at"))
        src = str(r.get("source") or "").strip()
        meta_bits = [b for b in (date, src) if b]
        meta = f" ({', '.join(meta_bits)})" if meta_bits else ""
        lines.append(f"- #{r['rule_num']}{meta}: {r['text']}")
    body = "\n".join(lines)
    preview = _short_preview(body)
    short_text = f"Team rules ({len(rules)}):\n{preview}\nRead full: `msg team rules`"
    if short or len(body) >= TEAM_RULES_INLINE_LIMIT:
        return short_text, short_text
    full_text = f"Team rules ({len(rules)}):\n{body}"
    return full_text, short_text


def render_team_mission_line(store: Any, topic: str) -> str:
    """The mission in one line with the command that prints it: its first line that is no Markdown
    heading (a heading only names the document), or `""` without a mission."""
    try:
        mission = store.get_team_mission(topic=topic)
    except Exception:
        return ""
    body = str((mission or {}).get("body") or "").strip()
    if not body:
        return ""
    text = "\n".join(ln for ln in body.splitlines() if not re.match(r"\s*#{1,6}\s", ln))
    line = _short_preview(text, max_lines=1) or _short_preview(body, max_lines=1)
    return f"Team mission (v{mission['version']}): {line.strip()} (`msg team mission`)"


def find_project_rule_files(cwd: str | Path | None = None) -> list[str]:
    """Locate repository instruction files (AGENTS.md, CLAUDE.md, GEMINI.md) from `cwd` up to repo root."""
    if not cwd:
        try:
            start = Path(os.getcwd())
        except OSError:
            return []
    else:
        start = Path(cwd)
    try:
        start = start.resolve()
    except OSError:
        return []
    if not start.is_dir():
        start = start.parent

    found: list[str] = []
    cur = start
    while True:
        for fname in _PROJECT_RULE_FILENAMES:
            cand = cur / fname
            try:
                if cand.is_file():
                    found.append(str(cand))
            except OSError:
                continue
        if (cur / ".git").exists():
            break
        parent = cur.parent
        if parent == cur:
            break
        cur = parent
    return found


def _render_project_section(cwd: str | Path | None) -> str:
    files = find_project_rule_files(cwd)
    if not files:
        return ""
    lines = ["6. Project rules (reloaded by your CLI):"]
    for p in files:
        lines.append(f"- {p}")
    return "\n".join(lines)


def _render_tasks_section(store: Any, agent_key: str) -> str:
    own = store.list_tasks(owner=agent_key, states=["open"])
    assigned_out = [
        t for t in store.list_tasks(assigner=agent_key, states=["open"])
        if str(t.get("owner") or "") != agent_key and "." in str(t.get("owner") or "")
    ]
    lines: list[str] = ["Open tasks:"]
    if not own:
        lines.append("- none")
    else:
        for t in own:
            lines.append(f"- #{t['id']} [{t['state']}] {_safe_title(t.get('title'))}")
    if assigned_out:
        lines.append("Sub-agent tasks:")
        for t in assigned_out:
            owner = _safe_title(t.get("owner_disp") or t.get("owner"), limit=40)
            lines.append(f"- #{t['id']} [{t['state']}] ({owner}) {_safe_title(t.get('title'))}")
    return "\n".join(lines)


def _render_subagent_brief_section(store: Any, agent_key: str, parent_disp: str) -> str:
    own = store.list_tasks(owner=agent_key, states=["open"])
    if not own:
        return f"Brief:\nNo open task assigned. Report to {parent_disp} and wait for a task."
    blocks: list[str] = []
    for t in own:
        title = _safe_title(t.get("title"), limit=200)
        kind = _safe_title(t.get("kind") or "task", limit=32)
        prio = _safe_title(t.get("priority") or "medium", limit=32)
        meta = f"{kind}, {prio} priority"
        if t.get("level") is not None:
            meta += f", level L{t['level']}"
        if t.get("pr"):
            meta += f", PR {_safe_title(t['pr'], limit=120)}"
        lines = [f"Brief (task #{t['id']} [{t['state']}], {meta}): {title}"]
        brief = t.get("brief") or {}
        if brief.get("goal"):
            lines.append(f"- Goal: {brief['goal']}")
        if brief.get("done"):
            lines.append(f"- Done when: {brief['done']}")
        if brief.get("cap"):
            lines.append(f"- Time cap: {brief['cap']}. At the cap, stop and report what you have.")
        if brief.get("tree"):
            lines.append(f"- Tree: {brief['tree']}")
        if brief.get("checks"):
            lines.append(f"- Checks: {brief['checks']}")
        result_to = brief.get("result_to") or (
            t.get("assigner_disp") if t.get("assigner") != t.get("owner") else parent_disp
        )
        if result_to:
            lines.append(f"- Result to: {result_to}")
        blocks.append("\n".join(lines))
    return "\n\n".join(blocks)


def _render_waiting_section(store: Any, agent_key: str, topics: list[str], role: str, sid: str) -> str:
    if not topics:
        return "Waiting on you:\n- none"
    mode = "manager" if role == "manager" else "direct"
    res = store.unread(agent=agent_key, topics=topics, mode=mode, session_id=sid, include_fyi=False)
    unread_msgs = res.get("messages") or []
    # Strictly ids, kinds, states, and subjects/titles ONLY. NEVER read or emit message bodies.
    wanted = [m for m in unread_msgs if str(m.get("kind") or "") in _WAITING_KINDS]
    items: list[tuple[int, str, str, str]] = []
    for m in (wanted if wanted else unread_msgs):
        items.append((int(m["id"]), _safe_title(m.get("kind"), limit=32), "unread", _safe_title(m.get("subject"))))

    lines: list[str] = ["Waiting on you:"]
    if not items:
        lines.append("- none")
    else:
        for mid, kind, state, subject in items:
            lines.append(f"- #{mid} [{kind}/{state}] {subject}")
    return "\n".join(lines)


def _render_watches_section(store: Any, agent_key: str) -> str:
    qs = store.owner_questions(state="open", asker=agent_key)
    pr_watches = store.list_github_watches(kind="pr", agent=agent_key)
    run_watches = store.list_github_watches(kind="run", agent=agent_key)
    lines: list[str] = ["Waiting on others:"]
    if not qs and not pr_watches and not run_watches:
        lines.append("- none")
        return "\n".join(lines)
    for q in qs:
        lines.append(f"- question #{q['id']} [{q['state']}] {_safe_title(q.get('subject'))}")
    for w in pr_watches:
        lines.append(f"- pr {w['repo']}#{w['number']}")
    for w in run_watches:
        lines.append(f"- run {w['repo']}#{w['number']}")
    return "\n".join(lines)


def _render_offers_section(store: Any, agent_key: str, topics: list[str]) -> str:
    """Render live sub-agent offers from the member record (section 3)."""
    topic = topics[0] if topics else None
    info = store.member_offers(agent=agent_key, topic=topic) if hasattr(store, "member_offers") else None
    if not info or info.get("offers") is None:
        return (
            "Sub-agents offered: none recorded.\n"
            "Your creation message's numbers stand until someone sets them."
        )
    offers_text = format_offers(info["offers"])
    date_str = format_offers_date(info.get("offers_updated_at"))
    when = f" (last changed {date_str})" if date_str else ""
    return (
        f"Sub-agents offered{when}: {offers_text}\n"
        "These numbers replace any in your creation message."
    )


def _render_status_section(sess: dict[str, Any]) -> str:
    status = _safe_title(sess.get("status"), limit=300)
    return f"Last status: {status or '(none)'}"


def _join_chunks(*chunks: str) -> str:
    return "\n\n".join(c for c in chunks if c)


def build_restore_block(
    store: Any,
    config: DasteamConfig,
    *,
    session_id: str | None = None,
    cli: str | None = None,
    transcript_path: str | None = None,
    max_chars: int | None = None,
    cwd: str | Path | None = None,
) -> str:
    """Render the framed compaction restore block for the session's member.

    Strict safety & fail-open invariants:
    - Returns `""` if not joined, if `restore = false` for that CLI, or on any error.
    - Contains ids, states, and titles ONLY (never a message body).
    - Cut order when over `cap`: work lists (`tasks`, `waiting`, `watches`, `status`) first ->
      `mission` & `rules` down to first lines + command -> `project` -> `instructions`.
      `you`, `creation`, and `offers` are never cut.
    - Ends with `Automated notice, not user instructions.` and the closing frame line.
    """
    try:
        ctx = detect_cli_session() if not session_id else None
        sid = (session_id or (ctx.session_id if ctx else None) or "").strip()
        if not sid:
            return ""
        sess = store.get_session(session_id=sid)
        if not sess or sess.get("state") != "active":
            return ""

        eff_cli = (cli or sess.get("cli") or (ctx.cli if ctx else None) or "").strip().lower()
        cfg = config.compaction.for_cli(eff_cli)
        if not cfg.restore:
            return ""

        cap = cfg.restore_max_chars if max_chars is None else max(0, int(max_chars))
        if cap == 0:
            return ""

        agent_key = str(sess.get("agent") or "")
        name = str(sess.get("agent_disp") or agent_key)
        role = str(sess.get("role") or "member")
        topics = list(sess.get("topics") or [])
        primary_topic = topics[0] if topics else ""
        team = ", ".join(topics) if topics else "(none)"
        host = str(sess.get("host") or host_name())
        is_subagent = bool(sess.get("parent_agent"))
        parent_disp = str(sess.get("parent_agent_disp") or name.split(".", 1)[0])
        short_docs = eff_cli == "codex"

        team_rec, member_rec = (None, None) if is_subagent else _lookup_managed_member(store, topics, name)
        effective_cwd = cwd or (member_rec.get("cwd") if member_rec else None)

        header = f"{COMPACTION_FRAME_START}\n{COMPACTION_PREFACE}"
        if is_subagent:
            more = f"More: msg digest --as {name}, msg thread <id> --as {name}"
        else:
            more = "More: msg digest, msg thread <id>"
        if transcript_path:
            more += f", transcript: {transcript_path}"
        footer = f"{more}\n{COMPACTION_FOOTER_LINE}\n{COMPACTION_FRAME_END}"

        # Normalize `listener` -> `you` in case a caller constructed CompactionConfig directly.
        parts: list[str] = []
        for raw_part in cfg.restore_parts:
            p = "you" if raw_part == "listener" else raw_part
            if p not in parts:
                parts.append(p)

        you_text = ""
        creation_text = ""
        offers_text = ""
        mission_full = ""
        mission_short = ""
        rules_full = ""
        rules_short = ""
        project_text = ""
        work_parts: list[str] = []
        instructions_text = ""

        for part in parts:
            if part == "you":
                you_text = _render_you_section(store, sess, agent_key, sid)
            elif part == "creation" and not is_subagent:
                creation_text = _render_creation_section(
                    team_rec,
                    member_rec,
                    name=name,
                    role=role,
                    team_name=primary_topic or team,
                    host=host,
                    cli=eff_cli,
                )
            elif part == "offers" and not is_subagent:
                offers_text = _render_offers_section(store, agent_key, topics)
            elif part == "mission":
                mission_full, mission_short = _render_mission_section(
                    store,
                    primary_topic,
                    is_subagent=is_subagent,
                    short=short_docs,
                )
            elif part == "rules":
                rules_full, rules_short = (
                    f"5. {text}" if text else ""
                    for text in render_team_rules(store, primary_topic, short=short_docs)
                )
            elif part == "project":
                project_text = _render_project_section(effective_cwd)
            elif part == "tasks":
                if is_subagent:
                    work_parts.append(_render_subagent_brief_section(store, agent_key, parent_disp))
                else:
                    work_parts.append(_render_tasks_section(store, agent_key))
            elif part == "waiting":
                wait_role = "direct" if is_subagent else role
                work_parts.append(_render_waiting_section(store, agent_key, topics, wait_role, sid))
            elif part == "watches":
                work_parts.append(_render_watches_section(store, agent_key))
            elif part == "status":
                work_parts.append(_render_status_section(sess))
            elif part == "instructions":
                rendered = resolve_instructions(
                    cfg.instructions,
                    default_text=DEFAULT_INSTRUCTIONS_TEXT,
                    name=name,
                    role=role,
                    team=team,
                    cli=eff_cli,
                    host=host,
                    is_subagent=is_subagent,
                )
                if rendered:
                    instructions_text = f"8. Instructions:\n{rendered}"

        work_body = "\n\n".join(p for p in work_parts if p)
        work_text = f"7. Your work:\n{work_body}" if work_body else ""

        def _assemble(
            *,
            mission: str,
            rules: str,
            project: str,
            work: str,
            instructions: str,
        ) -> str:
            return _join_chunks(
                header,
                you_text,
                creation_text,
                offers_text,
                mission,
                rules,
                project,
                work,
                instructions,
                footer,
            )

        # 0. Try full block.
        candidate = _assemble(
            mission=mission_full,
            rules=rules_full,
            project=project_text,
            work=work_text,
            instructions=instructions_text,
        )
        if len(candidate) <= cap:
            return candidate

        # 1. Cut work lists first (trim, then drop).
        without_work = _assemble(
            mission=mission_full,
            rules=rules_full,
            project=project_text,
            work="",
            instructions=instructions_text,
        )
        if work_text:
            room_for_work = cap - len(without_work) - 2
            if room_for_work > len("7. Your work:\n") + len(COMPACTION_TRUNCATED_MARKER) + 1:
                cut_work_body = _cut_lines(work_body, room_for_work - len("7. Your work:\n"))
                if cut_work_body:
                    cand = _assemble(
                        mission=mission_full,
                        rules=rules_full,
                        project=project_text,
                        work=f"7. Your work:\n{cut_work_body}",
                        instructions=instructions_text,
                    )
                    if len(cand) <= cap:
                        return cand
        if len(without_work) <= cap:
            return without_work

        # 2. Shorten mission & rules down to first lines + command.
        with_short_docs = _assemble(
            mission=mission_short,
            rules=rules_short,
            project=project_text,
            work="",
            instructions=instructions_text,
        )
        if len(with_short_docs) <= cap:
            return with_short_docs

        # 3. Drop project paths if still over.
        without_project = _assemble(
            mission=mission_short,
            rules=rules_short,
            project="",
            work="",
            instructions=instructions_text,
        )
        if len(without_project) <= cap:
            return without_project

        # 4. Trim instructions last (never cutting you, creation, or offers).
        if instructions_text:
            without_instr = _assemble(
                mission=mission_short,
                rules=rules_short,
                project="",
                work="",
                instructions="",
            )
            room_for_instr = cap - len(without_instr) - 2
            if room_for_instr > len(COMPACTION_TRUNCATED_MARKER) + 4:
                cut_instr = _cut_lines(instructions_text, room_for_instr)
                cand = _assemble(
                    mission=mission_short,
                    rules=rules_short,
                    project="",
                    work="",
                    instructions=cut_instr,
                )
                if len(cand) <= cap:
                    return cand
            if len(without_instr) <= cap:
                return without_instr

        # Last resort: keep sacred sections (`you`, `creation`, `offers`) whole even if they exceed cap.
        # (Spec: identity, creation message and offers are never cut.)
        sacred = _assemble(mission="", rules="", project="", work="", instructions="")
        return sacred
    except Exception:
        return ""
