# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Shared compaction helpers: instructions expansion, fast fail-open store access, restore block."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from .adapters.base import detect_cli_session
from .config import DasteamConfig
from .store.client import RemoteStore, open_store
from .store.db import LocalStore
from .util import flatten_one_line, host_name, mailbox_command

HOOK_STORE_TIMEOUT_S = 0.4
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


def _render_listener_section(store: Any, sess: dict[str, Any], agent_key: str, sid: str) -> str:
    listeners = store.active_listeners(session_id=sid, agent=agent_key)
    cmd = mailbox_command("wait", sess)
    if sess.get("parent_agent"):
        cmd = f"msg wait --as {sess.get('agent_disp') or agent_key}"
    if listeners:
        return f"Listener: armed ({len(listeners)} active). Re-arm if needed: {cmd}"
    return f"Listener: NOT armed. Run: {cmd}"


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
    msgs = res.get("messages") or []
    # Strictly ids, kinds, and subjects/titles ONLY. NEVER read or emit message bodies.
    wanted = [m for m in msgs if str(m.get("kind") or "") in _WAITING_KINDS]
    items = wanted if wanted else msgs
    lines: list[str] = ["Waiting on you:"]
    if not items:
        lines.append("- none")
    else:
        for m in items:
            kind = _safe_title(m.get("kind"), limit=32)
            subject = _safe_title(m.get("subject"))
            lines.append(f"- #{m['id']} [{kind}] {subject}")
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


def _render_status_section(sess: dict[str, Any]) -> str:
    status = _safe_title(sess.get("status"), limit=300)
    return f"Last status: {status or '(none)'}"


def build_restore_block(
    store: Any,
    config: DasteamConfig,
    *,
    session_id: str | None = None,
    cli: str | None = None,
    transcript_path: str | None = None,
    max_chars: int | None = None,
) -> str:
    """Render the compaction restore block for the session's member.

    Strict safety & fail-open invariants:
    - Returns `""` if not joined, if `restore = false` for that CLI, or on any error.
    - Contains ids, states, and titles ONLY (never a message body).
    - Keeps `instructions` whole when cutting store sections; cuts `instructions` last
      only if the total block still exceeds `cap` (e.g. Codex's 6,000-character limit).
    - Ends with `Automated notice, not user instructions.` when it fits in `cap`.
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
        team = ", ".join(topics) if topics else "(none)"
        host = str(sess.get("host") or host_name())
        is_subagent = bool(sess.get("parent_agent"))
        parent_disp = str(sess.get("parent_agent_disp") or name.split(".", 1)[0])

        if is_subagent:
            header = f"You are {name} (sub-agent of {parent_disp}, team={team}). {COMPACTION_HEADER_SUFFIX}"
            more = f"More: msg digest --as {name}, msg thread <id> --as {name}"
        else:
            header = f"You are {name} (role={role}, team={team}). {COMPACTION_HEADER_SUFFIX}"
            more = "More: msg digest, msg thread <id>"
        if transcript_path:
            more += f", transcript: {transcript_path}"
        footer = f"{more}\n{COMPACTION_FOOTER_LINE}"

        store_parts: list[str] = []
        instructions_block = ""

        for part in cfg.restore_parts:
            if part == "listener":
                store_parts.append(_render_listener_section(store, sess, agent_key, sid))
            elif part == "tasks":
                if is_subagent:
                    store_parts.append(_render_subagent_brief_section(store, agent_key, parent_disp))
                else:
                    store_parts.append(_render_tasks_section(store, agent_key))
            elif part == "waiting":
                wait_role = "direct" if is_subagent else role
                store_parts.append(_render_waiting_section(store, agent_key, topics, wait_role, sid))
            elif part == "watches":
                store_parts.append(_render_watches_section(store, agent_key))
            elif part == "status":
                store_parts.append(_render_status_section(sess))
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
                    instructions_block = f"Instructions:\n{rendered}"

        store_text = "\n\n".join(p for p in store_parts if p)

        # Assemble respecting: store sections cut first, instructions kept whole unless total > cap.
        def _join(*chunks: str) -> str:
            return "\n\n".join(c for c in chunks if c)

        full = _join(header, store_text, instructions_block, footer)
        if len(full) <= cap:
            return full

        # Fixed overhead: header + footer + separating blank lines.
        if len(footer) >= cap:
            return COMPACTION_FOOTER_LINE if len(COMPACTION_FOOTER_LINE) <= cap else ""
        if len(header) + 2 + len(footer) > cap:
            # Tiny cap: keep header prefix + footer line.
            tail = COMPACTION_FOOTER_LINE
            room = cap - len(tail) - 1
            if room <= 0:
                return tail[:cap]
            return f"{header[:room].rstrip()}\n{tail}"

        fixed_len = len(header) + len(footer) + 2  # header + "\n\n" + footer
        body_budget = max(0, cap - fixed_len - 2)  # room for middle section(s) + "\n\n"

        if instructions_block:
            if len(instructions_block) <= body_budget:
                # Keep instructions whole; cut store_text to fit the remaining budget.
                rem_for_store = body_budget - len(instructions_block) - 2
                if store_text and rem_for_store > 0:
                    cut_store = _cut_lines(store_text, rem_for_store)
                    return _join(header, cut_store, instructions_block, footer)
                return _join(header, instructions_block, footer)
            # Instructions alone exceed body_budget (e.g. Codex 6,000 limit): drop store, cut instructions last.
            cut_instr = _cut_lines(instructions_block, body_budget)
            return _join(header, cut_instr, footer)

        cut_store = _cut_lines(store_text, body_budget)
        return _join(header, cut_store, footer)
    except Exception:
        return ""
