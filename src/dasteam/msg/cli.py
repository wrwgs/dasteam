# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Compact-by-default `msg` CLI with strict flag validation and session binding."""

from __future__ import annotations

import argparse
import base64
import io
import json
import os
import re
import select
import stat
import sys
import threading
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .. import scratch
from ..scratch import cli as scratch_cli
from ..adapters.base import detect_cli_session
from ..adapters.grok import session_model as grok_session_model
from ..adapters.launch import ADAPTERS
from ..adapters.subagent_hook import SUBAGENT_HOOK_CLIS
from ..adapters.transcript import agy_session_model_effort, codex_session_model_effort
from ..config import DasteamConfig, load_config
from ..compaction import (
    CODEX_MAX_RESTORE_CHARS,
    build_restore_block,
    open_store_fast,
    render_team_mission_line,
    render_team_rules,
)
from ..file_links import dashboard_base_url, link_host, linkify_terminal_refs, stamp_local_paths
from ..levels import EFFORTS, level_fields
from ..managed.team import join_refusal
from ..store.client import open_store
from ..store.questions import normalize_owner_text, validate_owner_paragraphs
from ..subagents import unserved
from .. import identity
from ..cli_common import StrictParser, run
from ..offers import allowance_text, count_running_by_offer, has_recorded_offers, parse_offers, running_models
from ..util import (
    host_name,
    NotFound,
    STAFFING_ROLES,
    UnknownMethod,
    VALID_ROLES,
    VALID_TASK_KINDS,
    VALID_TASK_STATES,
    UsageError,
    atomic_write_bytes,
    fmt_age,
    fmt_ts,
    normalize_role,
    now_ts,
    BRIEF_FIELDS,
    BRIEF_REQUIRED,
    EX_TEMPFAIL,
    declares_capacity,
    handle_stop_signals,
    parse_duration,
    validate_agent,
    wait_slice_s,
)
from ..util import emit_json as _emit_json, split_csv as _split_csv
from ..daemon.github import parse_pr_ref, parse_run_ref, require_poller
from .service import (
    LISTENER_RETRY_ERRORS,
    WaitBackoff,
    export_topic_markdown,
    format_artifact_line,
    format_delivery_batch,
    format_message_full,
    format_message_headline,
    format_status,
    stale_status_minutes,
    wait_for_mail,
)


class MsgParser(StrictParser):
    name = "msg"
    hints = (
        (("--body",), " (pass body via stdin or positional text)"),
        (("--subject", "unrecognized"), " (use -s/--subject on `msg send`)"),
        (("--reply-to",), " (use --re <msg-id>)"),
    )


def _is_done(status: str | None) -> bool:
    return (status or "").strip().upper().startswith("[DONE]")


_STAMP_BRIEF_FIELDS = ("goal", "done", "checks", "tree")


def _stamp_text(config: DasteamConfig, text: str) -> str:
    return stamp_local_paths(text, link_host()) if text else text


def _stamp_opt(config: DasteamConfig, text: str | None) -> str | None:
    return _stamp_text(config, text) if text is not None else None


def _stamp_brief(config: DasteamConfig, brief: dict[str, str]) -> dict[str, str]:
    if not brief:
        return brief
    host = link_host()
    return {k: (stamp_local_paths(v, host) if k in _STAMP_BRIEF_FIELDS and v else v) for k, v in brief.items()}


def _linkify_tty(config: DasteamConfig, text: str) -> str:
    if not text or not sys.stdout.isatty():
        return text
    return linkify_terminal_refs(text, dashboard_base_url(config), enabled=True)


def _kept_trees(store: Any, config: DasteamConfig, agent: str, keep: list[str], *, keep_all: bool = False) -> list[str]:
    """Before `agent` ends: every scratch tree it owns is gone or named in `keep` (see
    `dasteam.scratch`); returns `keep`. Only the owner knows what still holds work. `keep_all`
    names every tree the check would otherwise ask for."""
    root = config.scratch_root
    if not root:
        if keep:
            raise UsageError("--keep needs `[scratch] root` in config.toml")
        return []
    if keep_all:
        keep = scratch.trees_of(store, root, agent)
    # A tree is kept by its directory name; its path under the root says the same.
    prefix = str(root).rstrip("/") + "/"
    keep = list(dict.fromkeys((k[len(prefix):] if k.startswith(prefix) else k).strip("/") for k in keep))
    owned = scratch.owned(store, root, agent)
    if unknown := [k for k in keep if k not in owned]:
        raise UsageError(f"--keep {','.join(unknown)}: not a scratch tree of {agent} under {root}"
                         + (f" (its trees: {scratch.listing(owned)})" if owned else " (it owns none)"))
    if left := [t for t in scratch.trees_of(store, root, agent) if t not in keep]:
        raise UsageError(
            f"{agent} still owns scratch trees under {root}: {scratch.listing(left)}; remove those you no "
            f"longer need and name those you keep (`msg retire --keep {','.join(keep + left) if len(keep + left) <= 12 else 'NAME,...'} \"outcome\"`), "
            f"or keep them all: `msg retire --keep-all \"outcome\"`"
        )
    return keep


def _takeover(store: Any, config: DasteamConfig, *, topic: str, manager: str, member: str, successor: str) -> dict[str, Any]:
    """Hand `member`'s open tasks and scratch trees to `successor` (see `msg takeover`) and mail
    the successor a handover note listing them, with what could not move and the member's jobs."""
    member_key, member_disp = validate_agent(member)
    succ_key, succ_disp = validate_agent(successor)
    if member_key == succ_key:
        raise UsageError("a member cannot take over from itself")
    if "." in member_key or "." in succ_key:
        raise UsageError("takeover is between members: a sub-agent's work is its parent's")
    roster = {r["agent_key"]: r for r in store.who(topic=topic, include_all=True)}
    succ = roster.get(succ_key)
    if not succ or succ["state"] in ("done", "retired"):
        raise UsageError(f"{succ_disp} is not an active member of {topic}")
    succ_disp = succ["agent"]
    member_disp = roster.get(member_key, {}).get("agent") or member_disp
    handed = store.hand_on_tasks(agent=member_disp, to=succ_disp, actor=manager, reason=f"takeover of {member_disp}")
    tasks = handed["tasks"]
    trees: dict[str, list[Any]] = {"moved": [], "busy": [], "failed": []}
    if config.scratch_root:
        trees = scratch.transfer(store, config.scratch_root, member_key, succ_disp)
    jobs = [j for j in store.list_jobs(active_only=True, limit=500)
            if str(j.get("who") or "").lower() == member_key or str(j.get("who") or "").lower().startswith(member_key + ".")]
    lines = [f"{manager} hands {member_disp}'s work to you (`msg takeover`). Take each item on, or tell {manager} what you cannot."]
    lines.append("")
    lines.append("Tasks now yours:" if tasks else "Tasks: none open.")
    lines += [f"- #{t['id']} [{t['state']}] {t['title']}" for t in tasks]
    if config.scratch_root:
        lines.append("")
        lines.append(f"Scratch trees under {config.scratch_root}:" if any(trees.values()) else "Scratch trees: none.")
        lines += [f"- {new} (was {old}): check `git status` there for unlanded work" for old, new in trees["moved"]]
        lines += [f"- {name}: still used by a queued or running job; rename it to {succ_disp}{name[len(member_key):]} once that ends"
                  for name in trees["busy"]]
        lines += [f"- {name}: not moved ({why})" for name, why in trees["failed"]]
    if jobs:
        lines.append("")
        lines.append(f"Jobs of {member_disp} still queued or running (their results go to {member_disp}; ask {manager} or read `queue show <id>`):")
        lines += [f"- {j['id']} {j.get('label') or ''}".rstrip() for j in jobs]
    lines.append("")
    lines.append(f"Context: `msg digest --since 24h` and `msg search {member_disp}`.")
    # A low-traffic member gets no copy (see `msg quiet`).
    cc = [] if roster.get(member_key, {}).get("quiet") else [member_disp]
    sent = store.send_message(topic=topic, sender=manager, to=[succ_disp], cc=cc, kind="handover",
                              subject=f"Takeover: {member_disp}'s work is yours", body="\n".join(lines))
    return {"member": member_disp, "successor": succ_disp, "tasks": [t["id"] for t in tasks], "trees": trees,
            "jobs": [j["id"] for j in jobs], "message_id": sent.get("id"), "over_limit": handed["over_limit"]}


def _warn_over_limit(over: list[dict[str, Any]] | None) -> None:
    """One stderr line per team where an assignment took a member over its limit (`msg limit`)."""
    for o in over or []:
        print(f"msg: {o['agent']} has {o['open']} open tasks, limit {o['limit']}", file=sys.stderr)


def _status_history(config: DasteamConfig, rows: list[dict[str, Any]]) -> list[str]:
    """`msg status --history`: one line per change: when, how old the status it replaced was,
    the capacity declared with it and the text."""
    out = []
    for r in rows:
        prev = f"after {fmt_age(r['prev_age_s'])}" if r.get("prev_age_s") is not None else "first"
        free = f"[free {r['free']}] " if r.get("free") is not None else ""
        out.append(f"{fmt_ts(r['at'], config.timezone)}  {prev:<12} {free}{r['status']}")
    return out


def _one_topic(topics: list[str], what: str) -> str:
    """The one team an action files into: a member of several names it (--topic)."""
    if len(topics) > 1:
        raise UsageError(f"you are in {', '.join(topics)}: name one --topic when {what}")
    return topics[0]


def _local_state_file(config: DasteamConfig) -> Path:
    return config.home / "last_session.json"


def _save_local_default(config: DasteamConfig, agent: str, topics: list[str], role: str) -> None:
    try:
        p = _local_state_file(config)
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text(json.dumps({"agent": agent, "topics": topics, "role": role}), encoding="utf-8")
    except OSError:
        pass


def _load_local_default(config: DasteamConfig) -> dict[str, Any]:
    try:
        p = _local_state_file(config)
        if p.is_file():
            return json.loads(p.read_text(encoding="utf-8"))
    except Exception:
        pass
    return {}


def _resolve_identity(
    store: Any,
    config: DasteamConfig,
    args: argparse.Namespace,
    *,
    require_agent: bool = True,
    require_topic: bool = True,
) -> tuple[str | None, list[str], str | None, str]:
    """Resolve (agent, topics, session_id, role): the agent in `identity`'s order (--as, the CLI
    session when unambiguous, DASTEAM_AS), the topics from the flags, DASTEAM_TOPIC, the session,
    else the topics of the same agent's last join on this machine."""
    ctx = detect_cli_session()
    explicit_session = getattr(args, "session", None)
    session_id = explicit_session or ctx.session_id
    sess = store.get_session(session_id=session_id, reject_replaced=True) if session_id else None

    agent = getattr(args, "agent", None)
    if not agent and sess:
        agent = identity.session_who(store, sess, session_id, flag="--as", refuse=False)
    if not agent:
        agent = os.environ.get("DASTEAM_AS")
    if agent and not explicit_session and (not sess or sess["agent"] != agent.lower()):
        # An explicit identity other than the CLI session's own, e.g. a sub-agent running
        # inside its parent's session: use that identity's session, never the parent's.
        sess = store.get_session(agent=agent)
        session_id = sess["session_id"] if sess else None
        if sess is None and "." in agent and require_agent:
            # Never act for an unregistered sub-agent, nor guess its topics from host-wide defaults.
            raise UsageError(f"sub-agent {agent} is not registered; run `msg join --as {agent}` first")

    topics: list[str] = list(getattr(args, "topic", None) or [])
    if not topics and os.environ.get("DASTEAM_TOPIC"):
        topics = [t.strip() for t in os.environ["DASTEAM_TOPIC"].split(",") if t.strip()]
    if not topics and sess and sess.get("topics"):
        topics = list(sess["topics"])

    role = (sess.get("role") if sess else None) or "member"

    if agent and not topics:
        # The last join on this machine (shared by every container) gives only its own topics:
        # never another agent's identity, and never a role (that comes with a session).
        loc = _load_local_default(config)
        if str(loc.get("agent") or "").lower() == agent.lower() and loc.get("topics"):
            topics = list(loc["topics"])

    if require_agent and not agent:
        raise UsageError("identity unknown; pass --as NAME or run `msg join --as NAME --topic T`")
    if require_topic and not topics:
        raise UsageError("topic unknown; pass --topic T or run `msg join --as NAME --topic T`")
    return agent, topics, session_id, role


def _add_brief_options(p: argparse.ArgumentParser) -> None:
    """The brief fields of a task (`util.BRIEF_FIELDS`), one option each."""
    for name, what in BRIEF_FIELDS.items():
        p.add_argument("--" + name.replace("_", "-"), dest="brief_" + name, metavar="TEXT",
                       help=what + (" [needed by `msg brief`]" if name in BRIEF_REQUIRED else ""))


def _brief_args(args: argparse.Namespace) -> dict[str, str]:
    return {k: v for k in BRIEF_FIELDS if (v := getattr(args, "brief_" + k, None)) is not None}


# Claude Code stops to ask the user about a shell command it cannot read; nobody may be there to answer.
SHELL_RULE = ("One purpose per shell call. `rm` alone in its call, with absolute paths, never after `cd`. "
              "A script goes in a file that you run, not inline.")

# A sub-agent starts with a fresh context: how to work is in the skills; its brief holds the task,
# the team's mission and its rules.
LOAD_FIRST = ("**Before anything else, load the `team` skill, and the skill of the repository you work in "
              "when it has one**: with the Skill tool, or by reading its SKILL.md. The rules are there; "
              "this brief holds your task.")


def _brief(store: Any, config: DasteamConfig, task_id: int) -> str:
    """The brief of a task, as the text its owner starts from: the task and its brief fields, the
    mission (one line) and the rules of the task's team, for a sub-agent (`<Parent>.<name>`) the
    worker card, then the project's cards."""
    t = store.get_task(task_id=task_id)
    if not t["owner"]:
        raise UsageError(f"task #{task_id} has no owner: assign it with `msg task update {task_id} --owner NAME`")
    brief = t.get("brief") or {}
    if missing := [k for k in BRIEF_REQUIRED if not brief.get(k)]:
        raise UsageError(
            f"task #{task_id} is no brief yet: add " + " ".join(f'--{k} "..."' for k in missing)
            + f" with `msg task update {task_id}` ({'; '.join(f'{k}: {BRIEF_FIELDS[k]}' for k in missing)})"
        )
    name, parent = t["owner_disp"], t["owner_disp"].split(".", 1)[0]
    result_to = brief.get("result_to") or (t["assigner_disp"] if t["assigner"] != t["owner"] else parent)
    sub = "." in name
    lines = [
        f"# {name}: task #{t['id']} on team {t['topic']}" + (f" (sub-agent of {parent})" if sub else ""),
        "",
        *([LOAD_FIRST, ""] if sub else []),
        f"**{t['title']}** ({t['kind']}, {t['priority']} priority" + (f", level L{t['level']}" if t.get("level") is not None else "")
        + (f", PR {t['pr']}" if t.get("pr") else "") + ")",
        "",
        f"- Goal: {brief['goal']}",
        f"- Done when: {brief['done']}",
        f"- Time cap: {brief['cap']}. At the cap, stop and report what you have.",
    ]
    lines += [f"- Tree: {brief['tree']}"] if brief.get("tree") else []
    lines += [f"- Checks: {brief['checks']}"] if brief.get("checks") else []
    lines += [f"- Result to: {result_to}", f"- Shell: {SHELL_RULE}"]
    team_docs = [d for d in (render_team_mission_line(store, t["topic"]), render_team_rules(store, t["topic"])[0]) if d]
    lines += ["", *team_docs] if team_docs else []
    if sub:
        card = (Path(__file__).parent / "worker_card.md").read_text(encoding="utf-8")
        scratch_s = f" under `{config.scratch_root}`" if config.scratch_root else ""
        for k, v in {"name": name, "parent": parent, "topic": t["topic"], "task": str(t["id"]),
                     "title": t["title"].replace('"', "'"), "result_to": result_to, "scratch": scratch_s}.items():
            card = card.replace("{" + k + "}", v)
        lines += ["", card.rstrip()]
    for path in config.brief_cards:
        try:
            lines += ["", path.read_text(encoding="utf-8").rstrip()]
        except OSError as e:
            raise UsageError(f"[brief] cards: cannot read {path}: {e.strerror}") from None
    return "\n".join(lines)


def _add_global_options(p: argparse.ArgumentParser, *, suppress: bool = False) -> None:
    """Options accepted before or after the subcommand (`msg --as A join` == `msg join --as A`).

    On subcommands they default to SUPPRESS, so a value given before the subcommand survives.
    """
    kw: dict[str, Any] = {"default": argparse.SUPPRESS} if suppress else {}
    p.add_argument("--as", dest="agent", help="sender/reader identity", **kw)
    p.add_argument("--topic", "-t", action="append", help="topic name (repeatable)", **kw)
    p.add_argument("--session", help="override CLI session ID", **kw)
    p.add_argument("--home", help="override DASTEAM_HOME", **kw)
    p.add_argument("--url", help="override DASTEAM_URL daemon endpoint", **kw)
    p.add_argument("--json", action="store_true", help="machine-readable JSON output", **kw)


def _add_global_options_to_subcommands(p: argparse.ArgumentParser) -> None:
    for action in p._actions:
        if isinstance(action, argparse._SubParsersAction):
            for sp in dict.fromkeys(action.choices.values()):
                _add_global_options(sp, suppress=True)
                _add_global_options_to_subcommands(sp)


# The words and phrases that open an acknowledgement: such a short mail should be `msg ack`.
ACK_OPENERS = (
    "ack", "acked", "acknowledged", "received", "noted", "registered", "thanks", "thank you", "understood",
    "got it", "will do", "on it", "ok", "okay", "roger", "copy", "copy that",
)
# A mail this long or longer carries more than an acknowledgement.
ACK_MAX_BYTES = 400
_ACK_HEAD = r"^\s*(?:re:\s*)?(?:(?:hi|hello|hey|dear)\b[\s,;:!.\u2013\u2014-]*)?"  # a greeting
_ACK_WORD = r"(?:" + "|".join(re.escape(w).replace(r"\ ", r"\s+") for w in sorted(ACK_OPENERS, key=len, reverse=True)) + r")\b"
_ACK_RE = re.compile(_ACK_HEAD + _ACK_WORD, re.IGNORECASE)
# The same after a name it addresses: "Priam, thanks".
_ACK_NAMED_RE = re.compile(_ACK_HEAD + r"@?(?P<name>[a-z0-9][\w.-]*)[\s,;:!\u2013\u2014-]+" + _ACK_WORD, re.IGNORECASE)
# Who a mail can open by addressing, besides its recipients.
_ADDRESSEES = ("all", "team", "everyone")


def _reads_as_ack(body: str, names: list[str]) -> bool:
    """A short mail without a question that opens like an acknowledgement, possibly after a
    greeting or one of `names` (its recipients): it should be `msg ack`."""
    text = (body or "").strip()
    if len(text.encode("utf-8")) >= ACK_MAX_BYTES or "?" in text:
        return False
    if _ACK_RE.match(text):
        return True
    m = _ACK_NAMED_RE.match(text)
    return bool(m) and m["name"].lower() in {*_ADDRESSEES, *(n.lower() for n in names)}


# A message cited in a body: `#12`, but not `task #12`, `PR #12` or `owner/repo#12`.
_CITE_RE = re.compile(r"(?<![\w#/:])(?<!task )(?<!pr )(?<!issue )#(\d+)\b", re.IGNORECASE)


def _relayed(store: Any, msg: dict[str, Any], body: str, reply_to: int | None) -> list[int]:
    """The earlier messages `msg`'s body cites (not its --re) that another sender wrote and every
    recipient of `msg` already received."""
    ids = sorted({int(x) for x in _CITE_RE.findall(body or "")} - {reply_to, msg["id"]})
    if not ids:
        return []
    recips = {r.lower() for r in msg["to"] + msg["cc"] if r != "*"}
    out: list[int] = []
    for m in store.read_messages(ids=ids):
        if m["sender"] == msg["sender"] or m["id"] > msg["id"]:
            continue
        if m["broadcast"] and m["topic"] == msg["topic"]:
            # The whole team had it, but for the low-traffic members it passed by.
            passed = {r.lower() for r in m.get("skipped") or []}
            covered = not passed if msg["broadcast"] else not passed & recips
        else:
            covered = not msg["broadcast"] and bool(recips) and recips <= {r.lower() for r in m["to"] + m["cc"]}
        if covered:
            out.append(m["id"])
    return out


def _warn_if_status_stale(store: Any, agent: str | None, session_id: str | None) -> None:
    """Tell a joined member on stderr that its own status went stale while it worked."""
    try:
        sess = store.get_session(session_id=session_id) if session_id else None
        if not sess or (agent and sess.get("agent_disp", "").lower() != agent.lower()):
            sess = store.get_session(agent=agent) if agent else None
        mins = stale_status_minutes(sess, now_ts(), active_now=True) if sess else None
    except Exception:
        return
    if mins is not None:
        print(f"msg: your status is {mins}m old: update it with `msg status \"what you are doing or waiting on\"`", file=sys.stderr)


def _set_status(store: Any, config: DasteamConfig, agent: str | None, topics: list[str], sid: str | None,
                text: str, free: dict[int, int] | None) -> dict[str, Any]:
    """Set the caller's status (`msg status`, `msg wait --status`), with its spare capacity when given."""
    if _is_done(text):
        _kept_trees(store, config, agent or "", [])
    res = store.update_status(agent=agent or "", status=text, session_id=sid,
                              topic=topics[0] if topics else None, free=free)
    if res.get("own_slot"):
        print(f"msg: you have no sub-agents and no task in progress, so your own slot is free: --free {res['free']}",
              file=sys.stderr)
    return res


def _own_cli_process(sid: str | None) -> int | None:
    """The process of the agent CLI this command runs in, when `sid` is that CLI's own session (as
    its environment names it): `msg join` and `msg wait` record it on the session, as the Stop hook
    does at a turn end, so `dasteam managed add` can move a member that does not end a turn. None
    for another session (a sub-agent's, or one named by `--session`): this process is not its CLI's."""
    ctx = detect_cli_session()
    if not sid or ctx.session_id != sid or ctx.cli not in ADAPTERS:
        return None
    return ADAPTERS[ctx.cli].own_process()


def _require_wait_flags(
    sess: dict[str, Any] | None, *, status: str | None, free: dict[int, int] | None, store: Any = None,
) -> None:
    """What `msg wait` refuses to start without, for a joined top-level session (member, manager or
    architect): `--status` (what it waits on), and for a member or manager (`declares_capacity`:
    not an architect, and without recorded `offers` which compute free slots automatically) also
    `--free`. A sub-agent's wait comes back in slices and is run again unchanged, so it needs
    neither. The refusal names the missing flags and a correct command."""
    if not sess or sess.get("parent_agent") or "." in str(sess.get("agent") or ""):
        return
    agent = sess.get("agent_disp") or sess.get("agent")
    capacity = declares_capacity(sess) and not has_recorded_offers(store, agent)
    missing = [f for f, gone in (("--status", status is None), ("--free", capacity and free is None)) if gone]
    if not missing:
        return
    example = 'msg wait --status "waiting on review of #12"' + (" --free 0" if capacity else "")
    what = {"--status": "--status \"<what you are waiting on>\"",
            "--free": "--free L6=1 (your free slots by level, e.g. unused sub-agent slots: L7=1,L6=2; 0 if none)"}
    raise UsageError(f"msg wait needs {' and '.join(what[f] for f in missing)}: {example}")


def _status_first(store: Any, config: DasteamConfig, agent: str | None, topics: list[str], sid: str | None,
                  text: str, free: dict[int, int] | None, cmd: str) -> None:
    """`msg wait --status`, `msg check --status`: set the status before reading mail, as `msg status`
    does; a finish is not set this way (`msg retire`)."""
    if not text.strip():
        raise UsageError(f"--status needs what you are doing or waiting on: msg {cmd} --status \"waiting on X\"")
    if _is_done(text):
        raise UsageError(f"msg {cmd} is not a finish: retire with `msg retire \"<outcome>\"`")
    _set_status(store, config, agent, topics, sid, text, free)


def _pr_ref(ref: str | None) -> str | None:
    """A pull request reference as tasks store it: `owner/name#N` (lowercase)."""
    if not ref:
        return None
    repo, number = parse_pr_ref(ref)
    return f"{repo}#{number}"


def _level_s(t: dict[str, Any]) -> str:
    """` L6` for a task with a level (the least level of a free slot that can take it), else ``."""
    return f" L{t['level']}" if t.get("level") is not None else ""


def _task_line(t: dict[str, Any]) -> str:
    kind = "" if t["kind"] == "task" else f"{t['kind']}: "
    pr = f"  ({t['pr']})" if t.get("pr") else ""
    prio = f"{t['priority']}{_level_s(t)}"
    return f"#{t['id']} [{t['state']:<11} {prio:<6}] {t['owner_disp'] or '-':<14} {kind}{t['title']}{pr}"


def build_parser() -> MsgParser:
    p = MsgParser(prog="msg", description="dasteam compact agent mailbox")
    _add_global_options(p)

    sub = p.add_subparsers(dest="cmd", required=True)

    # topic
    pt = sub.add_parser("topic", help="manage topics")
    pt_sub = pt.add_subparsers(dest="topic_cmd", required=True)
    ptc = pt_sub.add_parser("create", help="create topic")
    ptc.add_argument("name")
    ptc.add_argument("--desc", default="")
    ptl = pt_sub.add_parser("list", help="list topics")
    ptl.add_argument("--all", action="store_true")
    pta = pt_sub.add_parser("archive", help="archive topic")
    pta.add_argument("name")

    # topics shortcut
    pts = sub.add_parser("topics", help="list topics (alias)")
    pts.add_argument("--all", action="store_true")

    # team mission / rules
    ptm = sub.add_parser("team", help="view or update team mission and rules")
    ptm_sub = ptm.add_subparsers(dest="team_cmd", required=True)
    ptm_m = ptm_sub.add_parser("mission", help="show or replace the team mission")
    ptm_m.add_argument("--set", dest="set_file", metavar="FILE", help="replace mission from FILE (architect/manager)")
    ptm_m.add_argument("--history", action="store_true", help="show mission change history")
    ptm_m.add_argument("--limit", type=int, default=20, help="history limit")
    ptm_r = ptm_sub.add_parser("rules", help="show, add, or drop team rules")
    ptm_r.add_argument("--add", metavar="TEXT", help="add a new numbered rule (architect/manager)")
    ptm_r.add_argument("--source", help="source mail id or reference (e.g. '#131671')")
    ptm_r.add_argument("--drop", type=int, metavar="N", help="drop active rule number N (architect/manager)")
    ptm_r.add_argument("--why", help="reason for dropping rule N")
    ptm_r.add_argument("--all", action="store_true", help="include dropped rules when listing")
    ptm_r.add_argument("--history", action="store_true", help="show rule change history")
    ptm_r.add_argument("--limit", type=int, default=50, help="history limit")

    # join
    pj = sub.add_parser("join", help="register session identity & topics")
    pj.add_argument("--role", type=normalize_role, choices=VALID_ROLES, default="member",
                    help="only manager changes behaviour (other teams' mail); coordinator (alias: coord) offers sub-agents and implements nothing itself")
    pj.add_argument("--subagent", action="store_true", help="assert a sub-agent name (<member>.<name>)")
    pj.add_argument("--subagent-id", help="the CLI's sub-agent id (from the SubagentStart notice)")
    pj.add_argument("--proxy", action="store_true", help="sub-agent cannot listen: also deliver its mail to the parent")
    pj.add_argument("--model", help="the model this session runs on (the SubagentStart notice gives a sub-agent its own)")
    pj.add_argument("--effort", metavar="|".join(EFFORTS),
                    help="the reasoning effort it runs at, where its CLI does not report it (the SubagentStart "
                         "notice gives a sub-agent its own)")
    pj.add_argument("--level", metavar="L<n>",
                    help="the level of this session (e.g. L6), for a model the level table does not know")
    pj.add_argument("--from-now", action="store_true", help="start cursor at latest message")
    pj.add_argument("--create", action="store_true", help="create missing topic(s)")
    pj.add_argument("--status", help="initial status line (required for a sub-agent: its task)")

    # leave / retire
    pl = sub.add_parser("leave", help="unregister session")
    pl.add_argument("--done", help="retire with [DONE] outcome")
    pr = sub.add_parser("retire", help="retire a session with [DONE] status (a sub-agent is removed)")
    pr.add_argument("outcome", nargs="+")
    for q in (pl, pr):
        kq = q.add_mutually_exclusive_group()
        kq.add_argument("--keep", action="append", default=[],
                        help="scratch trees you keep: directory names or paths, comma-separated or repeated; "
                             "every other one you own must be gone")
        kq.add_argument("--keep-all", action="store_true",
                        help="keep every scratch tree you own (recorded as if each were given to --keep)")
        q.add_argument("--tasks", metavar="backlog|MEMBER",
                       help="hand all your open tasks (your sub-agents' too) on: to the backlog, or to a member "
                            "(mailed the list); retiring is refused while you own open tasks. A sub-agent's go to "
                            "its parent without it")

    # status (replaces heartbeat)
    pbr = sub.add_parser("brief", help="print a task as the brief its owner starts from (a sub-agent's: with its card)")
    pbr.add_argument("task_id", type=int)

    pst = sub.add_parser("status", help="update presence status without sending mail")
    pst.add_argument("text", nargs="*", help="the status (with --history: the member, default you)")
    pst.add_argument("--free", metavar="L<n>=<k>,...",
                     help="your free slots by level, e.g. L6=1 or L7=1,L6=2 (unused sub-agent slots); 0: none")
    pst.add_argument("--history", action="store_true", help="print a member's status changes instead")
    pst.add_argument("--since", default="24h", help="with --history: how far back (e.g. 24h, 7d)")

    # limit
    plm = sub.add_parser("limit", help="manager/architect: how many tasks a member works on at once (acked, in progress)")
    plm.add_argument("member")
    plm.add_argument("n", nargs="?", type=int, help="the limit; 0 removes it")
    plm.add_argument("--off", action="store_true", help="remove the limit")

    # takeover
    pto = sub.add_parser("takeover", help="manager: hand a member's open tasks and scratch trees to a successor")
    pto.add_argument("member")
    pto.add_argument("--to", required=True, dest="successor", help="the member who takes the work on")

    # scratch: an alias of `dasteam scratch` for one release
    scratch_cli.add_parser(sub)

    # standby
    psb = sub.add_parser("standby", help="manager: no work for a member's spare capacity now (clears its alert)")
    psb.add_argument("member")
    psb.add_argument("note", nargs="*", help="optional word to the member")

    # quiet
    pq = sub.add_parser("quiet", help="manager/architect: a member gets only mail that needs it (low-traffic)")
    pq.add_argument("member")
    pq.add_argument("--off", action="store_true", help="the member gets ordinary mail again")

    # send
    ps = sub.add_parser("send", help="send message")
    ps.add_argument("--to", action="append",
                    help="direct recipient(s), comma-separated; with --team: that team's architect or manager(s)")
    ps.add_argument("--cc", action="append", help="passive CC recipient(s), comma-separated")
    ps.add_argument("--broadcast", action="store_true", help="broadcast to all topic members")
    ps.add_argument("--team", help="another team's topic, which you need not join: to its manager(s), or with --to to "
                                   "its architect (only an architect or manager names one) or a manager; an answer "
                                   "(--re) returns to you if you are an architect or manager, else to your "
                                   "managers. Never post into a topic you have not joined")
    ps.add_argument("--kind", "-k", default="note", help="message kind (e.g. review, result, question, decision)")
    ps.add_argument("--subject", "-s", default="", help="1-line subject")
    ps.add_argument("--re", type=int, help="reply to message ID")
    ps.add_argument("--task", type=int, help="link to task ID (kind request/task need it, or --new-task)")
    ps.add_argument("--new-task", metavar="TITLE", help="create a task for the one --to recipient and link the mail to it")
    ps.add_argument("--job", help="link to queue job ID")
    ps.add_argument("--urgent", action="store_true", help="wake immediately even if context is cold")
    ps.add_argument("--fyi", action="store_true", help="passive FYI (never wakes sleeping agents)")
    ps.add_argument("--status", help="refresh sender status line")
    ps.add_argument("--attach", action="append", default=[], help="attach file to artifact store")
    ps.add_argument("--create", action="store_true", help="create topic if absent")
    ps.add_argument("--body", help="message body (same as the trailing text)")
    ps.add_argument("--force", metavar="REASON",
                    help="send though refused (acknowledgement-like, or mail a low-traffic member need not get); "
                         "the reason leads the body")
    ps.add_argument("text", nargs="*", help="inline body ('-' to read stdin, or read ready stdin if omitted)")

    # ask-owner
    pao = sub.add_parser("ask-owner", help="ask the owner for a decision only the owner can make: shown on the "
                                           "dashboard until answered; the answer comes as a decision mail")
    pao.add_argument("text", nargs="*",
                     help="the question ('-' for stdin, or read ready stdin if omitted; with --reply: the reply; with --withdraw: why)")
    pao.add_argument("--file", "-f", metavar="PATH",
                     help="read multi-line markdown body from PATH ('-' for stdin)")
    pao.add_argument("--options", metavar="A,B,...",
                     help="the answers to choose from (default yes,no); a free-text answer is always possible")
    pao.add_argument("--task", type=int, help="link the question to task ID")
    paog = pao.add_mutually_exclusive_group()
    paog.add_argument("--reply", type=int, metavar="ID",
                      help="reply to the owner's follow-up on question ID (yours or your sub-agent's): it waits "
                           "on the owner again")
    paog.add_argument("--withdraw", type=int, metavar="ID",
                      help="withdraw open question ID (yours or your sub-agent's), e.g. when answered in chat")
    paog.add_argument("--list", action="store_true", help="the open questions of your team")

    # ack
    pa = sub.add_parser("ack", help="non-waking receipt & task acceptance")
    pa.add_argument("message_id", type=int)
    pa.add_argument("note", nargs="*")

    # check
    pc = sub.add_parser("check", help="fetch unread mail and advance cursor")
    pc.add_argument("--fyi", action="store_true", help="fetch passive fyi/cc messages")
    pc.add_argument("--all", action="store_true", help="fetch actionable + passive (and peer mail for managers)")
    pc.add_argument("--manager", action="store_true", help="manager escalation filter")
    pc.add_argument("--headlines", action="store_true", help="1-line headlines only")
    pc.add_argument("--wake-all", action="store_true", help="ignore cold-context deferral")
    pc.add_argument("--status", metavar="TEXT",
                    help="set your status first, as `msg status` does: one command instead of two")
    pc.add_argument("--free", metavar="L<n>=<k>,...",
                    help="with --status: your free slots by level, e.g. L6=1 or L7=1,L6=2; 0: none. Required with "
                         "--status for members and managers (not architects)")

    # wait
    pw = sub.add_parser("wait", help="wait for actionable mail (0 idle LLM turns, in-process heartbeat)")
    pw.add_argument("--timeout", type=float, default=0.0, help="timeout seconds (0=indefinite, default)")
    pw.add_argument("--debounce", type=float, help="burst coalescing quiet window (s)")
    pw.add_argument("--max-debounce", type=float, help="max burst coalescing wait (s)")
    pw.add_argument("--manager", action="store_true", help="manager escalation mode")
    pw.add_argument("--all", action="store_true", help="receive all topic traffic")
    pw.add_argument("--wake-all", action="store_true", help="disable cold-context deferral")
    pw.add_argument("--headlines", action="store_true", help="print 1-line headlines only")
    pw.add_argument("--slice", type=float, metavar="S",
                    help="return after S seconds without mail (exit 75: run the same command again); "
                         "default for a sub-agent, whose CLI cuts long foreground commands; 0: never")
    pw.add_argument("--free", metavar="L<n>=<k>,...",
                    help="your free slots by level, e.g. L6=1 or L7=1,L6=2 (unused sub-agent slots); 0: none. "
                         "Required for members and managers (not architects)")
    pw.add_argument("--status", metavar="TEXT",
                    help="set your status first, as `msg status` does (what you are waiting on): "
                         "one command instead of `msg status` and `msg wait`. Required for members, "
                         "managers and architects (not sub-agents)")

    # unread
    pu = sub.add_parser("unread", help="read-only unread probe")
    pu.add_argument("--count", action="store_true")
    pu.add_argument("--all", action="store_true")
    pu.add_argument("--manager", action="store_true")
    pu.add_argument("--include-fyi", action="store_true")

    # read
    prd = sub.add_parser("read", help="read specific message ID(s) in full")
    prd.add_argument("ids", type=int, nargs="+")

    # artifact
    part = sub.add_parser("artifact", help="fetch a stored artifact by ID or relative path (stdout or -o FILE)")
    part.add_argument("ref", help="artifact ID (e.g. 12) or relative path")
    part.add_argument("-o", "--out", metavar="FILE", help="write artifact bytes to FILE instead of stdout")

    # thread
    pth = sub.add_parser("thread", help="show full reply thread for message ID")
    pth.add_argument("message_id", type=int)
    pth.add_argument("--compact", action="store_true")

    # search
    psr = sub.add_parser("search", help="FTS5 search over messages")
    psr.add_argument("query")
    psr.add_argument("--from", dest="sender")
    psr.add_argument("--kind")
    psr.add_argument("--since", help="duration e.g. 24h, 7d")
    psr.add_argument("--limit", type=int, default=15)
    psr.add_argument("--full", action="store_true")

    # task
    ptk = sub.add_parser("task", help="task board, including task move ID ... --topic TEAM")
    ptk_sub = ptk.add_subparsers(dest="task_cmd", required=True)
    ptka = ptk_sub.add_parser("add", help="assign a task, or put one in the backlog (no --to)")
    ptka.add_argument("--to", help="task owner (omit: the task goes to the backlog)")
    ptka.add_argument("--title", required=True)
    ptka.add_argument("--kind", choices=VALID_TASK_KINDS, default="task")
    ptka.add_argument("--prio", choices=("high", "medium", "low"), default="medium")
    ptka.add_argument("--pr", help="pull request URL or owner/name#N; its merge (if watched) marks the task done")
    ptka.add_argument("--level", metavar="L<n>",
                      help="manager/architect: the least level of a free slot that can take it (e.g. L6)")
    ptka.add_argument("--ack-min", type=float, default=10.0)
    ptka.add_argument("--summary", default="")
    ptka.add_argument("--no-notify", action="store_true")
    _add_brief_options(ptka)
    ptkm = ptk_sub.add_parser("move", help="manager/architect: move tasks together to an existing --topic")
    ptkm.add_argument("task_ids", nargs="+", type=int, metavar="ID")
    target = ptkm.add_mutually_exclusive_group()
    target.add_argument("--owner", help="replace the owner with a member of the destination")
    target.add_argument("--backlog", action="store_true", help="clear the owner and return tasks to backlog")
    ptku = ptk_sub.add_parser("update", help="change a task; --owner on a backlog task assigns it")
    ptku.add_argument("task_id", type=int)
    ptku.add_argument("--state", choices=VALID_TASK_STATES)
    ptku.add_argument("--owner")
    ptku.add_argument("--kind", choices=VALID_TASK_KINDS)
    ptku.add_argument("--prio", choices=("high", "medium", "low"))
    ptku.add_argument("--title")
    ptku.add_argument("--pr", help="link a pull request (URL or owner/name#N)")
    ptku.add_argument("--no-pr", action="store_true", help="remove the pull request link")
    ptku.add_argument("--level", metavar="L<n>",
                      help="manager/architect: the least level of a free slot that can take it (e.g. L6)")
    ptku.add_argument("--summary")
    ptku.add_argument("--ack-min", type=float, default=10.0, help="ACK deadline when this assigns the task")
    _add_brief_options(ptku)
    ptkl = ptk_sub.add_parser("list", help="list tasks")
    ptkl.add_argument("--owner")
    ptkl.add_argument("--assigner")
    ptkl.add_argument("--kind", choices=VALID_TASK_KINDS)
    ptkl.add_argument("--state", default="open", help="open|unacked|backlog|all|assigned|acked|in_progress|blocked|done|cancelled (comma-separated)")
    ptks = ptk_sub.add_parser("show", help="a task with its history")
    ptks.add_argument("task_id", type=int)

    for command, description, ref_help in (
        ("pr", "mail on GitHub pull request changes", "pull request URL or owner/repo#N"),
        ("run", "mail on GitHub Actions workflow run completion", "Actions run URL or owner/repo#RUN_ID"),
    ):
        group = sub.add_parser(command, help=description)
        actions = group.add_subparsers(dest="watch_cmd", required=True)
        watch = actions.add_parser("watch", help=description)
        watch.add_argument("ref", nargs="+", help=ref_help)
        watch.add_argument("--notify", help="member to mail (default: you)")
        unwatch = actions.add_parser("unwatch", help="stop watching")
        unwatch.add_argument("ref", nargs="+", help=ref_help)
        unwatch.add_argument("--notify", help="member whose watch to remove (default: you)")
        unwatch.add_argument("--everyone", action="store_true", help="remove every member's watch of it")
        listing = actions.add_parser("list", help="list watches")
        listing.add_argument("--all", action="store_true", help="every member's watches, not only yours")

    # who
    pwh = sub.add_parser("who", help="active team roster & listener status")
    pwh.add_argument("name", nargs="?")
    pwh.add_argument("--since", default="12h")
    pwh.add_argument("--all", action="store_true")

    pof = sub.add_parser("offers", help="your sub-agent allowance and how many run; with MODEL=N,... record a new one")
    pof.add_argument("spec", nargs="*", metavar="MODEL=N,...",
                     help="the allowance the owner gave you, e.g. opus=2,sonnet=4 (0 or none: no sub-agents)")

    # digest
    pdg = sub.add_parser("digest", help="1-line-per-thread catchup")
    pdg.add_argument("--since", default="1h")
    pdg.add_argument("--limit", type=int, default=25)

    # export
    pex = sub.add_parser("export", help="export topic to Markdown files")
    pex.add_argument("--out", required=True)

    # resume
    prs = sub.add_parser("resume", help="print compact state block to restore after context compaction")
    prs.add_argument("--after-compaction", action="store_true",
                     help="print restore block for this session's member (nothing if unjoined or disabled)")
    prs.add_argument("--cli", help="override CLI name for [compaction.<cli>] settings")
    prs.add_argument("--transcript", help="transcript path to include in the footer")
    prs.add_argument("--max-chars", type=int, help="override character cap for the restore block")

    _add_global_options_to_subcommands(p)
    return p


def cmd_topic(*, args, cmd, config, store, tz) -> int | None:
    """`topic`."""
    if args.topic_cmd == "create":
        res = store.create_topic(name=args.name, description=args.desc)
        if args.json:
            _emit_json(res)
        else:
            print(f"topic {res['name']} ready")
        return 0
    if args.topic_cmd == "list":
        rows = store.list_topics(include_archived=args.all)
        if args.json:
            _emit_json(rows)
        else:
            for r in rows:
                age = fmt_age(now_ts() - (r["last_msg_at"] or r["created_at"]))
                arch = " [archived]" if r["archived_at"] else ""
                print(f"{r['name']}  msgs={r['msg_count']}  last={age}{arch}")
        return 0
    if args.topic_cmd == "archive":
        res = store.archive_topic(name=args.name)
        print(json.dumps(res) if args.json else f"archived {res['name']}")
        return 0


def cmd_topics(*, args, cmd, config, store, tz) -> int | None:
    """`topics`."""
    rows = store.list_topics(include_archived=args.all)
    if args.json:
        _emit_json(rows)
    else:
        for r in rows:
            age = fmt_age(now_ts() - (r["last_msg_at"] or r["created_at"]))
            print(f"{r['name']}  msgs={r['msg_count']}  last={age}")
    return 0


def cmd_join(*, args, cmd, config, store, tz) -> int | None:
    """`join`."""
    ctx = detect_cli_session()
    agent = args.agent or os.environ.get("DASTEAM_AS")
    if not agent:
        raise UsageError("--as NAME is required for `msg join`")
    topics = list(args.topic or [])
    hostname = host_name()
    is_sub = "." in agent
    if args.subagent and not is_sub:
        raise UsageError("a sub-agent is named <member>.<name>")
    if args.subagent_id and not is_sub:
        raise UsageError("--subagent-id applies only to a sub-agent (<member>.<name>)")
    if not is_sub and not topics:
        raise UsageError("--topic T is required for `msg join`")
    if is_sub:
        # A sub-agent runs inside its parent's CLI session: it gets its own session,
        # keyed by the CLI's sub-agent id when known so the SubagentStop hook can remove it.
        parent_key = agent.split(".", 1)[0].lower()
        host_sess = store.get_session(session_id=ctx.session_id) if ctx.session_id else None
        if host_sess and host_sess["state"] == "active" and not host_sess.get("parent_agent") \
                and host_sess["agent"] != parent_key:
            raise UsageError(
                f"this session belongs to {host_sess['agent_disp']}; "
                f"name the sub-agent {host_sess['agent_disp']}.<name>"
            )
        if not (args.status or "").strip():
            raise UsageError(
                f"a sub-agent joins with its task: add --status \"<what you are doing>\" "
                f"(and keep it current with `msg status --as {agent}`)"
            )
        if ctx.cli in SUBAGENT_HOOK_CLIS and not args.subagent_id and not args.session:
            # Keyed by that id, the registration carries the sub-agent's model and leaves
            # when the sub-agent ends; without it, neither.
            raise UsageError(
                f"on {ctx.cli} a sub-agent joins with its id: add --subagent-id <id> from its "
                f"\"Team mailbox\" start notice (a parent registering it: the id its launch returned)"
            )
        sid = args.session or args.subagent_id or (
            f"{ctx.session_id or f'local-{os.getpid()}'}/{agent.split('.', 1)[1].lower()}"
        )
    else:
        # A managed team's root member runs in its session, so its card has a terminal.
        refusal = join_refusal(store, agent, topics, os.environ)
        if refusal:
            raise UsageError(refusal)
        sid = args.session or ctx.session_id or f"local-{os.getpid()}"
    model = args.model or None
    effort = args.effort or None
    if ctx.cli == "grok" and not model:
        conversation = sid
        if is_sub and not args.session and not args.subagent_id and ctx.session_id and not host_sess:
            conversation = ctx.session_id
        model = grok_session_model(conversation)
    elif ctx.cli == "agy" and (not model or not effort):
        conversation = sid
        if is_sub and not args.session and not args.subagent_id and ctx.session_id and not host_sess:
            conversation = ctx.session_id
        det_model, det_effort = agy_session_model_effort(conversation)
        if not model and det_model:
            model = det_model
        if not effort and det_effort and (not args.model or det_model == model):
            effort = det_effort
    elif ctx.cli == "codex" and (not model or not effort):
        parent_transcript = None
        if is_sub:
            parent_transcript = (host_sess or {}).get("transcript_path")
            if not parent_transcript:
                parent_sess = store.get_session(agent=parent_key)
                parent_transcript = (parent_sess or {}).get("transcript_path")
        det_model, det_effort = codex_session_model_effort(sid, parent_transcript=parent_transcript)
        if not model and det_model:
            model = det_model
        if not effort and det_effort and (not args.model or det_model == model):
            effort = det_effort
    res = store.join_session(
        session_id=sid,
        agent=agent,
        topics=topics,
        cli=ctx.cli,
        host=hostname,
        role=args.role,
        thread_id=ctx.thread_id,
        pid=os.getpid(),
        status=args.status or "joined",
        from_now=args.from_now,
        create_topics=args.create,
        proxy=args.proxy,
        model=model,
        effort=effort,
        level=args.level,
        # Named only when known, so a daemon of an older version still takes the join.
        **({"cli_pid": own} if (own := _own_cli_process(sid)) else {}),
    )
    if not is_sub:
        _save_local_default(config, res["agent_disp"], res["topics"], args.role)
    open_tasks = store.list_tasks(owner=res["agent_disp"], states=["open"])
    if args.json:
        _emit_json({"session": res, "open_tasks": open_tasks})
    else:
        me = level_fields(config.levels, res)
        label = f", {me['model_label']}" if me.get("model_label") else ""
        print(
            f"joined as {res['agent_disp']} ({args.role}, cli={ctx.cli}{label}) "
            f"topics={','.join(res['topics'])} open_tasks={len(open_tasks)}"
        )
        if res.get("model") and me.get("level") is None:
            print(f"  no level: the level table has none for {res['model']}; declare one with "
                  f"`msg join --level L<n>`")
        for t in open_tasks[:5]:
            print(f"  task #{t['id']} [{t['state']}/{t['priority']}]: {t['title']}")
        if res["topics"]:
            _print_join_team_docs(store, res["topics"][0], is_sub=is_sub)
    return 0


def _fmt_utc_date(ts: float | None) -> str:
    if ts is None:
        return ""
    return datetime.fromtimestamp(float(ts), tz=timezone.utc).strftime("%Y-%m-%d")


def _print_join_team_docs(store: Any, topic: str, *, is_sub: bool) -> None:
    try:
        mission = store.get_team_mission(topic=topic)
    except Exception:
        mission = None
    try:
        rules = store.list_team_rules(topic=topic, include_dropped=False)
    except Exception:
        rules = []
    if is_sub:
        if mission:
            print(f"  mission: `msg team mission` (v{mission['version']})")
    elif mission:
        line = render_team_mission_line(store, topic)
        if line:
            print(f"  {line}")
    if rules:
        print(f"  rules: {len(rules)} active (`msg team rules`)")


def _require_team_doc_editor(store: Any, sid: str | None, agent: str | None) -> str:
    sess = store.get_session(session_id=sid) if sid else None
    if sess is None and agent:
        sess = store.get_session(agent=agent)
    if sess is not None and str(sess.get("role") or "") not in ("architect", "manager"):
        raise UsageError(
            f"only an architect or manager may change team mission/rules (your role is {sess.get('role')})"
        )
    return str((sess or {}).get("agent_disp") or agent or "")


def cmd_team(*, args, cmd, config, store, tz) -> int | None:
    """`team mission|rules`."""
    agent, topics, sid, _ = _resolve_identity(store, config, args, require_agent=False, require_topic=True)
    topic = topics[0]
    if args.team_cmd == "mission":
        if args.set_file:
            if not agent:
                raise UsageError("identity unknown; pass --as NAME")
            actor = _require_team_doc_editor(store, sid, agent)
            try:
                body = Path(args.set_file).expanduser().read_text(encoding="utf-8")
            except OSError as exc:
                raise UsageError(f"cannot read mission file {args.set_file}: {exc}") from exc
            res = store.set_team_mission(topic=topic, body=body, changed_by=actor)
            if args.json:
                _emit_json(res)
            else:
                print(f"team mission for {topic} updated to v{res['version']} by {res['updated_by']}")
            return 0
        if args.history:
            rows = store.team_mission_history(topic=topic, limit=args.limit)
            if args.json:
                _emit_json(rows)
            elif not rows:
                print(f"no mission history for {topic}")
            else:
                for r in rows:
                    first = next((ln.strip() for ln in str(r["body"]).splitlines() if ln.strip()), "")
                    if len(first) > 100:
                        first = first[:97] + "..."
                    print(f"v{r['version']}  {_fmt_utc_date(r['changed_at'])}  {r['changed_by']}  {first}")
            return 0
        mission = store.get_team_mission(topic=topic)
        if args.json:
            _emit_json(mission or {})
        elif not mission:
            print(f"no team mission set for {topic}")
        else:
            print(f"# Team mission: {topic} (v{mission['version']}, {_fmt_utc_date(mission['updated_at'])}, {mission['updated_by']})")
            print(mission["body"])
        return 0

    if args.team_cmd == "rules":
        if args.add is not None and args.drop is not None:
            raise UsageError("pass either --add or --drop, not both")
        if args.add is not None:
            if not agent:
                raise UsageError("identity unknown; pass --as NAME")
            actor = _require_team_doc_editor(store, sid, agent)
            res = store.add_team_rule(topic=topic, text=args.add, added_by=actor, source=args.source)
            if args.json:
                _emit_json(res)
            else:
                src = f" ({res['source']})" if res.get("source") else ""
                print(f"added rule #{res['rule_num']}{src} to {topic}")
            return 0
        if args.drop is not None:
            if not agent:
                raise UsageError("identity unknown; pass --as NAME")
            if not (args.why or "").strip():
                raise UsageError("--why TEXT is required with --drop")
            actor = _require_team_doc_editor(store, sid, agent)
            res = store.drop_team_rule(topic=topic, rule_num=args.drop, dropped_by=actor, why=args.why)
            if args.json:
                _emit_json(res)
            else:
                print(f"dropped rule #{res['rule_num']} from {topic}: {res['drop_reason']}")
            return 0
        if args.history:
            rows = store.team_rules_history(topic=topic, limit=args.limit)
            if args.json:
                _emit_json(rows)
            elif not rows:
                print(f"no rule history for {topic}")
            else:
                for r in rows:
                    src = f" [{r['source']}]" if r.get("source") else ""
                    extra = f" why={r['why']}" if r.get("why") else ""
                    print(f"#{r['rule_num']} {r['action']}  {_fmt_utc_date(r['changed_at'])}  {r['changed_by']}{src}{extra}")
            return 0
        rules = store.list_team_rules(topic=topic, include_dropped=args.all)
        if args.json:
            _emit_json(rules)
        elif not rules:
            print(f"no team rules set for {topic}")
        else:
            for r in rules:
                date = _fmt_utc_date(r.get("added_at"))
                src = f"  source={r['source']}" if r.get("source") else ""
                dropped = f"  [dropped {_fmt_utc_date(r.get('dropped_at'))}: {r.get('drop_reason')}]" if r.get("dropped_at") else ""
                print(f"#{r['rule_num']}  {date}{src}: {r['text']}{dropped}")
        return 0
    raise UsageError("use `msg team mission` or `msg team rules`")


def cmd_leave_retire(*, args, cmd, config, store, tz) -> int | None:
    """`leave`, `retire`."""
    done_s = " ".join(args.outcome) if cmd == "retire" else args.done
    agent, _, sid, _ = _resolve_identity(
        store, config, args, require_agent=False, require_topic=False
    )
    if not sid and not agent:
        raise UsageError("identity unknown; pass --as NAME")
    if done_s is not None:
        me = agent or (store.get_session(session_id=sid) or {}).get("agent_disp")
        if kept := (_kept_trees(store, config, me, _split_csv(args.keep), keep_all=args.keep_all) if me else []):
            done_s = f"{done_s} (kept: {', '.join(kept)})"
    elif args.keep or args.keep_all:
        raise UsageError(f"{'--keep-all' if args.keep_all else '--keep'} goes with retiring "
                         "(`msg retire` or `msg leave --done`)")
    # Named only when given, so a daemon of an older version still takes a plain leave.
    leave_kw: dict[str, Any] = {"done_status": done_s, **({"tasks": args.tasks} if args.tasks else {})}
    res = store.leave_session(session_id=sid, agent=None if sid else agent, **leave_kw)
    if not res.get("left") and sid and agent:  # a stale session id: the agent's own session
        res = store.leave_session(agent=agent, **leave_kw)
    if not res.get("left"):
        raise UsageError(f"{agent or sid} has no active session to leave")
    if args.json:
        _emit_json(res)
    else:
        moved = res.get("tasks") or []
        ids = ", ".join("#" + str(t["id"]) for t in moved)
        tasks_s = f"; tasks {ids} -> {res.get('tasks_to') or 'backlog'}" if moved else ""
        state = res.get("state", "ok")
        # State `retired` is a leave for a restart: the member keeps its tasks and its conversation.
        print(f"left ({'for a restart' if state == 'retired' else state}){tasks_s}")
        _warn_over_limit(res.get("over_limit"))
    return 0


def cmd_brief(*, args, cmd, config, store, tz) -> int | None:
    """`brief`."""
    print(_linkify_tty(config, _brief(store, config, args.task_id)))
    return 0


def cmd_offers(*, args, cmd, config, store, tz) -> int | None:
    """`offers`: the caller's sub-agent allowance (a sub-agent's: its parent's), or record a new one."""
    agent, _, _, _ = _resolve_identity(store, config, args, require_agent=True, require_topic=False)
    parent = str(agent).split(".", 1)[0]
    offers = None
    if args.spec:
        if "." in str(agent):
            raise UsageError(f"{agent} is a sub-agent: only {parent} records its allowance")
        spec = " ".join(args.spec).strip()
        if not spec:
            raise UsageError("msg offers MODEL=N,... (0 or none: no sub-agents)")
        offers = parse_offers(spec)
    # Without --topic the record the launch guard reads.
    info = store.member_offers(agent=parent, topic=args.topic[0] if args.topic else None)
    if info is None:
        raise UsageError(f"{parent} is not a member of a managed team: it has no recorded sub-agent allowance")
    if offers is not None:
        done = store.set_managed_member_offers(topic=info["topic"], name=info["name"], offers=offers, by=agent)
        info = {k: done[k] for k in info}
    offers = info["offers"]
    models = running_models(store.subagent_sessions(parent=parent), time.time())
    running = count_running_by_offer(offers or {}, models)
    if args.json:
        _emit_json({**info, "running": running, "running_total": len(models)})
        return 0
    if offers:
        text = ", ".join(f"{k}={offers[k]} ({running.get(k, 0)} running)" for k in sorted(offers))
    else:
        text = allowance_text(offers) or "not recorded (record it: `msg offers opus=2,sonnet=4`)"
    other = len(models) - sum(running.values())
    if other and offers is not None:
        text += f"; {other} running outside it"
    if offers is not None and info.get("offers_updated_at"):
        by = info.get("offers_by")
        who = "when added" if not by else "by itself" if by.lower() == info["name"].lower() else f"by {by}"
        text += f"; set {who} {fmt_ts(info['offers_updated_at'], tz)}"
    print(f"{info['name']}: sub-agent allowance {text}")
    return 0


def cmd_status(*, args, cmd, config, store, tz) -> int | None:
    """`status`."""
    if args.history:
        if args.free is not None or len(args.text) > 1:
            raise UsageError("--history takes at most one member name: msg status --history [<Member>] [--since 24h]")
        who_name = args.text[0] if args.text else None
        if not who_name:
            who_name, _, _, _ = _resolve_identity(store, config, args, require_agent=True, require_topic=False)
        rows = store.status_history(agent=who_name, since_s=parse_duration(args.since))
        if args.json:
            _emit_json(rows)
        else:
            print("\n".join(_status_history(config, rows))
                  if rows else f"no status changes of {who_name} in the last {args.since}")
        return 0
    if not args.text:
        raise UsageError("msg status \"what you are doing\" (or --history [<Member>])")
    agent, topics, sid, _ = _resolve_identity(
        store, config, args, require_agent=True, require_topic=False
    )
    res = _set_status(store, config, agent, topics, sid, " ".join(args.text), args.free)
    if args.json:
        _emit_json(res)
    else:
        cap = ""
        if "free" in res:
            cap = f" [free {res['free']}{', standing by' if res.get('standby') else ''}]"
        print(f"status {res['agent']}:{cap} {res['status']}")
    return 0


def cmd_scratch(*, args, cmd, config, store, tz) -> int | None:
    """`scratch`: an alias of `dasteam scratch` for one release."""
    scratch_cli.note_alias("msg scratch")
    return scratch_cli.run(store, config, args)


def cmd_takeover(*, args, cmd, config, store, tz) -> int | None:
    """`takeover`."""
    agent, topics, _, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    if role != "manager":
        raise UsageError("only a manager hands a member's work on")
    topic = _one_topic(topics, "handing work on")
    res = _takeover(store, config, topic=topic, manager=agent or "", member=args.member, successor=args.successor)
    if args.json:
        _emit_json(res)
    else:
        print(f"{res['successor']} takes over from {res['member']}: {len(res['tasks'])} tasks, "
              f"{len(res['trees']['moved'])} trees moved, {len(res['trees']['busy'])} in use, "
              f"{len(res['trees']['failed'])} failed; told in #{res['message_id']}")
        _warn_over_limit(res.get("over_limit"))
    return 0


def cmd_limit(*, args, cmd, config, store, tz) -> int | None:
    """`limit`."""
    agent, topics, _, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    if role not in STAFFING_ROLES:
        raise UsageError("only a manager or architect sets a member's limit")
    if args.off == (args.n is not None):
        raise UsageError("give the limit or --off: msg limit <Member> <n> | --off")
    topic = _one_topic(topics, "setting a limit")
    res = store.set_wip_limit(topic=topic, agent=args.member, by=agent or "", limit=0 if args.off else args.n)
    if args.json:
        _emit_json(res)
    elif res["limit"]:
        print(f"{res['agent']} works on at most {res['limit']} task{'s' if res['limit'] != 1 else ''} at once "
              f"in {res['topic']} (now {res['working']})")
    else:
        print(f"{res['agent']} has no task limit in {res['topic']}")
    return 0


def cmd_standby(*, args, cmd, config, store, tz) -> int | None:
    """`standby`."""
    agent, topics, _, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    if role not in STAFFING_ROLES:
        raise UsageError("only a manager or architect puts a member on standby")
    topic = _one_topic(topics, "standing by")
    res = store.set_standby(agent=args.member, by=agent or "")
    note = " ".join(args.note).strip()
    body = (
        (note + "\n\n" if note else "")
        + f"No work for your free slots now (free {res['free']}): stand by. "
        "Declare more with `msg status --free L6=1` when you have it; new work comes as a task."
    )
    # Passive: seen at the member's next check (and in `msg who`), it wakes no one.
    sent = store.send_message(topic=topic, sender=agent or "", to=[res["agent"]], kind="standby", priority="fyi",
                              subject="Stand by: no work for your spare capacity now", body=body)
    res["message_id"] = sent.get("id")
    if args.json:
        _emit_json(res)
    else:
        print(f"{res['agent']} stands by (free {res['free']}); told in #{res['message_id']}")
    return 0


def cmd_quiet(*, args, cmd, config, store, tz) -> int | None:
    """`quiet`."""
    agent, topics, _, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    if role not in STAFFING_ROLES:
        raise UsageError("only a manager or architect marks a member low-traffic")
    topic = _one_topic(topics, "marking a member low-traffic")
    res = store.set_quiet(topic=topic, agent=args.member, by=agent or "", quiet=not args.off)
    if args.json:
        _emit_json(res)
    elif res["quiet"]:
        print(f"{res['agent']} is low-traffic in {res['topic']}" + (" (as architect)" if res["architect"] else ""))
    else:
        print(f"{res['agent']} gets ordinary mail in {res['topic']}")
    return 0


_STDIN_PIPE_GRACE_S = 1.0  # wait for a concurrent pipeline writer before treating an open pipe as idle


def _read_optional_stdin(
    stream: Any = None,
    *,
    timeout_s: float = _STDIN_PIPE_GRACE_S,
    stderr: Any = None,
) -> str | None:
    """Read an implicit message body from `stream` (default `sys.stdin`) without hanging on an open idle pipe.

    - TTY or closed/invalid stream: return None (no implicit body).
    - Non-FD streams (e.g. `io.StringIO` in tests) and regular files (`S_ISREG`, e.g. `< file.md`):
      read immediately; they never block waiting for a writer.
    - Pipes, sockets, and other non-regular streams (e.g. `printf ... | msg send`, `/dev/null`, or an
      agent shell runner's open idle stdin pipe): poll briefly (`timeout_s`) for data or EOF. If
      nothing becomes ready in time, treat stdin as idle and return None so `msg send --subject` does
      not hang forever; on a pipe or socket timeout, print a one-line notice on `stderr` so a slow
      producer does not silently lose its body. Callers with slow producers can pass `-` to block on
      stdin explicitly.
    """
    stream = sys.stdin if stream is None else stream
    if stream is None:
        return None
    try:
        if stream.isatty():
            return None
    except (AttributeError, OSError, ValueError):
        return None
    try:
        fd = stream.fileno()
    except (AttributeError, io.UnsupportedOperation):
        return stream.read()
    except (OSError, ValueError):
        return None
    try:
        mode = os.fstat(fd).st_mode
    except OSError:
        return None
    if stat.S_ISREG(mode):
        return stream.read()
    if hasattr(select, "poll"):
        poller = select.poll()
        poller.register(fd, select.POLLIN)
        ready = bool(poller.poll(max(0, int(timeout_s * 1000))))
    else:
        r, _, _ = select.select([fd], [], [], max(0.0, timeout_s))
        ready = bool(r)
    if not ready:
        if stat.S_ISFIFO(mode) or stat.S_ISSOCK(mode):
            err = sys.stderr if stderr is None else stderr
            print(
                f"stdin not read (nothing within {timeout_s:g} s); pass - to wait for it",
                file=err,
            )
        return None
    return stream.read()


def cmd_send(*, args, cmd, config, store, tz) -> int | None:
    """`send`."""
    agent, topics, sid, _ = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    if agent and "." in agent and (why := unserved(store, agent, store.get_session(agent=agent))):
        raise UsageError(why)
    topic = _one_topic(topics, "sending")
    if args.urgent and args.fyi:
        raise UsageError("cannot combine --urgent and --fyi")
    prio = "urgent" if args.urgent else ("fyi" if args.fyi else "normal")
    if _is_done(args.status):
        _kept_trees(store, config, agent or "", [])
    to_list = _split_csv(args.to)
    cc_list = _split_csv(args.cc)

    if args.body is not None and args.text:
        raise UsageError("give the body either with --body or as trailing text, not both")
    if args.body is not None:
        body = args.body
    elif args.text == ["-"]:
        body = sys.stdin.read()
    elif args.text:
        body = " ".join(args.text)
    else:
        stdin_body = _read_optional_stdin()
        body = stdin_body if stdin_body is not None else args.subject
    if not body and not args.subject and not args.attach:
        raise UsageError("message body or --subject required")
    if args.kind.strip().lower() == "ack":
        raise UsageError("no acknowledgement mail: use `msg ack <msg-id> [note]` (wakes no one) and `msg status`")
    if args.force is not None and not args.force.strip():
        raise UsageError("--force needs a reason: --force \"<reason>\"")
    if not args.force and not args.attach and _reads_as_ack(body or args.subject, to_list + cc_list):
        raise UsageError(
            "this reads as a bare acknowledgement: use `msg ack <msg-id> \"plan\"` (wakes no one) and "
            "`msg status`; if a reader must act, say what (or send with --force \"<reason>\")"
        )

    body = _stamp_text(config, body)

    attachments: list[dict[str, Any]] = []
    if args.attach:
        art_topic = args.team or topic
        for pth in args.attach:
            src_p = Path(pth).expanduser().resolve()
            if not src_p.is_file():
                raise UsageError(f"attachment file not found: {pth}")
            attachments.append(store.put_artifact(topic=art_topic, name=src_p.name, src=src_p))

    common: dict[str, Any] = dict(
        topic=topic,
        sender=agent or "",
        kind=args.kind,
        subject=args.subject,
        body=body,
        priority=prio,
        reply_to=args.re,
        task_id=args.task,
        job_id=args.job,
        status=args.status,
        session_id=sid,
        attachments=attachments,
    )
    if args.force:  # named only when given, so a daemon of an older version still takes plain mail
        common["force"] = args.force
    direct = bool(to_list or cc_list or args.broadcast)
    if args.team and (cc_list or args.broadcast or args.create):
        raise UsageError("--team excludes --cc, --broadcast and --create")
    if args.team or (args.re is not None and not direct):
        # A team message, or a recipient-less reply routed back to a team message's origin.
        if args.new_task:
            raise UsageError("--new-task needs exactly one --to recipient: the task's owner")
        if to_list:  # named only when given, so a daemon of an older version still takes plain team mail
            common["to"] = to_list
        msg = store.send_team_message(team=args.team, **common)
    else:
        if args.new_task:
            common["new_task"] = args.new_task
        msg = store.send_message(
            to=to_list, cc=cc_list, broadcast=args.broadcast, create_topic=args.create, **common
        )
    if args.json:
        _emit_json(msg)
    elif msg.get("origin_topic"):
        cc_s = f" cc:{','.join(msg['cc'])}" if msg.get("cc") else ""
        print(f"sent #{msg['id']} [{msg['topic']}:{msg['seq']}] to {','.join(msg['to'])}{cc_s}")
    else:
        print(f"sent #{msg['id']} [{msg['topic']}:{msg['seq']}]" + (f" task #{msg['task_id']}" if args.new_task else ""))
    if relayed := _relayed(store, msg, body or "", args.re):
        print(f"msg: all recipients already have {', '.join(f'#{i}' for i in relayed)}", file=sys.stderr)
    if not args.status:
        _warn_if_status_stale(store, agent, sid)
    return 0


def cmd_ack(*, args, cmd, config, store, tz) -> int | None:
    """`ack`."""
    agent, _, sid, _ = _resolve_identity(
        store, config, args, require_agent=True, require_topic=False
    )
    res = store.ack_message(
        message_id=args.message_id,
        agent=agent or "",
        note=" ".join(args.note),
        session_id=sid,
    )
    if args.json:
        _emit_json(res)
    else:
        extra = f" task=#{res['task_acked']}->acked" if res.get("task_acked") else ""
        print(f"acked #{res['message_id']}{extra}")
    return 0


def cmd_check(*, args, cmd, config, store, tz) -> int | None:
    """`check`."""
    agent, topics, sid, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    mode = "all" if args.all else ("manager" if (args.manager or role == "manager") else "direct")
    if args.status is not None:
        sess = store.get_session(session_id=sid) if sid else None
        if args.free is None and sess and declares_capacity(sess) and not has_recorded_offers(store, agent):
            raise UsageError(
                "a member or manager sets its status with its free slots: add --free L6=1 "
                "(your free slots by level, e.g. unused sub-agent slots: L7=1,L6=2; 0 if none)"
            )
        _status_first(store, config, agent, topics, sid, args.status, args.free, "check")
    elif args.free is not None:
        raise UsageError("--free goes with --status: msg check --status \"...\" --free L6=1")
    res = store.check_inbox(
        agent=agent or "",
        topics=topics,
        mode=mode,
        session_id=sid,
        wake_all=args.wake_all,
        fyi_only=args.fyi,
        include_fyi=args.all,
        mark_read=True,
    )
    _warn_if_status_stale(store, agent, sid)
    if args.json:
        _emit_json(res)
        return 0
    if not res["messages"]:
        # A live listener or watcher delivers new mail by itself: checking again buys nothing.
        armed = bool(store.active_listeners(session_id=sid) if sid else store.active_listeners(agent=agent))
        print(
            (f"no new mail ({res['passive_pending']} passive fyi; run `msg check --fyi`)"
             if res["passive_pending"] else "no new mail")
            + ("; your listener wakes you when mail arrives: do not check again, continue your work or end your turn"
               if armed and not args.fyi else "")
        )
        return 0
    print(
        _linkify_tty(
            config,
            format_delivery_batch(
                res["messages"],
                passive_pending=res["passive_pending"],
                headlines_only=args.headlines,
                inline_budget=config.wait_inline_budget,
                tz=tz,
                config=config,
            ),
        )
    )
    return 0


def cmd_wait(*, args, cmd, config, store, tz) -> int | None:
    """`wait`."""
    start_mono = time.monotonic()
    hint_agent = args.agent or os.environ.get("DASTEAM_AS")
    startup_slice_s = wait_slice_s(hint_agent, args.slice) if not args.timeout else 0.0
    startup_limit_s = args.timeout or startup_slice_s
    stop_event = threading.Event()
    backoff = WaitBackoff(store)
    with handle_stop_signals(stop_event.set):
        while True:
            if stop_event.is_set():
                return 130
            try:
                agent, topics, sid, role = _resolve_identity(
                    store, config, args, require_agent=True, require_topic=True
                )
                mode = "all" if args.all else ("manager" if (args.manager or role == "manager") else "direct")
                sess = store.get_session(session_id=sid) if sid else None
                _require_wait_flags(sess, status=args.status, free=args.free, store=store)
                if args.status is not None:
                    # Set as `msg status` sets it, before the wait starts: one command instead of two.
                    _status_first(store, config, agent, topics, sid, args.status, args.free, "wait")
                elif args.free is not None:
                    store.declare_free(agent=agent or "", free=args.free, session_id=sid)
                backoff.on_success()
                break
            except LISTENER_RETRY_ERRORS as e:
                delay = backoff.on_error(e)
                if startup_limit_s > 0:
                    rem = startup_limit_s - (time.monotonic() - start_mono)
                    if rem <= 0:
                        if not args.timeout and startup_slice_s:
                            print("no mail yet: run the same `msg wait` again (nothing else in between)", file=sys.stderr)
                            return EX_TEMPFAIL
                        return 2
                    delay = min(delay, rem)
                if stop_event.wait(delay):
                    return 130
    _warn_if_status_stale(store, agent, sid)
    # No timeout asked for: a sub-agent's wait comes back in slices (see `wait_slice_s`).
    slice_s = wait_slice_s(agent, args.slice) if not args.timeout else 0.0
    total_timeout_s = args.timeout or slice_s
    rem_timeout_s = max(0.001, total_timeout_s - (time.monotonic() - start_mono)) if total_timeout_s > 0 else 0.0
    rc, res = wait_for_mail(
        store,
        config,
        agent=agent or "",
        topics=topics,
        mode=mode,
        session_id=sid,
        wake_all=args.wake_all,
        timeout_s=rem_timeout_s,
        debounce_s=args.debounce,
        max_debounce_s=args.max_debounce,
        on_queued=lambda live: print(
            f"msg wait: listener pid {live.get('pid')} is live; this one takes over when it ends",
            file=sys.stderr, flush=True,
        ),
        cli_pid=_own_cli_process(sid),
    )
    if rc == 0:
        if args.json:
            _emit_json(res)
        else:
            print(
                _linkify_tty(
                    config,
                    format_delivery_batch(
                        res["messages"],
                        passive_pending=res.get("passive_pending", 0),
                        headlines_only=args.headlines,
                        inline_budget=config.wait_inline_budget,
                        tz=tz,
                        config=config,
                    ),
                )
            )
    elif rc == 2 and slice_s:
        print("no mail yet: run the same `msg wait` again (nothing else in between)", file=sys.stderr)
        return EX_TEMPFAIL
    elif rc == 3:
        if res.get("orphaned"):
            print(f"msg wait: {agent} parent exited or stdout closed; listener stopped", file=sys.stderr)
        else:
            print(f"msg wait: {agent} is no longer registered; listener stopped", file=sys.stderr)
    elif rc == 4:
        other = res["listener"]
        if args.json:
            _emit_json({"already_listening": True, "queue_full": bool(res.get("queue_full")), "listener": other})
        else:
            since = fmt_ts(other.get("started_at"), tz, include_date=False)
            live = f"pid {other.get('pid')} on {other.get('host')}, since {since}"
            if res.get("queue_full"):
                print(
                    f"msg wait: {agent}: a listener is live and another is queued to take over; "
                    f"do not arm more (live: {live}).",
                    file=sys.stderr,
                )
            else:
                print(
                    f"msg wait: {agent} was superseded by a broader listener ({live}); it may end, "
                    f"so a later `msg wait` queues behind it and takes over.",
                    file=sys.stderr,
                )
        return 4
    return rc


def cmd_unread(*, args, cmd, config, store, tz) -> int | None:
    """`unread`."""
    agent, topics, sid, role = _resolve_identity(
        store, config, args, require_agent=True, require_topic=True
    )
    mode = "all" if args.all else ("manager" if (args.manager or role == "manager") else "direct")
    res = store.unread(
        agent=agent or "",
        topics=topics,
        mode=mode,
        session_id=sid,
        include_fyi=args.include_fyi,
    )
    if args.json:
        _emit_json(res)
    elif args.count:
        print(res["actionable_count"])
    else:
        for m in res["messages"]:
            print(format_message_headline(m, tz))
    return 0


def _read_ask_owner_text(args: argparse.Namespace, *, allow_stdin: bool) -> str:
    """Resolve `ask-owner` body from `--file`, explicit `-`, positional text, or ready stdin."""
    if args.file is not None and args.text:
        raise UsageError("give the body either with --file or as positional text, not both")
    if args.file is not None:
        if args.file == "-":
            raw = sys.stdin.read()
        else:
            try:
                raw = Path(args.file).read_text(encoding="utf-8")
            except OSError as e:
                raise UsageError(f"cannot read {args.file}: {e.strerror or e}") from None
            except UnicodeDecodeError:
                raise UsageError(f"cannot read {args.file}: not valid UTF-8") from None
    elif args.text == ["-"]:
        raw = sys.stdin.read()
    elif args.text:
        raw = " ".join(args.text)
    elif allow_stdin:
        stdin_body = _read_optional_stdin()
        raw = stdin_body if stdin_body is not None else ""
    else:
        raw = ""
    return normalize_owner_text(raw)


def cmd_ask_owner(*, args, cmd, config, store, tz) -> int | None:
    """`ask-owner`."""
    agent, topics, sid, _ = _resolve_identity(store, config, args, require_agent=True, require_topic=True)
    if args.list:
        if args.text or args.file is not None or args.options is not None or args.task is not None:
            raise UsageError("--list takes no question, --file, --options or --task")
        rows = store.owner_questions(topics=topics)
        if args.json:
            _emit_json(rows)
        else:
            for q in rows:
                task_s = f" task #{q['task_id']}" if q.get("task_id") else ""
                opts_s = f" [{'|'.join(q['options'])}]" if q["options"] else ""
                waits = q["owner"] if q["state"] == "waiting_owner" else q["asker"]
                print(f"#{q['id']} {fmt_age(now_ts() - q['created_at'])} {q['asker']} {q['topic']}"
                      f"{opts_s}{task_s} waiting on {waits}: {q['subject']}")
                if q["state"] == "waiting_agent" and q["thread"]:
                    print(f"  {q['thread'][-1]['who']}: {q['thread'][-1]['text'].splitlines()[0]}")
        return 0
    if args.reply is not None:
        if args.options is not None or args.task is not None:
            raise UsageError("--reply takes only the text")
        text = _read_ask_owner_text(args, allow_stdin=True)
        if not text:
            raise UsageError(f'msg ask-owner --reply {args.reply} "<text>" (or --file PATH / stdin)')
        validate_owner_paragraphs(text)
        res = store.reply_owner_question(
            question_id=args.reply, by=agent or "", text=_stamp_text(config, text), session_id=sid
        )
        if args.json:
            _emit_json(res)
        else:
            print(f"question #{res['id']}: reply sent, waiting on {res['owner']}")
        return 0
    if args.withdraw is not None:
        if args.options is not None or args.task is not None or args.file is not None:
            raise UsageError("--withdraw takes only the reason")
        text = _read_ask_owner_text(args, allow_stdin=False)
        if not text:
            raise UsageError(f'say why: msg ask-owner --withdraw {args.withdraw} "<reason>"')
        res = store.withdraw_owner_question(question_id=args.withdraw, by=agent or "", reason=text, session_id=sid)
        if args.json:
            _emit_json(res)
        else:
            print(f"question #{res['id']} withdrawn")
        return 0
    text = _read_ask_owner_text(args, allow_stdin=True)
    if not text:
        raise UsageError('msg ask-owner "<question>" [--options yes,no] [--task <id>] [--file PATH]')
    opts = _split_csv([args.options]) if args.options is not None else None
    if opts is not None and not opts:
        raise UsageError("--options needs at least one option")
    validate_owner_paragraphs(text)
    res = store.ask_owner(
        topic=_one_topic(topics, "asking the owner"), sender=agent or "", text=_stamp_text(config, text),
        options=opts, task_id=args.task,
        session_id=sid,
    )
    if args.json:
        _emit_json(res)
    else:
        print(f"question #{res['id']} -> {res['owner']} [{'|'.join(res['options'])}]")
    return 0


def cmd_read(*, args, cmd, config, store, tz) -> int | None:
    """`read`."""
    msgs = store.read_messages(ids=args.ids)
    if args.json:
        _emit_json(msgs)
    else:
        print(_linkify_tty(config, "\n\n".join(format_message_full(m, tz, config=config) for m in msgs)))
    return 0


def cmd_artifact(*, args, cmd, config, store, tz) -> int | None:
    """`artifact`."""
    try:
        art = store.get_artifact(args.ref)
    except NotFound as e:
        raise UsageError(str(e)) from None
    data = bytes(art["data"])
    meta = {k: art[k] for k in ("id", "message_id", "path", "name", "sha256", "size_bytes", "kind")}
    if args.out and args.out != "-":
        out_path = Path(args.out).expanduser()
        atomic_write_bytes(out_path, data)
        if args.json:
            _emit_json({**meta, "out": str(out_path)})
        else:
            print(f"wrote {len(data)}B to {out_path}")
        return 0
    if args.json:
        try:
            _emit_json({**meta, "text": data.decode("utf-8")})
        except UnicodeDecodeError:
            _emit_json({**meta, "data_base64": base64.b64encode(data).decode("ascii")})
        return 0
    buf = getattr(sys.stdout, "buffer", None)
    if buf is not None:
        buf.write(data)
        buf.flush()
    else:
        sys.stdout.write(data.decode("utf-8", errors="replace"))
        sys.stdout.flush()
    return 0


def cmd_thread(*, args, cmd, config, store, tz) -> int | None:
    """`thread`."""
    msgs = store.get_thread(message_id=args.message_id)
    if args.json:
        _emit_json(msgs)
    elif args.compact:
        for m in msgs:
            print(_linkify_tty(config, format_message_headline(m, tz)))
    else:
        print(_linkify_tty(config, "\n\n".join(format_message_full(m, tz, config=config) for m in msgs)))
    return 0


def cmd_search(*, args, cmd, config, store, tz) -> int | None:
    """`search`."""
    since_s = parse_duration(args.since) if args.since else None
    topic = args.topic[0] if args.topic else None
    msgs = store.search_messages(
        query=args.query,
        topic=topic,
        sender=args.sender,
        kind=args.kind,
        since_s=since_s,
        limit=args.limit,
    )
    if args.json:
        _emit_json(msgs)
    else:
        for m in msgs:
            rendered = format_message_full(m, tz, config=config) if args.full else format_message_headline(m, tz)
            print(_linkify_tty(config, rendered))
    return 0


def cmd_task(*, args, cmd, config, store, tz) -> int | None:
    """`task`."""
    if args.task_cmd == "add":
        agent, topics, _, _ = _resolve_identity(
            store, config, args, require_agent=True, require_topic=True
        )
        res = store.add_task(
            topic=_one_topic(topics, "adding a task"),
            title=args.title,
            owner=args.to,
            assigner=agent or "",
            priority=args.prio,
            ack_minutes=args.ack_min,
            summary=_stamp_text(config, args.summary),
            notify=not args.no_notify,
            kind=args.kind,
            pr=_pr_ref(args.pr),
            brief=_stamp_brief(config, _brief_args(args)),
            level=args.level,
        )
        if args.json:
            _emit_json(res)
        else:
            msg_s = f" msg=#{res['message_id']}" if res.get("message_id") else ""
            who_s = res["owner_disp"] or "backlog"
            print(f"task #{res['id']} -> {who_s} [{res['kind']} {res['priority']}{_level_s(res)}]{msg_s}")
        _warn_over_limit(res.get("over_limit"))
        return 0
    if args.task_cmd == "move":
        if not args.topic or len(args.topic) != 1:
            raise UsageError("name one destination with --topic")
        agent, _, _, _ = _resolve_identity(store, config, args, require_topic=False)
        moved = store.move_tasks(task_ids=args.task_ids, topic=args.topic[0], actor=agent,
                                 owner=args.owner, backlog=args.backlog)
        if args.json:
            _emit_json(moved)
        else:
            for task in moved:
                print(f"task #{task['id']} moved to {task['topic']} [{task['state']}] owner={task['owner_disp'] or '-'}")
        for task in moved:
            _warn_over_limit(task["over_limit"])
        return 0
    if args.task_cmd == "update":
        if args.pr and args.no_pr:
            raise UsageError("use --pr or --no-pr, not both")
        agent, _, _, _ = _resolve_identity(store, config, args, require_agent=False, require_topic=False)
        res = store.update_task(
            task_id=args.task_id,
            state=args.state,
            owner=args.owner,
            summary=_stamp_opt(config, args.summary),
            kind=args.kind,
            priority=args.prio,
            title=args.title,
            pr="" if args.no_pr else _pr_ref(args.pr),
            actor=agent,
            ack_minutes=args.ack_min,
            brief=_stamp_brief(config, _brief_args(args)),
            level=args.level,
        )
        if args.json:
            _emit_json(res)
        else:
            msg_s = f" msg=#{res['message_id']}" if res.get("message_id") else ""
            print(f"task #{res['id']} [{res['state']}] owner={res['owner_disp'] or '-'}{msg_s}")
        _warn_over_limit(res.get("over_limit"))
        return 0
    if args.task_cmd == "list":
        topic = args.topic[0] if args.topic else None
        states = None if args.state == "all" else [x.strip() for x in args.state.split(",")]
        rows = store.list_tasks(
            topic=topic, owner=args.owner, assigner=args.assigner, states=states, kind=args.kind
        )
        if args.json:
            _emit_json(rows)
        else:
            for t in rows:
                print(_task_line(t))
        return 0
    if args.task_cmd == "show":
        t = store.get_task(task_id=args.task_id)
        task_arts: list[tuple[int, dict[str, Any]]] = []
        try:
            tm = store.task_messages(task_id=args.task_id, limit=50)
            for m in tm.get("messages") or []:
                for a in m.get("artifacts") or []:
                    task_arts.append((int(m["id"]), a))
        except UnknownMethod:
            pass
        if args.json:
            out_t = {**t, "artifacts": [{**a, "message_id": mid} for mid, a in task_arts]} if task_arts else t
            _emit_json(out_t)
        else:
            lines = [
                _task_line(t),
                f"  topic {t['topic']}, by {t['assigner_disp']}" + (f", PR {t['pr']}" if t.get("pr") else ""),
            ]
            if t["summary"]:
                lines.append(f"  {t['summary']}")
            for k, v in (t.get("brief") or {}).items():
                lines.append(f"  {k}: {v}")
            for mid, a in task_arts:
                lines.append(format_artifact_line(a, config=config, msg_id=mid))
            for e in t["events"]:
                lines.append(f"  {fmt_ts(e['at'], config.timezone)} {e['actor']}: {e['change']}")
            print(_linkify_tty(config, "\n".join(lines)))
        return 0


def cmd_pr_run(*, args, cmd, config, store, tz) -> int | None:
    """`pr`, `run`."""
    parse_ref = parse_pr_ref if cmd == "pr" else parse_run_ref
    if args.watch_cmd == "watch":
        agent, topics, _, _ = _resolve_identity(store, config, args, require_agent=True, require_topic=True)
        target = args.notify or agent or ""
        refs = [parse_ref(ref) for ref in args.ref]
        require_poller(store, kind=cmd)
        for repo, number in refs:
            w = store.add_github_watch(kind=cmd, repo=repo, number=number, agent=target, topic=_one_topic(topics, f"msg {cmd} watch"))
            if args.json:
                _emit_json(w)
            else:
                ref = f"{repo}#{number}" if cmd == "pr" else f"https://github.com/{repo}/actions/runs/{number}"
                print(f"watching {ref} for {w['agent_disp']} in {w['topic']}")
        return 0
    if args.watch_cmd == "unwatch":
        agent = None
        if not args.everyone:
            agent, _, _, _ = _resolve_identity(store, config, args, require_agent=not args.notify, require_topic=False)
            agent = args.notify or agent
        n = 0
        for ref in args.ref:
            repo, number = parse_ref(ref)
            n += store.remove_github_watch(kind=cmd, repo=repo, number=number, agent=agent)
        print(json.dumps({"removed": n}) if args.json else f"removed {n} watch(es)")
        return 0
    if args.watch_cmd == "list":
        agent = None
        if not args.all:
            agent, _, _, _ = _resolve_identity(store, config, args, require_agent=True, require_topic=False)
        rows = store.list_github_watches(kind=cmd, agent=agent)
        if args.json:
            _emit_json(rows)
        else:
            for w in rows:
                polled = "never polled" if not w["polled_at"] else f"polled {fmt_age(now_ts() - w['polled_at'])} ago"
                print(f"{w['repo']}#{w['number']:<6} {w['agent_disp']:<16} {w['topic']:<14} {polled}")
        return 0


def cmd_who(*, args, cmd, config, store, tz) -> int | None:
    """`who`."""
    topic = args.topic[0] if args.topic else None
    rows = store.who(
        topic=topic,
        name=args.name,
        since_s=parse_duration(args.since),
        include_all=args.all,
    )
    if args.json:
        _emit_json(rows)
    else:
        if not rows:
            print("(no active members)")
            return 0
        name_w = min(24, max(12, max(len(str(r["agent"])) + (2 if r.get("parent") else 0) for r in rows)))
        tags = [f"[{r['cli']}/{'warm' if r['cache_warm'] else 'cold'}]" for r in rows]
        tag_w = max(len(t) for t in tags)
        labels = [str(r.get("model_label") or "-") for r in rows]
        label_w = max(len(x) for x in labels)
        for r, tag, label in zip(rows, tags, labels):
            ag = ("  " if r.get("parent") else "") + str(r["agent"])  # sub-agents under their parent
            if len(ag) > name_w:
                ag = ag[: name_w - 1] + "~"
            print(
                f"{ag:<{name_w}} {fmt_age(r['age_s']):>5}  {r['state']:<9} "
                f"{tag:<{tag_w}} {label:<{label_w}}  {format_status(r, now_ts(), config.timezone)}"
            )
    return 0


def cmd_digest(*, args, cmd, config, store, tz) -> int | None:
    """`digest`."""
    _, topics, _, _ = _resolve_identity(
        store, config, args, require_agent=False, require_topic=True
    )
    rows = store.digest(topic=topics[0], since_s=parse_duration(args.since), limit=args.limit)
    if args.json:
        _emit_json(rows)
    else:
        for r in rows:
            age = fmt_age(now_ts() - r["last_at"])
            peer = f", team={r['peer']}" if r.get("peer") else ""
            print(
                f"thread #{r['thread_id']} ({r['msg_count']} msgs, {age}, last={r['last_sender']}/{r['last_kind']}{peer}): {r['subject']}"
            )
    return 0


def cmd_export(*, args, cmd, config, store, tz) -> int | None:
    """`export`."""
    _, topics, _, _ = _resolve_identity(
        store, config, args, require_agent=False, require_topic=True
    )
    n = export_topic_markdown(store, topic=topics[0], out_dir=Path(args.out), tz=tz)
    print(f"exported {n} messages to {args.out}")
    return 0


def cmd_resume(*, args, cmd, config, store, tz) -> int | None:
    """`resume --after-compaction`."""
    if not args.after_compaction:
        raise UsageError("use `msg resume --after-compaction`")
    block = build_restore_block(
        store,
        config,
        session_id=args.session,
        cli=args.cli,
        transcript_path=args.transcript,
        max_chars=args.max_chars,
    )
    if block:
        print(block)
    return 0


# Each command's function, by command name.
COMMANDS = {
    "topic": cmd_topic,
    "topics": cmd_topics,
    "team": cmd_team,
    "join": cmd_join,
    "leave": cmd_leave_retire,
    "retire": cmd_leave_retire,
    "brief": cmd_brief,
    "offers": cmd_offers,
    "status": cmd_status,
    "scratch": cmd_scratch,
    "takeover": cmd_takeover,
    "limit": cmd_limit,
    "standby": cmd_standby,
    "quiet": cmd_quiet,
    "send": cmd_send,
    "ack": cmd_ack,
    "check": cmd_check,
    "wait": cmd_wait,
    "unread": cmd_unread,
    "ask-owner": cmd_ask_owner,
    "read": cmd_read,
    "artifact": cmd_artifact,
    "thread": cmd_thread,
    "search": cmd_search,
    "task": cmd_task,
    "pr": cmd_pr_run,
    "run": cmd_pr_run,
    "who": cmd_who,
    "digest": cmd_digest,
    "export": cmd_export,
    "resume": cmd_resume,
}


def run_cli(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    if args.cmd == "resume" and args.after_compaction:
        try:
            config = load_config(home=args.home, url=args.url)
            store = open_store_fast(config)
            return cmd_resume(args=args, cmd="resume", config=config, store=store, tz=config.timezone) or 0
        except Exception:
            return 0  # fail-open for compaction restore hooks
    return run("msg", lambda: _run(args))


_PENDING_RESTORE_SKIP_CMDS = frozenset({"join", "resume"})


def _resolve_pending_restore_session_id(store: Any, args: argparse.Namespace) -> str | None:
    """Resolve the session whose pending compaction restore should be checked (fail-open)."""
    explicit_session = getattr(args, "session", None)
    if explicit_session:
        return str(explicit_session).strip() or None
    agent = getattr(args, "agent", None) or os.environ.get("DASTEAM_AS")
    if agent:
        sess = store.get_session(agent=agent)
        if sess and sess.get("session_id"):
            return str(sess["session_id"])
    ctx = detect_cli_session()
    return ctx.session_id or None


def _emit_pending_compaction_restore(store: Any, config: DasteamConfig, args: argparse.Namespace) -> None:
    """If this session has a pending post-compact restore mark, print it once and clear it.

    Strictly fail-open: never breaks a `msg` command on store or rendering errors, and never
    modifies `--json` output or sessions without a mark.
    """
    if args.cmd in _PENDING_RESTORE_SKIP_CMDS:
        return
    if getattr(args, "json", False):
        return
    try:
        sid = _resolve_pending_restore_session_id(store, args)
        if not sid:
            return
        pending = store.claim_pending_compaction_restore(session_id=sid)
        if not pending:
            return
        started = time.monotonic()
        cli = str(pending.get("cli") or "").strip().lower() or None
        max_chars = CODEX_MAX_RESTORE_CHARS if cli == "codex" else None
        block = build_restore_block(
            store,
            config,
            session_id=sid,
            cli=cli,
            max_chars=max_chars,
        )
        elapsed_ms = int((time.monotonic() - started) * 1000)
        if block:
            print(block, flush=True)
            print(flush=True)
        try:
            store.update_compaction_restore(
                session_id=sid,
                compaction_id=int(pending["id"]),
                restore_size=len(block) if block else 0,
                elapsed_ms=elapsed_ms,
                timed_out=False,
            )
        except Exception:
            pass
    except Exception:
        return


def _run(args: argparse.Namespace) -> int:
    config = load_config(home=args.home, url=args.url)
    store = open_store(config)
    tz = config.timezone
    cmd = args.cmd
    if getattr(args, "free", None) is not None:
        # Free slots by level (`L7=1,L6=2`, `0`): a plain number is refused before anything starts.
        args.free = config.levels.parse_free(args.free)
    _emit_pending_compaction_restore(store, config, args)
    return COMMANDS[cmd](args=args, cmd=cmd, config=config, store=store, tz=tz) or 0


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
