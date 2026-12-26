# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Messages, acks, cursors, search and threads. A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
import sqlite3
from pathlib import Path
from typing import Any

from ..util import (
    Conflict,
    ESCALATED_KINDS,
    flatten_one_line,
    NotFound,
    now_ts,
    sha256_bytes,
    STAFFING_ROLES,
    TASK_MAIL_KINDS,
    task_text,
    UsageError,
    VALID_PRIORITIES,
    validate_agent,
    validate_kind,
    validate_topic,
)
from .artifacts import _infer_kind, validate_artifact_relpath
from .common import OPEN_QUESTION_STATES


class MailMixin:
    # ------------------------------------------------------------------
    # Messages, ACKs, Cursors, Search & Threads
    # ------------------------------------------------------------------

    def send_message(
        self,
        *,
        topic: str,
        sender: str,
        to: list[str] | None = None,
        cc: list[str] | None = None,
        broadcast: bool = False,
        kind: str,
        subject: str = "",
        body: str = "",
        priority: str = "normal",
        reply_to: int | None = None,
        task_id: int | None = None,
        job_id: str | None = None,
        status: str | None = None,
        session_id: str | None = None,
        attachments: list[dict[str, Any]] | None = None,
        create_topic: bool = False,
        run_watch_id: int | None = None,
        force: str = "",
        new_task: str = "",
    ) -> dict[str, Any]:
        """Mail `to`/`cc` (or everyone: `broadcast`) in team `topic`.

        A joined member of the team (not the queue, the monitor or the owner) is bound by the team's
        mail rules: kinds `request` and `task` reference a task (`task_id`, or `new_task`: the title
        of a new task for the one `to` recipient), and a low-traffic member (`set_quiet`) gets no
        kind `note` and no copy, and is passed by in a broadcast. `force` (a reason, put first in
        the body) overrides the low-traffic rule. A sender with an active session posts only into a
        team it has joined (`send_team_message` reaches another team), and a joined sender cannot
        address recipients active only in other teams without `--team`; `force` does not lift
        either."""
        to_list = [validate_agent(r) for r in (to or []) if r and r != "*"]
        if any(r == "*" for r in (to or [])):
            broadcast = True
        cc_list = [validate_agent(r) for r in (cc or []) if r]
        if not broadcast and not to_list and not cc_list:
            raise UsageError("must specify at least one recipient (--to, --cc, --broadcast, or --team)")
        return self._send(
            topic=topic,
            sender=sender,
            to_list=to_list,
            cc_list=cc_list,
            broadcast=broadcast,
            kind=kind,
            subject=subject,
            body=body,
            priority=priority,
            reply_to=reply_to,
            task_id=task_id,
            job_id=job_id,
            status=status,
            session_id=session_id,
            attachments=attachments,
            create_topic=create_topic,
            run_watch_id=run_watch_id,
            force=force,
            new_task=new_task,
            joined_only=True,
        )

    def record_message(
        self, *, topic: str, sender: str, to: list[str], kind: str, subject: str = "", body: str = "",
        priority: str = "normal", task_id: int | None = None,
    ) -> dict[str, Any]:
        """Mail recorded for `sender` that it does not post now: the notice of an action it took (a
        task assigned, tasks handed on), whose own rules decide where it may act, or imported
        history. Delivered as by `send_message` (`to` may hold `*`, everyone), without its rule
        that a sender posts only into a team it has joined. Local only: not an RPC method."""
        if not any(r for r in to):
            raise UsageError("must specify at least one recipient")
        return self._send(
            topic=topic, sender=sender, to_list=[validate_agent(r) for r in to if r and r != "*"], cc_list=[],
            broadcast="*" in to, kind=kind, subject=subject, body=body, priority=priority, reply_to=None,
            task_id=task_id, job_id=None, status=None, session_id=None, attachments=None, create_topic=False,
        )

    def send_team_message(
        self,
        *,
        topic: str,
        sender: str,
        team: str | None = None,
        to: list[str] | None = None,
        kind: str,
        subject: str = "",
        body: str = "",
        priority: str = "normal",
        reply_to: int | None = None,
        task_id: int | None = None,
        job_id: str | None = None,
        status: str | None = None,
        session_id: str | None = None,
        attachments: list[dict[str, Any]] | None = None,
        force: str = "",
    ) -> dict[str, Any]:
        """Team-to-team message from the sender's team `topic` to the managers of team `team`,
        or to the architects and managers of `team` it names (`to`).

        It is stored in the destination topic with `origin_topic = topic`, addressed
        to its recipients there, so their ordinary listeners and Stop hooks see it as
        direct mail. A named recipient must be an active architect or manager of `team`,
        and only an architect or manager of `topic` names an architect. A reply to a team
        message (`reply_to`) goes back to its sender when that is an architect or manager
        of the origin team, otherwise to the origin team's managers with the original sender
        copied; `team` may then be omitted. A low-traffic recipient addressed by name or by
        reply gets no kind `note` unless `force`. Fails, sending nothing, when a name is not
        an architect or manager of `team` or the message would go to managers there are none of.
        """
        named = [validate_agent(r) for r in (to or []) if r]
        if named and not team:
            raise UsageError("naming recipients of another team needs --team T")
        return self._send(
            topic=topic,
            sender=sender,
            to_list=named,
            cc_list=[],
            broadcast=False,
            kind=kind,
            subject=subject,
            body=body,
            priority=priority,
            reply_to=reply_to,
            task_id=task_id,
            job_id=job_id,
            status=status,
            session_id=session_id,
            attachments=attachments,
            create_topic=False,
            team=team or "",
            team_route=True,
            force=force,
        )

    def _team_route(
        self,
        conn: sqlite3.Connection,
        *,
        origin: str,
        team: str,
        parent: sqlite3.Row | None,
        sender_key: str,
        named: list[tuple[str, str]],
    ) -> tuple[str, list[tuple[str, str]], list[tuple[str, str]], bool]:
        """Resolve (destination topic, recipients, copied recipients, whether the recipients were
        chosen by person: by name or as the sender replied to) inside the send transaction."""
        if team:
            dest, _ = validate_topic(team)
        elif parent is not None and parent["origin_topic"] and parent["topic"] == origin:
            dest = parent["origin_topic"]
        else:
            raise UsageError("must specify at least one recipient (--to, --cc, --broadcast, or --team)")
        if dest == origin:
            raise UsageError(f"team {dest!r} is your own topic; use --to")
        trow = conn.execute("SELECT archived_at FROM topics WHERE name = ?", (dest,)).fetchone()
        if not trow:
            raise UsageError(f"team {dest!r} does not exist; nothing sent")
        if trow["archived_at"] is not None:
            raise UsageError(f"team {dest!r} is archived; nothing sent")
        staff = self._team_staff(conn, dest)
        if named:
            wrong = [d for k, d in named if k not in staff]
            if wrong:
                listed = ", ".join(f"{d} (architect)" if role == "architect" else d for d, role in staff.values())
                raise UsageError(
                    f"{', '.join(wrong)} {'is' if len(wrong) == 1 else 'are'} not an architect or manager of team "
                    f"{dest}; " + (f"its architect and managers: {listed}" if listed else "it has none active")
                    + "; nothing sent"
                )
            if any(staff[k][1] == "architect" for k, _ in named):
                row = self._joined(conn, sender_key, origin)
                if not row or row["role"] not in STAFFING_ROLES:
                    raise UsageError(
                        f"a team's architect is addressed by an architect or a manager: send to the team "
                        f"(`--team {dest}`), its manager passes it on"
                    )
            return dest, [(k, staff[k][0]) for k, _ in named], [], True
        if parent is not None and parent["origin_topic"] == dest and parent["sender"] in staff:
            # A reply to an architect or manager of the origin team returns to that sender only.
            return dest, [(parent["sender"], staff[parent["sender"]][0])], [], True
        managers = [(k, d) for k, (d, role) in staff.items() if role == "manager"]
        if not managers:
            raise UsageError(f"team {dest!r} has no active manager; nothing sent")
        copied: list[tuple[str, str]] = []
        if parent is not None and parent["origin_topic"] == dest:
            copied.append((parent["sender"], parent["sender_disp"]))
        return dest, managers, copied, False

    @staticmethod
    def _team_staff(conn: sqlite3.Connection, topic_slug: str) -> dict[str, tuple[str, str]]:
        """The active architects and managers of team `topic_slug` (root sessions): key ->
        (display name, role), `architect` when any of the name's sessions there is one."""
        out: dict[str, tuple[str, str]] = {}
        for r in conn.execute(
            "SELECT s.agent, s.agent_disp, s.role FROM sessions s, json_each(s.topics_json) t "
            "WHERE s.state = 'active' AND s.role IN ('architect', 'manager') AND s.parent_agent IS NULL "
            "AND t.value = ? ORDER BY s.agent, s.heartbeat_at",
            (topic_slug,),
        ):
            was = out.get(r["agent"], ("", ""))[1]
            out[r["agent"]] = (r["agent_disp"], "architect" if "architect" in (r["role"], was) else "manager")
        return out

    @staticmethod
    def _low_traffic_refusal(hit: list[str]) -> UsageError:
        return UsageError(
            f"{', '.join(hit)} {'is' if len(hit) == 1 else 'are'} low-traffic: send them only "
            f"results they asked for, review requests, decisions needed or soundness findings "
            f"(say which with --kind result|review|question|decision|block; no note, no --cc), "
            f"or override with --force \"<reason>\""
        )

    @staticmethod
    def _check_foreign_recipients(
        conn: sqlite3.Connection,
        *,
        topic_slug: str,
        sender_role: str,
        to_list: list[tuple[str, str]],
        cc_list: list[tuple[str, str]],
        parent: sqlite3.Row | None,
    ) -> None:
        """Refuse sending in `topic_slug` to a recipient who is not joined here but is active in
        another team: their listener watches their own team(s), so mail stored here would be
        silently stranded."""
        recips: list[tuple[str, str]] = []
        seen: set[str] = set()
        for r_key, r_disp in (*to_list, *cc_list):
            if r_key not in seen:
                seen.add(r_key)
                recips.append((r_key, r_disp))
        if not recips:
            return

        foreign: list[tuple[str, dict[str, bool], list[str]]] = []
        for r_key, r_disp in recips:
            rows = conn.execute(
                "SELECT s.agent_disp, s.role, s.parent_agent, t.value AS topic, tp.archived_at "
                "FROM sessions s, json_each(s.topics_json) t "
                "LEFT JOIN topics tp ON tp.name = t.value "
                "WHERE s.agent = ? AND s.state = 'active' "
                "ORDER BY s.heartbeat_at",
                (r_key,),
            ).fetchall()
            if not rows or any(r["topic"] == topic_slug for r in rows):
                continue
            disp = rows[-1]["agent_disp"] or r_disp
            staff_role: dict[str, str] = {}
            live_topics: set[str] = set()
            archived_topics: set[str] = set()
            for r in rows:
                t = r["topic"]
                if r["archived_at"] is not None:
                    archived_topics.add(t)
                else:
                    live_topics.add(t)
                    if r["parent_agent"] is None and r["role"] in STAFFING_ROLES:
                        was = staff_role.get(t, "")
                        staff_role[t] = "architect" if "architect" in (r["role"], was) else "manager"
            live_can_name = {
                t: (
                    staff_role.get(t) == "manager"
                    or (staff_role.get(t) == "architect" and sender_role in STAFFING_ROLES)
                )
                for t in sorted(live_topics)
            }
            foreign.append((disp, live_can_name, sorted(archived_topics)))

        if not foreign:
            return

        all_live_teams = sorted({t for _, live, _ in foreign for t in live})
        if len(all_live_teams) == 1 and all(live for _, live, _ in foreign):
            dest = all_live_teams[0]
            names = ", ".join(disp for disp, _, _ in foreign)
            verb = "is" if len(foreign) == 1 else "are"
            all_named = all(live[dest] for _, live, _ in foreign)
            reply_back = (
                parent is not None
                and parent["origin_topic"] == dest
                and parent["topic"] == topic_slug
                and not cc_list
                and len({k for k, _ in to_list}) == len(foreign)
            )
            if reply_back:
                if all_named:
                    hint = (
                        f"to reply to #{parent['id']}, omit --to (`--re {parent['id']}`), "
                        f"or use `--team {dest} --to {','.join(d for d, _, _ in foreign)}`"
                    )
                else:
                    hint = (
                        f"to reply to #{parent['id']}, omit --to (`--re {parent['id']}`), "
                        f"or use `--team {dest}` (its manager)"
                    )
            elif all_named:
                hint = f"use `--team {dest}` (its manager), or `--team {dest} --to {','.join(d for d, _, _ in foreign)}`"
            else:
                hint = f"use `--team {dest}` (its manager)"
            raise UsageError(f"{names} {verb} not in {topic_slug} (active in {dest}): {hint}; nothing sent")

        if not all_live_teams:
            names = ", ".join(disp for disp, _, _ in foreign)
            verb = "is" if len(foreign) == 1 else "are"
            arch = ", ".join(sorted({t for _, _, a in foreign for t in a}))
            raise UsageError(
                f"{names} {verb} not in {topic_slug} (active only in archived team {arch}); nothing sent"
            )

        if len(foreign) == 1:
            disp, live, _ = foreign[0]
            raise UsageError(
                f"{disp} is not in {topic_slug} (active in {', '.join(sorted(live))}): "
                f"use `--team <team>` (its manager), or `--team <team> --to <architect or manager>`; nothing sent"
            )

        parts = ", ".join(
            f"{disp} ({', '.join(sorted(live) or arch)})" for disp, live, arch in foreign
        )
        raise UsageError(
            f"{parts} are not in {topic_slug}: "
            f"use `--team <team>` (its manager), or `--team <team> --to <architect or manager>`; nothing sent"
        )

    def _send(
        self,
        *,
        topic: str,
        sender: str,
        to_list: list[tuple[str, str]],
        cc_list: list[tuple[str, str]],
        broadcast: bool,
        kind: str,
        subject: str,
        body: str,
        priority: str,
        reply_to: int | None,
        task_id: int | None,
        job_id: str | None,
        status: str | None,
        session_id: str | None,
        attachments: list[dict[str, Any]] | None,
        create_topic: bool,
        team: str = "",
        team_route: bool = False,
        run_watch_id: int | None = None,
        force: str = "",
        new_task: str = "",
        joined_only: bool = False,
        question_options: list[str] | None = None,
        question_change: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Store and deliver one message (see `send_message`). `question_options`: the message asks
        the owner a question with these options (`ask_owner`); `question_change`: the message is
        part of the exchange of the open owner question `id` and moves it to `state` in the same
        transaction; with `closes`, it closes the question (`choice`, `by`); refused (Conflict)
        unless the question is open (see `answer_owner_question`)."""
        topic_slug, _ = validate_topic(topic)
        sender_key, sender_disp = validate_agent(sender)
        kind_clean = validate_kind(kind)
        prio = (priority or "normal").lower()
        if prio not in VALID_PRIORITIES:
            raise UsageError(f"invalid priority {priority!r} (expected urgent|normal|fyi)")

        body_text = (body or "").rstrip()
        subj = flatten_one_line(subject) if subject else ""
        if not subj:
            first_line = next((ln.strip() for ln in body_text.splitlines() if ln.strip()), "")
            subj = flatten_one_line(first_line or f"{kind_clean} from {sender_disp}", max_len=140)
        force = flatten_one_line(force) if force else ""
        if force:
            body_text = f"[forced: {force}]\n{body_text}"
        new_task = task_text("title", new_task) if new_task else ""
        if new_task and task_id is not None:
            raise UsageError("give --task or --new-task, not both")

        stored_arts: list[dict[str, Any]] = []
        for art in attachments or []:
            if not isinstance(art, dict) or not art.get("path"):
                raise UsageError("invalid attachment metadata")
            validate_artifact_relpath(str(art["path"]))
            stored_arts.append(art)
        # Auto-offload oversized inline bodies to artifact store to protect agent context budgets
        body_bytes = body_text.encode("utf-8")
        if len(body_bytes) > self.config.inline_body_limit:
            art = self.artifacts.store_bytes(
                topic_slug,
                f"{sender_key}-{kind_clean}.md",
                body_bytes,
                kind="report",
            )
            stored_arts.append(art)
            preview = body_text[:600].rstrip()
            body_text = (
                f"{preview}\n\n[body truncated ({len(body_bytes)}B) — full text saved to artifact: {art['path']} "
                f"sha256={art['sha256'][:12]}; fetch: msg artifact {art['path']}]"
            )

        ts = now_ts()
        with self._tx(write=True) as conn:
            # Finish the subscription and deliver its result in one transaction.
            if run_watch_id is not None and not conn.execute(
                "DELETE FROM run_watches WHERE id = ? AND topic = ?", (run_watch_id, topic_slug)
            ).rowcount:
                return {}  # unwatched, moved to another topic or already delivered
            self._check_replaced(conn, session_id)
            if question_change is not None:
                qrow = conn.execute(
                    "SELECT state FROM owner_questions WHERE message_id = ?", (question_change["id"],)
                ).fetchone()
                if qrow is None:
                    raise NotFound(f"no question #{question_change['id']}")
                if qrow["state"] not in OPEN_QUESTION_STATES:
                    raise Conflict(f"question #{question_change['id']} is already {qrow['state']}")
            trow = conn.execute("SELECT 1 FROM topics WHERE name = ?", (topic_slug,)).fetchone()
            if not trow:
                if create_topic:
                    conn.execute(
                        "INSERT INTO topics(name, display, description, created_at) VALUES (?, ?, '', ?)",
                        (topic_slug, topic_slug, ts),
                    )
                else:
                    raise UsageError(f"topic {topic_slug!r} does not exist (run `msg topic create {topic_slug}`)")

            thread_id = 0
            parent_row = None
            if reply_to is not None:
                parent_row = conn.execute(
                    "SELECT id, thread_id, topic, origin_topic, sender, sender_disp FROM messages WHERE id = ?",
                    (reply_to,),
                ).fetchone()
                if not parent_row:
                    raise UsageError(f"reply_to message #{reply_to} not found")
                thread_id = parent_row["thread_id"]

            origin_topic = None
            if team_route:
                origin_topic = topic_slug
                topic_slug, to_list, cc_list, by_person = self._team_route(
                    conn, origin=origin_topic, team=team, parent=parent_row, sender_key=sender_key, named=to_list
                )
                if by_person and kind_clean == "note" and not force:
                    quiet = self._quiet_members(conn, topic_slug)
                    if hit := [d for k, d in to_list if k in quiet]:
                        raise self._low_traffic_refusal(hit)
            skipped: dict[str, str] = {}
            if not team_route:
                joined = self._joined(conn, sender_key, topic_slug)
                if joined_only and not joined and conn.execute(
                    "SELECT 1 FROM sessions WHERE agent = ? AND state = 'active' LIMIT 1", (sender_key,)
                ).fetchone():
                    raise UsageError(
                        f"you have not joined {topic_slug}: use `--team {topic_slug}` (its manager), or "
                        f"`--team {topic_slug} --to <architect or manager>`"
                    )
                if joined_only and joined:
                    self._check_foreign_recipients(
                        conn,
                        topic_slug=topic_slug,
                        sender_role=joined["role"],
                        to_list=to_list,
                        cc_list=cc_list,
                        parent=parent_row,
                    )
                if new_task:
                    if broadcast or len({k for k, _ in to_list}) != 1:
                        raise UsageError("--new-task needs exactly one --to recipient: the task's owner")
                    task_id = self._insert_task(
                        conn, slug=topic_slug, title=new_task, owner=to_list[0], assigner=(sender_key, sender_disp),
                        priority="medium", ack_due=ts + 600.0, summary="", kind="task", pr=None, ts=ts,
                    )
                if joined:
                    # The team's mail rules bind its joined members; the queue, the monitor and
                    # the owner are not joined.
                    if kind_clean in TASK_MAIL_KINDS and task_id is None:
                        raise UsageError(
                            f"kind {kind_clean} references work on the task board: add --task <id> (an existing "
                            f"task) or --new-task \"<title>\" (a new task for the one --to recipient)"
                        )
                    quiet = self._quiet_members(conn, topic_slug)
                    quiet.pop(sender_key, None)
                    if not force:
                        hit = [d for k, d in to_list if k in quiet] if kind_clean == "note" else []
                        hit += [d for k, d in cc_list if k in quiet and d not in hit]
                        if hit:
                            raise self._low_traffic_refusal(hit)
                        if broadcast:
                            skipped = quiet
                to_list = self._with_proxies(conn, to_list)
                cc_list = self._with_proxies(conn, cc_list)
            if task_id is not None:
                trow = conn.execute("SELECT id, kind, priority FROM tasks WHERE id = ?", (task_id,)).fetchone()
                if not trow:
                    raise UsageError(f"task #{task_id} not found")
                tag = self._task_tag(dict(trow))
                if kind_clean in TASK_MAIL_KINDS and not subj.startswith(f"[task #{task_id} "):
                    subj = f"{tag} {subj}"

            next_seq = (
                conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE topic = ?", (topic_slug,)
                ).fetchone()[0]
            )
            cur = conn.execute(
                """
                INSERT INTO messages(
                    topic, seq, sender, sender_disp, kind, priority, subject, body,
                    reply_to, thread_id, task_id, job_id, broadcast, created_at, origin_topic
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    topic_slug,
                    next_seq,
                    sender_key,
                    sender_disp,
                    kind_clean,
                    prio,
                    subj,
                    body_text,
                    reply_to,
                    thread_id,
                    task_id,
                    job_id,
                    1 if broadcast else 0,
                    ts,
                    origin_topic,
                ),
            )
            msg_id = int(cur.lastrowid)
            if thread_id == 0:
                thread_id = msg_id
                conn.execute("UPDATE messages SET thread_id = ? WHERE id = ?", (thread_id, msg_id))

            seen_r: set[str] = set()
            for r_key, r_disp in to_list:
                if r_key in seen_r:
                    continue
                seen_r.add(r_key)
                conn.execute(
                    "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'to')",
                    (msg_id, r_key, r_disp),
                )
            for r_key, r_disp in cc_list:
                if r_key in seen_r:
                    continue
                seen_r.add(r_key)
                conn.execute(
                    "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'cc')",
                    (msg_id, r_key, r_disp),
                )
            if broadcast:
                conn.execute(
                    "INSERT OR IGNORE INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, '*', '*', 'to')",
                    (msg_id,),
                )
            for r_key, r_disp in skipped.items():
                if r_key not in seen_r:  # a broadcast passes this low-traffic member by
                    conn.execute(
                        "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'skip')",
                        (msg_id, r_key, r_disp),
                    )

            for art in stored_arts:
                conn.execute(
                    "INSERT INTO message_artifacts(message_id, path, sha256, size_bytes, kind) VALUES (?, ?, ?, ?, ?)",
                    (msg_id, art["path"], art["sha256"], int(art["size_bytes"]), art.get("kind", "file")),
                )
            if question_options is not None:
                conn.execute("INSERT INTO owner_questions(message_id, options) VALUES (?, ?)",
                             (msg_id, json.dumps(question_options)))
            if question_change is not None and question_change.get("closes"):
                conn.execute(
                    "UPDATE owner_questions SET state = ?, choice = ?, closed_by = ?, closed_at = ?, reply_id = ? "
                    "WHERE message_id = ?",
                    (question_change["state"], question_change.get("choice"), question_change["by"], ts, msg_id,
                     question_change["id"]),
                )
            elif question_change is not None:
                conn.execute("UPDATE owner_questions SET state = ? WHERE message_id = ?",
                             (question_change["state"], question_change["id"]))

            # Update sender session status + warm cache timestamp
            if status is not None:
                self._apply_status(conn, agent_key=sender_key, session_id=session_id, status=flatten_one_line(status), ts=ts)
            else:
                if session_id:
                    conn.execute(
                        "UPDATE sessions SET heartbeat_at = ?, last_turn_at = ?, wait_deliveries = 0 WHERE session_id = ?",
                        (ts, ts, session_id),
                    )
                else:
                    conn.execute(
                        "UPDATE sessions SET wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                        (sender_key,),
                    )

            return self._hydrate_messages(conn, [msg_id])[0]

    def put_artifact(
        self,
        *,
        topic: str,
        name: str | None = None,
        data: bytes | None = None,
        src: str | Path | None = None,
        kind: str | None = None,
        prefix: str = "",
        move: bool = False,
    ) -> dict[str, Any]:
        """Store an artifact under this store's `artifacts_dir`, enforcing `artifact_max_bytes`."""
        cap = self.config.artifact_max_bytes
        if src is not None:
            return self.artifacts.store_file(
                topic, src, name=name, prefix=prefix, kind=kind, copy=True, move=move, max_bytes=cap
            )
        if name is None:
            raise UsageError("artifact name is required")
        return self.artifacts.store_bytes(
            topic, name, data if data is not None else b"", prefix=prefix, kind=kind or "file", max_bytes=cap
        )

    @staticmethod
    def _parse_artifact_ref(ref: int | str) -> tuple[int | None, str | None]:
        if isinstance(ref, bool):
            raise UsageError(f"invalid artifact reference: {ref!r}")
        if isinstance(ref, int):
            if ref <= 0:
                raise UsageError(f"invalid artifact id: {ref!r}")
            return ref, None
        s = str(ref).strip()
        if not s:
            raise UsageError("artifact id or path is required")
        if s.isdigit():
            aid = int(s)
            if aid <= 0:
                raise UsageError(f"invalid artifact id: {s!r}")
            return aid, None
        validate_artifact_relpath(s)
        return None, s

    def artifact_record(self, *, artifact_id: int | None = None, path: str | None = None) -> dict[str, Any]:
        """Look up metadata for an artifact by numeric id or validated relative path."""
        if (artifact_id is None) == (path is None):
            raise UsageError("specify either artifact_id or path")
        if artifact_id is not None:
            aid = int(artifact_id)
            if aid <= 0:
                raise UsageError(f"invalid artifact id: {artifact_id!r}")
            with self._tx(write=False) as conn:
                row = conn.execute(
                    "SELECT id, message_id, path, sha256, size_bytes, kind FROM message_artifacts WHERE id = ?",
                    (aid,),
                ).fetchone()
            if row is None:
                raise NotFound(f"artifact #{aid} not found")
            rec = dict(row)
            validate_artifact_relpath(str(rec["path"]))
            return rec
        assert path is not None
        validate_artifact_relpath(path)
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT id, message_id, path, sha256, size_bytes, kind FROM message_artifacts "
                "WHERE path = ? ORDER BY id DESC LIMIT 1",
                (path,),
            ).fetchone()
        if row is not None:
            return dict(row)
        return {
            "id": None,
            "message_id": None,
            "path": path,
            "sha256": None,
            "size_bytes": None,
            "kind": _infer_kind(path),
        }

    def open_artifact(self, *, artifact_id: int | None = None, path: str | None = None) -> tuple[Any, dict[str, Any]]:
        """Open a stored artifact safely for streaming read; returns `(file_handle, metadata)`."""
        rec = self.artifact_record(artifact_id=artifact_id, path=path)
        rel = str(rec["path"])
        fh, st, _ = self.artifacts.safe_open_read(rel)
        meta = {
            "id": rec.get("id"),
            "message_id": rec.get("message_id"),
            "path": rel,
            "name": Path(rel).name,
            "sha256": rec.get("sha256") or "",
            "size_bytes": int(st.st_size),
            "kind": rec.get("kind") or _infer_kind(rel),
        }
        return fh, meta

    def get_artifact(self, ref: int | str, *, max_bytes: int | None = None) -> dict[str, Any]:
        """Read a stored artifact by numeric id or relative path, optionally capped at `max_bytes`."""
        if max_bytes is not None and int(max_bytes) < 0:
            raise UsageError(f"max_bytes must be non-negative, not {max_bytes!r}")
        aid, rel = self._parse_artifact_ref(ref)
        fh, meta = self.open_artifact(artifact_id=aid, path=rel)
        with fh:
            data = fh.read(int(max_bytes)) if max_bytes is not None else fh.read()
        truncated = max_bytes is not None and meta["size_bytes"] > len(data)
        sha = meta["sha256"] or (sha256_bytes(data) if not truncated else "")
        return {**meta, "sha256": sha, "data": data, "truncated": truncated}

    def _hydrate_messages(self, conn: sqlite3.Connection, ids: list[int]) -> list[dict[str, Any]]:
        if not ids:
            return []
        placeholders = ",".join("?" for _ in ids)
        rows = conn.execute(
            f"SELECT * FROM messages WHERE id IN ({placeholders}) ORDER BY topic, seq", ids
        ).fetchall()
        recips = conn.execute(
            f"SELECT * FROM message_recipients WHERE message_id IN ({placeholders})", ids
        ).fetchall()
        arts = conn.execute(
            f"SELECT * FROM message_artifacts WHERE message_id IN ({placeholders}) ORDER BY id", ids
        ).fetchall()

        rec_by_msg: dict[int, list[dict[str, Any]]] = {}
        for r in recips:
            rec_by_msg.setdefault(r["message_id"], []).append(dict(r))

        art_by_msg: dict[int, list[dict[str, Any]]] = {}
        for a in arts:
            ad = dict(a)
            ad["resolved_path"] = str(self.artifacts.resolve(ad["path"]))
            art_by_msg.setdefault(a["message_id"], []).append(ad)

        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["broadcast"] = bool(d["broadcast"])
            rlist = rec_by_msg.get(d["id"], [])
            d["to"] = [x["recipient_disp"] for x in rlist if x["delivery"] == "to"]
            d["cc"] = [x["recipient_disp"] for x in rlist if x["delivery"] == "cc"]
            d["skipped"] = [x["recipient_disp"] for x in rlist if x["delivery"] == "skip"]
            d["acks"] = [
                {"agent": x["recipient_disp"], "acked_at": x["acked_at"], "note": x["ack_note"]}
                for x in rlist
                if x["acked_at"] is not None
            ]
            d["artifacts"] = art_by_msg.get(d["id"], [])
            out.append(d)
        return out

    def ack_message(
        self,
        *,
        message_id: int,
        agent: str,
        note: str = "",
        session_id: str | None = None,
    ) -> dict[str, Any]:
        """Non-waking structured ACK: marks receipt and transitions linked assigned task to acked."""
        agent_key, agent_disp = validate_agent(agent)
        clean_note = flatten_one_line(note) if note else ""
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            mrow = conn.execute("SELECT * FROM messages WHERE id = ?", (message_id,)).fetchone()
            if not mrow:
                raise UsageError(f"message #{message_id} not found")
            conn.execute(
                """
                INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery, acked_at, ack_note)
                VALUES (?, ?, ?, 'to', ?, ?)
                ON CONFLICT(message_id, recipient) DO UPDATE SET
                    acked_at = excluded.acked_at,
                    ack_note = CASE WHEN excluded.ack_note != '' THEN excluded.ack_note ELSE message_recipients.ack_note END
                """,
                (message_id, agent_key, agent_disp, ts, clean_note),
            )
            task_acked = None
            if mrow["task_id"] is not None:
                cur = conn.execute(
                    """
                    UPDATE tasks
                    SET state = 'acked', updated_at = ?,
                        summary = CASE WHEN ? != '' THEN ? ELSE summary END
                    WHERE id = ? AND state = 'assigned'
                    """,
                    (ts, clean_note, clean_note, mrow["task_id"]),
                )
                if cur.rowcount > 0:
                    task_acked = mrow["task_id"]
                    self._task_event(conn, mrow["task_id"], agent_disp, "acked" + (f": {clean_note}" if clean_note else ""))
                    conn.execute(
                        "UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                        (ts, f"ack_overdue:task:{mrow['task_id']}"),
                    )
            if session_id:
                conn.execute(
                    "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, wait_deliveries = 0 WHERE session_id = ?",
                    (ts, ts, session_id),
                )
            else:
                conn.execute(
                    "UPDATE sessions SET wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                    (agent_key,),
                )
            return {
                "message_id": message_id,
                "agent": agent_disp,
                "acked_at": ts,
                "note": clean_note,
                "task_acked": task_acked,
            }

    def _classify_unread(
        self,
        conn: sqlite3.Connection,
        *,
        agent_key: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        wake_all: bool = False,
    ) -> dict[str, Any]:
        """Split unread messages into actionable (wakes agent) vs passive (fyi/cc/cold-deferred)."""
        self._check_replaced(conn, session_id)
        ts = now_ts()
        cache_warm = True
        if session_id:
            srow = conn.execute(
                "SELECT last_turn_at FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if srow:
                cache_warm = (ts - srow["last_turn_at"]) <= self.config.cache_warm_s
        else:
            srow = conn.execute(
                "SELECT last_turn_at FROM sessions WHERE agent = ? ORDER BY last_turn_at DESC LIMIT 1",
                (agent_key,),
            ).fetchone()
            if srow:
                cache_warm = (ts - srow["last_turn_at"]) <= self.config.cache_warm_s

        actionable_ids: list[int] = []
        passive_ids: list[int] = []
        max_act_seq: dict[str, int] = {}
        max_fyi_seq: dict[str, int] = {}

        for slug in topics:
            crow = conn.execute(
                "SELECT last_seq, last_fyi_seq FROM cursors WHERE agent = ? AND topic = ?",
                (agent_key, slug),
            ).fetchone()
            last_seq = crow["last_seq"] if crow else 0
            last_fyi_seq = crow["last_fyi_seq"] if crow else 0
            min_seq = min(last_seq, last_fyi_seq)

            rows = conn.execute(
                """
                SELECT m.id, m.seq, m.sender, m.kind, m.priority, m.broadcast,
                       mr.delivery AS my_delivery
                FROM messages m
                LEFT JOIN message_recipients mr
                  ON mr.message_id = m.id AND mr.recipient = ?
                WHERE m.topic = ? AND m.seq > ?
                ORDER BY m.seq ASC
                """,
                (agent_key, slug, min_seq),
            ).fetchall()

            for r in rows:
                seq = r["seq"]
                is_self = r["sender"] == agent_key
                my_del = r["my_delivery"]  # 'to', 'cc', 'skip' (a broadcast passed me by), or None
                if my_del == "skip":
                    continue
                is_bcast = bool(r["broadcast"]) and not is_self
                prio = r["priority"]
                kind = r["kind"]

                # Determine relevance & wake class
                relevant = False
                is_actionable = False

                if my_del == "to":
                    relevant = True
                    is_actionable = prio in ("urgent", "normal")
                elif my_del == "cc":
                    relevant = True
                    is_actionable = (prio == "urgent") or (wake_all and prio != "fyi")
                elif is_bcast:
                    relevant = True
                    is_actionable = prio in ("urgent", "normal")
                elif mode == "manager" and not is_self:
                    relevant = True
                    is_actionable = (
                        prio == "urgent"
                        or kind in ESCALATED_KINDS
                        or (wake_all and prio != "fyi")
                    )
                elif mode == "all" and not is_self:
                    relevant = True
                    is_actionable = (prio == "urgent") or (
                        prio == "normal" and (cache_warm or wake_all)
                    )

                if not relevant:
                    continue

                if is_actionable:
                    if seq > last_seq:
                        actionable_ids.append(r["id"])
                        max_act_seq[slug] = max(max_act_seq.get(slug, last_seq), seq)
                else:
                    if seq > last_fyi_seq:
                        passive_ids.append(r["id"])
                        max_fyi_seq[slug] = max(max_fyi_seq.get(slug, last_fyi_seq), seq)

        return {
            "actionable_ids": actionable_ids,
            "passive_ids": passive_ids,
            "max_act_seq": max_act_seq,
            "max_fyi_seq": max_fyi_seq,
            "cache_warm": cache_warm,
        }

    def unread(
        self,
        *,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        wake_all: bool = False,
        include_fyi: bool = False,
    ) -> dict[str, Any]:
        agent_key, _ = validate_agent(agent)
        canon = [validate_topic(t)[0] for t in topics]
        with self._tx(write=False) as conn:
            res = self._classify_unread(
                conn,
                agent_key=agent_key,
                topics=canon,
                mode=mode,
                session_id=session_id,
                wake_all=wake_all,
            )
            ids = list(res["actionable_ids"])
            if include_fyi:
                ids = sorted(set(ids) | set(res["passive_ids"]))
            msgs = self._hydrate_messages(conn, ids)
            return {
                "actionable_count": len(res["actionable_ids"]),
                "passive_count": len(res["passive_ids"]),
                "cache_warm": res["cache_warm"],
                "messages": msgs,
            }

    def check_inbox(
        self,
        *,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        wake_all: bool = False,
        fyi_only: bool = False,
        include_fyi: bool = False,
        mark_read: bool = True,
        from_listener: bool = False,
    ) -> dict[str, Any]:
        agent_key, _ = validate_agent(agent)
        canon = [validate_topic(t)[0] for t in topics]
        ts = now_ts()
        with self._tx(write=mark_read) as conn:
            res = self._classify_unread(
                conn,
                agent_key=agent_key,
                topics=canon,
                mode=mode,
                session_id=session_id,
                wake_all=wake_all,
            )
            if fyi_only:
                deliver_ids = res["passive_ids"]
            elif include_fyi:
                deliver_ids = sorted(set(res["actionable_ids"]) | set(res["passive_ids"]))
            else:
                deliver_ids = res["actionable_ids"]

            msgs = self._hydrate_messages(conn, deliver_ids)

            if mark_read:
                if not fyi_only:
                    for slug, seq in res["max_act_seq"].items():
                        conn.execute(
                            """
                            INSERT INTO cursors(agent, topic, last_seq, last_fyi_seq, updated_at)
                            VALUES (?, ?, ?, 0, ?)
                            ON CONFLICT(agent, topic) DO UPDATE SET
                                last_seq = MAX(cursors.last_seq, excluded.last_seq),
                                updated_at = excluded.updated_at
                            """,
                            (agent_key, slug, seq, ts),
                        )
                if fyi_only or include_fyi:
                    for slug, seq in res["max_fyi_seq"].items():
                        conn.execute(
                            """
                            INSERT INTO cursors(agent, topic, last_seq, last_fyi_seq, updated_at)
                            VALUES (?, ?, 0, ?, ?)
                            ON CONFLICT(agent, topic) DO UPDATE SET
                                last_fyi_seq = MAX(cursors.last_fyi_seq, excluded.last_fyi_seq),
                                updated_at = excluded.updated_at
                            """,
                            (agent_key, slug, seq, ts),
                        )
                if deliver_ids:
                    if from_listener:
                        # Background `msg wait` wrote mail to stdout/output file, but the agent has
                        # not yet proven it read or acted on it: do NOT bump `last_turn_at`, and
                        # count consecutive unacted deliveries so monitor can spot a stuck loop.
                        if session_id:
                            conn.execute(
                                "UPDATE sessions SET heartbeat_at = ?, wait_deliveries = wait_deliveries + 1 WHERE session_id = ?",
                                (ts, session_id),
                            )
                        else:
                            conn.execute(
                                """
                                UPDATE sessions SET heartbeat_at = ?, wait_deliveries = wait_deliveries + 1
                                WHERE session_id = (
                                    SELECT session_id FROM sessions WHERE agent = ? AND state = 'active'
                                    ORDER BY heartbeat_at DESC LIMIT 1
                                )
                                """,
                                (ts, agent_key),
                            )
                    elif session_id:
                        conn.execute(
                            "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, wait_deliveries = 0 WHERE session_id = ?",
                            (ts, ts, session_id),
                        )
                    else:
                        conn.execute(
                            "UPDATE sessions SET wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                            (agent_key,),
                        )
                elif not from_listener and session_id:
                    conn.execute(
                        "UPDATE sessions SET wait_deliveries = 0 WHERE session_id = ?",
                        (session_id,),
                    )

            remaining_passive = 0 if (fyi_only or include_fyi) else len(res["passive_ids"])
        if mark_read:
            for m in msgs:
                if m["kind"] in ("queue-result", "queue-fail") and m["sender"].startswith("queue."):
                    self._queue_event(m["sender"].removeprefix("queue."), "result_read", ts, who=agent_key, msg=m["id"],
                                      job=m["job_id"], listener=from_listener)
        return {
            "messages": msgs,
            "passive_pending": remaining_passive,
            "cache_warm": res["cache_warm"],
        }

    def read_messages(self, ids: list[int]) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return self._hydrate_messages(conn, [int(i) for i in ids])

    def task_messages(self, *, task_id: int, limit: int = 30) -> dict[str, Any]:
        """The latest `limit` messages about a task (mail with its `task_id`), oldest first, and
        `total`, how many there are (`idx_messages_task` serves both)."""
        with self._tx(write=False) as conn:
            total = conn.execute("SELECT COUNT(*) FROM messages WHERE task_id = ?", (int(task_id),)).fetchone()[0]
            ids = [r["id"] for r in conn.execute(
                "SELECT id FROM messages WHERE task_id = ? ORDER BY id DESC LIMIT ?",
                (int(task_id), max(0, int(limit)))).fetchall()]
            return {"messages": sorted(self._hydrate_messages(conn, ids), key=lambda m: m["id"]), "total": total}

    def get_thread(self, message_id: int) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT thread_id FROM messages WHERE id = ?", (int(message_id),)
            ).fetchone()
            if not row:
                raise UsageError(f"message #{message_id} not found")
            ids = [
                r["id"]
                for r in conn.execute(
                    "SELECT id FROM messages WHERE thread_id = ? ORDER BY id ASC",
                    (row["thread_id"],),
                ).fetchall()
            ]
            # Chronological: a thread that crossed teams spans topics.
            return sorted(self._hydrate_messages(conn, ids), key=lambda m: m["id"])

    def search_messages(
        self,
        *,
        query: str,
        topic: str | None = None,
        sender: str | None = None,
        kind: str | None = None,
        since_s: float | None = None,
        limit: int = 20,
    ) -> list[dict[str, Any]]:
        clauses = ["messages_fts MATCH ?"]
        params: list[Any] = [query]
        if topic:
            clauses.append("(m.topic = ? OR m.origin_topic = ?)")
            params.extend([validate_topic(topic)[0]] * 2)
        if sender:
            clauses.append("m.sender = ?")
            params.append(validate_agent(sender)[0])
        if kind:
            clauses.append("m.kind = ?")
            params.append(kind.strip().lower())
        if since_s is not None:
            clauses.append("m.created_at >= ?")
            params.append(now_ts() - since_s)
        params.append(max(1, min(int(limit), 200)))
        sql = f"""
            SELECT m.id
            FROM messages_fts
            JOIN messages m ON m.id = messages_fts.rowid
            WHERE {' AND '.join(clauses)}
            ORDER BY m.created_at DESC
            LIMIT ?
        """
        with self._tx(write=False) as conn:
            try:
                rows = conn.execute(sql, params).fetchall()
            except sqlite3.OperationalError:
                # Not valid FTS5 syntax (a hyphen, `#`, `:`, a quote or a bare operator): match
                # the words literally instead, as one phrase each.
                words = query.split()
                if not words:
                    raise UsageError("empty search query") from None
                params[0] = " ".join('"' + w.replace('"', '""') + '"' for w in words)
                rows = conn.execute(sql, params).fetchall()
            return self._hydrate_messages(conn, [r["id"] for r in rows])

    def recent_messages(
        self,
        *,
        topics: list[str] | None = None,
        since_s: float | None = None,
        limit: int = 30,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if topics:
            slugs = [validate_topic(t)[0] for t in topics]
            clauses.append(f"topic IN ({','.join('?' for _ in slugs)})")
            params.extend(slugs)
        if since_s is not None:
            clauses.append("created_at >= ?")
            params.append(now_ts() - since_s)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(max(1, min(int(limit), 500)))
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT id FROM messages {where} ORDER BY created_at DESC, id DESC LIMIT ?",
                params,
            ).fetchall()
            msgs = self._hydrate_messages(conn, [r["id"] for r in rows])
            # Oldest first by time (hydration orders by topic and seq).
            return sorted(msgs, key=lambda m: (m["created_at"], m["id"]))

    def mail_of(self, *, agent: str, limit: int = 50) -> list[dict[str, Any]]:
        """The latest `limit` messages `agent` sent or was addressed (to or cc) in any team, oldest first."""
        key, _ = validate_agent(agent)
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT id FROM (SELECT id, created_at FROM messages WHERE sender = ? "
                "UNION SELECT m.id, m.created_at FROM message_recipients r JOIN messages m ON m.id = r.message_id "
                "WHERE r.recipient = ? AND r.delivery != 'skip') ORDER BY created_at DESC, id DESC LIMIT ?",
                (key, key, max(1, min(int(limit), 500))),
            ).fetchall()
            msgs = self._hydrate_messages(conn, [r["id"] for r in rows])
            return sorted(msgs, key=lambda m: (m["created_at"], m["id"]))

    def digest(self, *, topic: str, since_s: float = 3600.0, limit: int = 30) -> list[dict[str, Any]]:
        """Compact 1-row-per-thread summary for rapid catchup with minimal tokens.

        A team's threads include the team-to-team messages it sent (`origin_topic`);
        `peer` names the other team of a thread that crossed teams.
        """
        slug, _ = validate_topic(topic)
        cutoff = now_ts() - since_s
        with self._tx(write=False) as conn:
            rows = conn.execute(
                """
                WITH threads AS (
                    SELECT
                        thread_id,
                        COUNT(*) AS msg_count,
                        MIN(id) AS first_id,
                        MAX(id) AS last_id,
                        MAX(created_at) AS last_at,
                        MAX(CASE WHEN origin_topic IS NULL THEN NULL
                                 WHEN topic = ? THEN origin_topic ELSE topic END) AS peer
                    FROM messages
                    WHERE (topic = ? OR origin_topic = ?) AND created_at >= ?
                    GROUP BY thread_id
                    ORDER BY last_at DESC
                    LIMIT ?
                )
                SELECT
                    t.thread_id,
                    t.msg_count,
                    t.first_id,
                    t.last_id,
                    t.last_at,
                    root.subject AS subject,
                    lastm.sender_disp AS last_sender,
                    lastm.kind AS last_kind,
                    t.peer
                FROM threads t
                JOIN messages root ON root.id = t.thread_id
                JOIN messages lastm ON lastm.id = t.last_id
                ORDER BY t.last_at DESC
                """,
                (slug, slug, slug, cutoff, max(1, min(int(limit), 100))),
            ).fetchall()
            return [dict(r) for r in rows]
