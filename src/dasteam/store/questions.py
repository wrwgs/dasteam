# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Questions for the owner. A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
import re
from typing import Any

from ..util import Conflict, NotFound, owner_name, UsageError, validate_agent, validate_topic
from .common import (
    OPEN_QUESTION_STATES,
    OWNER_QUESTION_MAX_OPTIONS,
    OWNER_QUESTION_MAX_PARAGRAPH_CHARS,
    OWNER_QUESTION_OPTION_LEN,
    OWNER_QUESTION_STATES,
)

MAX_PARAGRAPH_CHARS = OWNER_QUESTION_MAX_PARAGRAPH_CHARS

_FENCE_OPEN_RE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
_FENCE_CLOSE_RE = re.compile(r"^\s*(`{3,}|~{3,})\s*$")
_HEADING_RE = re.compile(r"^\s*#{1,6}\s+")
_HR_RE = re.compile(r"^\s*(?:[-*_]\s*){3,}$")
_LIST_ITEM_RE = re.compile(r"^\s*(?:[-*+]|\d+[.)])\s+(.*)$")
_QUOTE_RE = re.compile(r"^\s*>\s?(.*)$")
_TABLE_ROW_RE = re.compile(r"^\s*\|")
_UNBREAKABLE_REF_RE = re.compile(r"^(?:https?://|file://|/|[A-Za-z0-9][A-Za-z0-9._-]{0,63}:/)\S+$")


def normalize_owner_text(text: str | None) -> str:
    """Normalize line endings to Unix newlines while preserving intentional newlines."""
    return (text or "").replace("\r\n", "\n").replace("\r", "\n").strip()


def _check_paragraph(buf: list[str], max_chars: int) -> None:
    para = " ".join(part.strip() for part in buf if part.strip()).strip()
    if not para or len(para) <= max_chars:
        return
    if _UNBREAKABLE_REF_RE.fullmatch(para):
        return
    raise UsageError(
        f"paragraph too long ({len(para)} chars; max {max_chars}): break into short markdown "
        "(decision first, short context bullets, options with consequences, default) via stdin or --file"
    )


def validate_owner_paragraphs(text: str, *, max_chars: int = MAX_PARAGRAPH_CHARS) -> None:
    """Refuse long unbroken prose paragraphs (> `max_chars`) in owner questions and replies.

    Short bodies (`<= max_chars`) are never refused. Fenced code blocks, headings, horizontal rules,
    markdown table rows, and standalone URL/path lines are exempt; each bullet/list item and each
    blank-line-separated paragraph is checked independently.
    """
    body = normalize_owner_text(text)
    if len(body) <= max_chars:
        return
    fence_char = ""
    fence_len = 0
    buf: list[str] = []
    in_list = False
    for raw_line in body.split("\n"):
        if fence_char:
            m_close = _FENCE_CLOSE_RE.match(raw_line)
            if m_close and m_close.group(1)[0] == fence_char and len(m_close.group(1)) >= fence_len:
                fence_char = ""
                fence_len = 0
            continue
        m_open = _FENCE_OPEN_RE.match(raw_line)
        if m_open:
            marker, info = m_open.group(1), m_open.group(2)
            if marker[0] == "~" or "`" not in info:
                _check_paragraph(buf, max_chars)
                buf.clear()
                in_list = False
                fence_char = marker[0]
                fence_len = len(marker)
                continue
        line = raw_line
        while (qm := _QUOTE_RE.match(line)):
            line = qm.group(1)
        if not line.strip():
            _check_paragraph(buf, max_chars)
            buf.clear()
            in_list = False
            continue
        if _HEADING_RE.match(line) or _HR_RE.match(line) or _TABLE_ROW_RE.match(line):
            _check_paragraph(buf, max_chars)
            buf.clear()
            in_list = False
            continue
        if not in_list and (raw_line.startswith("    ") or raw_line.startswith("\t")):
            _check_paragraph(buf, max_chars)
            buf.clear()
            continue
        lm = _LIST_ITEM_RE.match(line)
        if lm:
            _check_paragraph(buf, max_chars)
            buf = [lm.group(1)]
            in_list = True
            continue
        buf.append(line)
    _check_paragraph(buf, max_chars)


class QuestionsMixin:
    # ------------------------------------------------------------------
    # Questions for the owner
    # ------------------------------------------------------------------
    #
    # A decision only the owner can make is a record shown on the dashboard until it is answered
    # (`msg ask-owner`). The question is a message of kind `owner_question` to the owner (`[web]
    # as`), with its state in `owner_questions`; its exchange is the messages that reply to it:
    # the owner's follow-ups (`question`, to the asker: waiting on the agent), the agent's replies
    # (`reply`, to the owner: waiting on the owner again), and the closing `decision` to the asker
    # or a passive withdrawal to the owner. Cost: few questions are open at a time and their
    # exchanges are short; a reader selects them by state (`idx_owner_questions_state`) and their
    # replies by thread (`idx_messages_thread`), so a dashboard snapshot reads O(open questions and
    # their replies) rows, and its event stream sends the section only when it changes.

    @staticmethod
    def _question_options(options: list[str] | None) -> list[str]:
        """The options of a question: yes and no unless given; 1 to OWNER_QUESTION_MAX_OPTIONS of
        them, each one line of 1 to OWNER_QUESTION_OPTION_LEN characters, distinct (case aside),
        or an explicit empty list `[]` for terminal-only monitor notices (dismissible on the
        dashboard, never answered with options or discussed)."""
        if options is None:
            return ["yes", "no"]
        if len(options) == 0:
            return []
        opts = [" ".join(str(o).split()) for o in options]
        if not 0 < len(opts) <= OWNER_QUESTION_MAX_OPTIONS:
            raise UsageError(f"a question has 1 to {OWNER_QUESTION_MAX_OPTIONS} options")
        if any(not 0 < len(o) <= OWNER_QUESTION_OPTION_LEN for o in opts):
            raise UsageError(f"an option has 1 to {OWNER_QUESTION_OPTION_LEN} characters")
        if len({o.lower() for o in opts}) != len(opts):
            raise UsageError("the options must differ (case aside)")
        return opts

    def ask_owner(
        self,
        *,
        topic: str,
        sender: str,
        text: str,
        options: list[str] | None = None,
        task_id: int | None = None,
        session_id: str | None = None,
        subject: str = "",
    ) -> dict[str, Any]:
        """Ask the owner (the name in `[web] as`) a question in team `topic`: a message of kind
        `owner_question` to the owner, open until the owner answers it (`answer_owner_question`)
        or its asker withdraws it (`withdraw_owner_question`). `options` default to yes and no;
        an explicit empty list `[]` records a terminal-only notice (dismissible from the dashboard,
        with no answer, follow-up or discussion controls). `subject`, when given, overrides the default first-line subject. The text is what
        the owner reads on the dashboard: at most `inline_body_limit` bytes, never cut. Returns the
        question (`owner_questions`)."""
        named = self.config.web.get("as") if isinstance(self.config.web, dict) else None
        if not named:
            raise UsageError('no owner to ask: name one with [web] as = "<name>" in config.toml')
        owner = validate_agent(owner_name(named))
        if validate_agent(sender)[0] == owner[0]:
            raise UsageError("the owner does not ask itself")
        body = normalize_owner_text(text)
        if not body:
            raise UsageError("the question is empty")
        if len(body.encode()) > self.config.inline_body_limit:
            raise UsageError(f"question too long (at most {self.config.inline_body_limit} bytes): the owner reads it "
                             f"on the dashboard; put the details in a file and name it")
        opts = self._question_options(options)
        if opts:
            validate_owner_paragraphs(body)
        msg = self._send(
            topic=topic, sender=sender, to_list=[owner], cc_list=[], broadcast=False, kind="owner_question",
            subject=subject, body=body, priority="normal", reply_to=None, task_id=task_id, job_id=None, status=None,
            session_id=session_id, attachments=None, create_topic=False, joined_only=True,
            question_options=opts,
        )
        return self._owner_question(int(msg["id"]))

    def answer_owner_question(self, *, question_id: int, by: str, choice: str, text: str = "") -> dict[str, Any]:
        """The owner `by` answers open question `question_id` with one of its options (`choice`,
        case aside) and an optional text, which closes it. The answer is mailed to the asker (as
        `route_recipients` routes it: a sub-agent that is gone, to its parent) as kind `decision`,
        a reply to the question, in the transaction that closes it. Text alone is no answer: it is
        a follow-up (`follow_up_owner_question`). An optionless notice (`options == []`) accepts
        `"OK"` or legacy `"Dismiss"` (case aside), which withdraws it passively without waking the
        asker; if it is already closed, returns it idempotently without raising Conflict or adding
        a duplicate message. Raises NotFound for no such question, Conflict when an optioned
        question is no longer open. Returns the question."""
        q = self._owner_question(question_id)
        by_disp = self._check_owner(q, by, "answers")
        if not q["options"]:
            if " ".join((choice or "").split()).lower() in ("ok", "dismiss"):
                if q["state"] not in OPEN_QUESTION_STATES:
                    return q
                note = (text or "").strip()
                return self.withdraw_owner_question(
                    question_id=question_id, by=by_disp, reason=note or "dismissed by owner"
                )
            raise UsageError(f"question #{question_id} has no options; handle it in the terminal or acknowledge it with OK")
        match = [o for o in q["options"] if o.lower() == " ".join((choice or "").split()).lower()]
        if not (choice or "").strip():
            raise UsageError(f"answer with an option ({', '.join(q['options'])}); text alone is a follow-up")
        if not match:
            raise UsageError(f"{choice!r} is not an option of question #{question_id} ({', '.join(q['options'])})")
        picked, note = match[0], normalize_owner_text(text)
        self._send(
            topic=q["topic"], sender=by_disp, to_list=self._asker_route(q), cc_list=[], broadcast=False,
            kind="decision", subject=f"Answer to #{question_id}: {picked}",
            body="\n\n".join(x for x in (picked, note) if x), priority="normal", reply_to=question_id, task_id=None,
            job_id=None, status=None, session_id=None, attachments=None, create_topic=False,
            question_change={"id": question_id, "state": "answered", "closes": True, "choice": picked, "by": by_disp},
        )
        return self._owner_question(question_id)

    def follow_up_owner_question(self, *, question_id: int, by: str, text: str) -> dict[str, Any]:
        """The owner `by` asks back on open question `question_id`: `text` is mailed to the asker
        (routed as an answer is) as kind `question`, a reply to the question, and the question stays
        open, waiting on the agent (`reply_owner_question`). Raises NotFound for no such question,
        Conflict when it is no longer open. Returns the question."""
        q = self._owner_question(question_id)
        by_disp = self._check_owner(q, by, "asks back on")
        if not q["options"]:
            raise UsageError(f"question #{question_id} has no options; handle it in the terminal")
        note = normalize_owner_text(text)
        if not note:
            raise UsageError("a follow-up needs its text")
        self._send(
            topic=q["topic"], sender=by_disp, to_list=self._asker_route(q), cc_list=[], broadcast=False,
            kind="question", subject=f"Follow-up on #{question_id}: {note.splitlines()[0]}", body=note,
            priority="normal", reply_to=question_id, task_id=None, job_id=None, status=None, session_id=None,
            attachments=None, create_topic=False, question_change={"id": question_id, "state": "waiting_agent"},
        )
        return self._owner_question(question_id)

    def discuss_owner_question(self, *, question_id: int, by: str, text: str = "") -> dict[str, Any]:
        """Close the dashboard question and ask its original asker to discuss it with the owner in chat.

        The notification is durable and is committed in the same transaction as the close.
        A departed sub-agent or retired member is represented by a parent or manager.
        """
        q = self._owner_question(question_id)
        by_disp = self._check_owner(q, by, "discusses")
        if not q["options"]:
            raise UsageError(f"question #{question_id} has no options; handle it in the terminal")
        note = (text or "").strip()
        self._send(
            topic=q["topic"], sender=by_disp, to_list=self._discussion_route(q), cc_list=[],
            broadcast=False, kind="question", subject=f"Discuss question #{question_id} in chat",
            body=(f"The owner chose Discuss for question #{question_id} from {q['asker']}. "
                  f"Read the original with `msg read {question_id}` and the exchange with `msg thread {question_id}`. "
                  "Write ONE plain chat message to the owner: the decision in one sentence, each option in one line with its "
                  "consequence, and your own recommendation. Then end your turn and wait for what the owner types. "
                  "Use no question tool (AskUserQuestion, ask_question, request_user_input, plan mode) "
                  "and no numbered menu to pick from. "
                  "The dashboard question is closed; do not post it again. "
                  f"Options: {json.dumps(q['options'], ensure_ascii=False)}."
                  + (f"\n\nOwner's note:\n{note}" if note else "")),
            priority="normal", reply_to=question_id, task_id=None, job_id=None, status=None,
            session_id=None, attachments=None, create_topic=False,
            question_change={"id": question_id, "state": "discuss", "closes": True,
                             "choice": None, "by": by_disp},
        )
        return self._owner_question(question_id)

    def reply_owner_question(
        self, *, question_id: int, by: str, text: str, session_id: str | None = None
    ) -> dict[str, Any]:
        """The asker of open question `question_id`, or its parent, replies to the owner (to a
        follow-up, or with more it has learned): `text` is mailed to the owner as kind `reply`, a
        reply to the question, which waits on the owner again (the dashboard shows it anew).
        Raises NotFound for no such question, Conflict when it is no longer open. Returns the
        question."""
        q = self._owner_question(question_id)
        by_disp = self._check_asker(q, by, "replies on")
        note = normalize_owner_text(text)
        if not note:
            raise UsageError(f'a reply needs its text: msg ask-owner --reply {question_id} "<text>"')
        validate_owner_paragraphs(note)
        self._send(
            topic=q["topic"], sender=by_disp, to_list=[validate_agent(q["owner"])], cc_list=[], broadcast=False,
            kind="reply", subject=f"Reply on #{question_id}: {note.splitlines()[0]}", body=note, priority="normal",
            reply_to=question_id, task_id=None, job_id=None, status=None, session_id=session_id, attachments=None,
            create_topic=False, question_change={"id": question_id, "state": "waiting_owner"},
        )
        return self._owner_question(question_id)

    def withdraw_owner_question(
        self, *, question_id: int, by: str, reason: str, session_id: str | None = None
    ) -> dict[str, Any]:
        """The asker of open question `question_id`, or its parent (or, for an optionless notice,
        its owner), withdraws it: a passive reply (priority fyi) to the owner, whose body is
        `reason`, closes it in the same transaction. For an optionless notice, owner withdrawal when
        already closed is idempotent (returns the closed question with no Conflict and no duplicate
        message). Raises NotFound for no such question, Conflict when it is no longer open (for
        optioned questions or non-owner callers). Returns the question."""
        q = self._owner_question(question_id)
        by_disp = self._check_withdrawer(q, by)
        why = (reason or "").strip()
        if not why:
            raise UsageError(f'say why: msg ask-owner --withdraw {question_id} "<reason>"')
        owner_closing_notice = not q["options"] and validate_agent(by)[0] == validate_agent(q["owner"])[0]
        if owner_closing_notice and q["state"] not in OPEN_QUESTION_STATES:
            return q
        try:
            self._send(
                topic=q["topic"], sender=by_disp, to_list=[validate_agent(q["owner"])], cc_list=[], broadcast=False,
                kind="withdrawn", subject=f"Withdrawn #{question_id}: {why}", body=why, priority="fyi",
                reply_to=question_id, task_id=None, job_id=None, status=None, session_id=session_id, attachments=None,
                create_topic=False,
                question_change={"id": question_id, "state": "withdrawn", "closes": True, "choice": None, "by": by_disp},
            )
        except Conflict:
            if owner_closing_notice:
                return self._owner_question(question_id)
            raise
        return self._owner_question(question_id)

    @staticmethod
    def _check_owner(q: dict[str, Any], by: str, what: str) -> str:
        """`by`'s display name if it is the owner the question was asked of; else UsageError."""
        by_key, by_disp = validate_agent(by)
        if by_key != validate_agent(q["owner"])[0]:
            raise UsageError(f"only {q['owner']} {what} question #{q['id']}")
        return by_disp

    @staticmethod
    def _check_asker(q: dict[str, Any], by: str, what: str) -> str:
        """`by`'s display name if it asked the question or is its asker's parent; else UsageError."""
        by_key, by_disp = validate_agent(by)
        if by_key != q["asker_key"] and not q["asker_key"].startswith(by_key + "."):
            raise UsageError(f"only {q['asker']} or its parent {what} question #{q['id']}")
        return by_disp

    @staticmethod
    def _check_withdrawer(q: dict[str, Any], by: str) -> str:
        """`by`'s display name if it may withdraw `q`: its asker or parent, or (when `q` has no
        options) its owner; else UsageError."""
        by_key, by_disp = validate_agent(by)
        if by_key == q["asker_key"] or q["asker_key"].startswith(by_key + "."):
            return by_disp
        if not q["options"] and by_key == validate_agent(q["owner"])[0]:
            return by_disp
        who = f"{q['asker']}, its parent, or {q['owner']}" if not q["options"] else f"{q['asker']} or its parent"
        raise UsageError(f"only {who} withdraws question #{q['id']}")

    def _discussion_route(self, q: dict[str, Any]) -> list[tuple[str, str]]:
        """Choose one CLI: keep a restarting member; replace an ended agent."""
        key, _ = validate_agent(q["asker"])
        states = {r["agent"]: r for r in self.agent_states()}
        state = states.get(key, {}).get("state")
        if state == "active" or ("." not in key and state in (None, "retired")):
            return [validate_agent(q["asker"])]
        routed = self.route_recipients(topic=q["topic"], agents=[q["asker"]])["to"]
        # Prefer a live stand-in, avoiding two simultaneous discussions.
        standins = [name for name in routed if validate_agent(name)[0] != key]
        live = [name for name in standins if states.get(validate_agent(name)[0], {}).get("state") == "active"]
        return [validate_agent((live or standins or [q["asker"]])[0])]

    def _asker_route(self, q: dict[str, Any]) -> list[tuple[str, str]]:
        """Who receives the owner's mail to the asker of `q` now (`route_recipients`)."""
        to = self.route_recipients(topic=q["topic"], agents=[q["asker"]])["to"] or [q["asker"]]
        return [validate_agent(r) for r in to]

    def owner_questions(
        self,
        *,
        state: str = "open",
        topics: list[str] | None = None,
        to: str | None = None,
        asker: str | None = None,
        subjects: list[str] | None = None,
        since: float | None = None,
        ids: list[int] | None = None,
        latest: bool = False,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Owner questions, oldest first: in `state` (`open`: waiting on the owner or the agent;
        or one of OWNER_QUESTION_STATES; `all`), of teams `topics`, asked of `to`, asked by
        `asker`, with `subjects`, created at or after `since`, with ids `ids`. With `latest=True`,
        selects the newest `limit` matches (still returned oldest first) instead of the oldest.
        Each: `id` (its message), `topic`, `asker`, `asker_key`, `owner`, `subject`, `text`,
        `options`, `task_id`, `created_at`, `state`, `choice`, `closed_by`, `closed_at`, `reply_id`,
        the closing reply's text as `answer` (answered) or `reason` (withdrawn), and `thread`: the
        messages that reply to the question, oldest first (`id`, `author` owner or agent, `who`,
        `kind`, `text`, `created_at`)."""
        where: list[str] = []
        params: list[Any] = []
        if state != "all":
            states = OPEN_QUESTION_STATES if state == "open" else (state,)
            if not set(states) <= set(OWNER_QUESTION_STATES):
                raise UsageError(f"invalid state {state!r} (expected open|{'|'.join(OWNER_QUESTION_STATES)}|all)")
            where.append(f"q.state IN ({','.join('?' for _ in states)})")
            params += states
        if topics:
            canon = [validate_topic(t)[0] for t in topics]
            where.append(f"m.topic IN ({','.join('?' for _ in canon)})")
            params += canon
        if to:
            where.append("EXISTS (SELECT 1 FROM message_recipients r WHERE r.message_id = q.message_id "
                         "AND r.recipient = ? AND r.delivery = 'to')")
            params.append(validate_agent(to)[0])
        if asker:
            where.append("m.sender = ?")
            params.append(validate_agent(asker)[0])
        if subjects is not None:
            if not subjects:
                return []
            where.append(f"m.subject IN ({','.join('?' for _ in subjects)})")
            params += [str(s) for s in subjects]
        if since is not None:
            where.append("m.created_at >= ?")
            params.append(float(since))
        if ids is not None:
            if not ids:
                return []
            where.append(f"q.message_id IN ({','.join('?' for _ in ids)})")
            params += [int(i) for i in ids]
        order = "ORDER BY m.created_at DESC, q.message_id DESC" if latest else "ORDER BY m.created_at, q.message_id"
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT q.message_id, q.options, q.state, q.choice, q.closed_by, q.closed_at, q.reply_id, m.topic, "
                "m.sender, m.sender_disp, m.subject, m.body, m.task_id, m.created_at, rep.body AS reply_body, "
                "(SELECT r.recipient_disp FROM message_recipients r WHERE r.message_id = m.id AND r.delivery = 'to' "
                " ORDER BY r.rowid LIMIT 1) AS owner "
                "FROM owner_questions q JOIN messages m ON m.id = q.message_id "
                "LEFT JOIN messages rep ON rep.id = q.reply_id"
                + (" WHERE " + " AND ".join(where) if where else "")
                + f" {order} LIMIT ?",
                (*params, max(1, int(limit))),
            ).fetchall()
            if latest:
                rows = list(reversed(rows))
            thread: dict[int, list[dict[str, Any]]] = {r["message_id"]: [] for r in rows}
            if thread:
                # The exchange: the messages that reply to the questions (idx_messages_thread: a
                # question's replies share its thread), oldest first.
                marks = ",".join("?" for _ in thread)
                for e in conn.execute(
                    f"SELECT id, reply_to, sender, sender_disp, kind, body, created_at FROM messages "
                    f"WHERE thread_id IN ({marks}) AND reply_to IN ({marks}) ORDER BY id", (*thread, *thread)
                ):
                    thread[e["reply_to"]].append({"id": e["id"], "who": e["sender_disp"], "kind": e["kind"],
                                                  "text": e["body"], "created_at": e["created_at"], "sender": e["sender"]})
        out = []
        for r in rows:
            entries = [{**{k: v for k, v in e.items() if k != "sender"},
                        "author": "agent" if e["sender"] == r["sender"] or r["sender"].startswith(e["sender"] + ".") else "owner"}
                       for e in thread[r["message_id"]]]
            out.append({
                "id": r["message_id"], "topic": r["topic"], "asker": r["sender_disp"], "asker_key": r["sender"],
                "owner": r["owner"], "subject": r["subject"], "text": r["body"], "options": json.loads(r["options"]),
                "task_id": r["task_id"], "created_at": r["created_at"], "state": r["state"], "choice": r["choice"],
                "closed_by": r["closed_by"], "closed_at": r["closed_at"], "reply_id": r["reply_id"],
                "answer": r["reply_body"] if r["state"] == "answered" else None,
                "reason": r["reply_body"] if r["state"] == "withdrawn" else None,
                "thread": entries,
            })
        return out

    def _owner_question(self, question_id: int) -> dict[str, Any]:
        """Question `question_id` in any state; NotFound if there is none."""
        found = self.owner_questions(state="all", ids=[int(question_id)])
        if not found:
            raise NotFound(f"no question #{question_id}")
        return found[0]
