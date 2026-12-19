"""Authoritative SQLite WAL + FTS5 store for messages, tasks, presence, queue, and alerts."""

from __future__ import annotations

import json
import os
import re
import shutil
import socket
import sqlite3
import time
import uuid
import weakref
from contextlib import contextmanager
from pathlib import Path
from typing import Any, Iterator

from ..config import DasteamConfig, assert_sqlite_safe_fs
from ..levels import clean_effort, format_free, free_json, level_fields, load_free, normalize_free, session_level
from ..util import (
    CAPACITY_EXEMPT_ROLES,
    ESCALATED_KINDS,
    OPEN_TASK_STATES,
    VALID_PRIORITIES,
    VALID_QUEUE_PRIOS,
    VALID_ROLES,
    VALID_TASK_KINDS,
    VALID_TASK_STATES,
    STAFFING_ROLES,
    TASK_MAIL_KINDS,
    Conflict,
    NotFound,
    StoreBusy,
    UsageError,
    atomic_write_bytes,
    clean_brief,
    flatten_one_line,
    task_text,
    now_ts,
    owner_name,
    sha256_bytes,
    sha256_file,
    validate_agent,
    validate_kind,
    validate_repo,
    validate_topic,
)
from ..queue import source
from ..queue.eventlog import QueueEventLog
from ..queue.scheduler import MEMORY_KILL_EXIT, run_host
from .alerts import AlertRouter
from .artifacts import ArtifactStore

SCHEMA_VERSION = 50
# The window of finished runs a queue estimates from (`load_shard_history`, `shard_history_after`).
SHARD_HISTORY_WINDOW_S = 7 * 86400.0
# Alerts about a member being absent, idle or short of work: they resolve when the member's session ends.
ABSENCE_ALERTS = ("listener_dead", "stop_hook_giveup", "member_idle", "member_unresponsive", "member_capacity", "member_down")
# `who` states of a member who is there: listening for mail, active within `who_stale_s`, or with a
# queue job queued or running (it may be blocked in `queue wait` for as long as the job takes).
LIVE_STATES = ("listening", "alive")
# How long the status history (`status_history`) is kept.
STATUS_HISTORY_KEEP_S = 90 * 86400.0
# Task states a work-in-progress limit counts (`set_wip_limit`): what the member works on now, and
# with `assigned`, what it has been given and not yet accepted.
WIP_STATES = ("acked", "in_progress")
ASSIGNED_WIP_STATES = ("assigned", "acked", "in_progress")
# Owner questions (`ask_owner`): their states (the open ones: waiting on the owner or on the agent),
# and the bounds of their options.
OPEN_QUESTION_STATES = ("waiting_owner", "waiting_agent")
OWNER_QUESTION_STATES = (*OPEN_QUESTION_STATES, "answered", "withdrawn", "discuss")
OWNER_QUESTION_MAX_OPTIONS = 8
OWNER_QUESTION_OPTION_LEN = 40

SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS topics (
    name        TEXT PRIMARY KEY,
    display     TEXT NOT NULL,
    description TEXT NOT NULL DEFAULT '',
    created_at  REAL NOT NULL,
    archived_at REAL
);

CREATE TABLE IF NOT EXISTS tasks (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT NOT NULL REFERENCES topics(name),
    title       TEXT NOT NULL,
    owner       TEXT NOT NULL,
    owner_disp  TEXT NOT NULL,
    assigner    TEXT NOT NULL,
    assigner_disp TEXT NOT NULL,
    priority    TEXT NOT NULL DEFAULT 'medium',
    state       TEXT NOT NULL DEFAULT 'assigned',
    ack_due_at  REAL,
    summary     TEXT NOT NULL DEFAULT '',
    created_at  REAL NOT NULL,
    updated_at  REAL NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'task',
    pr          TEXT,
    brief       TEXT,
    -- The least level of a free slot that can take it (`msg task add --level`); NULL: any.
    level       INTEGER
);
CREATE INDEX IF NOT EXISTS idx_tasks_topic_state ON tasks(topic, state);
CREATE INDEX IF NOT EXISTS idx_tasks_owner ON tasks(owner, state);

-- What happened to a task, oldest first: who created, assigned, acked or changed it.
CREATE TABLE IF NOT EXISTS task_events (
    id      INTEGER PRIMARY KEY AUTOINCREMENT,
    task_id INTEGER NOT NULL REFERENCES tasks(id),
    at      REAL NOT NULL,
    actor   TEXT NOT NULL,
    change  TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_task_events_task ON task_events(task_id, id);

CREATE TABLE IF NOT EXISTS jobs (
    id          TEXT PRIMARY KEY,
    queue_name  TEXT NOT NULL,
    who         TEXT NOT NULL,
    team        TEXT NOT NULL DEFAULT 'default',
    prio        TEXT NOT NULL,
    label       TEXT NOT NULL,
    state       TEXT NOT NULL,
    manifest    TEXT NOT NULL,
    notify_to   TEXT,
    notify_topic TEXT,
    notify_on   TEXT NOT NULL DEFAULT 'terminal',
    cancel_requested INTEGER NOT NULL DEFAULT 0,
    cancel_shards_json TEXT NOT NULL DEFAULT '[]',
    approval    TEXT,
    approved_by TEXT,
    busy_admission TEXT,
    created_at  REAL NOT NULL,
    started_at  REAL,
    ended_at    REAL,
    archived    INTEGER NOT NULL DEFAULT 0,
    submitted   TEXT,
    tree_unusable TEXT
);
CREATE INDEX IF NOT EXISTS idx_jobs_queue_state ON jobs(queue_name, state, archived);

CREATE TABLE IF NOT EXISTS shards (
    job_id      TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    shard_id    TEXT NOT NULL,
    state       TEXT NOT NULL,
    attempts    INTEGER NOT NULL DEFAULT 0,
    exit_code   INTEGER,
    peak_gib    REAL,
    cpu_s       REAL,
    wall_s      REAL,
    started_at  REAL,
    ended_at    REAL,
    ready_at    REAL,
    blocked_why TEXT,
    attempt_token TEXT,
    attempt_pid INTEGER,
    attempt_pgid INTEGER,
    attempt_host TEXT,
    instance_of TEXT,
    tree        TEXT,
    -- An archive row (a pack `B#pack@H`, or a fetch `B@H` of `via` `fetch:<host>`): the source
    -- identity of the outputs it packs or fetches (the Git tree id; docs/queue.md "Archive transfer").
    archive_source TEXT,
    -- An archive row: the bytes of the outputs it packs or fetches, as the build that made them
    -- recorded them (its first estimate, `archive.first_estimate_s`); null: unknown.
    archive_bytes INTEGER,
    -- A writing shard of a job with a commit: its result (JSON: the result commit on the git
    -- server, its files, the undeclared writes, and the state of its apply to the submitter's
    -- workspace; docs/queue.md "Writes and results back").
    result TEXT,
    PRIMARY KEY (job_id, shard_id)
);

-- Where a job's build outputs are: one row per (job, build shard, host) that has them, builds
-- them or was asked to (docs/queue.md, "Build outputs per host"). `host`: a worker's name (`__local__`
-- or the dispatcher's host name in a row from before every shard ran on a worker); `run`: the shard
-- row that builds them there, the build itself or its instance `<build>@<host>`; `state`: pending
-- (asked for, not started), running, done, failed; `tree`: where it ran (`host`, the worker's
-- checkout; `home`, the workspace, in an old row).
-- A row of a host whose outputs were lost (its worker went away, its tree was unusable) is
-- deleted. `via`: how they come there, `build` (null) or `fetch:<host>` (the archive that host
-- packs, docs/queue.md "Archive transfer"); `source`: the source identity of the tree they were
-- made in (JSON: the Git tree id of its checkout as it was; null: unknown, never shipped). Written only by the
-- dispatcher, with the shard rows in one transaction.
CREATE TABLE IF NOT EXISTS build_hosts (
    job_id      TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    build_id    TEXT NOT NULL,
    host        TEXT NOT NULL,
    state       TEXT NOT NULL,
    run         TEXT NOT NULL,
    tree        TEXT,
    started_at  REAL,
    ended_at    REAL,
    via         TEXT,
    source      TEXT,
    out_bytes   INTEGER,
    PRIMARY KEY (job_id, build_id, host)
);

-- The files of a shard's attempt that its worker delivers at the receipt: its log (`log`) and
-- the files it wrote to `$QUEUE_OUT` (`out/<path>`); the coordinator's copy, which `queue
-- show`, `queue out` and result mails read (docs/queue.md, "Logs and out files"). The bytes
-- are files on the coordinator (`path`, under `attempts_dir`), not in the database.
CREATE TABLE IF NOT EXISTS attempt_files (
    job_id      TEXT NOT NULL REFERENCES jobs(id) ON DELETE CASCADE,
    shard_id    TEXT NOT NULL,
    attempt     INTEGER NOT NULL,
    name        TEXT NOT NULL,
    path        TEXT NOT NULL,
    size        INTEGER NOT NULL,
    sha256      TEXT NOT NULL,
    note        TEXT,
    created_at  REAL NOT NULL,
    PRIMARY KEY (job_id, shard_id, attempt, name)
);

CREATE TABLE IF NOT EXISTS shard_history (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    queue_name  TEXT NOT NULL,
    key_exact   TEXT NOT NULL,
    key_family  TEXT NOT NULL,
    anon_gib    REAL NOT NULL,
    mean_gib    REAL,
    mean_cores  REAL NOT NULL,
    wall_s      REAL NOT NULL,
    exit_code   INTEGER NOT NULL,
    recorded_at REAL NOT NULL,
    typ_gib     REAL,
    censored    INTEGER,
    key_workload TEXT,
    work_done INTEGER,
    private_peak_v1_gib REAL,
    mapped_peak_v1_gib REAL,
    private_source_v1 TEXT
);
CREATE INDEX IF NOT EXISTS idx_history_exact ON shard_history(queue_name, key_exact, recorded_at);
CREATE INDEX IF NOT EXISTS idx_history_family ON shard_history(queue_name, key_family, recorded_at);

-- How many rows of `shard_history` were ever deleted or changed (one row, id 0, absent before the
-- first): runs are only appended, so a reader that holds the runs up to an id stays exact while this
-- count does not change (`shard_history_after`).
CREATE TABLE IF NOT EXISTS shard_history_rewrites (
    id INTEGER PRIMARY KEY CHECK (id = 0),
    n  INTEGER NOT NULL
);
CREATE TRIGGER IF NOT EXISTS shard_history_ad AFTER DELETE ON shard_history BEGIN
    INSERT INTO shard_history_rewrites(id, n) VALUES (0, 1) ON CONFLICT(id) DO UPDATE SET n = n + 1;
END;
CREATE TRIGGER IF NOT EXISTS shard_history_au AFTER UPDATE ON shard_history BEGIN
    INSERT INTO shard_history_rewrites(id, n) VALUES (0, 1) ON CONFLICT(id) DO UPDATE SET n = n + 1;
END;

CREATE TABLE IF NOT EXISTS queue_meta (
    queue_name  TEXT NOT NULL,
    key         TEXT NOT NULL,
    value_json  TEXT NOT NULL,
    updated_at  REAL NOT NULL,
    PRIMARY KEY (queue_name, key)
);

CREATE TABLE IF NOT EXISTS messages (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT NOT NULL REFERENCES topics(name),
    seq         INTEGER NOT NULL,
    sender      TEXT NOT NULL,
    sender_disp TEXT NOT NULL,
    kind        TEXT NOT NULL,
    priority    TEXT NOT NULL DEFAULT 'normal',
    subject     TEXT NOT NULL,
    body        TEXT NOT NULL,
    reply_to    INTEGER REFERENCES messages(id),
    thread_id   INTEGER NOT NULL,
    task_id     INTEGER REFERENCES tasks(id),
    job_id      TEXT REFERENCES jobs(id),
    broadcast   INTEGER NOT NULL DEFAULT 0,
    created_at  REAL NOT NULL,
    origin_topic TEXT REFERENCES topics(name),
    UNIQUE(topic, seq)
);
CREATE INDEX IF NOT EXISTS idx_messages_topic_seq ON messages(topic, seq);
CREATE INDEX IF NOT EXISTS idx_messages_thread ON messages(thread_id, id);
CREATE INDEX IF NOT EXISTS idx_messages_sender ON messages(sender, created_at);

CREATE TABLE IF NOT EXISTS message_recipients (
    message_id  INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    recipient   TEXT NOT NULL,
    recipient_disp TEXT NOT NULL,
    delivery    TEXT NOT NULL DEFAULT 'to',
    acked_at    REAL,
    ack_note    TEXT,
    PRIMARY KEY (message_id, recipient)
);
CREATE INDEX IF NOT EXISTS idx_recips_recipient ON message_recipients(recipient, message_id);

CREATE TABLE IF NOT EXISTS message_artifacts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    message_id  INTEGER NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
    path        TEXT NOT NULL,
    sha256      TEXT NOT NULL,
    size_bytes  INTEGER NOT NULL,
    kind        TEXT NOT NULL DEFAULT 'file'
);
CREATE INDEX IF NOT EXISTS idx_art_msg ON message_artifacts(message_id);

CREATE VIRTUAL TABLE IF NOT EXISTS messages_fts USING fts5(
    subject, body, sender, kind,
    content='messages', content_rowid='id'
);

CREATE TRIGGER IF NOT EXISTS messages_ai AFTER INSERT ON messages BEGIN
    INSERT INTO messages_fts(rowid, subject, body, sender, kind)
    VALUES (new.id, new.subject, new.body, new.sender, new.kind);
END;

CREATE TRIGGER IF NOT EXISTS messages_ad AFTER DELETE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, subject, body, sender, kind)
    VALUES('delete', old.id, old.subject, old.body, old.sender, old.kind);
END;

CREATE TRIGGER IF NOT EXISTS messages_au AFTER UPDATE ON messages BEGIN
    INSERT INTO messages_fts(messages_fts, rowid, subject, body, sender, kind)
    VALUES('delete', old.id, old.subject, old.body, old.sender, old.kind);
    INSERT INTO messages_fts(rowid, subject, body, sender, kind)
    VALUES (new.id, new.subject, new.body, new.sender, new.kind);
END;

CREATE TABLE IF NOT EXISTS cursors (
    agent        TEXT NOT NULL,
    topic        TEXT NOT NULL REFERENCES topics(name),
    last_seq     INTEGER NOT NULL DEFAULT 0,
    last_fyi_seq INTEGER NOT NULL DEFAULT 0,
    updated_at   REAL NOT NULL,
    PRIMARY KEY (agent, topic)
);

CREATE TABLE IF NOT EXISTS sessions (
    session_id      TEXT PRIMARY KEY,
    agent           TEXT NOT NULL,
    agent_disp      TEXT NOT NULL,
    parent_agent    TEXT,
    cli             TEXT NOT NULL DEFAULT 'script',
    role            TEXT NOT NULL DEFAULT 'member',
    topics_json     TEXT NOT NULL DEFAULT '[]',
    thread_id       TEXT,
    host            TEXT NOT NULL,
    pid             INTEGER,
    status          TEXT NOT NULL DEFAULT '',
    state           TEXT NOT NULL DEFAULT 'active',
    last_turn_at    REAL NOT NULL,
    heartbeat_at    REAL NOT NULL,
    retired_at      REAL,
    proxy           INTEGER NOT NULL DEFAULT 0,
    joined_at       REAL,
    status_at       REAL,
    model           TEXT,
    -- The reasoning effort it runs at (its CLI's report at each turn end, else `msg join --effort`)
    -- and the level it declared (`msg join --level`), which counts where the level table has none
    -- for its model (`session_level`).
    effort          TEXT,
    level           INTEGER,
    wait_deliveries INTEGER NOT NULL DEFAULT 0,
    -- Spare capacity: the member's free slots by level (`msg status --free L7=1,L6=2`; JSON
    -- level -> count, `free_levels`) and their total (`free_slots`), and a manager's answer that
    -- there is no work for now (`msg standby`) at that total.
    free_slots      INTEGER NOT NULL DEFAULT 0,
    free_levels     TEXT,
    free_at         REAL,
    standby_free    INTEGER,
    standby_at      REAL,
    standby_by      TEXT,
    -- Unused since version 25 (`slot_limits`).
    slot_limit      INTEGER,
    -- By level, the slots the member's last declaration implies: its free slots then plus its live
    -- sub-agents then (JSON level -> count); a sub-agent that ends returns its slot up to it
    -- (`_follow_subagents`). A sub-agent's: the level of the slot of its parent it took.
    slot_limits     TEXT,
    slot_level      INTEGER,
    -- Its CLI's transcript (recorded at each turn end), and the failure the monitor found its
    -- session stopped on there: a fixed label, the reset time when known, when it happened.
    transcript_path TEXT,
    down_cause      TEXT,
    down_until      REAL,
    down_at         REAL,
    -- A sub-agent's: the session of its parent that started it.
    parent_session  TEXT,
    -- The process of its CLI and when the Stop hook last let a turn of it end (recorded at each
    -- turn end): `dasteam managed add` moves a running member between turns by them.
    cli_pid         INTEGER,
    turn_end_at     REAL
);
CREATE INDEX IF NOT EXISTS idx_sessions_agent ON sessions(agent, state);

-- Every change of a member's status, kept STATUS_HISTORY_KEEP_S: the text, the spare capacity
-- declared with it, and the end of a session (`[DONE] ...` when retired, `[LEFT]` otherwise).
CREATE TABLE IF NOT EXISTS status_history (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    session_id  TEXT,
    agent       TEXT NOT NULL,
    agent_disp  TEXT NOT NULL,
    topics_json TEXT NOT NULL DEFAULT '[]',
    at          REAL NOT NULL,
    status      TEXT NOT NULL,
    free        INTEGER,
    free_levels TEXT
);
CREATE INDEX IF NOT EXISTS idx_status_history_agent ON status_history(agent, id);
CREATE INDEX IF NOT EXISTS idx_status_history_at ON status_history(at);

-- How many tasks a member works on at once in a team (`msg limit`), by name: it survives a re-join.
CREATE TABLE IF NOT EXISTS wip_limits (
    topic       TEXT NOT NULL REFERENCES topics(name),
    agent       TEXT NOT NULL,
    agent_disp  TEXT NOT NULL,
    wip_limit   INTEGER NOT NULL,
    set_by      TEXT NOT NULL,
    set_at      REAL NOT NULL,
    PRIMARY KEY (topic, agent)
);

-- A removed CLI can still have an in-flight mailbox call. Keep only its ID so
-- the call cannot fall back to the new owner's registration or shared cursors.
CREATE TABLE IF NOT EXISTS replaced_sessions (session_id TEXT PRIMARY KEY);

CREATE TABLE IF NOT EXISTS listeners (
    listener_id     TEXT PRIMARY KEY,
    session_id      TEXT REFERENCES sessions(session_id) ON DELETE SET NULL,
    agent           TEXT NOT NULL,
    topics_json     TEXT NOT NULL,
    mode            TEXT NOT NULL DEFAULT 'direct',
    host            TEXT NOT NULL,
    pid             INTEGER NOT NULL,
    started_at      REAL NOT NULL,
    heartbeat_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_listeners_agent ON listeners(agent, heartbeat_at);

-- A second `msg wait` of a member who has a live listener queues here (one at a time) and takes
-- over when that listener ends. A waiter is not a listener: `who`, the monitor and the Stop hook
-- count only `listeners`.
CREATE TABLE IF NOT EXISTS listener_waiters (
    waiter_id       TEXT PRIMARY KEY,
    session_id      TEXT,
    agent           TEXT NOT NULL,
    host            TEXT NOT NULL,
    pid             INTEGER NOT NULL,
    queued_at       REAL NOT NULL,
    heartbeat_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_listener_waiters_agent ON listener_waiters(agent);

CREATE TABLE IF NOT EXISTS stop_hook_state (
    session_id      TEXT PRIMARY KEY,
    blocks          INTEGER NOT NULL DEFAULT 0,
    prev_unread     INTEGER NOT NULL DEFAULT 0,
    prev_listener   INTEGER NOT NULL DEFAULT 0,
    updated_at      REAL NOT NULL,
    gave_up_ids     TEXT
);

CREATE TABLE IF NOT EXISTS alerts (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT,
    agent       TEXT,
    kind        TEXT NOT NULL,
    dedup_key   TEXT,
    detail      TEXT NOT NULL,
    resolved_at REAL,
    created_at  REAL NOT NULL,
    dismissed_at REAL,
    escalated_at REAL,
    escalations INTEGER NOT NULL DEFAULT 0,
    owner       TEXT,
    items       TEXT
);
CREATE INDEX IF NOT EXISTS idx_alerts_open ON alerts(resolved_at, created_at);

-- Members who receive only what needs them (`msg quiet`), by name in a team: the mark survives
-- a re-join. A member joined as `architect` is low-traffic without one.
CREATE TABLE IF NOT EXISTS quiet_members (
    topic       TEXT NOT NULL REFERENCES topics(name),
    agent       TEXT NOT NULL,
    agent_disp  TEXT NOT NULL,
    set_by      TEXT NOT NULL,
    set_at      REAL NOT NULL,
    PRIMARY KEY (topic, agent)
);

-- Successful job results a dispatcher holds back while their submitter has other jobs in the
-- queue; it mails them as one batch (see `Dispatcher._flush_held_results`).
CREATE TABLE IF NOT EXISTS queue_held_results (
    job_id       TEXT PRIMARY KEY,
    queue_name   TEXT NOT NULL,
    who          TEXT NOT NULL,
    notify_to    TEXT NOT NULL,
    notify_topic TEXT NOT NULL,
    subject      TEXT NOT NULL,
    line         TEXT NOT NULL,
    held_at      REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_held_results_queue ON queue_held_results(queue_name, held_at);

-- Jobs a busy queue refused (`queue busy`), one row per refusal. A row with `mailed_at` NULL
-- subscribes its submitter to the `queue_room` mail; the dispatcher mails each such submitter
-- once while the queue has room and records when. `after_room`: the submitter's previous
-- refusal had been answered by a room mail (a re-refusal). Rows feed `last_tick.busy` counts.
CREATE TABLE IF NOT EXISTS queue_room_waiters (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    queue_name  TEXT NOT NULL,
    who         TEXT NOT NULL,
    topic       TEXT NOT NULL,
    label       TEXT NOT NULL DEFAULT '',
    refused_at  REAL NOT NULL,
    after_room  INTEGER NOT NULL DEFAULT 0,
    mailed_at   REAL
);
CREATE INDEX IF NOT EXISTS idx_room_waiters_queue ON queue_room_waiters(queue_name, refused_at);
CREATE INDEX IF NOT EXISTS idx_room_waiters_waiting ON queue_room_waiters(queue_name, who) WHERE mailed_at IS NULL;

-- Questions for the owner (`msg ask-owner`, the dashboard's "Questions for you"): the state of
-- an owner question. The question itself is its message (kind `owner_question`, to the owner
-- named by `[web] as`): asker, team, text, task and time are that message's, stored once. Its
-- exchange is the messages that reply to it (`reply_to`): the owner's follow-ups and the agent's
-- replies, then the answer (`decision`) or the withdrawal that closed it (`reply_id`); each holds
-- its own text. `state`: waiting_owner, waiting_agent (both open), answered, withdrawn, discuss; the chosen
-- option is `choice`. Readers select by state, and few questions are open at a time.
CREATE TABLE IF NOT EXISTS owner_questions (
    message_id  INTEGER PRIMARY KEY REFERENCES messages(id),
    options     TEXT NOT NULL,
    state       TEXT NOT NULL DEFAULT 'waiting_owner',
    choice      TEXT,
    closed_by   TEXT,
    closed_at   REAL,
    reply_id    INTEGER REFERENCES messages(id)
);
CREATE INDEX IF NOT EXISTS idx_owner_questions_state ON owner_questions(state);

-- Background services report here what they can do (e.g. `github:<host>:<pid>`, a monitor
-- polling pull requests and whether it has credentials), so commands can refuse work no
-- service would carry out. A report is current until `fresh_until`.
CREATE TABLE IF NOT EXISTS service_status (
    name        TEXT PRIMARY KEY,
    data_json   TEXT NOT NULL,
    updated_at  REAL NOT NULL,
    fresh_until REAL NOT NULL
);

-- Managed teams (`dasteam managed`, docs/managed.md): a topic bound to one host, whose tmux server
-- (socket `socket`) holds one session per root member. At most one per host, and a topic on at
-- most one host. `host`: what the host is called, `$DASTEAM_HOST_NAME` there, else its
-- `socket.gethostname()` (docs/managed.md). `prompt_template`: the first prompt of a new member, before its placeholders are
-- filled in, `resume_template` that of a resumed conversation and `reset_template` that of a reset
-- (NULL: the defaults of dasteam.managed.team); `bridge_token`: what the host's terminal bridge requires of a connection, and
-- `bridge_url` where it listens (set by the bridge when it starts). Written only by the
-- `dasteam managed` commands and the bridge; the live state of the sessions is not stored here.
CREATE TABLE IF NOT EXISTS managed_teams (
    host            TEXT PRIMARY KEY,
    topic           TEXT NOT NULL UNIQUE REFERENCES topics(name),
    socket          TEXT NOT NULL,
    prompt_template TEXT,
    resume_template TEXT,
    reset_template  TEXT,
    bridge_token    TEXT NOT NULL,
    bridge_url      TEXT,
    created_at      REAL NOT NULL
);

-- The members of a managed team, each a session in its server named after it (case kept, matched
-- without case). `args`: the CLI's extra arguments (JSON list); `prompt`: this member's own first
-- prompt, replacing the team's template; `cwd`: where its CLI runs, on its execution host; `proxy`:
-- the LLM gateway its CLI's launcher takes (`prod`, `staging`), or none; `host`: the configured SSH
-- host the CLI runs on, NULL when it runs on the team's host. `start_token`: the credential of the
-- latest pane start, NULL for a registration from before start tokens.
CREATE TABLE IF NOT EXISTS managed_members (
    topic       TEXT NOT NULL REFERENCES topics(name),
    name        TEXT NOT NULL COLLATE NOCASE,
    cli         TEXT NOT NULL,
    role        TEXT NOT NULL,
    cwd         TEXT NOT NULL,
    model       TEXT,
    args        TEXT NOT NULL DEFAULT '[]',
    prompt      TEXT,
    created_at  REAL NOT NULL,
    proxy       TEXT,
    host        TEXT,
    start_token TEXT,
    PRIMARY KEY (topic, name)
);
"""

# Separate namespaces let existing PR-only monitors continue to read shared databases.
for _watch_table_name in ("pr_watches", "run_watches"):
    SCHEMA_SQL += f"""
CREATE TABLE IF NOT EXISTS {_watch_table_name} (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    repo          TEXT NOT NULL,
    number        INTEGER NOT NULL,
    agent         TEXT NOT NULL,
    agent_disp    TEXT NOT NULL,
    topic         TEXT NOT NULL REFERENCES topics(name),
    created_at    REAL NOT NULL,
    polled_at     REAL NOT NULL DEFAULT 0,
    snapshot_json TEXT,
    etags_json    TEXT NOT NULL DEFAULT '{{}}',
    UNIQUE(repo, number, agent)
);
"""


def _row_dict(row: sqlite3.Row | None) -> dict[str, Any] | None:
    if row is None:
        return None
    return dict(row)


_MODE_RANK = {"direct": 0, "manager": 1, "all": 2}


def classify_peer_listeners(
    live: list[dict[str, Any]],
    *,
    listener_id: str,
    session_id: str | None,
    mode: str,
    topics: list[str],
    allow_newer_covering: bool = False,
) -> tuple[dict[str, Any] | None, list[dict[str, Any]]]:
    """Classify other live listeners of this session/agent.

    Returns `(covering_listener, narrower_listeners)`:
    - `covering_listener`: the oldest live listener that already covers `mode` and `topics`
      (strictly older than `listener_id`, or any covering listener when `allow_newer_covering=True`).
    - `narrower_listeners`: live listeners strictly narrower than `(mode, topics)` to supersede.
    """
    same_sess = [l for l in live if l.get("session_id") in (session_id, None, "")] if session_id else live
    mine = next((float(l.get("started_at") or 0.0) for l in same_sess if l["listener_id"] == listener_id), float("inf"))
    my_rank = _MODE_RANK.get(mode, 0)
    my_topics = set(topics)

    covering: list[dict[str, Any]] = []
    narrower: list[dict[str, Any]] = []
    for l in same_sess:
        if l["listener_id"] == listener_id:
            continue
        l_rank = _MODE_RANK.get(str(l.get("mode") or "direct"), 0)
        l_topics = set(l.get("topics") or [])
        covers_me = l_rank >= my_rank and my_topics <= l_topics
        if covers_me:
            if allow_newer_covering or (float(l.get("started_at") or 0.0), l["listener_id"]) < (mine, listener_id):
                covering.append(l)
        elif my_rank >= l_rank and l_topics <= my_topics:
            narrower.append(l)

    oldest = (
        min(covering, key=lambda l: (float(l.get("started_at") or 0.0), l["listener_id"]))
        if covering
        else None
    )
    return oldest, narrower


def _pid_alive_local(pid: int | None) -> bool:
    if not pid or pid <= 0:
        return False
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return False


def _is_busy(e: BaseException) -> bool:
    """SQLITE_BUSY / SQLITE_LOCKED, including their extended result codes."""
    code = (getattr(e, "sqlite_errorcode", None) or 0) & 0xFF
    return isinstance(e, sqlite3.OperationalError) and code in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)


JOB_ID_SUFFIXES = 0x10000  # a job id's suffix: four hex digits


def _job_id_stamp(ts: float) -> str:
    """The UTC second `ts` falls in, as a job id begins: `MMDD-HHMMSS`."""
    return time.strftime("%m%d-%H%M%S", time.gmtime(ts))


def _job_id_candidates(ts: float) -> Iterator[str]:
    """The ids a job submitted at `ts` may take, in the order `submit_job` tries them: the second's
    stamp and a four-hex suffix, from a random one on, each suffix of the second once."""
    stamp, start = _job_id_stamp(ts), int(uuid.uuid4().hex[:4], 16)
    for k in range(JOB_ID_SUFFIXES):
        yield f"{stamp}-{(start + k) % JOB_ID_SUFFIXES:04x}"


class LocalStore:
    """Direct SQLite WAL store. All public methods take & return JSON-serializable values."""

    def __init__(self, config: DasteamConfig) -> None:
        self.config = config
        self.db_path = config.db_path
        self.busy_timeout_s = 5.0
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        assert_sqlite_safe_fs(self.db_path, allow_unsafe=config.allow_unsafe_fs)
        self.artifacts = ArtifactStore(config)
        self._anchor = self._init_db()
        # Closed on garbage collection or at interpreter exit, whichever comes first.
        self._close_anchor = weakref.finalize(self, self._anchor.close)

    def close(self) -> None:
        """Release the anchor connection (see `_init_db`)."""
        self._close_anchor()

    def _connect(self, *, readonly: bool = False) -> sqlite3.Connection:
        if readonly:
            uri = f"file:{self.db_path}?mode=ro"
            conn = sqlite3.connect(uri, uri=True, timeout=self.busy_timeout_s, isolation_level=None)
        else:
            conn = sqlite3.connect(str(self.db_path), timeout=self.busy_timeout_s, isolation_level=None)
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {int(self.busy_timeout_s * 1000)}")
        conn.execute("PRAGMA foreign_keys = ON")
        if not readonly:
            conn.execute("PRAGMA synchronous = NORMAL")
        return conn

    @contextmanager
    def _tx(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        try:
            conn = self._connect(readonly=not write)
        except sqlite3.OperationalError as e:
            if _is_busy(e):
                raise StoreBusy(str(e)) from e
            raise
        try:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            yield conn
            if write and conn.in_transaction:
                conn.execute("COMMIT")
        except BaseException as e:
            if write and conn.in_transaction:
                conn.execute("ROLLBACK")
            if _is_busy(e):
                raise StoreBusy(str(e)) from e
            raise
        finally:
            conn.close()

    def _init_db(self) -> sqlite3.Connection:
        """Create the schema and return the store's anchor connection.

        The anchor stays open and idle for the store's lifetime. Closing the last
        connection to a WAL database checkpoints it and deletes the WAL under an
        exclusive lock, which stalls every other reader and writer, and the next
        open must rebuild the WAL index. With per-operation connections that
        happened whenever the database was momentarily idle; an open anchor in
        any process prevents it, and checkpoints run as passive autocheckpoints
        instead. WAL mode is persistent in the file, so it is set only here.
        """
        conn = sqlite3.connect(
            str(self.db_path), timeout=5.0, isolation_level=None, check_same_thread=False
        )
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA_SQL)
            self._migrate(conn)
        except BaseException:
            conn.close()
            raise
        return conn

    def _migrate(self, conn: sqlite3.Connection) -> None:
        """Bring an older database forward in place; additive only, so older processes keep working.

        Version 2 adds the nullable `messages.origin_topic` (set on team-to-team
        messages); version 3 adds `sessions.proxy` (a sub-agent whose parent receives
        its mail); version 4 adds `sessions.status_at` (when the status line was last
        set; existing lines count from the migration); version 5 adds the `pr_watches`
        and `service_status` tables (created by the schema script, so they need no step here);
        version 6 adds `tasks.kind` and `tasks.pr` (backlog tasks have no owner: `owner = ''`,
        state `backlog`) and the `task_events` history table; version 7 renames the role
        `lead` to `architect`; version 8 adds `sessions.model` (the model a session last ran on,
        recorded at each turn end); version 9 adds `jobs.approval` and `jobs.approved_by` (a job
        with exclusive shards waits for an architect's approval); version 10 adds
        `sessions.wait_deliveries` (consecutive background `msg wait` deliveries without subsequent
        turn activity, cleared on real agent actions); version 11 adds the explicit join time
        so listener heartbeats cannot change which session represents a restarted agent; version 18
        adds the `quiet_members` and `queue_held_results` tables (created by the schema script) and
        the recipient delivery `skip` (a broadcast that passes a low-traffic member by); version 19
        adds `sessions.parent_session` (the parent session that started a sub-agent; unknown for
        older rows) and the `status_history` and `wip_limits` tables (created by the schema script);
        version 20 adds `shard_history.mean_gib` (a run's memory averaged over its time; unknown
        for older rows); version 21 adds `jobs.busy_admission` (a job admitted, or refused after a
        denial, while the queue was busy) and the `queue_room_waiters` table (created by the schema
        script); version 22 adds the `listener_waiters` table (created by the schema script); version 23
        adds `stop_hook_state.gave_up_ids` (the unread mail a Stop-hook give-up was about); version 24
        adds `sessions.slot_limit` (the total a member's last capacity declaration implies); version 25
        adds `sessions.effort` and `sessions.level` (a session's reasoning effort and declared level),
        free slots by level (`sessions.free_levels`, `sessions.slot_limits`, `sessions.slot_level`,
        `status_history.free_levels`); a plain count stored before is dropped, its level unknown,
        with one notice to its member (`_drop_plain_free`); and `tasks.level` (`msg task add --level`);
        version 26 adds `shards.instance_of` (an instance `B@H` of the per_host build `B` on worker
        `H`; null for a manifest's own shards) and `shards.tree` (the tree an attempt runs in:
        `home`, the workspace, or `host`, a worker's per-job copy; null before it starts); version 27
        adds the `job_submits` table (created by the schema script; a row per job submitted since,
        with whether it is test-only); version 28 adds `jobs.host` (the host a job is bound to;
        null before); version 29 drops `jobs.placed_core_s` and `shards.start_core_s`, which
        version 28 added for placement by score and which nothing reads since jobs are bound at
        their first start (a process from before 29 that writes them must be stopped before the
        change: the dispatcher); version 30 adds `jobs.submitted` (the manifest as submitted, before
        validation, for audit: a key the submitter left out stays out; null for older rows) and
        drops `job_submits`, which only the test-only counts read (a process from before 30 that
        submits must be stopped before the change: the daemon; one opening the store later
        recreates the table empty through its schema script, and nothing reads it); version 31 adds the
        `shard_history_rewrites` table and the triggers that count a deletion or change of a
        `shard_history` row into it (created by the schema script); version 32 adds
        `shard_history.typ_gib` (the typical peak admission planned the run with) and
        `shard_history.censored` (1: the run was ended by a memory path, its peak a lower bound),
        both null for older rows (`queue/mem_spread.py` scores only the runs with a planned typical);
        version 33 adds the `owner_questions` table and its index on state (created by the schema
        script); version 34 adds nullable `shard_history.key_workload` for tagged attempts;
        version 35 adds nullable `shard_history.work_done` for reported outcomes; version 36
        adds private and mapped v1 peak fields without changing older measurements; version 37
        adds the `managed_teams` and `managed_members` tables (created by the schema script);
        version 38 adds `sessions.cli_pid` and `sessions.turn_end_at` (the CLI's process and the
        last turn end the Stop hook let happen; unknown for older rows); version 39 adds
        the nullable `managed_teams.resume_template`; version 40 clears `shard_history.censored`
        on the runs that did not end by a memory path (a memory path records `MEMORY_KILL_EXIT`),
        which a writer before it marked censored for any non-zero exit; the change counts in
        `shard_history_rewrites`, so a reader of the runs reads them again; version 41 adds the
        nullable `managed_members.proxy`; version 42 adds the nullable `managed_teams.reset_template`;
        version 43 adds the `build_hosts` table (created by the schema script; where a job's build
        outputs are, per host), the nullable `jobs.tree_unusable` (the workers whose copy of the
        job's workspace could not be used, a JSON list; null: none) and writes `shards.instance_of`
        again: an instance row `B@H` runs build `B` on host `H` when a shard placed there needs its
        outputs. The same version writes `build_hosts` rows for the builds done in jobs before it, where
        their attempt ran (`_backfill_build_hosts`), so that they do not run again there;
        version 44 adds the nullable `managed_members.host`, the configured SSH host a member runs on;
        version 45 adds the nullable `managed_members.start_token`, the credential of its latest pane start.
        version 46 adds the nullable `build_hosts.via` (how a host gets a build's outputs: built,
        or fetched as another host's archive), `build_hosts.source` (the source identity they
        were made from) and `shards.archive_source` (the source identity an archive row packs or
        fetches); version 47 drops `jobs.host`, the host a job was bound to as one unit, which
        nothing writes since build outputs are kept per host (version 43) and nothing reads since
        every shard is placed on its own (a dispatcher from before 47 must be stopped before the
        change); version 48 adds the nullable `shards.result` (a writing shard's result and the
        state of its apply); version 49 adds the nullable `build_hosts.out_bytes` (the bytes of the
        outputs a build made on the host, recorded at its end) and `shards.archive_bytes` (those of
        the outputs an archive row packs or fetches): an archive row's first estimate; version 50
        adds the table `attempt_files` (created by the schema script): the log and out files of
        each attempt, delivered by its worker; and drops `shards.log_path`, the path of a log on
        the dispatcher's host or a shared directory, which nothing reads since.
        `ALTER TABLE ... ADD COLUMN` of a nullable column without a default changes the table's
        schema only and rewrites no row. From version 28 to 42 nothing wrote
        `shards.instance_of`: the instance rows of jobs from before 28 belong to jobs that ended.
        Processes from before it name their insert columns and read
        rows by name, so the column is invisible to them. The check and the
        change run in one write transaction, so concurrent openers apply it once.
        """
        if conn.execute("PRAGMA user_version").fetchone()[0] >= SCHEMA_VERSION:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            cols = {r[1] for r in conn.execute("PRAGMA table_info(messages)").fetchall()}
            if "origin_topic" not in cols:
                conn.execute("ALTER TABLE messages ADD COLUMN origin_topic TEXT REFERENCES topics(name)")
            scols = {r[1] for r in conn.execute("PRAGMA table_info(sessions)").fetchall()}
            if "joined_at" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN joined_at REAL")
            if "proxy" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN proxy INTEGER NOT NULL DEFAULT 0")
            tcols = {r[1] for r in conn.execute("PRAGMA table_info(tasks)").fetchall()}
            if "kind" not in tcols:
                conn.execute("ALTER TABLE tasks ADD COLUMN kind TEXT NOT NULL DEFAULT 'task'")
            if "pr" not in tcols:
                conn.execute("ALTER TABLE tasks ADD COLUMN pr TEXT")
            if "brief" not in tcols:  # version 17
                conn.execute("ALTER TABLE tasks ADD COLUMN brief TEXT")
            if "level" not in tcols:  # version 25
                conn.execute("ALTER TABLE tasks ADD COLUMN level INTEGER")
            # Version 7: the `lead` role is now `architect`.
            conn.execute("UPDATE sessions SET role = 'architect' WHERE role = 'lead'")
            if "status_at" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN status_at REAL")
                conn.execute("UPDATE sessions SET status_at = ? WHERE status != ''", (now_ts(),))
            if "model" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN model TEXT")
            if "wait_deliveries" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN wait_deliveries INTEGER NOT NULL DEFAULT 0")
            if "free_slots" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN free_slots INTEGER NOT NULL DEFAULT 0")
                conn.execute("ALTER TABLE sessions ADD COLUMN free_at REAL")
                conn.execute("ALTER TABLE sessions ADD COLUMN standby_free INTEGER")
                conn.execute("ALTER TABLE sessions ADD COLUMN standby_at REAL")
                conn.execute("ALTER TABLE sessions ADD COLUMN standby_by TEXT")
            if "transcript_path" not in scols:
                conn.execute("ALTER TABLE sessions ADD COLUMN transcript_path TEXT")
                conn.execute("ALTER TABLE sessions ADD COLUMN down_cause TEXT")
                conn.execute("ALTER TABLE sessions ADD COLUMN down_until REAL")
                conn.execute("ALTER TABLE sessions ADD COLUMN down_at REAL")
            if "parent_session" not in scols:  # version 19
                conn.execute("ALTER TABLE sessions ADD COLUMN parent_session TEXT")
            if "cli_pid" not in scols:  # version 38
                conn.execute("ALTER TABLE sessions ADD COLUMN cli_pid INTEGER")
                conn.execute("ALTER TABLE sessions ADD COLUMN turn_end_at REAL")
            if "slot_limit" not in scols:  # version 24
                conn.execute("ALTER TABLE sessions ADD COLUMN slot_limit INTEGER")
            if "effort" not in scols:  # version 25
                conn.execute("ALTER TABLE sessions ADD COLUMN effort TEXT")
                conn.execute("ALTER TABLE sessions ADD COLUMN level INTEGER")
            if "free_levels" not in scols:  # version 25
                conn.execute("ALTER TABLE sessions ADD COLUMN free_levels TEXT")
                conn.execute("ALTER TABLE sessions ADD COLUMN slot_limits TEXT")
                conn.execute("ALTER TABLE sessions ADD COLUMN slot_level INTEGER")
                self._drop_plain_free(conn)
            hscols = {r[1] for r in conn.execute("PRAGMA table_info(status_history)").fetchall()}
            if "free_levels" not in hscols:  # version 25
                conn.execute("ALTER TABLE status_history ADD COLUMN free_levels TEXT")
            acols = {r[1] for r in conn.execute("PRAGMA table_info(alerts)").fetchall()}
            if "dismissed_at" not in acols:
                conn.execute("ALTER TABLE alerts ADD COLUMN dismissed_at REAL")
            if "escalated_at" not in acols:
                conn.execute("ALTER TABLE alerts ADD COLUMN escalated_at REAL")
                conn.execute("ALTER TABLE alerts ADD COLUMN escalations INTEGER NOT NULL DEFAULT 0")
            if "owner" not in acols:
                conn.execute("ALTER TABLE alerts ADD COLUMN owner TEXT")
            if "items" not in acols:  # version 15
                conn.execute("ALTER TABLE alerts ADD COLUMN items TEXT")
            hcols = {r[1] for r in conn.execute("PRAGMA table_info(shard_history)").fetchall()}
            if "mean_gib" not in hcols:  # version 20
                conn.execute("ALTER TABLE shard_history ADD COLUMN mean_gib REAL")
            if "typ_gib" not in hcols:  # version 32
                conn.execute("ALTER TABLE shard_history ADD COLUMN typ_gib REAL")
            if "censored" not in hcols:  # version 32
                conn.execute("ALTER TABLE shard_history ADD COLUMN censored INTEGER")
            if "key_workload" not in hcols:  # version 34
                conn.execute("ALTER TABLE shard_history ADD COLUMN key_workload TEXT")
            if "work_done" not in hcols:  # version 35
                conn.execute("ALTER TABLE shard_history ADD COLUMN work_done INTEGER")
            if "private_peak_v1_gib" not in hcols:  # version 36
                conn.execute("ALTER TABLE shard_history ADD COLUMN private_peak_v1_gib REAL")
                conn.execute("ALTER TABLE shard_history ADD COLUMN mapped_peak_v1_gib REAL")
                conn.execute("ALTER TABLE shard_history ADD COLUMN private_source_v1 TEXT")
            if version < 40:
                conn.execute("UPDATE shard_history SET censored = 0 WHERE censored = 1 AND exit_code != ?",
                             (MEMORY_KILL_EXIT,))
            hookcols = {r[1] for r in conn.execute("PRAGMA table_info(stop_hook_state)").fetchall()}
            if "gave_up_ids" not in hookcols:  # version 23
                conn.execute("ALTER TABLE stop_hook_state ADD COLUMN gave_up_ids TEXT")
            shcols = {r[1] for r in conn.execute("PRAGMA table_info(shards)").fetchall()}
            if "start_core_s" in shcols:  # version 29
                conn.execute("ALTER TABLE shards DROP COLUMN start_core_s")
            if "log_path" in shcols:  # version 50: an attempt's log is its file `log` (`attempt_files`)
                conn.execute("ALTER TABLE shards DROP COLUMN log_path")
            if "instance_of" not in shcols:  # version 26
                conn.execute("ALTER TABLE shards ADD COLUMN instance_of TEXT")
                conn.execute("ALTER TABLE shards ADD COLUMN tree TEXT")
            if "archive_source" not in shcols:  # version 46
                conn.execute("ALTER TABLE shards ADD COLUMN archive_source TEXT")
            if "result" not in shcols:  # version 48
                conn.execute("ALTER TABLE shards ADD COLUMN result TEXT")
            if "archive_bytes" not in shcols:  # version 49
                conn.execute("ALTER TABLE shards ADD COLUMN archive_bytes INTEGER")
            jcols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
            if "approval" not in jcols:
                conn.execute("ALTER TABLE jobs ADD COLUMN approval TEXT")
                conn.execute("ALTER TABLE jobs ADD COLUMN approved_by TEXT")
            if "busy_admission" not in jcols:  # version 21
                conn.execute("ALTER TABLE jobs ADD COLUMN busy_admission TEXT")
            if "host" in jcols:  # version 47
                conn.execute("ALTER TABLE jobs DROP COLUMN host")
            if "placed_core_s" in jcols:  # version 29
                conn.execute("ALTER TABLE jobs DROP COLUMN placed_core_s")
            if "submitted" not in jcols:  # version 30
                conn.execute("ALTER TABLE jobs ADD COLUMN submitted TEXT")
            if "tree_unusable" not in jcols:  # version 43
                conn.execute("ALTER TABLE jobs ADD COLUMN tree_unusable TEXT")
            conn.execute("DROP TABLE IF EXISTS job_submits")  # version 30
            conn.execute(
                "CREATE INDEX IF NOT EXISTS idx_messages_origin ON messages(origin_topic, created_at) "
                "WHERE origin_topic IS NOT NULL"
            )
            managed_cols = {r[1] for r in conn.execute("PRAGMA table_info(managed_teams)")}
            if "resume_template" not in managed_cols:
                conn.execute("ALTER TABLE managed_teams ADD COLUMN resume_template TEXT")
            if "proxy" not in {r[1] for r in conn.execute("PRAGMA table_info(managed_members)")}:  # version 41
                conn.execute("ALTER TABLE managed_members ADD COLUMN proxy TEXT")
            if "host" not in {r[1] for r in conn.execute("PRAGMA table_info(managed_members)")}:  # version 44
                conn.execute("ALTER TABLE managed_members ADD COLUMN host TEXT")
            if "start_token" not in {r[1] for r in conn.execute("PRAGMA table_info(managed_members)")}:  # version 45
                conn.execute("ALTER TABLE managed_members ADD COLUMN start_token TEXT")
            if "reset_template" not in managed_cols:  # version 42
                conn.execute("ALTER TABLE managed_teams ADD COLUMN reset_template TEXT")
            if version < 43:
                self._backfill_build_hosts(conn)
            bh_cols = {r[1] for r in conn.execute("PRAGMA table_info(build_hosts)")}
            if "via" not in bh_cols:  # version 46
                conn.execute("ALTER TABLE build_hosts ADD COLUMN via TEXT")
            if "source" not in bh_cols:  # version 46
                conn.execute("ALTER TABLE build_hosts ADD COLUMN source TEXT")
            if "out_bytes" not in bh_cols:  # version 49
                conn.execute("ALTER TABLE build_hosts ADD COLUMN out_bytes INTEGER")
            if conn.execute("PRAGMA user_version").fetchone()[0] < SCHEMA_VERSION:
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

    @staticmethod
    def _backfill_build_hosts(conn: sqlite3.Connection) -> None:
        """Version 43 keeps where a job's build outputs are (`build_hosts`). A job queued or
        running from before it has its builds' outputs where they ran: each build shard of its
        manifest that is `done` with an `attempt_host` and a `tree` (`home` or `host`) gets the
        row `done` on the host its attempt ran on (`run_host`: the dispatcher's host or a worker),
        run by the build shard itself, with the shard's `started_at` and `ended_at`. That is the
        only evidence used: the job's own binding (`jobs.host`) is not (it says where the first
        shard started, not where each build ran); a build not done, or done without a recorded
        host or tree, gets no row and runs again where a shard needs its outputs. Without the
        rows every build would. Ended jobs get none; a row already there stays.
        """
        for job_id, manifest in conn.execute(
                "SELECT id, manifest FROM jobs WHERE state IN ('queued', 'running')").fetchall():
            builds = {str(s["id"]) for s in json.loads(manifest).get("shards") or [] if s.get("kind") == "build"}
            for shard_id, attempt_host, tree, started_at, ended_at in conn.execute(
                    "SELECT shard_id, attempt_host, tree, started_at, ended_at FROM shards "
                    "WHERE job_id = ? AND instance_of IS NULL AND state = 'done' AND attempt_host IS NOT NULL "
                    "AND attempt_host != '' AND tree IN ('home', 'host')", (job_id,)).fetchall():
                if shard_id in builds:
                    conn.execute(
                        "INSERT OR IGNORE INTO build_hosts(job_id, build_id, host, state, run, tree, started_at, "
                        "ended_at) VALUES (?, ?, ?, 'done', ?, ?, ?, ?)",
                        (job_id, shard_id, run_host(attempt_host), shard_id, tree, started_at, ended_at))

    @staticmethod
    def _drop_plain_free(conn: sqlite3.Connection) -> None:
        """Free slots are declared by level since version 25. A plain count stored before has no
        level, so it is dropped (with any standby given at it and the slot limit it implied), and
        its member gets one passive notice to declare again by level."""
        rows = conn.execute(
            "SELECT agent, agent_disp, topics_json, free_slots FROM sessions "
            "WHERE free_slots > 0 AND parent_agent IS NULL AND state = 'active'"
        ).fetchall()
        conn.execute("UPDATE sessions SET free_slots = 0, slot_limit = NULL, standby_free = NULL, standby_at = NULL, "
                     "standby_by = NULL WHERE free_slots > 0 OR slot_limit IS NOT NULL")
        ts = now_ts()
        noted: set[str] = set()
        for agent, agent_disp, topics_json, count in rows:  # the opening connection reads tuples
            topics = json.loads(topics_json or "[]")
            if not topics or agent in noted:
                continue
            noted.add(agent)
            LocalStore._post_notice(
                conn, topic=topics[0], sender="dasteam.store", to=(agent, agent_disp), kind="notice",
                subject="Your free slots are now declared by level",
                body=(f"Your declared spare capacity ({int(count)}) had no level and was dropped. Declare "
                      f"your free slots by level with your next status: `msg wait --status \"...\" --free L6=1` "
                      f"(several: L7=1,L6=2; none: 0). Levels: `msg who` shows yours."),
                ts=ts,
            )

    # ------------------------------------------------------------------
    # Topics
    # ------------------------------------------------------------------

    def create_topic(self, name: str, description: str = "") -> dict[str, Any]:
        slug, disp = validate_topic(name)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM topics WHERE name = ?", (slug,)).fetchone()
            if row:
                return dict(row)
            conn.execute(
                "INSERT INTO topics(name, display, description, created_at) VALUES (?, ?, ?, ?)",
                (slug, disp, description.strip(), ts),
            )
            return dict(conn.execute("SELECT * FROM topics WHERE name = ?", (slug,)).fetchone())

    def get_topic(self, name: str) -> dict[str, Any] | None:
        slug, _ = validate_topic(name)
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM topics WHERE name = ?", (slug,)).fetchone()
            return _row_dict(row)

    def list_topics(self, *, include_archived: bool = False) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            where = "" if include_archived else "WHERE t.archived_at IS NULL"
            rows = conn.execute(
                f"""
                SELECT t.*,
                       COALESCE(MAX(m.seq), 0) AS msg_count,
                       MAX(m.created_at) AS last_msg_at
                FROM topics t
                LEFT JOIN messages m ON m.topic = t.name
                {where}
                GROUP BY t.name
                ORDER BY COALESCE(MAX(m.created_at), t.created_at) DESC
                """
            ).fetchall()
            return [dict(r) for r in rows]

    def archive_topic(self, name: str) -> dict[str, Any]:
        slug, _ = validate_topic(name)
        ts = now_ts()
        with self._tx(write=True) as conn:
            cur = conn.execute("UPDATE topics SET archived_at = ? WHERE name = ?", (ts, slug))
            if cur.rowcount == 0:
                raise UsageError(f"topic not found: {name}")
            return dict(conn.execute("SELECT * FROM topics WHERE name = ?", (slug,)).fetchone())

    # ------------------------------------------------------------------
    # Sessions, Presence & Listeners
    # ------------------------------------------------------------------

    def join_session(
        self,
        *,
        session_id: str,
        agent: str,
        topics: list[str],
        cli: str = "script",
        role: str = "member",
        thread_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        status: str = "",
        from_now: bool = False,
        create_topics: bool = False,
        proxy: bool = False,
        model: str | None = None,
        effort: str | None = None,
        level: int | None = None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """Register a session. A dotted name `<member>.<name>` is a sub-agent of `<member>`.
        `model` and `effort`: what it runs on and at, when known; `level`: the level it declares,
        which counts where the level table has none for its model (`session_level`); `cli_pid`:
        its CLI's process, when the join runs in it (as `touch_turn` records it).

        A sub-agent needs its parent to be an active top-level member, joins as a plain
        member, and inherits the parent's topics when none are given. With `proxy` its
        mail is also delivered to the parent, for sub-agents whose CLI cannot listen.
        Its session lives only while it is registered: leaving deletes it.
        """
        agent_key, agent_disp = validate_agent(agent)
        parent_agent = agent_key.split(".", 1)[0] if "." in agent_key else None
        if role not in VALID_ROLES:
            raise UsageError(f"invalid role {role!r} (expected {'|'.join(VALID_ROLES)})")
        if parent_agent is None and proxy:
            raise UsageError("--proxy applies only to a sub-agent (<member>.<name>)")
        if parent_agent is not None and role == "manager":
            raise UsageError("a sub-agent cannot be a manager")
        if effort is not None and clean_effort(effort) is None:
            raise UsageError(f"invalid effort {effort!r} (expected low|medium|high|xhigh|max)")
        effort = clean_effort(effort)
        if level is not None:
            level = self.config.levels.parse_level(f"L{level}" if isinstance(level, int) else str(level))

        canon_topics: list[str] = []
        for t in topics:
            slug, _ = validate_topic(t)
            if slug not in canon_topics:
                canon_topics.append(slug)

        host_val = host or socket.gethostname()
        ts = now_ts()
        parent_session = None
        with self._tx(write=True) as conn:
            if parent_agent is not None:
                prow = conn.execute(
                    "SELECT session_id, topics_json FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
                    "ORDER BY heartbeat_at DESC LIMIT 1",
                    (parent_agent,),
                ).fetchone()
                if prow is None:
                    raise UsageError(f"sub-agent {agent_disp}: parent {parent_agent!r} is not an active member")
                parent_session = prow["session_id"]
                if not canon_topics:
                    canon_topics = list(json.loads(prow["topics_json"] or "[]"))
            if not canon_topics:
                raise UsageError("at least one --topic is required")
            for slug in canon_topics:
                exists = conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone()
                if not exists:
                    if create_topics:
                        conn.execute(
                            "INSERT INTO topics(name, display, description, created_at) VALUES (?, ?, '', ?)",
                            (slug, slug, ts),
                        )
                    else:
                        raise UsageError(
                            f"topic {slug!r} does not exist (run `msg topic create {slug}` or pass --create)"
                        )

            existing = conn.execute(
                "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if existing and existing["agent"] != agent_key and existing["state"] == "active":
                raise UsageError(
                    f"session {session_id} is already registered as {existing['agent_disp']}; run `msg leave` first"
                )

            # A sub-agent new to the roster takes a slot of its parent at its level (`_follow_subagents`):
            # its model's in the level table, else the one it declares; a re-join, or a join that
            # replaces its own earlier session, takes none and keeps the level of the slot it holds.
            slot_level = None
            new_subagent = False
            if parent_agent is not None:
                prev = conn.execute("SELECT slot_level FROM sessions WHERE agent = ? AND state = 'active' LIMIT 1",
                                    (agent_key,)).fetchone()
                new_subagent = prev is None
                slot_level = (session_level(self.config.levels, {"model": model, "effort": effort, "level": level})
                              if new_subagent else prev["slot_level"])

            # The write transaction transfers ownership before any other join or
            # listener can observe it. Keep name-owned work and mail cursors.
            old = conn.execute(
                "SELECT session_id FROM sessions WHERE agent = ? AND state = 'active' AND session_id != ?",
                (agent_key, session_id),
            ).fetchall()
            for row in old:
                sid = (row["session_id"],)
                conn.execute("INSERT OR IGNORE INTO replaced_sessions VALUES (?)", sid)
                conn.execute("DELETE FROM listeners WHERE session_id = ?", sid)
                conn.execute("DELETE FROM listener_waiters WHERE session_id = ?", sid)
                conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", sid)
                conn.execute("DELETE FROM sessions WHERE session_id = ?", sid)
            conn.execute("DELETE FROM replaced_sessions WHERE session_id = ?", (session_id,))

            merged_topics = list(canon_topics)
            if existing and existing["agent"] == agent_key and existing["state"] == "active":
                for prev in json.loads(existing["topics_json"] or "[]"):
                    if prev not in merged_topics:
                        merged_topics.append(prev)

            conn.execute(
                """
                INSERT INTO sessions(
                    session_id, agent, agent_disp, parent_agent, cli, role, topics_json,
                    thread_id, host, pid, status, state, last_turn_at, heartbeat_at, retired_at, proxy, status_at, model, joined_at,
                    parent_session, effort, level, slot_level, cli_pid
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'active', ?, ?, NULL, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    joined_at = excluded.joined_at,
                    agent = excluded.agent,
                    agent_disp = excluded.agent_disp,
                    parent_agent = excluded.parent_agent,
                    cli = excluded.cli,
                    role = excluded.role,
                    topics_json = excluded.topics_json,
                    thread_id = COALESCE(excluded.thread_id, sessions.thread_id),
                    host = excluded.host,
                    pid = COALESCE(excluded.pid, sessions.pid),
                    status = CASE WHEN excluded.status != '' THEN excluded.status ELSE sessions.status END,
                    status_at = CASE WHEN excluded.status != '' THEN excluded.status_at ELSE sessions.status_at END,
                    state = 'active',
                    last_turn_at = excluded.last_turn_at,
                    heartbeat_at = excluded.heartbeat_at,
                    retired_at = NULL,
                    proxy = excluded.proxy,
                    model = COALESCE(excluded.model, sessions.model),
                    effort = COALESCE(excluded.effort, sessions.effort),
                    level = COALESCE(excluded.level, sessions.level),
                    slot_level = excluded.slot_level,
                    cli_pid = COALESCE(excluded.cli_pid, sessions.cli_pid),
                    wait_deliveries = 0,
                    parent_session = excluded.parent_session
                """,
                (
                    session_id,
                    agent_key,
                    agent_disp,
                    parent_agent,
                    cli,
                    role,
                    json.dumps(merged_topics),
                    thread_id,
                    host_val,
                    pid,
                    flatten_one_line(status) if status else "",
                    ts,
                    ts,
                    1 if proxy else 0,
                    ts if status else None,
                    model,
                    ts,
                    parent_session,
                    effort,
                    level,
                    slot_level,
                    cli_pid,
                ),
            )
            if status:
                self._record_status(conn, session_id=session_id, agent_key=agent_key, agent_disp=agent_disp,
                                    topics_json=json.dumps(merged_topics), status=flatten_one_line(status), ts=ts)
            if new_subagent:
                self._follow_subagents(conn, parent_agent, slot_level, 1)

            # Initialize cursors for each joined topic
            for slug in canon_topics:
                cur = conn.execute(
                    "SELECT * FROM cursors WHERE agent = ? AND topic = ?", (agent_key, slug)
                ).fetchone()
                if cur is None:
                    max_seq = (
                        conn.execute(
                            "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE topic = ?", (slug,)
                        ).fetchone()[0]
                        if from_now
                        else 0
                    )
                    conn.execute(
                        "INSERT INTO cursors(agent, topic, last_seq, last_fyi_seq, updated_at) VALUES (?, ?, ?, ?, ?)",
                        (agent_key, slug, max_seq, max_seq, ts),
                    )
                elif from_now:
                    max_seq = conn.execute(
                        "SELECT COALESCE(MAX(seq), 0) FROM messages WHERE topic = ?", (slug,)
                    ).fetchone()[0]
                    conn.execute(
                        "UPDATE cursors SET last_seq = ?, last_fyi_seq = ?, updated_at = ? WHERE agent = ? AND topic = ?",
                        (max_seq, max_seq, ts, agent_key, slug),
                    )

            row = dict(
                conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchone()
            )
            row["topics"] = json.loads(row["topics_json"])
            return row

    def leave_session(
        self,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        done_status: str | None = None,
        tasks: str | None = None,
        notify_parent: bool = True,
    ) -> dict[str, Any]:
        """Leave a session. A sub-agent's session is deleted; a member's ends (see `_finish`):
        `done_status` retires it (state `done`), else it is left (state `retired`) for a restart.
        `left` is False when there was no such session to end.

        Open tasks: a member retires only once it owns none, its sub-agents' included, unless
        `tasks` hands them all on: `backlog`, or the name of a member of their teams (mailed the
        list, once per team). A sub-agent's go to its parent unless `tasks` says otherwise, named
        in one passive notice to the parent (`_hand_to_parent`; `notify_parent=False`: the caller
        tells the parent itself, as the monitor does). The result's `tasks` lists the tasks moved
        and `tasks_to` where (None: the backlog)."""
        ts = now_ts()
        state = "done" if done_status is not None else "retired"
        status_str = f"[DONE] {flatten_one_line(done_status)}" if done_status is not None else ""
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            if session_id:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
                if not row:
                    return {"left": False}
                agent_key, agent_disp, sub = row["agent"], row["agent_disp"], row["parent_agent"] is not None
                rows = [row]
            elif agent:
                agent_key, agent_disp = validate_agent(agent)
                sub = "." in agent_key
                rows = conn.execute(
                    "SELECT * FROM sessions WHERE agent = ?" + ("" if sub else " AND state = 'active'"), (agent_key,)
                ).fetchall()
            else:
                raise UsageError("session_id or agent required")
            res: dict[str, Any] = {"left": bool(rows), "agent": agent_disp, "state": "removed" if sub else state}
            if session_id:
                res["session_id"] = session_id
            if tasks is not None and not sub and done_status is None:
                raise UsageError("--tasks goes with retiring (`msg retire` or `msg leave --done`)")
            moved: list[dict[str, Any]] = []
            to: tuple[str, str] | None = None
            if rows and (sub or done_status is not None):
                # A sub-agent's own tasks; a retiring member's and its sub-agents' (they end with it).
                open_rows = self._open_tasks(conn, agent_key, subagents=not sub)
                if tasks is not None:
                    to = self._task_target(conn, tasks, agent_key, open_rows)
                    moved = self._hand_on(conn, open_rows, to=to, actor=agent_disp,
                                          reason=f"{agent_disp} {'retired' if done_status is not None else 'left'}",
                                          ts=ts, reset=True)
                elif sub:
                    to = (str(agent_key).split(".", 1)[0], agent_disp.split(".", 1)[0])
                elif open_rows:
                    raise UsageError(self._tasks_refusal(agent_disp, agent_key, open_rows))
            if sub:
                moved += self._drop_sessions(conn, "session_id = ?" if session_id else "agent = ?",
                                             (session_id or agent_key,), status=status_str or "[LEFT]", ts=ts,
                                             notify=notify_parent)
            else:
                for row in rows:
                    self._finish(conn, row, state=state, status=status_str, ts=ts)
                if not session_id:
                    conn.execute("DELETE FROM listeners WHERE agent = ?", (agent_key,))  # also those without a session
                    conn.execute("DELETE FROM listener_waiters WHERE agent = ?", (agent_key,))
        if moved:
            res["tasks"] = moved
            res["tasks_to"] = to[1] if to else None
            if to and tasks is not None and tasks.strip().lower() != "backlog":
                res["over_limit"] = self.wip_over_limit(agent=to[1], topics=sorted({t["topic"] for t in moved}))
                res["message_ids"] = self._mail_handed_on(
                    moved, sender=agent_disp, to=to[1], why="retired" if done_status is not None else "left")
        return res

    # Open task states, as SQL placeholders and parameters.
    _OPEN_SQL = ",".join("?" for _ in OPEN_TASK_STATES)

    @staticmethod
    def _open_tasks(conn: sqlite3.Connection, agent_key: str, *, subagents: bool) -> list[sqlite3.Row]:
        """The open tasks of `agent_key`, with `subagents` also those of its sub-agents' names."""
        where, params = "owner = ?", [agent_key]
        if subagents:
            where += " OR substr(owner, 1, ?) = ?"
            params += [len(agent_key) + 1, agent_key + "."]
        return conn.execute(
            f"SELECT * FROM tasks WHERE state IN ({LocalStore._OPEN_SQL}) AND ({where}) ORDER BY id",
            (*OPEN_TASK_STATES, *params),
        ).fetchall()

    @staticmethod
    def _tasks_refusal(agent_disp: str, agent_key: str, rows: list[sqlite3.Row]) -> str:
        """The one-line refusal of a member that would retire while owning open tasks `rows`."""
        listing = ", ".join(
            f"#{r['id']} {r['state']}" + (f" ({r['owner_disp']})" if r["owner"] != agent_key else "") for r in rows[:12]
        ) + (f" and {len(rows) - 12} more" if len(rows) > 12 else "")
        return (f"{agent_disp} still owns open tasks: {listing}; close or hand on each (`msg task update <id> "
                f"--state done|cancelled` or `--owner NAME`), or retire with `msg retire --tasks backlog|<Member> \"outcome\"`")

    def _task_target(
        self, conn: sqlite3.Connection, to: str, leaver_key: str, rows: list[sqlite3.Row],
    ) -> tuple[str, str] | None:
        """Where `--tasks` hands tasks `rows` of `leaver_key` on: None for `backlog`, else an
        active member (not a sub-agent, not the leaver) joined to each of their teams."""
        if to.strip().lower() == "backlog":
            return None
        key, disp = validate_agent(to)
        if "." in key:
            raise UsageError(f"{disp} is a sub-agent: hand tasks to a member")
        if key == leaver_key:
            raise UsageError(f"{disp} cannot hand its tasks to itself: name another member, or the backlog")
        for topic in sorted({r["topic"] for r in rows}):
            if not self._joined(conn, key, topic):
                raise UsageError(f"{disp} is not an active member of {topic}, where tasks are to be handed on")
        row = conn.execute(
            "SELECT agent_disp FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
            "ORDER BY heartbeat_at DESC LIMIT 1", (key,),
        ).fetchone()
        if not row:
            raise UsageError(f"{disp} is not an active member")
        return key, row["agent_disp"]

    @staticmethod
    def _hand_on(
        conn: sqlite3.Connection, rows: list[sqlite3.Row], *, to: tuple[str, str] | None, actor: str, reason: str,
        ts: float, reset: bool,
    ) -> list[dict[str, Any]]:
        """Move open tasks `rows` to member `to` (key, display name), keeping their state, or with
        `to` None to the backlog (no owner, state `backlog`); each gets an event naming `reason`.
        With `reset`, the new owner was given work (`_reset_capacity`). Returns the tasks moved."""
        out: list[dict[str, Any]] = []
        for t in rows:
            was = t["owner_disp"] or "-"
            if to is None:
                conn.execute(
                    "UPDATE tasks SET owner = '', owner_disp = '', state = 'backlog', ack_due_at = NULL, updated_at = ? "
                    "WHERE id = ?", (ts, t["id"]))
                conn.execute("UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                             (ts, f"ack_overdue:task:{int(t['id'])}"))
                change = f"owner {was} -> backlog, state {t['state']} -> backlog ({reason})"
            else:
                conn.execute("UPDATE tasks SET owner = ?, owner_disp = ?, updated_at = ? WHERE id = ?",
                             (to[0], to[1], ts, t["id"]))
                change = f"owner {was} -> {to[1]} ({reason})"
            LocalStore._task_event(conn, int(t["id"]), actor, change)
            out.append({"id": int(t["id"]), "topic": t["topic"], "title": t["title"], "priority": t["priority"],
                        "state": "backlog" if to is None else t["state"], "was": was})
        if out and to is not None and reset:
            LocalStore._reset_capacity(conn, to[0], ts)
        return out

    def _mail_handed_on(self, tasks: list[dict[str, Any]], *, sender: str, to: str, why: str) -> list[int]:
        """Tell member `to` once per team which of `tasks` are now its own."""
        ids: list[int] = []
        for topic in sorted({t["topic"] for t in tasks}):
            mine = [t for t in tasks if t["topic"] == topic]
            lines = [f"{sender} {why}: {len(mine)} open task{'s' if len(mine) != 1 else ''} now yours. Take each on, "
                     f"or hand it on (`msg task update <id> --owner NAME` or `--state backlog`)."]
            lines += [f"- #{t['id']} [{t['state']} {t['priority']}] {t['title']}" for t in mine]
            sent = self.record_message(topic=topic, sender=sender, to=[to], kind="handover",
                                       subject=f"{len(mine)} tasks of {sender} are yours", body="\n".join(lines))
            ids.append(int(sent["id"]))
        return ids

    def hand_on_tasks(self, *, agent: str, to: str, actor: str, reason: str) -> dict[str, Any]:
        """Move the open tasks of `agent` and of its sub-agents to `to` (`backlog`, or a member of
        their teams), each with an event naming `reason`; the new owner is not mailed (the caller
        tells it). Returns `tasks` (moved), `to` (None: the backlog) and `over_limit` (see
        `wip_over_limit`)."""
        agent_key, _ = validate_agent(agent)
        actor_disp = validate_agent(actor)[1]
        ts = now_ts()
        with self._tx(write=True) as conn:
            rows = self._open_tasks(conn, agent_key, subagents="." not in agent_key)
            target = self._task_target(conn, to, agent_key, rows)
            moved = self._hand_on(conn, rows, to=target, actor=actor_disp, reason=flatten_one_line(reason), ts=ts,
                                  reset=True)
        over = self.wip_over_limit(agent=target[1], topics=sorted({t["topic"] for t in moved})) if target and moved else []
        return {"tasks": moved, "to": target[1] if target else None, "over_limit": over}

    @staticmethod
    def _finish(conn: sqlite3.Connection, row: sqlite3.Row, *, state: str, status: str, ts: float) -> None:
        """End member session `row` (state `done`: retired, or `retired`: left), however it ends
        (`msg leave`, `msg retire`, a `[DONE]` status): its sub-agents leave with it, its listeners
        and Stop-hook state go, and its open alerts about being absent or idle resolve. Retiring
        also removes the PR watches of the member and its sub-agents: nobody reads their mail any
        more. A plain leave keeps them for the session that rejoins (a restart)."""
        LocalStore._drop_sessions(conn, "parent_agent = ?", (row["agent"],), status="[LEFT]", ts=ts, notify=False)
        conn.execute(
            """
            UPDATE sessions
            SET state = ?, retired_at = ?, heartbeat_at = ?, wait_deliveries = 0,
                status = CASE WHEN ? != '' THEN ? ELSE status END,
                status_at = CASE WHEN ? != '' THEN ? ELSE status_at END
            WHERE session_id = ?
            """,
            (state, ts, ts, status, status, status, ts, row["session_id"]),
        )
        LocalStore._record_status(conn, session_id=row["session_id"], agent_key=row["agent"], agent_disp=row["agent_disp"],
                                  topics_json=row["topics_json"], status=status or "[LEFT]", ts=ts)
        conn.execute("DELETE FROM listeners WHERE session_id = ?", (row["session_id"],))
        conn.execute("DELETE FROM listener_waiters WHERE session_id = ?", (row["session_id"],))
        conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (row["session_id"],))
        conn.execute(
            f"UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND agent = ? "
            f"AND kind IN ({','.join('?' for _ in ABSENCE_ALERTS)})",
            (ts, row["agent"], *ABSENCE_ALERTS),
        )
        if state == "done":
            for table in ("pr_watches", "run_watches"):
                conn.execute(f"DELETE FROM {table} WHERE agent = ? OR agent LIKE ? || '.%'", (row["agent"], row["agent"]))

    @staticmethod
    def _record_status(
        conn: sqlite3.Connection, *, session_id: str | None, agent_key: str, agent_disp: str, topics_json: str | None,
        status: str, ts: float, free: dict[int, int] | None = None,
    ) -> None:
        """Add a status change to `status_history` (`free`: the free slots by level declared with
        it) and drop what is older than STATUS_HISTORY_KEEP_S (an index range: cheap when there is
        nothing to drop)."""
        conn.execute(
            "INSERT INTO status_history(session_id, agent, agent_disp, topics_json, at, status, free, free_levels) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (session_id, agent_key, agent_disp, topics_json or "[]", ts, status,
             sum(free.values()) if free is not None else None, free_json(free) if free is not None else None),
        )
        conn.execute("DELETE FROM status_history WHERE at < ?", (ts - STATUS_HISTORY_KEEP_S,))

    def _apply_status(
        self, conn: sqlite3.Connection, *, agent_key: str, session_id: str | None, status: str, ts: float,
        touch_turn: bool = True, free: dict[int, int] | None = None,
    ) -> tuple[str, int]:
        """Set the status of session `session_id` (which may revive it: the session itself speaks),
        else of `agent_key`'s active sessions, and record it (`free`: the capacity declared with it).
        A `[DONE] ...` status retires them (`_finish`); like `leave_session`, a member owning open
        tasks is refused, and a sub-agent's go to its parent. Returns the new state and how many
        sessions it set."""
        state = "done" if status.upper().startswith("[DONE]") else "active"
        if session_id:
            rows = conn.execute("SELECT * FROM sessions WHERE session_id = ?", (session_id,)).fetchall()
        else:
            rows = conn.execute("SELECT * FROM sessions WHERE agent = ? AND state = 'active'", (agent_key,)).fetchall()
        for row in rows:
            if state == "done":
                sub = row["parent_agent"] is not None
                open_rows = self._open_tasks(conn, row["agent"], subagents=not sub)
                if open_rows and not sub:
                    raise UsageError(self._tasks_refusal(row["agent_disp"], row["agent"], open_rows))
                if sub:
                    self._hand_to_parent(conn, row, open_rows, why="retired", ts=ts)
                else:
                    self._finish(conn, row, state="done", status=status, ts=ts)
                    conn.execute("UPDATE sessions SET last_turn_at = CASE WHEN ? THEN ? ELSE last_turn_at END WHERE session_id = ?",
                                 (1 if touch_turn else 0, ts, row["session_id"]))
                    continue
            conn.execute(
                """
                UPDATE sessions
                SET status = ?, status_at = ?, state = ?, heartbeat_at = ?, wait_deliveries = 0,
                    last_turn_at = CASE WHEN ? THEN ? ELSE last_turn_at END,
                    retired_at = CASE WHEN ? = 'done' THEN ? ELSE NULL END
                WHERE session_id = ?
                """,
                (status, ts, state, ts, 1 if touch_turn else 0, ts, state, ts, row["session_id"]),
            )
            self._record_status(conn, session_id=row["session_id"], agent_key=row["agent"], agent_disp=row["agent_disp"],
                                topics_json=row["topics_json"], status=status, ts=ts, free=free)
            if row["parent_agent"] is not None and (row["state"] == "active") != (state == "active"):
                # A sub-agent's finish returns its slot; a finished one that speaks again takes one.
                self._follow_subagents(conn, row["parent_agent"], row["slot_level"], 1 if state == "active" else -1)
        return state, len(rows)

    @staticmethod
    def _hand_to_parent(
        conn: sqlite3.Connection, sub: sqlite3.Row, rows: list[sqlite3.Row], *, why: str, ts: float, notify: bool = True,
    ) -> list[dict[str, Any]]:
        """Sub-agent `sub` ended (`why`: retired or left): its open tasks `rows` go to its parent,
        each with an event, and with `notify` the parent gets one passive notice (fyi: it wakes no
        one) naming them, so it closes what is finished and its WIP count stays true. Returns the
        tasks moved."""
        parent = (sub["parent_agent"], sub["agent_disp"].split(".", 1)[0])
        moved = LocalStore._hand_on(conn, rows, to=parent, actor=sub["agent_disp"],
                                    reason=f"{sub['agent_disp']} {why}", ts=ts, reset=False)
        if moved and notify:
            prow = conn.execute(
                "SELECT agent_disp, topics_json FROM sessions WHERE agent = ? AND parent_agent IS NULL "
                "ORDER BY state = 'active' DESC, heartbeat_at DESC LIMIT 1", (parent[0],),
            ).fetchone()
            joined = json.loads(prow["topics_json"] or "[]") if prow else []
            teams = [t["topic"] for t in moved]
            topic = next((t for t in teams if t in joined), teams[0])
            several = len(set(teams)) > 1
            n = len(moved)
            lines = [f"{sub['agent_disp']} {why}: {n} open task{'s' if n != 1 else ''} now yours. Close each that is "
                     f"finished (`msg task update <id> --state done`), or take it on or hand it on."]
            lines += [f"- #{t['id']} [{t['state']} {t['priority']}] {t['title']}" + (f" ({t['topic']})" if several else "")
                      for t in moved]
            LocalStore._post_notice(conn, topic=topic, sender=sub["agent_disp"],
                                    to=(parent[0], prow["agent_disp"] if prow else parent[1]), kind="handover",
                                    subject=f"{n} open task{'s' if n != 1 else ''} of {sub['agent_disp']} {'are' if n != 1 else 'is'} yours",
                                    body="\n".join(lines), ts=ts)
        return moved

    @staticmethod
    def _post_notice(
        conn: sqlite3.Connection, *, topic: str, sender: str, to: tuple[str, str], kind: str, subject: str, body: str,
        ts: float,
    ) -> int:
        """Record a passive notice (priority fyi: it wakes no one) from `sender` to one member `to`
        (key, display name) in team `topic`, inside the transaction of the change it reports, so the
        change and its notice commit together. Returns the message id."""
        sender_key, sender_disp = validate_agent(sender)
        seq = conn.execute("SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE topic = ?", (topic,)).fetchone()[0]
        cur = conn.execute(
            "INSERT INTO messages(topic, seq, sender, sender_disp, kind, priority, subject, body, reply_to, thread_id, "
            "task_id, job_id, broadcast, created_at, origin_topic) "
            "VALUES (?, ?, ?, ?, ?, 'fyi', ?, ?, NULL, 0, NULL, NULL, 0, ?, NULL)",
            (topic, seq, sender_key, sender_disp, validate_kind(kind), flatten_one_line(subject), body.rstrip(), ts),
        )
        msg_id = int(cur.lastrowid)
        conn.execute("UPDATE messages SET thread_id = ? WHERE id = ?", (msg_id, msg_id))
        conn.execute(
            "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'to')",
            (msg_id, to[0], to[1]),
        )
        return msg_id

    @staticmethod
    def _drop_sessions(
        conn: sqlite3.Connection, where: str, params: tuple[Any, ...], *, status: str, ts: float, notify: bool,
    ) -> list[dict[str, Any]]:
        """Delete sub-agent sessions matching `where` with their listeners and hook state, record
        their end (`status`) and give their open tasks to their parent (`_hand_to_parent`; with
        `notify`, named in a passive notice to it). Returns the tasks moved.

        Messages and read cursors stay, so history keeps its sender and a reused name
        resumes where it left off.
        """
        rows = conn.execute(
            f"SELECT session_id, agent, agent_disp, parent_agent, topics_json, state, slot_level FROM sessions "
            f"WHERE parent_agent IS NOT NULL AND {where}", params
        ).fetchall()
        moved: list[dict[str, Any]] = []
        ended: dict[tuple[str, int | None], int] = {}  # (parent, slot level) -> its live sub-agents that end here
        for r in rows:
            if r["state"] == "active":
                k = (r["parent_agent"], r["slot_level"])
                ended[k] = ended.get(k, 0) + 1
            LocalStore._record_status(conn, session_id=r["session_id"], agent_key=r["agent"], agent_disp=r["agent_disp"],
                                      topics_json=r["topics_json"], status=status, ts=ts)
            why = "retired" if status.upper().startswith("[DONE]") else "left"
            moved += LocalStore._hand_to_parent(conn, r, LocalStore._open_tasks(conn, r["agent"], subagents=False),
                                                why=why, ts=ts, notify=notify)
            conn.execute("DELETE FROM listeners WHERE session_id = ? OR agent = ?", (r["session_id"], r["agent"]))
            conn.execute("DELETE FROM listener_waiters WHERE session_id = ? OR agent = ?", (r["session_id"], r["agent"]))
            conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (r["session_id"],))
            conn.execute("DELETE FROM sessions WHERE session_id = ?", (r["session_id"],))
        for (parent, level), n in ended.items():
            LocalStore._follow_subagents(conn, parent, level, -n)
        return moved

    @staticmethod
    def _with_proxies(conn: sqlite3.Connection, recips: list[tuple[str, str]]) -> list[tuple[str, str]]:
        """Add the parent of every proxied sub-agent recipient, with the same delivery."""
        out = list(recips)
        keys = {k for k, _ in recips}
        for key, _ in recips:
            if "." not in key:
                continue
            row = conn.execute(
                "SELECT s.parent_agent, p.agent_disp FROM sessions s "
                "JOIN sessions p ON p.agent = s.parent_agent AND p.parent_agent IS NULL "
                "WHERE s.agent = ? AND s.state = 'active' AND s.proxy = 1 "
                "ORDER BY p.heartbeat_at DESC LIMIT 1",
                (key,),
            ).fetchone()
            if row and row["parent_agent"] not in keys:
                keys.add(row["parent_agent"])
                out.append((row["parent_agent"], row["agent_disp"]))
        return out

    @staticmethod
    def _check_replaced(conn: sqlite3.Connection, session_id: str | None) -> None:
        if session_id and conn.execute(
            "SELECT 1 FROM replaced_sessions WHERE session_id = ?", (session_id,)
        ).fetchone():
            raise UsageError("this session was replaced by a new join under the same name")

    def get_session(self, session_id: str | None = None, *, agent: str | None = None, reject_replaced: bool = False) -> dict[str, Any] | None:
        """A session by id, or the freshest active session of `agent`."""
        with self._tx(write=False) as conn:
            if session_id:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE session_id = ?", (session_id,)
                ).fetchone()
            elif agent:
                row = conn.execute(
                    "SELECT * FROM sessions WHERE agent = ? AND state = 'active' ORDER BY heartbeat_at DESC LIMIT 1",
                    (validate_agent(agent)[0],),
                ).fetchone()
            else:
                raise UsageError("session_id or agent required")
            if not row:
                if reject_replaced:
                    self._check_replaced(conn, session_id)
                return None
            d = dict(row)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            return d

    def update_status(
        self,
        *,
        agent: str,
        status: str,
        session_id: str | None = None,
        topic: str | None = None,
        touch_turn: bool = True,
        free: dict[Any, int] | None = None,
    ) -> dict[str, Any]:
        """Set a status (see `_apply_status`). An agent without an active session gets a light
        session row, unless it has ended one: a finished member rejoins (`msg join`) instead.
        `free`: the member's free slots by level now, level -> count (see `_apply_free`)."""
        agent_key, agent_disp = validate_agent(agent)
        clean = flatten_one_line(status)
        if free is not None:
            free = self._clean_free(agent_key, free)
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            state, n = self._apply_status(conn, agent_key=agent_key, session_id=session_id, status=clean, ts=ts,
                                          touch_turn=touch_turn, free=free)
            applied_sid = session_id
            if n == 0 and session_id:
                applied_sid = None
                state, n = self._apply_status(conn, agent_key=agent_key, session_id=None, status=clean, ts=ts,
                                              touch_turn=touch_turn, free=free)
            if n == 0:
                if conn.execute("SELECT 1 FROM sessions WHERE agent = ?", (agent_key,)).fetchone():
                    raise UsageError(f"{agent_disp} has no active session; `msg join` to come back")
                sid = session_id or f"adhoc-{agent_key}-{uuid.uuid4().hex[:8]}"
                topics_list = [validate_topic(topic)[0]] if topic else []
                parent = agent_key.split(".", 1)[0] if "." in agent_key else None
                conn.execute(
                    """
                    INSERT INTO sessions(
                        session_id, agent, agent_disp, parent_agent, cli, role, topics_json,
                        host, pid, status, state, last_turn_at, heartbeat_at, retired_at, status_at
                    ) VALUES (?, ?, ?, ?, 'script', 'member', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (sid, agent_key, agent_disp, parent, json.dumps(topics_list), socket.gethostname(), os.getpid(),
                     clean, state, ts, ts, ts if state == "done" else None, ts),
                )
                self._record_status(conn, session_id=sid, agent_key=agent_key, agent_disp=agent_disp,
                                    topics_json=json.dumps(topics_list), status=clean, ts=ts, free=free)
                applied_sid = sid
            res: dict[str, Any] = {"agent": agent_disp, "status": clean, "state": state, "updated_at": ts}
            if free is not None and state == "active":
                res["free"] = format_free(free)
                res["standby"] = self._apply_free(conn, agent_key=agent_key, session_id=applied_sid, free=free, ts=ts)
            return res

    def _clean_free(self, agent_key: str, free: Any) -> dict[int, int]:
        """Declared free slots as level -> count (`levels.normalize_free`; 0: none), at levels of
        the table; a sub-agent declares none (its parent does)."""
        if free == 0 and not isinstance(free, bool):
            free = {}
        if not isinstance(free, dict):
            raise UsageError("free slots are declared by level: --free L6=1 (several: L7=1,L6=2; none: 0)")
        out = normalize_free(free)
        known = self.config.levels.levels()
        if bad := [lv for lv in out if lv not in known]:
            raise UsageError(f"L{bad[0]} is no level: the levels are {', '.join(f'L{lv}' for lv in known)}")
        if "." in agent_key:
            raise UsageError(f"a sub-agent's free slots are its parent's to declare ({agent_key.split('.', 1)[0]})")
        return out

    def declare_free(self, *, agent: str, free: dict[Any, int], session_id: str | None = None) -> dict[str, Any]:
        """Record the member's free slots by level (level -> count) without changing its status
        (`msg wait --free`); see `_apply_free`."""
        agent_key, agent_disp = validate_agent(agent)
        free = self._clean_free(agent_key, free)
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            sid = session_id if session_id and conn.execute(
                "SELECT 1 FROM sessions WHERE session_id = ? AND state = 'active'", (session_id,)).fetchone() else None
            standby = self._apply_free(conn, agent_key=agent_key, session_id=sid, free=free, ts=ts)
        return {"agent": agent_disp, "free": format_free(free), "standby": standby}

    # A new total of free slots, and the standby rule with it: a manager's standby (`set_standby`)
    # holds while the member has no more free slots than when it was given; it ends when the member
    # has more, or none. Its seven parameters are all the new total (`_set_free_params`).
    _SET_FREE_SQL = (
        "free_slots = ?, "
        "standby_at = CASE WHEN ? = 0 OR ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_at END, "
        "standby_by = CASE WHEN ? = 0 OR ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_by END, "
        "standby_free = CASE WHEN ? = 0 OR ? > COALESCE(standby_free, -1) THEN NULL ELSE standby_free END"
    )

    @staticmethod
    def _set_free_params(free: int) -> tuple[int, ...]:
        return (free,) * 7

    @staticmethod
    def _apply_free(conn: sqlite3.Connection, *, agent_key: str, session_id: str | None, free: dict[int, int],
                    ts: float) -> bool:
        """Record that the member has the free slots `free` (level -> count) now, with the standby
        rule on their total (`_SET_FREE_SQL`). The declaration also fixes the member's slot limits:
        at each level its free slots plus its live sub-agents there now, which sub-agents that end
        return their slots up to (`_follow_subagents`). Returns whether the member is still on standby."""
        where, params = ("session_id = ?", (session_id,)) if session_id else ("agent = ? AND state = 'active'", (agent_key,))
        live = LocalStore._live_subagents(conn, agent_key)
        limits = {lv: free.get(lv, 0) + live.get(lv, 0) for lv in {*free, *live}}
        conn.execute(
            f"UPDATE sessions SET {LocalStore._SET_FREE_SQL}, free_levels = ?, free_at = ?, slot_limits = ? "
            f"WHERE parent_agent IS NULL AND {where}",
            (*LocalStore._set_free_params(sum(free.values())), free_json(free), ts, free_json(limits), *params),
        )
        row = conn.execute(f"SELECT MAX(standby_at IS NOT NULL) FROM sessions WHERE parent_agent IS NULL AND {where}",
                           params).fetchone()
        return bool(row and row[0])

    @staticmethod
    def _live_subagents(conn: sqlite3.Connection, parent_key: str) -> dict[int, int]:
        """How many sub-agents (`<parent>.<name>`) of member `parent_key` are registered and active,
        by the level of the slot each took (those without a level hold none): a range of the
        `(agent, state)` index."""
        return {int(r[0]): int(r[1]) for r in conn.execute(
            "SELECT slot_level, COUNT(*) FROM sessions WHERE agent > ? AND agent < ? AND state = 'active' "
            "AND slot_level IS NOT NULL GROUP BY slot_level",
            (parent_key + ".", parent_key + "/"),
        ).fetchall()}

    @staticmethod
    def _wip_room(conn: sqlite3.Connection, agent_key: str, topics: list[str]) -> int | None:
        """How many more tasks member `agent_key` may work on before its work-in-progress limit
        (`set_wip_limit`) in the tightest of its teams `topics` that has one; None: no limit."""
        room: int | None = None
        for topic in topics:
            row = conn.execute("SELECT wip_limit FROM wip_limits WHERE topic = ? AND agent = ?",
                               (topic, agent_key)).fetchone()
            if row:
                left = max(0, int(row["wip_limit"]) - LocalStore._task_count(conn, topic, agent_key, WIP_STATES))
                room = left if room is None else min(room, left)
        return room

    @staticmethod
    def _follow_subagents(conn: sqlite3.Connection, parent_key: str, level: int | None, delta: int) -> None:
        """Member `parent_key` has `delta` more live sub-agents at slot level `level` (fewer when
        negative): its free slots at that level follow. A sub-agent that joins takes a slot (not
        below 0); one that ends (retires, leaves, removed by its hook or the monitor) returns its
        slot, capped by the slot limit at its level of the member's last declaration less the
        sub-agents still live there, and by the room its WIP limit leaves where one is set: the
        WIP limit counts tasks, not levels, so it caps the member's free slots in total. A return
        never lowers the count; a sub-agent without a level holds no slot. A member that never
        declared counts its state before the first change as its declaration. The standby rule
        holds as for a declaration, so a returned slot is the monitor's spare capacity again
        (`member_capacity`). Architects declare no free slots: theirs do not change."""
        if not delta or level is None:
            return
        rows = conn.execute(
            "SELECT session_id, role, topics_json, free_levels, slot_limits FROM sessions "
            "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL", (parent_key,),
        ).fetchall()
        if not rows:
            return
        live = LocalStore._live_subagents(conn, parent_key)
        for row in rows:
            if (row["role"] or "member") in CAPACITY_EXEMPT_ROLES:
                continue
            free = load_free(row["free_levels"])
            if row["slot_limits"] is not None:
                limits = load_free(row["slot_limits"])
            else:
                before = {**live, level: live.get(level, 0) - delta}
                limits = {lv: free.get(lv, 0) + before.get(lv, 0) for lv in {*free, *before}}
            have = free.get(level, 0)
            if delta > 0:
                new = max(0, have - delta)
            else:
                cap = limits.get(level, 0) - live.get(level, 0)
                room = LocalStore._wip_room(conn, parent_key, json.loads(row["topics_json"] or "[]"))
                if room is not None:
                    cap = min(cap, room - (sum(free.values()) - have))
                new = max(have, min(have - delta, cap))
            if new == have:  # the count stands, and with it any standby
                conn.execute("UPDATE sessions SET slot_limits = ? WHERE session_id = ?",
                             (free_json(limits), row["session_id"]))
                continue
            free[level] = new
            conn.execute(
                f"UPDATE sessions SET {LocalStore._SET_FREE_SQL}, free_levels = ?, slot_limits = ? WHERE session_id = ?",
                (*LocalStore._set_free_params(sum(free.values())), free_json(free), free_json(limits), row["session_id"]),
            )

    @staticmethod
    def _reset_capacity(conn: sqlite3.Connection, agent_key: str, ts: float) -> None:
        """Work was assigned to `agent_key`: its declared spare capacity and any standby end; it
        declares what is left once it has taken the work on. Its capacity alert resolves."""
        conn.execute(
            "UPDATE sessions SET free_slots = 0, free_levels = NULL, free_at = ?, standby_free = NULL, standby_at = NULL, "
            "standby_by = NULL WHERE agent = ? AND state = 'active' AND parent_agent IS NULL",
            (ts, agent_key),
        )
        conn.execute(
            "UPDATE alerts SET resolved_at = ? WHERE kind = 'member_capacity' AND agent = ? AND resolved_at IS NULL",
            (ts, agent_key),
        )

    def set_session_down(
        self, *, session_id: str, cause: str | None, until: float | None = None, at: float | None = None,
    ) -> None:
        """Record the failure the session stopped on (`cause`, a fixed label; `until`: when it
        resets, if known; `at`: when it happened), or that it has none (`cause=None`)."""
        with self._tx(write=True) as conn:
            conn.execute(
                "UPDATE sessions SET down_cause = ?, down_until = ?, down_at = ? WHERE session_id = ?",
                (flatten_one_line(cause)[:80] if cause else None, until if cause else None, at if cause else None,
                 session_id),
            )

    def set_standby(self, *, agent: str, by: str) -> dict[str, Any]:
        """A manager (`by`) has no work for member `agent` now: it stands by at its declared
        spare capacity. Its `member_capacity` and `member_idle` alerts resolve, and neither is
        raised again until the member declares more capacity or none (`_apply_free`), or is
        assigned work (`_reset_capacity`)."""
        agent_key, agent_disp = validate_agent(agent)
        _, by_disp = validate_agent(by)
        if "." in agent_key:
            raise UsageError(f"{agent_disp} is a sub-agent: its parent ({agent_key.split('.', 1)[0]}) stands by")
        ts = now_ts()
        with self._tx(write=True) as conn:
            n = conn.execute(
                "UPDATE sessions SET standby_free = free_slots, standby_at = ?, standby_by = ? "
                "WHERE agent = ? AND state = 'active' AND parent_agent IS NULL",
                (ts, by_disp, agent_key),
            ).rowcount
            if not n:
                raise UsageError(f"{agent_disp} has no active session")
            row = conn.execute(
                "SELECT free_levels FROM sessions WHERE agent = ? AND state = 'active' AND parent_agent IS NULL "
                "ORDER BY free_slots DESC LIMIT 1",
                (agent_key,),
            ).fetchone()
            conn.execute(
                "UPDATE alerts SET resolved_at = ? WHERE kind IN ('member_capacity', 'member_idle') AND agent = ? "
                "AND resolved_at IS NULL",
                (ts, agent_key),
            )
        return {"agent": agent_disp, "free": format_free(load_free(row[0] if row else None)), "standby_at": ts,
                "standby_by": by_disp}

    def touch_turn(
        self, *, session_id: str | None = None, agent: str | None = None, model: str | None = None,
        transcript: str | None = None, effort: str | None = None, cli_pid: int | None = None,
    ) -> None:
        """A turn ended: activity now; `model` is the one the session ran it on and `effort` its
        reasoning effort, `transcript` the path of its CLI's transcript, `cli_pid` its CLI's
        process, when known."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            if session_id:
                conn.execute(
                    "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, model = COALESCE(?, model), "
                    "effort = COALESCE(?, effort), transcript_path = COALESCE(?, transcript_path), "
                    "cli_pid = COALESCE(?, cli_pid), wait_deliveries = 0 WHERE session_id = ?",
                    (ts, ts, model, clean_effort(effort), transcript, cli_pid, session_id),
                )
            elif agent:
                agent_key, _ = validate_agent(agent)
                conn.execute(
                    "UPDATE sessions SET last_turn_at = ?, heartbeat_at = ?, wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                    (ts, ts, agent_key),
                )

    def end_turn(self, *, session_id: str) -> None:
        """The Stop hook let a turn of the session end (it did not continue it): the member is
        between turns until its next one starts."""
        with self._tx(write=True) as conn:
            conn.execute("UPDATE sessions SET turn_end_at = ? WHERE session_id = ?", (now_ts(), session_id))

    def cli_session(self, *, agent: str, cli: str) -> dict[str, Any] | None:
        """The newest top-level session of `agent` on CLI `cli`, in any state: the conversation a
        managed member's CLI resumes (`dasteam managed start`), with its process and host."""
        agent_key, _ = validate_agent(agent)
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT * FROM sessions WHERE agent = ? AND cli = ? AND parent_agent IS NULL "
                "ORDER BY last_turn_at DESC LIMIT 1", (agent_key, cli),
            ).fetchone()
            if row is None:
                return None
            d = dict(row)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            return d

    def route_recipients(self, *, topic: str, agents: list[str], managers: bool = False) -> dict[str, Any]:
        """Who receives mail for `agents` in team `topic` now (`managers`: also the team's managers).

        A recipient with an active session keeps it (it reads its mail when back); one who is not
        there (see LIVE_STATES) is also represented: a sub-agent by its parent, a member by the
        team's managers. A sub-agent that is gone goes to its parent; a member who left (a restart)
        keeps it and is represented, one who retired goes to the managers; a name that never joined
        keeps it (like `msg send`). Managers are the live ones, else the active ones. Returns `to`
        (display names, deduplicated) and `live`: whether any of them is there."""
        roster = {r["agent_key"]: r for r in self.who(topic=topic, include_all=False)}
        live = {k for k, r in roster.items() if r["state"] in LIVE_STATES}
        mgrs = [k for k, r in roster.items() if r.get("role") == "manager" and not r.get("parent")]
        mgrs = [k for k in mgrs if k in live] or mgrs
        out: list[str] = []

        def add(key: str) -> None:
            if key not in out:
                out.append(key)

        def stand_in(key: str) -> None:
            parent = roster.get(key, {}).get("parent") or (key.split(".", 1)[0] if "." in key else None)
            if parent and parent in roster:
                add(parent)
                if parent in live:
                    return
            for m in mgrs:
                add(m)

        names = {k: r["agent"] for k, r in roster.items()}
        for a in agents:
            key, disp = validate_agent(a)
            if key in roster:
                add(key)
            elif "." not in key:
                with self._tx(write=False) as conn:
                    last = conn.execute(
                        "SELECT state FROM sessions WHERE agent = ? ORDER BY heartbeat_at DESC LIMIT 1", (key,)
                    ).fetchone()
                if last is None or last["state"] == "retired":
                    names.setdefault(key, disp)
                    add(key)
                    if last is None:
                        continue  # never joined: nobody to stand in for
            if key not in live:
                stand_in(key)
        if managers:
            for m in mgrs:
                add(m)
        return {"to": [names[k] for k in out], "live": any(k in live for k in out)}

    @staticmethod
    def _joined(conn: sqlite3.Connection, agent_key: str, topic_slug: str) -> sqlite3.Row | None:
        """The active session (its `role`) of `agent_key` in team `topic_slug`, if it is joined."""
        return conn.execute(
            "SELECT s.role FROM sessions s, json_each(s.topics_json) t "
            "WHERE s.agent = ? AND s.state = 'active' AND t.value = ? ORDER BY s.heartbeat_at DESC LIMIT 1",
            (agent_key, topic_slug),
        ).fetchone()

    @staticmethod
    def _quiet_members(conn: sqlite3.Connection, topic_slug: str) -> dict[str, str]:
        """The low-traffic members of team `topic_slug` (key -> display name): those marked with
        `set_quiet`, and those joined as `architect`."""
        out = {r["agent"]: r["agent_disp"] for r in conn.execute(
            "SELECT agent, agent_disp FROM quiet_members WHERE topic = ?", (topic_slug,))}
        for r in conn.execute(
            "SELECT s.agent, s.agent_disp FROM sessions s, json_each(s.topics_json) t "
            "WHERE s.state = 'active' AND s.role = 'architect' AND s.parent_agent IS NULL AND t.value = ?",
            (topic_slug,),
        ):
            out.setdefault(r["agent"], r["agent_disp"])
        return out

    def set_quiet(self, *, topic: str, agent: str, by: str, quiet: bool = True) -> dict[str, Any]:
        """Mark member `agent` of team `topic` low-traffic (or, `quiet=False`, no longer): mail
        from the team's members reaches it only when it needs it (see `send_message`). Only a
        manager or architect of the team (`by`) sets it; the mark stays with the name. Returns
        `agent`, `topic`, `quiet` (in effect now) and `architect` (low-traffic by role)."""
        slug, _ = validate_topic(topic)
        key, disp = validate_agent(agent)
        by_key, by_disp = validate_agent(by)
        with self._tx(write=True) as conn:
            row = self._joined(conn, by_key, slug)
            if not row or row["role"] not in STAFFING_ROLES:
                raise UsageError(f"only a manager or architect of {slug} marks a member low-traffic")
            seen = conn.execute(
                "SELECT s.agent_disp FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND t.value = ? "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (key, slug),
            ).fetchone()
            if not seen:
                raise UsageError(f"{disp} never joined {slug}")
            disp = seen["agent_disp"]
            if quiet:
                conn.execute(
                    "INSERT OR REPLACE INTO quiet_members(topic, agent, agent_disp, set_by, set_at) VALUES (?, ?, ?, ?, ?)",
                    (slug, key, disp, by_disp, now_ts()),
                )
            else:
                conn.execute("DELETE FROM quiet_members WHERE topic = ? AND agent = ?", (slug, key))
            architect = bool(conn.execute(
                "SELECT 1 FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND s.state = 'active' "
                "AND s.role = 'architect' AND s.parent_agent IS NULL AND t.value = ?",
                (key, slug),
            ).fetchone())
        return {"agent": disp, "topic": slug, "quiet": quiet or architect, "architect": architect}

    def set_wip_limit(self, *, topic: str, agent: str, by: str, limit: int) -> dict[str, Any]:
        """Limit how many tasks member `agent` works on at once in team `topic` (WIP_STATES); 0
        removes the limit. Only a manager or architect of the team (`by`) sets it; it stays with
        the name. Returns `agent`, `topic`, `limit` (None: none) and `working` (its count now)."""
        slug, _ = validate_topic(topic)
        key, disp = validate_agent(agent)
        by_key, by_disp = validate_agent(by)
        try:
            limit = int(limit)
        except (TypeError, ValueError):
            raise UsageError(f"limit must be a whole number, not {limit!r}") from None
        if limit < 0:
            raise UsageError("limit must be 0 (none) or more")
        with self._tx(write=True) as conn:
            row = self._joined(conn, by_key, slug)
            if not row or row["role"] not in STAFFING_ROLES:
                raise UsageError(f"only a manager or architect of {slug} sets a member's limit")
            seen = conn.execute(
                "SELECT s.agent_disp FROM sessions s, json_each(s.topics_json) t WHERE s.agent = ? AND t.value = ? "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (key, slug),
            ).fetchone()
            if not seen:
                raise UsageError(f"{disp} never joined {slug}")
            disp = seen["agent_disp"]
            if limit:
                conn.execute(
                    "INSERT OR REPLACE INTO wip_limits(topic, agent, agent_disp, wip_limit, set_by, set_at) "
                    "VALUES (?, ?, ?, ?, ?, ?)",
                    (slug, key, disp, limit, by_disp, now_ts()),
                )
            else:
                conn.execute("DELETE FROM wip_limits WHERE topic = ? AND agent = ?", (slug, key))
            working = self._task_count(conn, slug, key, WIP_STATES)
        return {"agent": disp, "topic": slug, "limit": limit or None, "working": working}

    @staticmethod
    def _task_count(conn: sqlite3.Connection, topic_slug: str, agent_key: str, states: tuple[str, ...]) -> int:
        return int(conn.execute(
            f"SELECT COUNT(*) FROM tasks WHERE topic = ? AND owner = ? AND state IN ({','.join('?' for _ in states)})",
            (topic_slug, agent_key, *states),
        ).fetchone()[0])

    @staticmethod
    def _over_limit(conn: sqlite3.Connection, topic_slug: str, agent_key: str) -> dict[str, Any] | None:
        """When member `agent_key` has more open tasks given to it in team `topic_slug` (assigned,
        acked, in progress) than its limit there: `agent`, `topic`, `open`, `limit`."""
        row = conn.execute("SELECT agent_disp, wip_limit FROM wip_limits WHERE topic = ? AND agent = ?",
                           (topic_slug, agent_key)).fetchone()
        if not row:
            return None
        n = LocalStore._task_count(conn, topic_slug, agent_key, ASSIGNED_WIP_STATES)
        if n <= int(row["wip_limit"]):
            return None
        return {"agent": row["agent_disp"], "topic": topic_slug, "open": n, "limit": int(row["wip_limit"])}

    def wip_over_limit(self, *, agent: str, topics: list[str]) -> list[dict[str, Any]]:
        """The teams among `topics` where member `agent` is over its limit (see `_over_limit`)."""
        key, _ = validate_agent(agent)
        with self._tx(write=False) as conn:
            return [o for t in topics if (o := self._over_limit(conn, validate_topic(t)[0], key))]

    def status_history(
        self, *, agent: str | None = None, topic: str | None = None, since_s: float | None = None, limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Status changes (see `_record_status`), oldest first, the newest `limit` of them: `at`,
        `agent` (display name), `session_id`, `topics`, `status`, `free` (the capacity declared
        with it, else None) and `prev_age_s`: how old the member's previous status was when this
        one replaced it (None for the first recorded). Filtered by `agent`, `topic` and the last
        `since_s` seconds."""
        clauses: list[str] = []
        params: list[Any] = []
        if agent:
            clauses.append("h.agent = ?")
            params.append(validate_agent(agent)[0])
        if topic:
            clauses.append("EXISTS (SELECT 1 FROM json_each(h.topics_json) t WHERE t.value = ?)")
            params.append(validate_topic(topic)[0])
        if since_s is not None:
            clauses.append("h.at >= ?")
            params.append(now_ts() - float(since_s))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT h.*, (SELECT p.at FROM status_history p WHERE p.agent = h.agent AND p.id < h.id "
                f"ORDER BY p.id DESC LIMIT 1) AS prev_at FROM status_history h {where} ORDER BY h.id DESC LIMIT ?",
                (*params, max(1, int(limit))),
            ).fetchall()
        return [
            {"at": r["at"], "agent": r["agent_disp"], "session_id": r["session_id"],
             "topics": json.loads(r["topics_json"] or "[]"), "status": r["status"],
             "free": format_free(load_free(r["free_levels"])) if r["free_levels"] is not None
             else (None if r["free"] is None else str(r["free"])),
             "prev_age_s": round(r["at"] - r["prev_at"], 1) if r["prev_at"] is not None else None}
            for r in reversed(rows)
        ]

    def subagent_sessions(self, *, parent: str) -> list[dict[str, Any]]:
        """The active sub-agent sessions of member `parent`: `session_id` (the CLI's sub-agent id), `agent`,
        `cli`, `model`, `effort`, `joined_at`, `parent_session` (the CLI conversation it runs in)."""
        parent_key, _ = validate_agent(parent)
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT session_id, agent_disp AS agent, cli, model, effort, joined_at, parent_session FROM sessions "
                "WHERE parent_agent = ? AND state = 'active'",
                (parent_key,),
            ).fetchall()
            return [dict(r) for r in rows]

    def conversation_sessions(self, *, conversation: str) -> list[dict[str, Any]]:
        """The active sub-agent sessions joined from inside CLI conversation `conversation` (their ids
        are `<conversation>/<name>`, see `msg join --subagent`): `session_id`, `agent`, `cli`, `model`."""
        prefix = f"{conversation}/"
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT session_id, agent_disp AS agent, cli, model FROM sessions "
                "WHERE substr(session_id, 1, ?) = ? AND parent_agent IS NOT NULL AND state = 'active'",
                (len(prefix), prefix),
            ).fetchall()
            return [dict(r) for r in rows]

    def agent_states(self) -> list[dict[str, Any]]:
        """Every agent with a session row: `agent` (canonical), `agent_disp`, `parent`, `topics`, `state`:
        `active` when any of its sessions is, else that of its latest session (`retired` after a
        leave, `done` after a retire). A finished sub-agent has no row."""
        rank = {"active": 2}
        out: dict[str, dict[str, Any]] = {}
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT agent, agent_disp, parent_agent, topics_json, state FROM sessions ORDER BY heartbeat_at"
            ).fetchall()
        for r in rows:
            prev = out.get(r["agent"])
            if prev and rank.get(prev["state"], 0) > rank.get(r["state"], 0):
                continue
            out[r["agent"]] = {"agent": r["agent"], "agent_disp": r["agent_disp"], "parent": r["parent_agent"],
                               "topics": json.loads(r["topics_json"] or "[]"), "state": r["state"]}
        return list(out.values())

    def set_session_models(self, *, models: dict[str, str], efforts: dict[str, str] | None = None) -> int:
        """Record the model each session (by id) runs on, and the effort where `efforts` names one,
        without counting it as activity."""
        efforts = efforts or {}
        with self._tx(write=True) as conn:
            n = 0
            for sid, model in models.items():
                n += conn.execute("UPDATE sessions SET model = ?, effort = COALESCE(?, effort) WHERE session_id = ?",
                                  (str(model), clean_effort(efforts.get(sid)), str(sid))).rowcount
            return n

    def register_listener(
        self,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            return self._register_listener(
                conn, listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                session_id=session_id, host=host, pid=pid, cli_pid=cli_pid,
            )

    def _register_listener(
        self,
        conn: sqlite3.Connection,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str,
        session_id: str | None,
        host: str | None,
        pid: int | None,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """`register_listener` inside the caller's write transaction. `cli_pid`: the process of the
        CLI the listener runs in, recorded on its session as `touch_turn` records it at a turn end,
        so a member that does not end a turn can still be moved (`dasteam managed add`)."""
        agent_key, _ = validate_agent(agent)
        canon_topics = [validate_topic(t)[0] for t in topics]
        host_val = host or socket.gethostname()
        pid_val = pid if pid is not None else os.getpid()
        ts = now_ts()
        self._check_replaced(conn, session_id)
        # Refuse to arm listener for a [DONE] session
        if session_id:
            srow = conn.execute(
                "SELECT state, status FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if srow and srow["state"] == "done":
                raise UsageError(
                    f"session {session_id} is marked [DONE]; update status before listening again"
                )
        else:
            srow = conn.execute(
                "SELECT state FROM sessions WHERE agent = ? ORDER BY heartbeat_at DESC LIMIT 1",
                (agent_key,),
            ).fetchone()
            if srow and srow["state"] == "done":
                raise UsageError(
                    f"agent {agent} is marked [DONE]; run `msg status` or `msg join` before listening again"
                )
        # Ensure session_id exists before FK bind
        sid_fk = None
        if session_id:
            exists = conn.execute(
                "SELECT 1 FROM sessions WHERE session_id = ?", (session_id,)
            ).fetchone()
            if exists:
                sid_fk = session_id
        conn.execute(
            """
            INSERT INTO listeners(
                listener_id, session_id, agent, topics_json, mode, host, pid, started_at, heartbeat_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(listener_id) DO UPDATE SET
                topics_json = excluded.topics_json,
                mode = excluded.mode,
                host = excluded.host,
                pid = excluded.pid,
                heartbeat_at = excluded.heartbeat_at
            """,
            (listener_id, sid_fk, agent_key, json.dumps(canon_topics), mode, host_val, pid_val, ts, ts),
        )
        # Refresh session heartbeat (NOT last_turn_at — waiting does not warm prompt cache!)
        if sid_fk:
            conn.execute("UPDATE sessions SET heartbeat_at = ?, cli_pid = COALESCE(?, cli_pid) WHERE session_id = ?",
                         (ts, cli_pid, sid_fk))
        # Auto-resolve open listener_dead / stop_hook_giveup alerts now that this agent is listening again
        conn.execute(
            """
            UPDATE alerts
            SET resolved_at = ?
            WHERE resolved_at IS NULL AND agent = ? AND kind IN ('listener_dead', 'stop_hook_giveup')
            """,
            (ts, agent_key),
        )
        # Prune long-dead listener rows from crashed/SIGKILLed processes
        conn.execute("DELETE FROM listeners WHERE heartbeat_at < ?", (ts - 600.0,))
        return {
            "listener_id": listener_id,
            "agent": agent_key,
            "topics": canon_topics,
            "mode": mode,
            "host": host_val,
            "pid": pid_val,
            "heartbeat_at": ts,
        }

    def claim_listener(
        self,
        *,
        listener_id: str,
        agent: str,
        topics: list[str],
        mode: str = "direct",
        session_id: str | None = None,
        host: str | None = None,
        pid: int | None = None,
        require_session: bool = False,
        cli_pid: int | None = None,
    ) -> dict[str, Any]:
        """Become the listener of `agent` (like `register_listener`) unless a live listener already
        covers this one, in one write transaction so that two claims cannot both succeed.

        Returns `status`: `claimed` (registered; `narrower` lists the live listeners it supersedes),
        `queued` (a live listener `listener` covers it: this one now waits behind it, and calling
        again refreshes that and claims once it is gone), or `full` (a live listener covers it and
        another waiter is already queued: only one may wait). A claim that succeeds leaves the
        queue. `require_session` (a queued wait of a joined member): `gone` when that session is
        no longer active. `cli_pid`: as for `register_listener`."""
        agent_key, _ = validate_agent(agent)
        host_val = host or socket.gethostname()
        pid_val = pid if pid is not None else os.getpid()
        ts = now_ts()
        with self._tx(write=True) as conn:
            self._check_replaced(conn, session_id)
            if require_session:
                key, value = ("session_id", session_id) if session_id else ("agent", agent_key)
                row = conn.execute(
                    f"SELECT state FROM sessions WHERE {key} = ? ORDER BY heartbeat_at DESC LIMIT 1", (value,)
                ).fetchone()
                if row is None or row["state"] != "active":
                    return {"status": "gone"}
            live = self._live_listeners(conn, agent=agent_key)
            covering, narrower = classify_peer_listeners(
                live, listener_id=listener_id, session_id=session_id, mode=mode, topics=topics,
                allow_newer_covering=True,
            )
            if covering is None:
                res = self._register_listener(
                    conn, listener_id=listener_id, agent=agent, topics=topics, mode=mode,
                    session_id=session_id, host=host_val, pid=pid_val, cli_pid=cli_pid,
                )
                conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (listener_id,))
                return {"status": "claimed", "narrower": narrower, "listener_id": res["listener_id"]}
            conn.execute("DELETE FROM listener_waiters WHERE heartbeat_at < ?", (ts - self.config.listener_stale_s,))
            others = []
            for r in conn.execute(
                "SELECT * FROM listener_waiters WHERE agent = ? AND waiter_id != ?", (agent_key, listener_id)
            ).fetchall():
                if r["host"] == socket.gethostname() and not _pid_alive_local(r["pid"]):
                    conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (r["waiter_id"],))
                elif not session_id or r["session_id"] in (session_id, None, ""):
                    others.append(r)
            if others:
                return {"status": "full", "listener": covering}
            conn.execute(
                """
                INSERT INTO listener_waiters(waiter_id, session_id, agent, host, pid, queued_at, heartbeat_at)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(waiter_id) DO UPDATE SET heartbeat_at = excluded.heartbeat_at
                """,
                (listener_id, session_id or None, agent_key, host_val, pid_val, ts, ts),
            )
            return {"status": "queued", "listener": covering}

    def release_listener_waiter(self, waiter_id: str) -> dict[str, Any]:
        """Leave the queue behind a listener (a wait that ended, timed out or was stopped)."""
        with self._tx(write=True) as conn:
            cur = conn.execute("DELETE FROM listener_waiters WHERE waiter_id = ?", (waiter_id,))
            return {"removed": cur.rowcount > 0}

    def heartbeat_listener(self, listener_id: str) -> dict[str, Any]:
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT session_id, agent FROM listeners WHERE listener_id = ?", (listener_id,)
            ).fetchone()
            if not row:
                return {"ok": False}
            conn.execute(
                "UPDATE listeners SET heartbeat_at = ? WHERE listener_id = ?", (ts, listener_id)
            )
            if row["session_id"]:
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE session_id = ?",
                    (ts, row["session_id"]),
                )
            else:
                conn.execute(
                    "UPDATE sessions SET heartbeat_at = ? WHERE agent = ? AND state = 'active'",
                    (ts, row["agent"]),
                )
            return {"ok": True, "heartbeat_at": ts}

    def unregister_listener(self, listener_id: str) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            cur = conn.execute("DELETE FROM listeners WHERE listener_id = ?", (listener_id,))
            return {"removed": cur.rowcount > 0}

    def active_listeners(
        self,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        stale_s: float | None = None,
    ) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return self._live_listeners(conn, session_id=session_id, agent=agent, stale_s=stale_s)

    def _live_listeners(
        self,
        conn: sqlite3.Connection,
        *,
        session_id: str | None = None,
        agent: str | None = None,
        stale_s: float | None = None,
    ) -> list[dict[str, Any]]:
        cutoff = now_ts() - (stale_s if stale_s is not None else self.config.listener_stale_s)
        local_host = socket.gethostname()
        clauses = ["heartbeat_at >= ?"]
        params: list[Any] = [cutoff]
        if session_id:
            clauses.append("session_id = ?")
            params.append(session_id)
        if agent:
            clauses.append("agent = ?")
            params.append(validate_agent(agent)[0])
        rows = conn.execute(
            f"SELECT * FROM listeners WHERE {' AND '.join(clauses)} ORDER BY heartbeat_at DESC",
            params,
        ).fetchall()
        out: list[dict[str, Any]] = []
        for r in rows:
            d = dict(r)
            d["topics"] = json.loads(d["topics_json"] or "[]")
            # Verify PID locally if on same host
            if d["host"] == local_host and not _pid_alive_local(d["pid"]):
                continue
            out.append(d)
        return out

    def who(
        self,
        *,
        topic: str | None = None,
        name: str | None = None,
        since_s: float = 43200.0,
        stale_s: float | None = None,
        include_all: bool = False,
    ) -> list[dict[str, Any]]:
        ts = now_ts()
        stale_thresh = stale_s if stale_s is not None else self.config.who_stale_s
        min_ts = ts - since_s
        topic_slug = validate_topic(topic)[0] if topic else None
        name_key = validate_agent(name)[0] if name else None

        # One row represents each name. A listener can keep heartbeating an old
        # session after a restart. Rank active sessions by registration, using
        # insertion order for databases that predate joined_at. For a name with
        # only ended sessions retain the existing most-recent activity order.
        order = ("ORDER BY (state = 'active') DESC, "
                 "CASE WHEN state = 'active' THEN joined_at ELSE heartbeat_at END DESC, rowid DESC")
        with self._tx(write=False) as conn:
            if name_key:
                srows = conn.execute(f"SELECT * FROM sessions WHERE agent = ? {order}", (name_key,)).fetchall()
            else:
                srows = conn.execute(
                    f"SELECT * FROM sessions WHERE heartbeat_at >= ? OR state = 'active' {order}", (min_ts,)
                ).fetchall()
            lrows = conn.execute(
                "SELECT * FROM listeners WHERE heartbeat_at >= ?",
                (ts - self.config.listener_stale_s,),
            ).fetchall()
            # An agent whose queue job is queued or running is working, though it may be blocked in
            # `queue wait` with no heartbeat for as long as the job takes.
            on_job = {r[0] for r in conn.execute(
                "SELECT DISTINCT LOWER(who) FROM jobs WHERE state IN ('queued', 'running')").fetchall()}
            marked_quiet = {(r[0], r[1]) for r in conn.execute("SELECT topic, agent FROM quiet_members").fetchall()}
            limits = {(r[0], r[1]): int(r[2]) for r in conn.execute("SELECT topic, agent, wip_limit FROM wip_limits")}
            working = {(r[0], r[1]): int(r[2]) for r in conn.execute(
                f"SELECT topic, owner, COUNT(*) FROM tasks WHERE state IN ({','.join('?' for _ in WIP_STATES)}) "
                f"GROUP BY topic, owner", WIP_STATES)} if limits else {}

        local_host = socket.gethostname()
        live_listeners_by_agent: dict[str, list[dict[str, Any]]] = {}
        for lr in lrows:
            ld = dict(lr)
            if ld["host"] == local_host and not _pid_alive_local(ld["pid"]):
                continue
            ld["topics"] = json.loads(ld["topics_json"] or "[]")
            live_listeners_by_agent.setdefault(ld["agent"], []).append(ld)

        by_agent: dict[str, dict[str, Any]] = {}
        for sr in srows:
            sd = dict(sr)
            sd["topics"] = json.loads(sd["topics_json"] or "[]")
            if topic_slug and sd["topics"] and topic_slug not in sd["topics"]:
                continue
            ag = sd["agent"]
            if ag in by_agent:
                continue  # already selected the representative session
            listeners = [l for l in live_listeners_by_agent.get(ag, [])
                         if l["session_id"] in (None, sd["session_id"])]
            if topic_slug:
                listening = any(topic_slug in l["topics"] for l in listeners)
            else:
                listening = len(listeners) > 0
            age = max(0.0, ts - sd["heartbeat_at"])
            if sd["state"] in ("done", "retired"):
                eff_state = sd["state"]
            elif listening:
                eff_state = "listening"
            elif age <= stale_thresh or ag in on_job:
                eff_state = "alive"
            else:
                eff_state = "silent"

            is_sub = sd["parent_agent"] is not None or "." in ag
            if not name_key and not include_all:
                if eff_state in ("done", "retired"):
                    continue
                if is_sub and eff_state == "silent":
                    continue

            by_agent[ag] = {
                "agent": sd["agent_disp"],
                "agent_key": ag,
                "session_id": sd["session_id"],
                "parent": sd["parent_agent"],
                "proxy": bool(sd.get("proxy")),
                "cli": sd["cli"],
                "role": sd["role"],
                "host": sd["host"],
                "topics": sd["topics"],
                "state": eff_state,
                "listening": listening,
                "status": sd["status"],
                "status_at": sd.get("status_at"),
                "model": sd.get("model"),
                **level_fields(self.config.levels, sd),
                "age_s": round(age, 1),
                "heartbeat_at": sd["heartbeat_at"],
                "last_turn_at": sd["last_turn_at"],
                "wait_deliveries": int(sd.get("wait_deliveries") or 0),
                "cache_warm": (ts - sd["last_turn_at"]) <= self.config.cache_warm_s,
                "free": sum(load_free(sd.get("free_levels")).values()),
                "free_levels": load_free(sd.get("free_levels")),
                "free_at": sd.get("free_at"),
                "standby": sd.get("standby_at") is not None,
                "standby_by": sd.get("standby_by"),
                "transcript_path": sd.get("transcript_path"),
                "down": sd.get("down_cause"),
                "down_until": sd.get("down_until"),
                "down_at": sd.get("down_at"),
                "parent_session": sd.get("parent_session"),
            }

        # Include agents with a live listener (e.g. `dasteam watch` started before `msg join`)
        missing_listeners = {
            ag: llist for ag, llist in live_listeners_by_agent.items() if ag not in by_agent
        }
        if missing_listeners:
            with self._tx(write=False) as conn:
                for ag, llist in missing_listeners.items():
                    if name_key and ag != name_key:
                        continue
                    freshest = max(llist, key=lambda x: x["heartbeat_at"])
                    ltopics = list(freshest["topics"])
                    if topic_slug and topic_slug not in ltopics:
                        continue
                    disp_row = conn.execute(
                        """
                        SELECT recipient_disp AS disp, acked_at AS t FROM message_recipients
                        WHERE recipient = ? AND acked_at IS NOT NULL
                        UNION ALL
                        SELECT sender_disp AS disp, created_at AS t FROM messages
                        WHERE sender = ?
                        ORDER BY t DESC LIMIT 1
                        """,
                        (ag, ag),
                    ).fetchone()
                    disp = disp_row["disp"] if disp_row else ag
                    last_t = float(disp_row["t"]) if (disp_row and disp_row["t"]) else float(freshest["started_at"])
                    cli = "codex" if str(freshest["listener_id"]).startswith("codex-watch-") else "script"
                    age = max(0.0, ts - float(freshest["heartbeat_at"]))
                    by_agent[ag] = {
                        "agent": disp,
                        "agent_key": ag,
                        "parent": ag.split(".", 1)[0] if "." in ag else None,
                        "proxy": False,
                        "cli": cli,
                        "role": "member",  # a role comes with a session (`msg join`), not with a listener
                        "host": freshest["host"],
                        "topics": ltopics,
                        "state": "listening",
                        "listening": True,
                        "status": "(listener active)",
                        "status_at": None,
                        "model": None, "effort": None, "level": None, "model_label": None,
                        "age_s": round(age, 1),
                        "heartbeat_at": freshest["heartbeat_at"],
                        "last_turn_at": last_t,
                        "wait_deliveries": 0,
                        "cache_warm": (ts - last_t) <= self.config.cache_warm_s,
                        "free": 0,
                        "free_levels": {},
                        "free_at": None,
                        "standby": False,
                        "standby_by": None,
                        "transcript_path": None,
                        "down": None,
                        "down_until": None,
                        "down_at": None,
                        "parent_session": None,
                    }

        # Low-traffic (see `set_quiet`): an architect, or marked in this team (any of its teams).
        for r in by_agent.values():
            teams = [topic_slug] if topic_slug else r["topics"]
            r["quiet"] = (r["role"] == "architect" and not r["parent"]) or any((t, r["agent_key"]) in marked_quiet for t in teams)
            # Work-in-progress limits (see `set_wip_limit`): the count now and the limit, per team that has one.
            r["wip"] = [{"topic": t, "working": working.get((t, r["agent_key"]), 0), "limit": limits[(t, r["agent_key"])]}
                        for t in teams if (t, r["agent_key"]) in limits]

        # Freshest first, each member followed by its sub-agents.
        rows = sorted(by_agent.values(), key=lambda x: x["heartbeat_at"], reverse=True)
        tops = [r for r in rows if not r["parent"]]
        top_keys = {r["agent_key"] for r in tops}
        out: list[dict[str, Any]] = []
        for t in tops:
            out.append(t)
            out.extend(r for r in rows if r["parent"] == t["agent_key"])
        out.extend(r for r in rows if r["parent"] and r["parent"] not in top_keys)
        return out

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
        team it has joined (`send_team_message` reaches another team); `force` does not lift that."""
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

        stored_arts: list[dict[str, Any]] = list(attachments or [])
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
                f"sha256={art['sha256'][:12]}]"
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
            return {
                "messages": msgs,
                "passive_pending": remaining_passive,
                "cache_warm": res["cache_warm"],
            }

    def read_messages(self, ids: list[int]) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return self._hydrate_messages(conn, [int(i) for i in ids])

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
        them, each one line of 1 to OWNER_QUESTION_OPTION_LEN characters, distinct (case aside)."""
        opts = ["yes", "no"] if options is None else [" ".join(str(o).split()) for o in options]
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
    ) -> dict[str, Any]:
        """Ask the owner (the name in `[web] as`) a question in team `topic`: a message of kind
        `owner_question` to the owner, open until the owner answers it (`answer_owner_question`)
        or its asker withdraws it (`withdraw_owner_question`). `options` default to yes and no;
        an answer may also be free text. The text is what the owner reads on the dashboard: at
        most `inline_body_limit` bytes, never cut. Returns the question (`owner_questions`)."""
        named = self.config.web.get("as") if isinstance(self.config.web, dict) else None
        if not named:
            raise UsageError('no owner to ask: name one with [web] as = "<name>" in config.toml')
        owner = validate_agent(owner_name(named))
        if validate_agent(sender)[0] == owner[0]:
            raise UsageError("the owner does not ask itself")
        body = (text or "").strip()
        if not body:
            raise UsageError("the question is empty")
        if len(body.encode()) > self.config.inline_body_limit:
            raise UsageError(f"question too long (at most {self.config.inline_body_limit} bytes): the owner reads it "
                             f"on the dashboard; put the details in a file and name it")
        msg = self._send(
            topic=topic, sender=sender, to_list=[owner], cc_list=[], broadcast=False, kind="owner_question",
            subject="", body=body, priority="normal", reply_to=None, task_id=task_id, job_id=None, status=None,
            session_id=session_id, attachments=None, create_topic=False, joined_only=True,
            question_options=self._question_options(options),
        )
        return self._owner_question(int(msg["id"]))

    def answer_owner_question(self, *, question_id: int, by: str, choice: str, text: str = "") -> dict[str, Any]:
        """The owner `by` answers open question `question_id` with one of its options (`choice`,
        case aside) and an optional text, which closes it. The answer is mailed to the asker (as
        `route_recipients` routes it: a sub-agent that is gone, to its parent) as kind `decision`,
        a reply to the question, in the transaction that closes it. Text alone is no answer: it is
        a follow-up (`follow_up_owner_question`). Raises NotFound for no such question, Conflict
        when it is no longer open. Returns the question."""
        q = self._owner_question(question_id)
        by_disp = self._check_owner(q, by, "answers")
        match = [o for o in q["options"] if o.lower() == " ".join((choice or "").split()).lower()]
        if not (choice or "").strip():
            raise UsageError(f"answer with an option ({', '.join(q['options'])}); text alone is a follow-up")
        if not match:
            raise UsageError(f"{choice!r} is not an option of question #{question_id} ({', '.join(q['options'])})")
        picked, note = match[0], (text or "").strip()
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
        note = (text or "").strip()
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
        """Close the dashboard question and ask its original asker to discuss it in its CLI.

        The notification is durable and is committed in the same transaction as the close.
        A departed sub-agent or retired member is represented by a parent or manager.
        """
        q = self._owner_question(question_id)
        by_disp = self._check_owner(q, by, "discusses")
        note = (text or "").strip()
        self._send(
            topic=q["topic"], sender=by_disp, to_list=self._discussion_route(q), cc_list=[],
            broadcast=False, kind="question", subject=f"Discuss question #{question_id} in your CLI",
            body=(f"The owner chose Discuss for question #{question_id} from {q['asker']}. "
                  f"Read the original with `msg read {question_id}` and the exchange with `msg thread {question_id}`. "
                  "Present the question and its options to the owner in your CLI's interactive discussion dialog. "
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
        note = (text or "").strip()
        if not note:
            raise UsageError(f'a reply needs its text: msg ask-owner --reply {question_id} "<text>"')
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
        """The asker of open question `question_id`, or its parent, withdraws it (e.g. answered in
        chat): a passive reply (priority fyi) to the owner, whose body is `reason`, closes it in the
        same transaction. Raises NotFound for no such question, Conflict when it is no longer open.
        Returns the question."""
        q = self._owner_question(question_id)
        by_disp = self._check_asker(q, by, "withdraws")
        why = (reason or "").strip()
        if not why:
            raise UsageError(f'say why: msg ask-owner --withdraw {question_id} "<reason>"')
        self._send(
            topic=q["topic"], sender=by_disp, to_list=[validate_agent(q["owner"])], cc_list=[], broadcast=False,
            kind="withdrawn", subject=f"Withdrawn #{question_id}: {why}", body=why, priority="fyi",
            reply_to=question_id, task_id=None, job_id=None, status=None, session_id=session_id, attachments=None,
            create_topic=False,
            question_change={"id": question_id, "state": "withdrawn", "closes": True, "choice": None, "by": by_disp},
        )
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
        ids: list[int] | None = None,
        limit: int = 200,
    ) -> list[dict[str, Any]]:
        """Owner questions, oldest first: in `state` (`open`: waiting on the owner or the agent;
        or one of OWNER_QUESTION_STATES; `all`), of teams `topics`, asked of `to`, with ids `ids`.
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
        if ids is not None:
            if not ids:
                return []
            where.append(f"q.message_id IN ({','.join('?' for _ in ids)})")
            params += [int(i) for i in ids]
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT q.message_id, q.options, q.state, q.choice, q.closed_by, q.closed_at, q.reply_id, m.topic, "
                "m.sender, m.sender_disp, m.subject, m.body, m.task_id, m.created_at, rep.body AS reply_body, "
                "(SELECT r.recipient_disp FROM message_recipients r WHERE r.message_id = m.id AND r.delivery = 'to' "
                " ORDER BY r.rowid LIMIT 1) AS owner "
                "FROM owner_questions q JOIN messages m ON m.id = q.message_id "
                "LEFT JOIN messages rep ON rep.id = q.reply_id"
                + (" WHERE " + " AND ".join(where) if where else "")
                + " ORDER BY m.created_at, q.message_id LIMIT ?",
                (*params, max(1, int(limit))),
            ).fetchall()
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

    # ------------------------------------------------------------------
    # Tasks / Handoffs
    # ------------------------------------------------------------------

    @staticmethod
    def _task_event(conn: sqlite3.Connection, task_id: int, actor: str, change: str) -> None:
        conn.execute(
            "INSERT INTO task_events(task_id, at, actor, change) VALUES (?, ?, ?, ?)",
            (int(task_id), now_ts(), actor or "?", flatten_one_line(change, 300)),
        )

    @staticmethod
    def _task_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["brief"] = json.loads(d["brief"]) if d.get("brief") else {}
        return d

    @staticmethod
    def _task_tag(task: dict[str, Any]) -> str:
        """The subject prefix of mail about a task: `[task #4 bug high]`."""
        kind = "" if task["kind"] == "task" else f"{task['kind']} "
        return f"[task #{task['id']} {kind}{task['priority']}]"

    def _task_level(self, conn: sqlite3.Connection, level: Any, actor_key: str, topic_slug: str) -> int | None:
        """A task's level (`L6`, or None for any), which only a manager or architect of its team sets."""
        if level is None or level == "":
            return None
        lv = self.config.levels.parse_level(f"L{level}" if isinstance(level, int) else str(level))
        row = self._joined(conn, actor_key, topic_slug)
        if not row or row["role"] not in STAFFING_ROLES:
            raise UsageError(f"only a manager or architect of {topic_slug} sets a task's level")
        return lv

    def _insert_task(
        self, conn: sqlite3.Connection, *, slug: str, title: str, owner: tuple[str, str], assigner: tuple[str, str],
        priority: str, ack_due: float | None, summary: str, kind: str, pr: str | None, ts: float,
        brief: dict[str, str] | None = None, level: int | None = None,
    ) -> int:
        """Insert a task (state `assigned`, or `backlog` without an owner) with its creation event; its
        title and summary as `task_text` gives them."""
        (owner_key, owner_disp), (assigner_key, assigner_disp) = owner, assigner
        cur = conn.execute(
            """
            INSERT INTO tasks(
                topic, title, owner, owner_disp, assigner, assigner_disp,
                priority, state, ack_due_at, summary, created_at, updated_at, kind, pr, brief, level
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                slug, title, owner_key, owner_disp, assigner_key, assigner_disp,
                priority, "assigned" if owner_key else "backlog", ack_due, summary, ts, ts, kind,
                pr or None, json.dumps(brief) if brief else None, level,
            ),
        )
        task_id = int(cur.lastrowid)
        self._task_event(
            conn, task_id, assigner_disp,
            f"created ({kind}, {priority}" + (f", L{level}" if level is not None else "") + ")"
            + (f", assigned to {owner_disp}" if owner_key else ", backlog") + (f", PR {pr}" if pr else ""),
        )
        if owner_key and owner_key != assigner_key:
            self._reset_capacity(conn, owner_key, ts)
        return task_id

    def _notify_owner(self, task: dict[str, Any], sender_disp: str) -> int:
        """Mail a task to its new owner; the mail's `msg ack` accepts the task."""
        prio = task["priority"]
        kind = "" if task["kind"] == "task" else f"{task['kind']} "
        msg = self.record_message(
            topic=task["topic"],
            sender=sender_disp,
            to=[task["owner_disp"]],
            kind="task",
            priority="urgent" if prio == "high" else "normal",
            subject=f"{self._task_tag(task)} {task['title']}",
            body=(
                f"Assigned {kind}task #{task['id']} ({prio}): {task['title']}\n"
                + (f"{task['summary']}\n" if task["summary"] else "")
                + (f"PR: {task['pr']}\n" if task.get("pr") else "")
                + "".join(f"{k}: {v}\n" for k, v in (task.get("brief") or {}).items() if v)
                + "Accept with: msg ack <msg-id> (non-waking)"
            ),
            task_id=task["id"],
        )
        return int(msg["id"])

    def add_task(
        self,
        *,
        topic: str,
        title: str,
        owner: str | None,
        assigner: str,
        priority: str = "medium",
        ack_minutes: float | None = 10.0,
        summary: str = "",
        notify: bool = True,
        kind: str = "task",
        pr: str | None = None,
        brief: dict[str, Any] | None = None,
        level: Any = None,
    ) -> dict[str, Any]:
        """A task for `owner`, or without one a backlog item (state `backlog`, no ACK deadline).
        `brief`: what the owner must know to start (`util.BRIEF_FIELDS`); `level` (`L6`): the least
        level of a free slot that can take it, set by a manager or architect of the team."""
        title, summary, brief = task_text("title", title), task_text("summary", summary), clean_brief(brief)
        slug, _ = validate_topic(topic)
        owner_key, owner_disp = validate_agent(owner) if owner else ("", "")
        assigner_key, assigner_disp = validate_agent(assigner)
        prio = (priority or "medium").lower()
        if prio not in VALID_QUEUE_PRIOS:
            raise UsageError(f"invalid task priority {priority!r} (expected high|medium|low)")
        kind = (kind or "task").lower()
        if kind not in VALID_TASK_KINDS:
            raise UsageError(f"invalid task kind {kind!r} (expected {'|'.join(VALID_TASK_KINDS)})")
        ts = now_ts()
        # A sub-agent gets its task from its brief (`msg brief`) when it starts: no mail to a
        # member who has not joined yet, and no deadline to accept it.
        if "." in owner_key:
            ack_minutes, notify = None, False
        ack_due = (ts + ack_minutes * 60.0) if (owner_key and ack_minutes and ack_minutes > 0) else None
        with self._tx(write=True) as conn:
            if not conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone():
                raise UsageError(f"topic {slug!r} does not exist")
            lv = self._task_level(conn, level, assigner_key, slug)
            task_id = self._insert_task(
                conn, slug=slug, title=title, owner=(owner_key, owner_disp), assigner=(assigner_key, assigner_disp),
                priority=prio, ack_due=ack_due, summary=summary, kind=kind, pr=pr, ts=ts, brief=brief, level=lv,
            )
            task = self._task_dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (task_id,)).fetchone())
            over = self._over_limit(conn, slug, owner_key) if owner_key else None
            task["over_limit"] = [over] if over else []

        if notify and owner_key and owner_key != assigner_key:
            task["message_id"] = self._notify_owner(task, assigner_disp)
        return task

    def update_task(
        self,
        *,
        task_id: int,
        state: str | None = None,
        owner: str | None = None,
        summary: str | None = None,
        kind: str | None = None,
        priority: str | None = None,
        title: str | None = None,
        pr: str | None = None,
        actor: str | None = None,
        ack_minutes: float | None = 10.0,
        notify: bool = True,
        brief: dict[str, Any] | None = None,
        level: Any = None,
    ) -> dict[str, Any]:
        """Change a task and record it. Giving a backlog task an owner assigns it: the ACK
        deadline starts and the owner is mailed. `pr=""` removes the PR link. `brief` sets the
        given brief fields (an empty value removes one). `level` (`L6`): see `add_task`."""
        brief = clean_brief(brief)
        title = task_text("title", title) if title is not None else None
        summary = task_text("summary", summary) if summary is not None else None
        ts = now_ts()
        actor_disp = validate_agent(actor)[1] if actor else "?"
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
            if not row:
                raise UsageError(f"task #{task_id} not found")
            old = dict(row)
            new: dict[str, Any] = {}
            changes: list[str] = []
            if owner is not None:
                ok, od = validate_agent(owner)
                if ok != old["owner"]:
                    new.update(owner=ok, owner_disp=od)
                    changes.append(f"owner {old['owner_disp'] or '-'} -> {od}")
                    if old["state"] == "backlog" and state is None:
                        state = "assigned"
            if state is not None:
                st = state.strip().lower()
                if st not in VALID_TASK_STATES:
                    raise UsageError(f"invalid task state {state!r}")
                if st != "backlog" and not (new.get("owner") or old["owner"]):
                    raise UsageError(f"task #{task_id} has no owner: assign it with --owner")
                if st != old["state"]:
                    new["state"] = st
                    changes.append(f"state {old['state']} -> {st}")
                    if st == "assigned":
                        new["ack_due_at"] = (ts + ack_minutes * 60.0) if ack_minutes and ack_minutes > 0 else None
            if level is not None:
                lv = self._task_level(conn, level, validate_agent(actor)[0] if actor else "", old["topic"])
                if lv != old["level"]:
                    new["level"] = lv
                    changes.append(f"level {'L' + str(old['level']) if old['level'] is not None else '-'} -> L{lv}")
            if kind is not None:
                k = kind.strip().lower()
                if k not in VALID_TASK_KINDS:
                    raise UsageError(f"invalid task kind {kind!r} (expected {'|'.join(VALID_TASK_KINDS)})")
                if k != old["kind"]:
                    new["kind"] = k
                    changes.append(f"kind {old['kind']} -> {k}")
            if priority is not None:
                pv = priority.strip().lower()
                if pv not in VALID_QUEUE_PRIOS:
                    raise UsageError(f"invalid task priority {priority!r} (expected high|medium|low)")
                if pv != old["priority"]:
                    new["priority"] = pv
                    changes.append(f"priority {old['priority']} -> {pv}")
            if title is not None and title != old["title"]:
                new["title"] = title
                changes.append("title changed")
            if pr is not None and (pr or None) != old["pr"]:
                new["pr"] = pr or None
                changes.append(f"PR {pr}" if pr else "PR link removed")
            if summary is not None and summary != old["summary"]:
                new["summary"] = summary
                changes.append("summary: " + new["summary"])
            if brief:
                was = json.loads(old["brief"]) if old.get("brief") else {}
                now = {k: v for k, v in {**was, **brief}.items() if v}
                if now != was:
                    new["brief"] = json.dumps(now) if now else None
                    changes.append("brief: " + ", ".join(k for k in brief if brief[k] != was.get(k, "")))
            if new:
                new["updated_at"] = ts
                conn.execute(
                    f"UPDATE tasks SET {', '.join(f'{k} = ?' for k in new)} WHERE id = ?",
                    [*new.values(), int(task_id)],
                )
                self._task_event(conn, int(task_id), actor_disp, "; ".join(changes))
                if actor:
                    conn.execute(
                        "UPDATE sessions SET wait_deliveries = 0 WHERE agent = ? AND state = 'active'",
                        (validate_agent(actor)[0],),
                    )
            if new.get("state", old["state"]) != "assigned":
                conn.execute(
                    "UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                    (ts, f"ack_overdue:task:{int(task_id)}"),
                )
            task = self._task_dict(conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone())
            actor_key = validate_agent(actor)[0] if actor else None
            if "owner" in new and task["state"] == "assigned" and new["owner"] != actor_key:
                self._reset_capacity(conn, new["owner"], ts)
            over = (self._over_limit(conn, task["topic"], new["owner"])
                    if "owner" in new and task["state"] in ASSIGNED_WIP_STATES else None)
            task["over_limit"] = [over] if over else []
        # Mail an owner who has just been given the task, unless they took it themselves.
        if notify and "owner" in new and task["state"] == "assigned" and new["owner"] != actor_key:
            task["message_id"] = self._notify_owner(task, actor_disp if actor else task["assigner_disp"])
        return task

    def get_task(self, *, task_id: int) -> dict[str, Any]:
        """A task with its history (`events`, oldest first)."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM tasks WHERE id = ?", (int(task_id),)).fetchone()
            if not row:
                raise UsageError(f"task #{task_id} not found")
            task = self._task_dict(row)
            task["events"] = [
                dict(r) for r in conn.execute(
                    "SELECT at, actor, change FROM task_events WHERE task_id = ? ORDER BY id", (int(task_id),)
                ).fetchall()
            ]
            return task

    def close_tasks_for_pr(self, *, pr: str, actor: str, note: str) -> list[int]:
        """Mark the open tasks linked to `pr` done (its merge); returns their ids."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            ids = [
                int(r["id"]) for r in conn.execute(
                    "SELECT id FROM tasks WHERE pr = ? AND state NOT IN ('done', 'cancelled')", (pr,)
                ).fetchall()
            ]
            for tid in ids:
                conn.execute("UPDATE tasks SET state = 'done', updated_at = ? WHERE id = ?", (ts, tid))
                conn.execute(
                    "UPDATE alerts SET resolved_at = ? WHERE resolved_at IS NULL AND dedup_key = ?",
                    (ts, f"ack_overdue:task:{tid}"),
                )
                self._task_event(conn, tid, actor, note)
            return ids

    def list_tasks(
        self,
        *,
        topic: str | None = None,
        owner: str | None = None,
        assigner: str | None = None,
        states: list[str] | None = None,
        kind: str | None = None,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if topic:
            clauses.append("topic = ?")
            params.append(validate_topic(topic)[0])
        if owner:
            clauses.append("owner = ?")
            params.append(validate_agent(owner)[0])
        if assigner:
            clauses.append("assigner = ?")
            params.append(validate_agent(assigner)[0])
        if kind:
            clauses.append("kind = ?")
            params.append(kind.strip().lower())
        if states:
            expanded: list[str] = []
            for st in states:
                if st == "open":
                    expanded.extend(OPEN_TASK_STATES)
                elif st == "unacked":
                    expanded.append("assigned")
                else:
                    expanded.append(st)
            clauses.append(f"state IN ({','.join('?' for _ in expanded)})")
            params.extend(expanded)
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM tasks {where} ORDER BY CASE priority WHEN 'high' THEN 0 WHEN 'medium' THEN 1 ELSE 2 END, id ASC",
                params,
            ).fetchall()
            return [self._task_dict(r) for r in rows]

    def overdue_tasks(self) -> list[dict[str, Any]]:
        ts = now_ts()
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM tasks WHERE state = 'assigned' AND ack_due_at IS NOT NULL AND ack_due_at < ?",
                (ts,),
            ).fetchall()
            return [dict(r) for r in rows]

    # ------------------------------------------------------------------
    # Stop-Hook State & Alerts
    # ------------------------------------------------------------------

    def get_stop_hook_state(self, session_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as conn:
            return _row_dict(
                conn.execute("SELECT * FROM stop_hook_state WHERE session_id = ?", (session_id,)).fetchone()
            )

    def set_stop_hook_state(
        self, session_id: str, blocks: int, prev_unread: int, prev_listener: int,
        gave_up_ids: list[int] | None = None,
    ) -> None:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO stop_hook_state(session_id, blocks, prev_unread, prev_listener, updated_at, gave_up_ids)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(session_id) DO UPDATE SET
                    blocks = excluded.blocks,
                    prev_unread = excluded.prev_unread,
                    prev_listener = excluded.prev_listener,
                    updated_at = excluded.updated_at,
                    gave_up_ids = excluded.gave_up_ids
                """,
                (session_id, blocks, prev_unread, prev_listener, ts, json.dumps(gave_up_ids) if gave_up_ids else None),
            )

    def clear_stop_hook_state(self, session_id: str) -> None:
        with self._tx(write=True) as conn:
            conn.execute("DELETE FROM stop_hook_state WHERE session_id = ?", (session_id,))

    def create_alert(
        self,
        *,
        kind: str,
        detail: str,
        topic: str | None = None,
        agent: str | None = None,
        dedup_key: str | None = None,
        owner: str | None = None,
        items: list[str] | None = None,
        teams: list[str] | None = None,
        managers: bool = False,
        fallback_manager: str | None = None,
        fallback_topic: str | None = None,
        mail_priority: str = "urgent",
        mail_detail: str | None = None,
    ) -> dict[str, Any]:
        """Record an alert unless one with `dedup_key` is open, and mail a new alert immediately.

        `owner`: the member who answers for it first (display name); escalation goes to the team's
        managers. `teams` preserves every team's route when the alert is filed under the first;
        `AlertRouter` applies the per-kind recipient controls in docs/monitor.md. `items`: what the
        alert is about (say, scratch trees); while one with the key is open, an alert that adds
        items to those it covered replaces it (and alerts again, even after a dismissal), and one
        with the same or fewer items is the open one.
        """
        ts = now_ts()
        with self._tx(write=True) as conn:
            alert: dict[str, Any] | None = None
            if dedup_key:
                existing = conn.execute(
                    "SELECT * FROM alerts WHERE dedup_key = ? AND resolved_at IS NULL",
                    (dedup_key,),
                ).fetchone()
                if existing:
                    alert = self._alert_dict(existing)
                    if items is None or set(items) <= set(alert["items"] or []):
                        alert["deduplicated"] = True
                    else:
                        conn.execute("UPDATE alerts SET resolved_at = ? WHERE id = ?", (ts, alert["id"]))
                        alert = None
            if alert is None:
                cur = conn.execute(
                    "INSERT INTO alerts(topic, agent, kind, dedup_key, detail, created_at, owner, items) "
                    "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                    (topic, agent, kind, dedup_key, flatten_one_line(detail, 500), ts, owner,
                     json.dumps(sorted(set(items))) if items is not None else None),
                )
                alert = self._alert_dict(
                    conn.execute("SELECT * FROM alerts WHERE id = ?", (cur.lastrowid,)).fetchone()
                )
                alert["deduplicated"] = False
        if not alert["deduplicated"]:
            route_teams = list(dict.fromkeys(team for team in (teams or ([topic] if topic else [])) if team))
            AlertRouter(self, manager=fallback_manager, topic=fallback_topic).notify(
                kind,
                mail_detail or detail,
                route_teams,
                owner=owner,
                managers=managers,
                agent=agent,
                priority=mail_priority,
            )
        return alert

    @staticmethod
    def _alert_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["items"] = json.loads(d["items"]) if d.get("items") else None
        return d

    # ------------------------------------------------------------------
    # GitHub pull request watches
    # ------------------------------------------------------------------

    @staticmethod
    def _watch_dict(row: sqlite3.Row) -> dict[str, Any]:
        d = dict(row)
        d["snapshot"] = json.loads(d.pop("snapshot_json")) if d.get("snapshot_json") else None
        d["etags"] = json.loads(d.pop("etags_json") or "{}")
        return d

    @staticmethod
    def _watch_table(kind: str) -> str:
        if kind == "pr":
            return "pr_watches"
        if kind == "run":
            return "run_watches"
        raise UsageError(f"unknown GitHub watch kind {kind!r}")

    def add_github_watch(self, *, kind: str = "pr", repo: str, number: int, agent: str, topic: str) -> dict[str, Any]:
        """Watch `repo#number` for `agent`, mailing it in `topic`. Re-adding keeps what was seen."""
        table = self._watch_table(kind)
        agent_key, agent_disp = validate_agent(agent)
        slug, _ = validate_topic(topic)
        repo_key = validate_repo(repo)
        if int(number) <= 0:
            raise UsageError(f"invalid GitHub watch number {number!r}")
        with self._tx(write=True) as conn:
            if not conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone():
                raise UsageError(f"unknown topic {topic!r}")
            conn.execute(
                f"""
                INSERT INTO {table}(repo, number, agent, agent_disp, topic, created_at)
                VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(repo, number, agent) DO UPDATE SET
                    agent_disp = excluded.agent_disp, topic = excluded.topic
                """,
                (repo_key, int(number), agent_key, agent_disp, slug, now_ts()),
            )
            row = conn.execute(
                f"SELECT * FROM {table} WHERE repo = ? AND number = ? AND agent = ?",
                (repo_key, int(number), agent_key),
            ).fetchone()
            return self._watch_dict(row)

    def remove_github_watch(self, *, kind: str = "pr", repo: str, number: int, agent: str | None = None) -> int:
        """Stop watching `repo#number` for `agent`, or for everyone without one; returns the count."""
        table = self._watch_table(kind)
        repo_key = validate_repo(repo)
        sql, params = f"DELETE FROM {table} WHERE repo = ? AND number = ?", [repo_key, int(number)]
        if agent:
            sql += " AND agent = ?"
            params.append(validate_agent(agent)[0])
        with self._tx(write=True) as conn:
            return conn.execute(sql, params).rowcount

    def list_github_watches(self, *, kind: str = "pr", agent: str | None = None) -> list[dict[str, Any]]:
        table = self._watch_table(kind)
        sql, params = f"SELECT * FROM {table}", []
        if agent:
            sql += " WHERE agent = ?"
            params.append(validate_agent(agent)[0])
        with self._tx(write=False) as conn:
            rows = conn.execute(sql + " ORDER BY repo, number, agent", params).fetchall()
            return [self._watch_dict(r) for r in rows]

    def claim_github_watches(self, *, kind: str = "pr", interval_s: float, limit: int = 100) -> list[dict[str, Any]]:
        """Every watch of each pull request (or run) that has a watch not polled for
        `interval_s`, up to `limit` pull requests, marked polled now in the same transaction, so
        concurrent monitors never poll the same watch twice in one interval and the watches of
        one pull request are polled together (one read serves them all)."""
        table = self._watch_table(kind)
        ts = now_ts()
        with self._tx(write=True) as conn:
            due = conn.execute(
                f"SELECT repo, number, MIN(polled_at) AS since FROM {table} WHERE polled_at <= ? "
                "GROUP BY repo, number ORDER BY since LIMIT ?",
                (ts - float(interval_s), int(limit)),
            ).fetchall()
            rows = [r for d in due for r in conn.execute(
                f"SELECT * FROM {table} WHERE repo = ? AND number = ? ORDER BY id", (d["repo"], d["number"])
            ).fetchall()]
            conn.executemany(
                f"UPDATE {table} SET polled_at = ? WHERE id = ?", [(ts, r["id"]) for r in rows]
            )
            return [self._watch_dict(r) for r in rows]

    def save_github_watch(self, *, kind: str = "pr", watch_id: int, snapshot: dict[str, Any], etags: dict[str, str]) -> bool:
        """Record what a poll saw; False if the watch was removed meanwhile."""
        table = self._watch_table(kind)
        with self._tx(write=True) as conn:
            cur = conn.execute(
                f"UPDATE {table} SET snapshot_json = ?, etags_json = ? WHERE id = ?",
                (json.dumps(snapshot, sort_keys=True), json.dumps(etags, sort_keys=True), int(watch_id)),
            )
            return cur.rowcount > 0

    def delete_github_watch(self, *, kind: str = "pr", watch_id: int) -> bool:
        table = self._watch_table(kind)
        with self._tx(write=True) as conn:
            return conn.execute(f"DELETE FROM {table} WHERE id = ?", (int(watch_id),)).rowcount > 0

    # Preserve the PR-only RPCs used by existing clients.
    add_pr_watch = add_github_watch
    remove_pr_watch = remove_github_watch
    list_pr_watches = list_github_watches
    claim_pr_watches = claim_github_watches
    save_pr_watch = save_github_watch
    delete_pr_watch = delete_github_watch

    def report_service(self, *, name: str, data: dict[str, Any], fresh_s: float) -> None:
        """Record a background service's state, current for `fresh_s`; drops reports a day stale."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO service_status(name, data_json, updated_at, fresh_until) VALUES (?, ?, ?, ?)
                ON CONFLICT(name) DO UPDATE SET
                    data_json = excluded.data_json, updated_at = excluded.updated_at,
                    fresh_until = excluded.fresh_until
                """,
                (name, json.dumps(data, sort_keys=True), ts, ts + float(fresh_s)),
            )
            conn.execute("DELETE FROM service_status WHERE fresh_until < ?", (ts - 86400.0,))

    def current_services(self, *, prefix: str) -> list[dict[str, Any]]:
        """The services under `prefix` whose report is still current, freshest first."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM service_status WHERE name LIKE ? AND fresh_until >= ? ORDER BY updated_at DESC",
                (prefix.replace("%", "") + "%", now_ts()),
            ).fetchall()
        out = []
        for r in rows:
            d = json.loads(r["data_json"])
            d.update(name=r["name"], updated_at=r["updated_at"])
            out.append(d)
        return out

    def list_alerts(
        self,
        *,
        open_only: bool = True,
        limit: int = 50,
        topics: list[str] | None = None,
        include_dismissed: bool = True,
    ) -> list[dict[str, Any]]:
        """Newest alerts first. With `topics`, those teams' alerts and the machine-wide ones (no topic).
        Without `include_dismissed`, leave out the open alerts a person has dismissed."""
        conds: list[str] = []
        params: list[Any] = []
        if open_only:
            conds.append("resolved_at IS NULL")
        if not include_dismissed:
            conds.append("dismissed_at IS NULL")
        if topics:
            slugs = [validate_topic(t)[0] for t in topics]
            conds.append(f"(topic IS NULL OR topic IN ({','.join('?' * len(slugs))}))")
            params.extend(slugs)
        where = f"WHERE {' AND '.join(conds)}" if conds else ""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                f"SELECT * FROM alerts {where} ORDER BY created_at DESC LIMIT ?", (*params, int(limit))
            ).fetchall()
            return [self._alert_dict(r) for r in rows]

    def resolve_alert(self, alert_id: int) -> dict[str, Any]:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute("UPDATE alerts SET resolved_at = ? WHERE id = ?", (ts, int(alert_id)))
            return {"resolved": True, "id": int(alert_id)}

    def dismiss_alert(self, alert_id: int) -> dict[str, Any]:
        """A person clears an alert. One with a dedup key stays open but hidden, so that it is not
        raised again while its condition holds; its creator resolves it once the condition clears,
        and a later recurrence (a new key or a resolved one) alerts again. One without a key only
        reports an event, so it resolves now."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                "UPDATE alerts SET dismissed_at = COALESCE(dismissed_at, ?), "
                "resolved_at = CASE WHEN dedup_key IS NULL THEN COALESCE(resolved_at, ?) ELSE resolved_at END "
                "WHERE id = ?",
                (ts, ts, int(alert_id)),
            )
            return {"dismissed": True, "id": int(alert_id)}

    def claim_alert_escalation(self, alert_id: int, escalations: int) -> bool:
        """Count one more escalation of an open, undismissed alert that has had `escalations`
        so far. False when it resolved, was dismissed or another monitor escalated it first."""
        with self._tx(write=True) as conn:
            cur = conn.execute(
                "UPDATE alerts SET escalations = escalations + 1, escalated_at = ? "
                "WHERE id = ? AND escalations = ? AND resolved_at IS NULL AND dismissed_at IS NULL",
                (now_ts(), int(alert_id), int(escalations)),
            )
            return cur.rowcount == 1

    # ------------------------------------------------------------------
    # Queue Tables
    # ------------------------------------------------------------------

    def submit_job(
        self,
        *,
        queue_name: str,
        who: str,
        team: str,
        prio: str,
        manifest: dict[str, Any],
        label: str | None = None,
        job_id: str | None = None,
        submitted: dict[str, Any] | None = None,
        notify_to: str | None = None,
        notify_topic: str | None = None,
        notify_on: str = "terminal",
        approval: str | None = None,
        approved_by: str | None = None,
        busy_admission: str | None = None,
    ) -> dict[str, Any]:
        """Queue a job. `submitted` is the manifest as submitted, before validation (`jobs.submitted`,
        kept for audit; `get_job` does not return it). `approval` is `pending` while its exclusive shards or its `high` class
        await an architect (`approve_job`), `approved` once granted, None when nothing needs approval.
        `busy_admission` is `admitted` for a job admitted while the queue was busy only because it
        asks for high: it starts nothing until approved.

        The store assigns the job id (`_job_id_candidates`) in the transaction of the insert: the
        first candidate no stored job has, so two jobs submitted in the same second never share one.
        An explicit `job_id` (tests) is taken as given and refused when a stored job has it. The
        label defaults to the id. Returns the stored job, its id included."""
        if approval not in (None, "pending", "approved"):
            raise UsageError(f"invalid approval {approval!r}")
        if busy_admission not in (None, "admitted") or (busy_admission and approval != "pending"):
            raise UsageError(f"invalid busy admission {busy_admission!r} (only for a job awaiting approval)")
        ts = now_ts()
        manifest_json = json.dumps(manifest)
        submitted_json = None if submitted is None else json.dumps(submitted, default=str)
        with self._tx(write=True) as conn:
            for candidate in ([job_id] if job_id is not None else _job_id_candidates(ts)):
                inserted = conn.execute(
                    """
                    INSERT INTO jobs(
                        id, queue_name, who, team, prio, label, state, manifest, submitted,
                        notify_to, notify_topic, notify_on, approval, approved_by, busy_admission, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO NOTHING
                    """,
                    (
                        candidate,
                        queue_name,
                        who,
                        team,
                        prio,
                        flatten_one_line(label or candidate),
                        manifest_json,
                        submitted_json,
                        notify_to,
                        notify_topic,
                        notify_on,
                        approval,
                        approved_by,
                        busy_admission,
                        ts,
                    ),
                ).rowcount
                if inserted:
                    job_id = candidate
                    break
            else:
                if job_id is not None:
                    raise UsageError(f"job id {job_id!r} is taken")
                raise StoreBusy(f"every job id of the second {_job_id_stamp(ts)} is taken: submit again")
            for sh in manifest.get("shards", []):
                st = "ready" if not sh.get("after") else "pending"
                conn.execute(
                    """
                    INSERT INTO shards(job_id, shard_id, state, ready_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (job_id, sh["id"], st, ts if st == "ready" else None),
                )
        return self.get_job(job_id) or {}

    def approve_job(self, *, job_id: str, by: str, approve: bool = True, cancel: bool = True,
                    refuse_busy: bool = False) -> dict[str, Any]:
        """Decide a job awaiting approval: approved, its exclusive shards may run and a `high` job
        runs as high; denied (`approve=False`), it is cancelled, unless `cancel` is False (a `high`
        job without exclusive shards keeps running as `medium`). `refuse_busy` (a denial of a job
        admitted while the queue was busy, while it still is) cancels it as refused by a busy queue
        (`busy_admission = refused`). Returns the job; a job not awaiting approval is a usage error."""
        _, by_disp = validate_agent(by)
        if refuse_busy and approve:
            raise UsageError("refuse_busy: only for a denial")
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT approval, state, busy_admission FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                raise UsageError(f"job {job_id!r} not found")
            if row["approval"] != "pending" or row["state"] not in ("queued", "running"):
                raise UsageError(f"job {job_id} is not awaiting approval")
            if refuse_busy and row["busy_admission"] != "admitted":
                raise UsageError(f"job {job_id} was not admitted while the queue was busy")
            conn.execute(
                "UPDATE jobs SET approval = ?, approved_by = ?, cancel_requested = ?, busy_admission = ? WHERE id = ?",
                ("approved" if approve else "denied", by_disp, 0 if approve or not (cancel or refuse_busy) else 1,
                 "refused" if refuse_busy else row["busy_admission"], job_id),
            )
        return self.get_job(job_id) or {}

    def team_architects(self, *, topic: str) -> list[str]:
        """The architects of team `topic` who have not left or retired (display names)."""
        return [r["agent"] for r in self.who(topic=topic, include_all=False)
                if r.get("role") == "architect" and not r.get("parent") and r["state"] not in ("done", "retired")]

    def queue_project(self, *, queue_name: str, project: str) -> str | None:
        """Create `project`'s bare repository under the queue's `git_root` on this host, the
        coordinator's, unless it exists (`source.ensure_bare`): a submitter only pushes into it.
        Returns why it could not, or None."""
        git_root = self.config.queue_config(queue_name).git_root
        if not git_root:
            return f"queue {queue_name} has no git_root"
        if not re.fullmatch(r"[0-9a-f]{16}", project):
            return f"{project!r} is no project name"
        try:
            source.ensure_bare(source.bare_path(git_root, project))
        except (source.GitError, OSError) as e:
            return str(e)
        return None

    def queue_has_commit(self, *, queue_name: str, project: str, commit: str) -> bool:
        """Whether `project`'s repository under the queue's `git_root` on this host, the
        coordinator's, holds `commit`: then submit need not push it (`source.snapshot`)."""
        git_root = self.config.queue_config(queue_name).git_root
        if not git_root or not re.fullmatch(r"[0-9a-f]{16}", project) or not re.fullmatch(r"[0-9a-f]{40,64}", commit):
            return False
        try:
            source.git("--git-dir", str(source.bare_path(git_root, project)), "cat-file", "-e", f"{commit}^{{commit}}")
        except (source.GitError, OSError):
            return False
        return True

    def queue_promote(self, *, queue_name: str, job_id: str, incoming: str, repository: str | None = None) -> str | None:
        """Name the commit of job `job_id`, pushed to `incoming`, as the job's (`source.promote`;
        `repository`: as that second repository's), on this host, the coordinator's. Returns why
        it could not, or None."""
        git_root = self.config.queue_config(queue_name).git_root
        job = self.get_job(job_id)
        src = (job or {}).get("manifest", {}).get("source")
        if repository is not None and isinstance(src, dict):
            src = (src.get("repositories") or {}).get(repository)
        if not git_root or not isinstance(src, dict):
            what = f"job {job_id}" if repository is None else f"repository {repository} of job {job_id}"
            return f"{what} has no commit on queue {queue_name}'s git server"
        if not incoming.startswith(source.INCOMING) and not (incoming == "" and src.get("clean")):
            return f"{incoming!r} is no incoming ref"
        snap = source.Snapshot(project=str(src["project"]), commit=str(src["commit"]), tree=str(src["tree"]),
                               root=str(src["root"]), incoming=incoming or None, clean=bool(src.get("clean")))
        try:
            source.promote(git_root, snap, job_id, repository)
        except (source.GitError, OSError) as e:
            return str(e)
        return None

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            d.pop("submitted", None)  # for audit only
            d["manifest"] = json.loads(d["manifest"])
            d["tree_unusable"] = json.loads(d["tree_unusable"] or "[]")
            d["cancel_shards"] = json.loads(d.pop("cancel_shards_json", "[]"))
            d["cancel_requested"] = bool(d["cancel_requested"])
            d["archived"] = bool(d["archived"])
            shards = conn.execute(
                "SELECT * FROM shards WHERE job_id = ? ORDER BY rowid ASC", (job_id,)
            ).fetchall()
            d["shards"] = [dict(s) for s in shards]
            for s in d["shards"]:
                s["result"] = json.loads(s["result"]) if s.get("result") else None
            d["build_hosts"] = [dict(r) for r in conn.execute(
                "SELECT build_id, host, state, run, tree, started_at, ended_at, via, source, out_bytes FROM build_hosts "
                "WHERE job_id = ? ORDER BY build_id, host", (job_id,)).fetchall()]
            for r in d["build_hosts"]:
                r["source"] = json.loads(r["source"]) if r["source"] else None
            return d

    def active_queue_names(self) -> list[str]:
        """Queues that have queued or running jobs."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT DISTINCT queue_name FROM jobs WHERE state IN ('queued', 'running') ORDER BY queue_name"
            ).fetchall()
            return [r["queue_name"] for r in rows]

    def list_jobs(
        self,
        *,
        queue_name: str | None = None,
        who: str | None = None,
        include_archived: bool = False,
        active_only: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        clauses: list[str] = []
        params: list[Any] = []
        if queue_name:
            clauses.append("queue_name = ?")
            params.append(queue_name)
        if who:
            w = who.lower()
            clauses.append("(LOWER(who) = ? OR LOWER(who) LIKE ?)")
            params.extend([w, f"{w}.%"])
        if active_only:
            clauses.append("state IN ('queued', 'running')")
        elif not include_archived:
            clauses.append("archived = 0")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        with self._tx(write=False) as conn:
            jrows = conn.execute(
                f"SELECT id FROM jobs {where} ORDER BY created_at DESC LIMIT ?", params
            ).fetchall()
            out: list[dict[str, Any]] = []
            for jr in jrows:
                j = self.get_job(jr["id"])
                if j:
                    out.append(j)
            return out

    def claim_result_apply(self, job_id: str, shard_id: str, *, owner: str,
                           take_over: str | None = None) -> dict[str, Any] | None:
        """Claim the apply of shard `shard_id`'s result for `owner` (its apply row, or a `queue
        apply` process), in one transaction: its `apply` becomes `{state: applying, owner}` unless
        another owner holds it (`applying`), or holds it as `take_over` (a `queue apply` process
        that is gone). Either may come first: `queue apply` can start while a result has no apply
        state, and the apply row claims it before it is added. Returns the result as now stored,
        or None when another owner holds it."""
        with self._tx(write=True) as conn:
            result = self._result_row(conn, job_id, shard_id)
            ap = result.get("apply") or {}
            if ap.get("state") == "applying" and ap.get("owner") not in (owner, take_over):
                return None
            result["apply"] = {"state": "applying", "owner": owner, "since": now_ts(),
                               "before": ap.get("state")}
            self._put_result(conn, job_id, shard_id, result)
            return result

    def record_result_apply(self, job_id: str, shard_id: str, apply: dict[str, Any], *,
                            owner: str) -> dict[str, Any] | None:
        """Record the outcome `apply` of an apply of shard `shard_id`'s result by `owner`, if it
        still holds the claim (`claim_result_apply`); only the result's `apply` part is written,
        in one transaction, so nothing else of the result is lost. Returns the result as now
        stored, or None when `owner` holds no claim (nothing written)."""
        with self._tx(write=True) as conn:
            result = self._result_row(conn, job_id, shard_id)
            ap = result.get("apply") or {}
            if ap.get("state") != "applying" or ap.get("owner") != owner:
                return None
            result["apply"] = apply
            self._put_result(conn, job_id, shard_id, result)
            return result

    @staticmethod
    def _result_row(conn: Any, job_id: str, shard_id: str) -> dict[str, Any]:
        row = conn.execute("SELECT result FROM shards WHERE job_id = ? AND shard_id = ?",
                           (job_id, shard_id)).fetchone()
        if not row or not row["result"]:
            raise UsageError(f"shard {shard_id!r} of job {job_id!r} has no result")
        return json.loads(row["result"])

    @staticmethod
    def _put_result(conn: Any, job_id: str, shard_id: str, result: dict[str, Any]) -> None:
        conn.execute("UPDATE shards SET result = ? WHERE job_id = ? AND shard_id = ?",
                     (json.dumps(result, sort_keys=True), job_id, shard_id))

    def authorize_queue_hold(self, *, by: str, action: str) -> str:
        """Authorize `hold` or `resume` as `by`, returning the actor's display name. Admission is
        queue-wide, so an active manager or architect of any team may act; a developer may not."""
        if action not in ("hold", "resume"):
            raise UsageError(f"unknown queue hold action {action!r}")
        by_key, by_disp = validate_agent(by)
        roles = ",".join("?" for _ in STAFFING_ROLES)
        with self._tx(write=False) as conn:
            row = conn.execute(
                f"SELECT s.role FROM sessions s, json_each(s.topics_json) t "
                f"WHERE s.agent = ? AND s.state = 'active' AND s.role IN ({roles}) "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (by_key, *STAFFING_ROLES),
            ).fetchone()
        if not row:
            raise UsageError(f"queue {action} is for a manager or architect of any team: a hold stops every team's "
                             "work and needs the owner's approval; ask yours")
        return by_disp

    def request_cancel(self, job_id: str, shard_id: str | None = None, by: str | None = None) -> dict[str, Any]:
        """Request cancellation, optionally as `by`. A named actor must be the job's submitter, or
        a manager or architect of its team; the CLI always names one. Internal cancellation and the
        owner's authenticated dashboard retain their existing path without an actor."""
        by_key, by_disp = validate_agent(by) if by is not None else (None, None)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT queue_name, who, team, state, cancel_shards_json FROM jobs WHERE id = ?", (job_id,)
            ).fetchone()
            if not row:
                raise UsageError(f"job {job_id!r} not found")
            if by_key is not None and not self._may_change_job(conn, row, by_key):
                raise UsageError(f"only the job's submitter ({row['who']}), or a manager or architect of team "
                                 f"{row['team']}, cancels job {job_id}")
            if shard_id is None:
                conn.execute("UPDATE jobs SET cancel_requested = 1 WHERE id = ?", (job_id,))
            else:
                cur_list = json.loads(row["cancel_shards_json"] or "[]")
                if shard_id not in cur_list:
                    cur_list.append(shard_id)
                conn.execute(
                    "UPDATE jobs SET cancel_shards_json = ? WHERE id = ?",
                    (json.dumps(cur_list), job_id),
                )
        if by_disp is not None:
            QueueEventLog(self.config.logs_dir, row["queue_name"]).event(
                "cancel", ts, job=job_id, shard=shard_id, who=row["who"], by=by_disp, requested=True)
        return {"job_id": job_id, "shard_id": shard_id, "requested": True, "by": by_disp}

    def change_job_prio(self, *, job_id: str, prio: str, old: str, by: str, approval: str | None,
                        approved_by: str | None, reason: str | None = None, as_owner: bool = False) -> dict[str, Any]:
        """Move a queued or running job from class `old` to `prio` on behalf of `by`, with the
        approval the caller decided (`queue prio`: `_approval` when raising to high). `reason` is
        why it asks for high; any earlier high reason is dropped with the class. Only the job's
        submitter, or a manager or architect of its team, changes it; `as_owner` (the dashboard's
        job menu, behind its page token; never the CLI) changes any job. Raises
        NotFound for no such job and Conflict for a job that has ended or is no longer in `old`
        (changed meanwhile). The change is appended to the manifest's `prio_changes` (`t`, `by`,
        `old`, `new`, `approval`) for `queue show`, and logged as a `prio` event in the queue's
        event log. Returns the job."""
        if prio not in VALID_QUEUE_PRIOS:
            raise UsageError(f"invalid prio {prio!r} (expected one of {', '.join(VALID_QUEUE_PRIOS)})")
        if approval not in (None, "pending", "approved", "denied"):
            raise UsageError(f"invalid approval {approval!r}")
        by_key, by_disp = validate_agent(by)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT queue_name, who, team, prio, state, manifest FROM jobs WHERE id = ?",
                               (job_id,)).fetchone()
            if not row:
                raise NotFound(f"job {job_id!r} not found")
            if row["state"] not in ("queued", "running"):
                raise Conflict(f"job {job_id} is {row['state']}: only a queued or running job changes class")
            if row["prio"] != old:
                raise Conflict(f"job {job_id} is {row['prio']} now, not {old}")
            if not as_owner and not self._may_change_job(conn, row, by_key):
                raise UsageError(f"only the job's submitter ({row['who']}), or a manager or architect of team "
                                 f"{row['team']}, changes the class of job {job_id}")
            manifest = json.loads(row["manifest"])
            reasons = dict(manifest.get("reasons") or {})
            reasons.pop("high", None)
            if reason:
                reasons["high"] = flatten_one_line(reason)
            if reasons:
                manifest["reasons"] = reasons
            else:
                manifest.pop("reasons", None)
            manifest.setdefault("prio_changes", []).append(
                {"t": round(ts, 3), "by": by_disp, "old": old, "new": prio, "approval": approval})
            conn.execute("UPDATE jobs SET prio = ?, approval = ?, approved_by = ?, manifest = ? WHERE id = ?",
                         (prio, approval, approved_by, json.dumps(manifest), job_id))
        QueueEventLog(self.config.logs_dir, row["queue_name"]).event(
            "prio", ts, job=job_id, who=row["who"], by=by_disp, old=old, new=prio, approval=approval)
        return self.get_job(job_id) or {}

    def _may_change_job(self, conn: sqlite3.Connection, job: sqlite3.Row, by_key: str) -> bool:
        """Whether `by_key` may change the job: its submitter, or a manager or architect of its team."""
        if validate_agent(job["who"])[0] == by_key:
            return True
        try:
            team, _ = validate_topic(job["team"])
        except UsageError:
            return False
        joined = self._joined(conn, by_key, team)
        return bool(joined and joined["role"] in STAFFING_ROLES)

    def update_job_state(
        self,
        *,
        job_id: str,
        state: str | None = None,
        started_at: float | None = None,
        ended_at: float | None = None,
        archived: bool | None = None,
        shards: list[dict[str, Any]] | None = None,
        instances: list[dict[str, Any]] | None = None,
        build_hosts: list[dict[str, Any]] | None = None,
        tree_unusable: list[str] | None = None,
    ) -> None:
        """Update a job and its shards in one transaction. `instances`: instance rows to add before `shards` updates them
        (`shard_id` `B@H`, `instance_of` `B`; one that exists already is left to `shards`).
        `build_hosts`: rows of the `build_hosts` table to write (`build_id`, `host`, and `state`,
        `run`, `tree`, `started_at`, `ended_at`, `via`, `source`), or to delete (`state` None). `tree_unusable`: the
        workers whose copy of the job's workspace could not be used (the whole list)."""
        with self._tx(write=True) as conn:
            for inst in instances or []:
                conn.execute(
                    "INSERT OR IGNORE INTO shards(job_id, shard_id, state, instance_of) VALUES (?, ?, 'pending', ?)",
                    (job_id, str(inst["shard_id"]), str(inst["instance_of"])))
            for b in build_hosts or []:
                if b.get("state") is None:
                    conn.execute("DELETE FROM build_hosts WHERE job_id = ? AND build_id = ? AND host = ?",
                                 (job_id, b["build_id"], b["host"]))
                else:
                    conn.execute(
                        "INSERT OR REPLACE INTO build_hosts(job_id, build_id, host, state, run, tree, started_at, "
                        "ended_at, via, source, out_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (job_id, b["build_id"], b["host"], b["state"], b["run"], b.get("tree"),
                         b.get("started_at"), b.get("ended_at"), b.get("via"),
                         json.dumps(b["source"], sort_keys=True) if b.get("source") else None, b.get("out_bytes")))
            sets: list[str] = []
            params: list[Any] = []
            if tree_unusable is not None:
                sets.append("tree_unusable = ?")
                params.append(json.dumps(sorted(set(tree_unusable))))
            if state is not None:
                sets.append("state = ?")
                params.append(state)
            if started_at is not None:
                sets.append("started_at = COALESCE(started_at, ?)")
                params.append(started_at)
            if ended_at is not None:
                sets.append("ended_at = ?")
                params.append(ended_at)
            if archived is not None:
                sets.append("archived = ?")
                params.append(1 if archived else 0)
            if sets:
                params.append(job_id)
                conn.execute(f"UPDATE jobs SET {', '.join(sets)} WHERE id = ?", params)

            for sh in shards or []:
                sh_sets: list[str] = []
                sh_params: list[Any] = []
                for col in (
                    "state",
                    "attempts",
                    "exit_code",
                    "peak_gib",
                    "cpu_s",
                    "wall_s",
                    "started_at",
                    "ended_at",
                    "ready_at",
                    "blocked_why",
                    "attempt_token",
                    "attempt_pid",
                    "attempt_pgid",
                    "attempt_host",
                    "tree",
                    "archive_source",
                    "archive_bytes",
                    "result",
                ):
                    if col in sh:
                        sh_sets.append(f"{col} = ?")
                        val = sh[col]
                        sh_params.append(json.dumps(val, sort_keys=True) if col == "result" and val is not None else val)
                if sh_sets:
                    sh_params.extend([job_id, sh["shard_id"]])
                    conn.execute(
                        f"UPDATE shards SET {', '.join(sh_sets)} WHERE job_id = ? AND shard_id = ?",
                        sh_params,
                    )

    def record_shard_history(
        self,
        *,
        queue_name: str,
        key_exact: str,
        key_family: str,
        anon_gib: float,
        mean_cores: float,
        wall_s: float,
        exit_code: int,
        recorded_at: float | None = None,
        mean_gib: float | None = None,
        typ_gib: float | None = None,
        censored: bool = False,
        key_workload: str | None = None,
        work_done: bool | None = None,
        memory_v1: dict[str, Any] | None = None,
    ) -> None:
        """One run of a shard: its peak (`anon_gib`; for a run ended by a memory path, `censored`,
        its size at the kill), the typical peak admission planned it with (`typ_gib`; None when
        unknown) and its other measurements."""
        ts = recorded_at if recorded_at is not None else now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO shard_history(
                    queue_name, key_exact, key_family, anon_gib, mean_cores, wall_s, exit_code, recorded_at,
                    mean_gib, typ_gib, censored, key_workload, work_done, private_peak_v1_gib, mapped_peak_v1_gib, private_source_v1
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (queue_name, key_exact, key_family, float(anon_gib), float(mean_cores), float(wall_s), int(exit_code), ts,
                 None if mean_gib is None else float(mean_gib), None if typ_gib is None else float(typ_gib),
                 1 if censored else 0, key_workload,
                 int(work_done) if type(work_done) is bool and exit_code == 0 and not censored else None,
                 (memory_v1 or {}).get("private_peak_gib"), (memory_v1 or {}).get("mapped_peak_gib"),
                 (memory_v1 or {}).get("source")),
            )

    def load_shard_history(
        self, *, queue_name: str, window_s: float = SHARD_HISTORY_WINDOW_S
    ) -> list[dict[str, Any]]:
        """The runs of queue `queue_name` recorded in the last `window_s` seconds, in the order they
        were recorded (by `recorded_at`, then `id`)."""
        cutoff = now_ts() - window_s
        with self._tx(write=False) as conn:
            rows = conn.execute(
                """
                SELECT * FROM shard_history
                WHERE queue_name = ? AND recorded_at >= ?
                ORDER BY recorded_at ASC, id ASC
                """,
                (queue_name, cutoff),
            ).fetchall()
            return [dict(r) for r in rows]

    def shard_history_after(
        self, *, queue_name: str, cutoff: float, after_id: int | None = None, rewrites: int | None = None
    ) -> dict[str, Any]:
        """The runs of queue `queue_name` recorded at `cutoff` or later, for a reader that keeps
        them. `after_id` and `rewrites` are the `last_id` and `rewrites` of the reader's last call:
        while the table's count of deleted or changed rows (`shard_history_rewrites`) is still
        `rewrites` and its last id not below `after_id`, the runs up to `after_id` are the ones read
        before, and only those with a higher id are returned, by id (`full` false); otherwise (and
        with `after_id` None) all of them, in the order `load_shard_history` gives (`full` true).
        With them, from the same snapshot: `last_id`, the highest id of the table (any queue; 0 when
        empty), and `rewrites`. Reads the rows returned, by the primary key when not `full`, plus
        two single-row lookups."""
        with self._tx(write=False) as conn:
            last_id = int(conn.execute("SELECT MAX(id) FROM shard_history").fetchone()[0] or 0)
            got = conn.execute("SELECT n FROM shard_history_rewrites WHERE id = 0").fetchone()
            now_rewrites = int(got[0]) if got else 0
            full = after_id is None or rewrites != now_rewrites or last_id < int(after_id)
            if full:
                rows = conn.execute(
                    "SELECT * FROM shard_history WHERE queue_name = ? AND recorded_at >= ? "
                    "ORDER BY recorded_at ASC, id ASC",
                    (queue_name, cutoff),
                ).fetchall()
            else:
                # `+` keeps the planner off the indexes on `queue_name`: a scan of the id range only.
                rows = conn.execute(
                    "SELECT * FROM shard_history WHERE id > ? AND +queue_name = ? AND +recorded_at >= ? ORDER BY id ASC",
                    (int(after_id), queue_name, cutoff),
                ).fetchall()
            return {"rows": [dict(r) for r in rows], "full": full, "last_id": last_id, "rewrites": now_rewrites}

    def hold_queue_result(
        self, *, job_id: str, queue_name: str, who: str, notify_to: str, notify_topic: str, subject: str, line: str,
    ) -> None:
        """Keep a successful job's result mail (`subject`, one-line body `line`) for a later batch."""
        with self._tx(write=True) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO queue_held_results(job_id, queue_name, who, notify_to, notify_topic, subject, "
                "line, held_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, queue_name, who, notify_to, notify_topic, subject, line, now_ts()),
            )

    def held_queue_results(self, *, queue_name: str) -> list[dict[str, Any]]:
        """The results held for queue `queue_name` (see `hold_queue_result`), oldest first."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM queue_held_results WHERE queue_name = ? ORDER BY held_at, job_id", (queue_name,)
            ).fetchall()
        return [dict(r) for r in rows]

    def release_queue_results(self, *, job_ids: list[str]) -> int:
        """Forget held results once mailed; returns how many."""
        with self._tx(write=True) as conn:
            return sum(conn.execute("DELETE FROM queue_held_results WHERE job_id = ?", (j,)).rowcount for j in job_ids)

    def add_room_waiter(self, *, queue_name: str, who: str, topic: str, label: str = "") -> dict[str, Any]:
        """Record that busy queue `queue_name` refused `who`'s job (`label`), subscribing `who` to
        one `queue_room` mail in `topic`. Returns `after_room` (the submitter's last refusal had been
        answered by a room mail: a re-refusal) and `waiting` (it was subscribed already)."""
        with self._tx(write=True) as conn:
            last = conn.execute(
                "SELECT mailed_at FROM queue_room_waiters WHERE queue_name = ? AND LOWER(who) = LOWER(?) "
                "ORDER BY id DESC LIMIT 1", (queue_name, who),
            ).fetchone()
            waiting = conn.execute(
                "SELECT 1 FROM queue_room_waiters WHERE queue_name = ? AND LOWER(who) = LOWER(?) AND mailed_at IS NULL "
                "LIMIT 1", (queue_name, who),
            ).fetchone() is not None
            after_room = bool(last is not None and last["mailed_at"] is not None and not waiting)
            conn.execute(
                "INSERT INTO queue_room_waiters(queue_name, who, topic, label, refused_at, after_room) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (queue_name, who, topic, flatten_one_line(label), now_ts(), int(after_room)),
            )
        return {"after_room": after_room, "waiting": waiting}

    def room_waiters(self, *, queue_name: str) -> list[dict[str, Any]]:
        """The submitters waiting for a `queue_room` mail of `queue_name`, one row each: `who` and
        `topic` of the latest refusal, `refusals` (how many since the last mail), `labels` (the
        refused jobs', comma-separated) and `last_at`."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT who, topic, COUNT(*) AS refusals, GROUP_CONCAT(DISTINCT label) AS labels, "
                "MAX(refused_at) AS last_at FROM queue_room_waiters "
                "WHERE queue_name = ? AND mailed_at IS NULL GROUP BY LOWER(who) ORDER BY last_at",
                (queue_name,),
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_room_mailed(self, *, queue_name: str, who: str, upto: float, keep_s: float = 7 * 86400.0) -> int:
        """Record that `who` got the room mail for its refusals up to `upto` (a later refusal
        keeps it subscribed); forget refusals mailed more than `keep_s` ago. Returns how many rows
        were marked."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            n = conn.execute(
                "UPDATE queue_room_waiters SET mailed_at = ? WHERE queue_name = ? AND LOWER(who) = LOWER(?) "
                "AND mailed_at IS NULL AND refused_at <= ?", (ts, queue_name, who, float(upto)),
            ).rowcount
            conn.execute("DELETE FROM queue_room_waiters WHERE queue_name = ? AND mailed_at < ?",
                         (queue_name, ts - float(keep_s)))
        return n

    def room_refusal_counts(self, *, queue_name: str, since: float) -> dict[str, int]:
        """Refusals of busy queue `queue_name` since `since`: `refusals`, `rerefusals` (after a
        room mail, see `add_room_waiter`) and `waiters` (submitters subscribed now)."""
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(after_room), 0) AS re FROM queue_room_waiters "
                "WHERE queue_name = ? AND refused_at >= ?", (queue_name, float(since)),
            ).fetchone()
            waiters = conn.execute(
                "SELECT COUNT(DISTINCT LOWER(who)) FROM queue_room_waiters WHERE queue_name = ? AND mailed_at IS NULL",
                (queue_name,),
            ).fetchone()[0]
        return {"refusals": int(row["n"]), "rerefusals": int(row["re"]), "waiters": int(waiters)}

    def set_queue_meta(self, queue_name: str, key: str, value: Any) -> None:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO queue_meta(queue_name, key, value_json, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(queue_name, key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (queue_name, key, json.dumps(value), ts),
            )

    @property
    def attempts_dir(self) -> Path:
        """Where the coordinator keeps the attempt files (`attempt_files`): beside the artifacts."""
        return self.config.resolved_artifacts_dir.with_name("attempts")

    def _attempt_file_path(self, job_id: str, shard_id: str, attempt: int, name: str) -> Path:
        """The file of an attempt file: `<attempts_dir>/<job>/<shard>/<attempt>/<name>`; refuses
        a name that is not `log` or `out/<relative path>` and ids that are not one path component."""
        name = str(name)
        parts = name.split("/")
        if not (name == "log" or (parts[0] == "out" and len(parts) > 1
                                  and all(p not in ("", ".", "..") for p in parts[1:]))) or "\0" in name:
            raise UsageError(f"an attempt file is `log` or `out/<relative path>`, not {name!r}")
        for v in (job_id, shard_id):
            if not v or "/" in v or v in (".", "..") or "\0" in v:
                raise UsageError(f"not a job or shard id: {v!r}")
        return self.attempts_dir / job_id / shard_id / str(int(attempt)) / name

    def attempt_caps(self, job_id: str) -> tuple[int, int]:
        """The caps of the coordinator's copy of a job's attempt files, from this store's own config
        of the job's queue: bytes per file (`attempt_file_cap_mib`) and per job
        (`attempt_job_cap_mib`). Raises `NotFound` for no such job."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT queue_name FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise NotFound(f"job {job_id!r} not found")
        qc = self.config.queue_config(str(row["queue_name"]))
        return int(qc.attempt_file_cap_mib * 1024 * 1024), int(qc.attempt_job_cap_mib * 1024 * 1024)

    def put_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str, data: bytes | None = None, *,
                         src: str | Path | None = None, note: str | None = None) -> dict[str, Any]:
        """Keep a file of an attempt (`attempt_files`): its log (`log`) or a file it wrote to
        `$QUEUE_OUT` (`out/<path>`), from `data` or moved from the file `src` (the daemon's
        upload), written under a temporary name and renamed, its sha256 recorded, replacing one
        of the same name. Refused (`stored` false, with the reason) when it is over the file cap,
        or the job's files would pass the job cap (`attempt_caps`: this store's own)."""
        dest = self._attempt_file_path(job_id, shard_id, attempt, name)
        if src is not None:
            digest, size = sha256_file(Path(src))
        else:
            data = data or b""
            digest, size = sha256_bytes(data), len(data)
        file_cap, job_cap = self.attempt_caps(job_id)
        if size > file_cap:
            if src is not None:
                Path(src).unlink(missing_ok=True)
            return {"stored": False, "note": f"{name}: not kept, {size} bytes over the cap of {file_cap}"}
        with self._tx(write=False) as conn:
            held = conn.execute(
                "SELECT COALESCE(SUM(size), 0) FROM attempt_files WHERE job_id = ? AND NOT "
                "(shard_id = ? AND attempt = ? AND name = ?)", (job_id, shard_id, int(attempt), name)).fetchone()[0]
        if int(held) + size > job_cap:
            if src is not None:
                Path(src).unlink(missing_ok=True)
            return {"stored": False, "note": f"{name}: not kept, the job's files would pass its cap of "
                                             f"{job_cap} bytes"}
        dest.parent.mkdir(parents=True, exist_ok=True)
        if src is not None:
            os.replace(src, dest)
        else:
            atomic_write_bytes(dest, data or b"")
        with self._tx(write=True) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO attempt_files(job_id, shard_id, attempt, name, path, size, sha256, note, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, shard_id, int(attempt), name, str(dest), size, digest, note, now_ts()))
        return {"stored": True, "note": note}

    def attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str) -> dict[str, Any] | None:
        """The record of a file of an attempt: `path` (on the coordinator), `size`, `sha256` and
        `note`; None when none was kept or its file is gone."""
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT path, size, sha256, note FROM attempt_files WHERE job_id = ? AND shard_id = ? AND attempt = ? "
                "AND name = ?", (job_id, shard_id, int(attempt), name)).fetchone()
        if row is None or not Path(row["path"]).is_file():
            return None
        return dict(row)

    def get_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str) -> dict[str, Any] | None:
        """A file of an attempt (`put_attempt_file`): `data` (bytes), `size` and `note`; None when
        none was kept."""
        rec = self.attempt_file(job_id, shard_id, attempt, name)
        if rec is None:
            return None
        try:
            data = Path(rec["path"]).read_bytes()
        except OSError:
            return None
        return {"data": data, "size": len(data), "note": rec["note"]}

    def list_attempt_files(self, job_id: str, shard_id: str, attempt: int) -> list[dict[str, Any]]:
        """The files kept of an attempt: `name`, `size`, `sha256` and `note` of each, by name."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT name, size, sha256, note FROM attempt_files WHERE job_id = ? AND shard_id = ? AND attempt = ? "
                "ORDER BY name", (job_id, shard_id, int(attempt))).fetchall()
        return [dict(r) for r in rows]

    def sweep_attempt_files(self, ended_before: float) -> int:
        """Remove the attempt files (records and files) of the jobs that ended before
        `ended_before` (docs/queue.md, "Logs and out files"); the count of jobs swept."""
        with self._tx(write=False) as conn:
            jobs = [r["id"] for r in conn.execute(
                "SELECT DISTINCT j.id FROM jobs j JOIN attempt_files f ON f.job_id = j.id "
                "WHERE j.state IN ('done', 'failed', 'cancelled') AND j.ended_at IS NOT NULL AND j.ended_at < ?",
                (float(ended_before),)).fetchall()]
        for job_id in jobs:
            with self._tx(write=True) as conn:
                conn.execute("DELETE FROM attempt_files WHERE job_id = ?", (job_id,))
            shutil.rmtree(self.attempts_dir / job_id, ignore_errors=True)
        return len(jobs)

    def get_queue_meta(self, queue_name: str, key: str) -> Any:
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT value_json FROM queue_meta WHERE queue_name = ? AND key = ?",
                (queue_name, key),
            ).fetchone()
            return json.loads(row["value_json"]) if row else None

    def delete_queue_meta(self, queue_name: str, key: str) -> None:
        with self._tx(write=True) as conn:
            conn.execute(
                "DELETE FROM queue_meta WHERE queue_name = ? AND key = ?", (queue_name, key)
            )

    def list_queue_meta(self, queue_name: str, prefix: str = "") -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            if prefix:
                upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
                rows = conn.execute(
                    "SELECT key, value_json, updated_at FROM queue_meta "
                    "WHERE queue_name = ? AND key >= ? AND key < ? ORDER BY key",
                    (queue_name, prefix, upper),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT key, value_json, updated_at FROM queue_meta WHERE queue_name = ? ORDER BY key",
                    (queue_name,),
                ).fetchall()
            return [
                {"key": r["key"], "value": json.loads(r["value_json"]), "updated_at": float(r["updated_at"])}
                for r in rows
            ]

    # ------------------------------------------------------------------
    # Managed teams (docs/managed.md): written only by `dasteam managed` and its bridge
    # ------------------------------------------------------------------

    @staticmethod
    def _managed_team_dict(row: Any) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    @staticmethod
    def _managed_member_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["args"] = json.loads(d.get("args") or "[]")
        return d

    def create_managed_team(
        self, *, host: str, topic: str, socket: str, bridge_token: str, prompt_template: str | None = None,
        resume_template: str | None = None, reset_template: str | None = None,
    ) -> dict[str, Any]:
        """Bind `topic` to `host` as its managed team. Refused when the host has a managed team or
        the topic is managed on another host (each named), or the topic does not exist."""
        host = (host or "").strip()
        if not host:
            raise UsageError("a managed team needs a host")
        slug, _ = validate_topic(topic)
        ts = now_ts()
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone() is None:
                raise NotFound(f"no topic {slug!r}; create it first (`msg topic create {slug}`)")
            here = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if here is not None:
                raise Conflict(f"{host} already has a managed team: {here['topic']} (one per host)")
            there = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone()
            if there is not None:
                raise Conflict(f"{slug} is already managed on {there['host']}")
            conn.execute(
                "INSERT INTO managed_teams(host, topic, socket, prompt_template, resume_template, reset_template, "
                "bridge_token, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (host, slug, socket, prompt_template, resume_template, reset_template, bridge_token, ts),
            )
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def managed_team(self, *, host: str | None = None, topic: str | None = None) -> dict[str, Any] | None:
        """The managed team on `host`, or of `topic`; None when there is none."""
        if (host is None) == (topic is None):
            raise UsageError("name a host or a topic")
        with self._tx(write=False) as conn:
            if host is not None:
                row = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            else:
                row = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (validate_topic(topic or "")[0],)).fetchone()
            return self._managed_team_dict(row)

    def list_managed_teams(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM managed_teams ORDER BY host").fetchall()]

    def update_managed_team(
        self, *, host: str, prompt_template: str | None = None, resume_template: str | None = None,
        reset_template: str | None = None, bridge_url: str | None = None,
    ) -> dict[str, Any]:
        """Replace the team's first-prompt, resume or reset template and/or record where its bridge
        listens."""
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE host = ?", (host,)).fetchone() is None:
                raise NotFound(f"{host} has no managed team")
            if prompt_template is not None:
                conn.execute("UPDATE managed_teams SET prompt_template = ? WHERE host = ?", (prompt_template, host))
            if resume_template is not None:
                conn.execute("UPDATE managed_teams SET resume_template = ? WHERE host = ?", (resume_template, host))
            if reset_template is not None:
                conn.execute("UPDATE managed_teams SET reset_template = ? WHERE host = ?", (reset_template, host))
            if bridge_url is not None:
                conn.execute("UPDATE managed_teams SET bridge_url = ? WHERE host = ?", (bridge_url or None, host))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def rehost_managed_team(self, *, old: str, host: str) -> dict[str, Any]:
        """Move the managed team keyed by host `old` to `host` (an operator's step when a host's key
        changes, `dasteam managed rehost`); its members and tmux server are unchanged. Refused when
        `host` has a team."""
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE host = ?", (old,)).fetchone() is None:
                raise NotFound(f"{old} has no managed team")
            here = conn.execute("SELECT topic FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if here is not None:
                raise Conflict(f"{host} already has a managed team: {here['topic']} (one per host)")
            conn.execute("UPDATE managed_teams SET host = ?, bridge_url = NULL WHERE host = ?", (host, old))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def delete_managed_team(self, *, host: str) -> dict[str, Any]:
        """Unbind the host's managed team and unregister its members; the topic stays."""
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if row is None:
                raise NotFound(f"{host} has no managed team")
            n = conn.execute("DELETE FROM managed_members WHERE topic = ?", (row["topic"],)).rowcount
            conn.execute("DELETE FROM managed_teams WHERE host = ?", (host,))
            return {**dict(row), "members_removed": n}

    def add_managed_member(
        self, *, topic: str, name: str, cli: str, role: str, cwd: str, model: str | None = None,
        args: list[str] | None = None, prompt: str | None = None, proxy: str | None = None, unused: bool = False,
        host: str | None = None, start_token: str | None = None,
    ) -> dict[str, Any]:
        """Register a root member of a managed team. Its name is a session name, so it is a root
        member's (no `.`), unique in the team without case. `proxy`: the LLM gateway its CLI's
        launcher takes (`managed.team` checks it, as its CLI). `host`: its configured SSH host,
        None when it runs on the team's host; `start_token`: the credential of this first pane start.
        With `unused` (a name a model proposed for a blank add) the name must also be no member's of
        any team and no session's, retired ones included: checked and registered in one transaction,
        so concurrent adds get distinct names; Conflict when it is taken."""
        slug, _ = validate_topic(topic)
        _, disp = validate_agent(name)
        if "." in disp:
            raise UsageError(f"{disp} is a sub-agent: sub-agents live in their parent's session and get none")
        if role not in VALID_ROLES:
            raise UsageError(f"invalid role {role!r} (expected {'|'.join(VALID_ROLES)})")
        if not isinstance(args, (list, type(None))) or not all(isinstance(a, str) for a in args or []):
            raise UsageError("args is a list of strings")
        ts = now_ts()
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE topic = ?", (slug,)).fetchone() is None:
                raise NotFound(f"{slug} is not a managed team")
            old = conn.execute("SELECT name FROM managed_members WHERE topic = ? AND name = ?", (slug, disp)).fetchone()
            if old is not None:
                raise Conflict(f"{old['name']} is already a member of managed team {slug}")
            if unused:
                taken = conn.execute("SELECT name FROM managed_members WHERE name = ?", (disp,)).fetchone() or \
                    conn.execute("SELECT agent_disp AS name FROM sessions WHERE agent = ? LIMIT 1",
                                  (disp.lower(),)).fetchone()
                if taken is not None:
                    raise Conflict(f"{taken['name']} is taken: a member or a session has that name")
            conn.execute(
                "INSERT INTO managed_members(topic, name, cli, role, cwd, model, args, prompt, proxy, host, "
                "start_token, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (slug, disp, cli, role, cwd, model, json.dumps(list(args or [])), prompt, proxy, host, start_token, ts),
            )
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, disp)).fetchone())

    def update_managed_member_start_token(self, *, topic: str, name: str, start_token: str) -> dict[str, Any]:
        """Replace a managed member's pane-start credential and return its registration."""
        with self._tx(write=True) as conn:
            slug, _ = validate_topic(topic)
            row = conn.execute("SELECT name FROM managed_members WHERE topic = ? AND name = ?",
                               (slug, name)).fetchone()
            if row is None:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            conn.execute("UPDATE managed_members SET start_token = ? WHERE topic = ? AND name = ?",
                         (start_token, slug, row["name"]))
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, row["name"])).fetchone())

    def managed_member(self, *, topic: str, name: str) -> dict[str, Any] | None:
        """The member `name` (any case) of managed team `topic`; None when it has none."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM managed_members WHERE topic = ? AND name = ?",
                               (validate_topic(topic)[0], (name or "").strip())).fetchone()
            return self._managed_member_dict(row) if row is not None else None

    def list_managed_members(self, *, topic: str) -> list[dict[str, Any]]:
        """The members of managed team `topic`, in the order they were added (the roster order)."""
        with self._tx(write=False) as conn:
            rows = conn.execute("SELECT * FROM managed_members WHERE topic = ? ORDER BY created_at, name",
                                (validate_topic(topic)[0],)).fetchall()
            return [self._managed_member_dict(r) for r in rows]

    def team_member_names(self, *, topic: str) -> list[str]:
        """The names of team `topic`'s members, without case duplicates, in order of first
        appearance: its managed members and every root member that had a session in it, retired
        included. A blank add takes its name's theme from them."""
        slug = validate_topic(topic)[0]
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT name, created_at AS t FROM managed_members WHERE topic = ? "
                "UNION ALL SELECT s.agent_disp AS name, COALESCE(s.joined_at, s.last_turn_at) AS t "
                "FROM sessions s, json_each(s.topics_json) j "
                "WHERE j.value = ? AND s.parent_agent IS NULL AND instr(s.agent, '.') = 0 "
                "ORDER BY t, name", (slug, slug)).fetchall()
        seen: dict[str, str] = {}
        for r in rows:
            seen.setdefault(str(r["name"]).lower(), str(r["name"]))
        return list(seen.values())

    def remove_managed_member(self, *, topic: str, name: str) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            slug = validate_topic(topic)[0]
            row = conn.execute("SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, name)).fetchone()
            if row is None:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            conn.execute("DELETE FROM managed_members WHERE topic = ? AND name = ?", (slug, name))
            return self._managed_member_dict(row)

    # ------------------------------------------------------------------
    # Read-only SQL escape hatch
    # ------------------------------------------------------------------

    def query_sql(self, sql: str, limit: int = 200) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            cur = conn.execute(sql)
            rows = cur.fetchmany(limit)
            return [dict(r) for r in rows]

    def latest_event_id(self) -> tuple[int, int]:
        with self._tx(write=False) as conn:
            m = conn.execute("SELECT COALESCE(MAX(id), 0) FROM messages").fetchone()[0]
            a = conn.execute("SELECT COALESCE(MAX(id), 0) FROM alerts").fetchone()[0]
            return int(m), int(a)
