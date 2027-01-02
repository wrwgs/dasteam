# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Authoritative SQLite WAL + FTS5 store for messages, tasks, presence, queue, and alerts."""

from __future__ import annotations

import dataclasses
import sqlite3
import sys
import threading
import time
import weakref
from contextlib import contextmanager
from typing import Any, Iterator

from ..config import DasteamConfig, assert_sqlite_safe_fs, config_signature, load_config
from ..platform import singleton
from ..util import StoreBusy, UsageError, now_ts, validate_topic
from . import checkpoint, slowlog
from .artifacts import ArtifactStore

from .common import _row_dict, _is_busy
from .sessions import SessionsMixin
from .mail import MailMixin
from .questions import QuestionsMixin
from .tasks import TasksMixin
from .alerts import AlertsMixin
from .machines import MachinesMixin
from .queue import QueueMixin
from .managed import ManagedMixin
from .compactions import CompactionsMixin
from .fans import FansMixin
from .team_docs import TeamDocsMixin

SCHEMA_VERSION = 62
# The oldest schema version a store opens (`_migrate`), and the dasteam that migrates an older one.
MIGRATION_FLOOR = 50
FLOOR_RELEASE = "a dasteam from before the schema floor (wrwgs/dasteam PR #268), which migrates it to 50"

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
    approval_msg_id INTEGER REFERENCES messages(id),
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
    -- A placed attempt's timeout (JSON, `queue.speed.AttemptTimeout`): the timeout in seconds of the
    -- queue's reference machine, the factor of the machine it was placed on, and the effective
    -- limit there (docs/queue.md "Timeouts per machine"); null: placed before the scaling.
    attempt_timeout TEXT,
    PRIMARY KEY (job_id, shard_id)
);

-- Where a job's build outputs are: one row per (job, build shard, host) that has them, builds
-- them or was asked to (docs/scheduling.md, "Build outputs per machine"). `host`: a worker's name (`__local__`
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
    private_source_v1 TEXT,
    cpu_contended INTEGER,
    worker TEXT,
    build_inputs TEXT,
    outputs_there INTEGER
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

-- Machine names across time (`dasteam.machine_names`): ONE row (id 1), JSON
-- `{"renames": [{"from", "to", "at"}], "coordinators": {queue: machine}}`: the dated renames
-- every reader of a logged machine name applies, and each queue's coordinator (the machine of its
-- runs logged without a worker). Written only by `dasteam rename-machine`/`forget-machine` and,
-- once per queue, by the dispatcher (`record_coordinator`).
CREATE TABLE IF NOT EXISTS machine_names (
    id          INTEGER PRIMARY KEY CHECK (id = 1),
    value_json  TEXT NOT NULL,
    updated_at  REAL NOT NULL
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
-- A task's messages (the dashboard's task popup). Additive: the schema script runs at every open.
CREATE INDEX IF NOT EXISTS idx_messages_task ON messages(task_id, id);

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

-- Sub-agents a CLI started for a member (its SubagentStart hook) that have not registered yet, by
-- the CLI's sub-agent id. Registering or ending removes the row.
CREATE TABLE IF NOT EXISTS subagent_starts (
    agent_id        TEXT PRIMARY KEY,
    parent_session  TEXT NOT NULL,
    cli             TEXT NOT NULL,
    agent_type      TEXT NOT NULL,
    started_at      REAL NOT NULL
);

-- Per-member written and read Markdown files (PostToolUse hook): keyed by root member, machine and
-- canonical path, capped at 50 newest per root member, surviving restarts and cleared when the root
-- member retires.
CREATE TABLE IF NOT EXISTS member_md_files (
    root_agent_key  TEXT NOT NULL,
    member_disp     TEXT NOT NULL,
    machine         TEXT NOT NULL,
    path            TEXT NOT NULL,
    last_write_at   REAL,
    last_read_at    REAL,
    created         INTEGER NOT NULL DEFAULT 0,
    updated_at      REAL NOT NULL,
    PRIMARY KEY (root_agent_key, machine, path)
);
CREATE INDEX IF NOT EXISTS idx_member_md_files_root ON member_md_files(root_agent_key, updated_at DESC);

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
-- (socket `socket`) holds one session per root member. A host has any number of them, each with its
-- own socket, and a topic is on at most one host. `host`: what the host is called, `$DASTEAM_HOST_NAME` there, else its
-- `socket.gethostname()` (docs/managed.md). `prompt_template`: the first prompt of a new member, before its placeholders are
-- filled in, `resume_template` that of a resumed conversation and `reset_template` that of a reset
-- (NULL: the defaults of dasteam.managed.team); `bridge_token`: what the host's terminal bridge requires of a connection, and
-- `bridge_url` where it listens (set by the bridge when it starts). Written only by the
-- `dasteam managed` commands and the bridge; the live state of the sessions is not stored here.
CREATE TABLE IF NOT EXISTS managed_teams (
    host            TEXT NOT NULL,
    topic           TEXT PRIMARY KEY REFERENCES topics(name),
    socket          TEXT NOT NULL,
    prompt_template TEXT,
    resume_template TEXT,
    reset_template  TEXT,
    bridge_token    TEXT NOT NULL,
    bridge_url      TEXT,
    created_at      REAL NOT NULL,
    UNIQUE (host, socket)
);

-- The members of a managed team, each a session in its server named after it (case kept, matched
-- without case). `args`: the CLI's extra arguments (JSON list); `prompt`: this member's own first
-- prompt, replacing the team's template; `cwd`: where its CLI runs, on its execution host; `proxy`:
-- the LLM gateway its CLI's launcher takes (`prod`, `staging`), or none; `host`: the configured SSH
-- host the CLI runs on, NULL when it runs on the team's host; `account`: the provider account it runs
-- on, `<provider>/<label>` (docs/accounts.md; no email, id or token), NULL for the login it finds there. `start_token`: the credential of the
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
    account     TEXT,
    start_token TEXT,
    offers            TEXT,
    offers_updated_at REAL,
    offers_history    TEXT NOT NULL DEFAULT '[]',
    PRIMARY KEY (topic, name)
);

-- Context compaction events recorded by compaction hooks (`dasteam compactions`).
CREATE TABLE IF NOT EXISTS compactions (
    id            INTEGER PRIMARY KEY AUTOINCREMENT,
    member        TEXT NOT NULL,
    member_disp   TEXT NOT NULL,
    cli           TEXT NOT NULL,
    trigger       TEXT NOT NULL,
    summary_size  INTEGER,
    restore_size  INTEGER,
    tokens_before INTEGER,
    tokens_after  INTEGER,
    session_id    TEXT,
    step_index    INTEGER,
    metadata_json TEXT,
    created_at    REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_compactions_member ON compactions(member, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_compactions_created ON compactions(created_at DESC);

-- Team mission and rules documents with full history (`msg team mission|rules`).
CREATE TABLE IF NOT EXISTS team_mission (
    topic      TEXT PRIMARY KEY REFERENCES topics(name),
    body       TEXT NOT NULL,
    version    INTEGER NOT NULL DEFAULT 1,
    updated_by TEXT NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS team_mission_history (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    topic      TEXT NOT NULL REFERENCES topics(name),
    version    INTEGER NOT NULL,
    body       TEXT NOT NULL,
    changed_by TEXT NOT NULL,
    changed_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_team_mission_history_topic ON team_mission_history(topic, version DESC);

CREATE TABLE IF NOT EXISTS team_rules (
    id          INTEGER PRIMARY KEY AUTOINCREMENT,
    topic       TEXT NOT NULL REFERENCES topics(name),
    rule_num    INTEGER NOT NULL,
    text        TEXT NOT NULL,
    source      TEXT,
    added_by    TEXT NOT NULL,
    added_at    REAL NOT NULL,
    dropped_by  TEXT,
    dropped_at  REAL,
    drop_reason TEXT,
    UNIQUE(topic, rule_num)
);
CREATE INDEX IF NOT EXISTS idx_team_rules_topic ON team_rules(topic, rule_num);

CREATE TABLE IF NOT EXISTS team_rules_history (
    id         INTEGER PRIMARY KEY AUTOINCREMENT,
    topic      TEXT NOT NULL REFERENCES topics(name),
    rule_num   INTEGER NOT NULL,
    action     TEXT NOT NULL,
    text       TEXT,
    source     TEXT,
    why        TEXT,
    changed_by TEXT NOT NULL,
    changed_at REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_team_rules_history_topic ON team_rules_history(topic, id DESC);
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


def _set_wal(conn: sqlite3.Connection, timeout_s: float = 5.0) -> None:
    """Put the database in WAL mode. The first switch of a new file fails at once, whatever the
    `busy_timeout`, while another connection makes it too: try again for `timeout_s`."""
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            return
        except sqlite3.OperationalError as e:
            if not _is_busy(e) or time.monotonic() >= deadline:
                raise
            time.sleep(0.01)


class LocalStore(SessionsMixin, MailMixin, QuestionsMixin, TasksMixin, AlertsMixin, QueueMixin, ManagedMixin,
                 MachinesMixin, FansMixin, CompactionsMixin, TeamDocsMixin):
    """Direct SQLite WAL store. All public methods take & return JSON-serializable values."""

    def __init__(self, config: DasteamConfig) -> None:
        self.config = config
        self._config_lock = threading.Lock()
        self._config_sig = config_signature(config.home)
        self._bad_config_sig: Any = None
        self.db_path = config.db_path
        self.busy_timeout_s = 5.0
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        assert_sqlite_safe_fs(self.db_path, allow_unsafe=config.allow_unsafe_fs)
        self.artifacts = ArtifactStore(config)
        self._manifests: dict[str, tuple[str, dict[str, Any]]] = {}  # `QueueMixin._manifest`
        self._anchor = self._init_db()
        # Closed on garbage collection or at interpreter exit, whichever comes first.
        self._close_anchor = weakref.finalize(self, self._anchor.close)

    def reload_config(self) -> bool:
        """Reload `config.toml` when its stat signature changed.

        Thread-safe and fail-safe: a momentarily malformed or unreadable file keeps the
        previous configuration in use and logs once per bad file signature to stderr.
        Startup-bound settings (`home`, `url`, `daemon_token`, `allow_unsafe_fs`,
        `artifacts_dir`) are preserved. Returns True when a new config was loaded.
        """
        home = self.config.home
        sig = config_signature(home)
        if sig == self._config_sig or sig == self._bad_config_sig:
            return False
        with self._config_lock:
            sig = config_signature(home)
            if sig == self._config_sig or sig == self._bad_config_sig:
                return False
            cur = self.config
            try:
                fresh = load_config(
                    home=cur.home,
                    url=cur.url,
                    token=cur.daemon_token,
                    allow_unsafe_fs=cur.allow_unsafe_fs,
                )
            except Exception as e:
                self._bad_config_sig = sig
                print(
                    f"dasteam store: config.toml: {e} (keeping previous config)",
                    file=sys.stderr,
                    flush=True,
                )
                return False
            fresh = dataclasses.replace(
                fresh,
                url=cur.url,
                daemon_token=cur.daemon_token,
                artifacts_dir=cur.artifacts_dir,
            )
            self.config = fresh
            self.artifacts.config = fresh
            self._config_sig = sig
            self._bad_config_sig = None
            return True

    def close(self) -> None:
        """Release the anchor connection (see `_init_db`)."""
        self._close_anchor()

    def wal_bytes(self) -> int:
        """The size of the WAL file (`dasteam status`)."""
        return checkpoint.wal_bytes(self.db_path)

    def lock_holders(self, names: list[str]) -> dict[str, dict[str, Any] | None]:
        """The holder of each named daemon lock in this store's home (`platform.singleton.holder`):
        how a host whose store is remote sees the daemons that are one per store (`daemon.roles`).
        Only its host, pid and commit: the lock also records the holder's command line (argv),
        which a daemon started with `--token` on it would show, and is not returned."""
        bad = [n for n in names if not n.endswith(".lock") or n.startswith(".") or "/" in n or "\\" in n]
        if bad:
            raise UsageError(f"not a lock name: {bad[0]!r}")
        holders = {n: singleton.holder(self.config.home / n) for n in names}
        return {n: None if h is None else {k: h[k] for k in ("host", "pid", "commit") if k in h}
                for n, h in holders.items()}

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
            conn.execute(f"PRAGMA wal_autocheckpoint = {checkpoint.limit_pages(self.config.home)}")
            conn.execute(f"PRAGMA journal_size_limit = {checkpoint.WAL_LIMIT_BYTES}")
        return conn

    @contextmanager
    def _tx(self, *, write: bool = True) -> Iterator[sqlite3.Connection]:
        """One transaction on its own connection. One that takes `slowlog.SLOW_S` is logged with
        its parts: `lock_s`, the wait for the write lock; `body_s`, the caller's statements;
        `end_s`, the commit (with a checkpoint, when one is due) and the close."""
        start, thread = time.perf_counter(), slowlog.ThreadTimes()
        began = ended = None
        try:
            conn = self._connect(readonly=not write)
        except sqlite3.OperationalError as e:
            if _is_busy(e):
                raise StoreBusy(str(e)) from e
            raise
        opened = time.perf_counter()
        try:
            if write:
                conn.execute("BEGIN IMMEDIATE")
            began = time.perf_counter()
            try:
                yield conn
            finally:
                ended = time.perf_counter()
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
            now = time.perf_counter()
            if now - start >= slowlog.SLOW_S:
                got = began if began is not None else now  # never got the lock: all of it was the wait
                done = ended if ended is not None else got
                name, caller = slowlog.names()
                slowlog.write(self.config.home, "store", name, caller, now - start, write=write,
                              open_s=opened - start, lock_s=got - opened, body_s=done - got, end_s=now - done,
                              busy=began is None, **thread.fields())

    def _init_db(self) -> sqlite3.Connection:
        """Create the schema and return the store's anchor connection.

        The anchor stays open and idle for the store's lifetime. Closing the last
        connection to a WAL database checkpoints it and deletes the WAL under an
        exclusive lock, which stalls every other reader and writer, and the next
        open must rebuild the WAL index. With per-operation connections that
        happened whenever the database was momentarily idle; an open anchor in
        any process prevents it, and checkpoints are passive (`checkpoint`)
        instead. WAL mode is persistent in the file, so it is set only here.

        Several threads and processes may open a new store at once (the roles of `serve` do): its
        schema and version commit together, so another opener sees no table or a current store.
        """
        conn = sqlite3.connect(
            str(self.db_path), timeout=5.0, isolation_level=None, check_same_thread=False
        )
        try:
            conn.execute("PRAGMA busy_timeout = 5000")
            _set_wal(conn)
            # The tables before the version: read the other way round, a store created in between
            # would show its tables with the version from before them.
            new = conn.execute("SELECT COUNT(*) FROM sqlite_master WHERE type = 'table'").fetchone()[0] == 0
            version = conn.execute("PRAGMA user_version").fetchone()[0]
            if not new and version < MIGRATION_FLOOR:
                raise RuntimeError(f"{self.db_path} is at schema version {version}, below {MIGRATION_FLOOR}, "
                                   f"the oldest this dasteam opens: open it once with {FLOOR_RELEASE}")
            if new:  # the schema script makes it current; it changes nothing where another opener was first
                conn.executescript(f"BEGIN IMMEDIATE;\n{SCHEMA_SQL}\nPRAGMA user_version = {SCHEMA_VERSION};\nCOMMIT;")
            else:
                conn.executescript(SCHEMA_SQL)
            self._migrate(conn, SCHEMA_VERSION if new else version)
        except BaseException:
            conn.close()
            raise
        return conn

    def _migrate(self, conn: sqlite3.Connection, version: int) -> None:
        """Bring a database of version `version` (its `user_version` before the schema script ran)
        forward in place, additive only, so older processes keep working.

        A database without tables is new: the schema script made it current. One older than
        `MIGRATION_FLOOR` is refused before the schema script touches it: the dasteam that
        migrates it (`FLOOR_RELEASE`) must open it first. A later version adds its step below
        the floor's check, as `if version < N:` with what changed, and raises `SCHEMA_VERSION`;
        `ALTER TABLE ... ADD COLUMN` of a nullable column without a default rewrites no row, and
        processes from before it name their columns, so the column is invisible to them. The
        check and the change run in one write transaction, so concurrent openers apply it once.
        """
        if version >= SCHEMA_VERSION:
            return
        conn.execute("BEGIN IMMEDIATE")
        try:
            cur = conn.execute("PRAGMA user_version").fetchone()[0]
            if cur < 51:
                jcols = {r[1] for r in conn.execute("PRAGMA table_info(jobs)").fetchall()}
                if "approval_msg_id" not in jcols:
                    conn.execute("ALTER TABLE jobs ADD COLUMN approval_msg_id INTEGER REFERENCES messages(id)")
                conn.execute(
                    "UPDATE jobs SET approval = 'lapsed' "
                    "WHERE approval = 'pending' AND state IN ('done','failed','cancelled')"
                )
            # 52: the table `machine_names`, created by the schema script.
            if cur < 53:
                hcols = {r[1] for r in conn.execute("PRAGMA table_info(shard_history)").fetchall()}
                if "cpu_contended" not in hcols:
                    conn.execute("ALTER TABLE shard_history ADD COLUMN cpu_contended INTEGER")
            # 54: the table `subagent_starts`, created by the schema script.
            if cur < 55:
                # `managed_teams` was keyed by its host (one team per host): keyed by its topic, with the
                # same columns, so processes from before it go on reading and writing it by name.
                keyed = [r[1] for r in conn.execute("PRAGMA table_info(managed_teams)").fetchall() if r[5]]
                if keyed == ["host"]:
                    cols = ("host, topic, socket, prompt_template, resume_template, reset_template, bridge_token, "
                            "bridge_url, created_at")
                    conn.execute(
                        "CREATE TABLE managed_teams_55 (host TEXT NOT NULL, topic TEXT PRIMARY KEY REFERENCES topics(name), "
                        "socket TEXT NOT NULL, prompt_template TEXT, resume_template TEXT, reset_template TEXT, "
                        "bridge_token TEXT NOT NULL, bridge_url TEXT, created_at REAL NOT NULL, UNIQUE (host, socket))")
                    conn.execute(f"INSERT INTO managed_teams_55({cols}) SELECT {cols} FROM managed_teams")
                    conn.execute("DROP TABLE managed_teams")
                    conn.execute("ALTER TABLE managed_teams_55 RENAME TO managed_teams")
            if cur < 56:
                # 56: per-member written/read `.md` files table (idempotent with SCHEMA_SQL).
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS member_md_files (
                        root_agent_key  TEXT NOT NULL,
                        member_disp     TEXT NOT NULL,
                        machine         TEXT NOT NULL,
                        path            TEXT NOT NULL,
                        last_write_at   REAL,
                        last_read_at    REAL,
                        created         INTEGER NOT NULL DEFAULT 0,
                        updated_at      REAL NOT NULL,
                        PRIMARY KEY (root_agent_key, machine, path)
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_member_md_files_root "
                    "ON member_md_files(root_agent_key, updated_at DESC)"
                )
            if cur < 57:
                scols = {r[1] for r in conn.execute("PRAGMA table_info(shards)").fetchall()}
                if "attempt_timeout" not in scols:
                    conn.execute("ALTER TABLE shards ADD COLUMN attempt_timeout TEXT")
            if cur < 58:
                hcols = {r[1] for r in conn.execute("PRAGMA table_info(shard_history)").fetchall()}
                for col, kind in (("worker", "TEXT"), ("build_inputs", "TEXT"), ("outputs_there", "INTEGER")):
                    if col not in hcols:
                        conn.execute(f"ALTER TABLE shard_history ADD COLUMN {col} {kind}")
            if cur < 59:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS compactions (
                        id            INTEGER PRIMARY KEY AUTOINCREMENT,
                        member        TEXT NOT NULL,
                        member_disp   TEXT NOT NULL,
                        cli           TEXT NOT NULL,
                        trigger       TEXT NOT NULL,
                        summary_size  INTEGER,
                        restore_size  INTEGER,
                        tokens_before INTEGER,
                        tokens_after  INTEGER,
                        session_id    TEXT,
                        step_index    INTEGER,
                        metadata_json TEXT,
                        created_at    REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_compactions_member ON compactions(member, created_at DESC)"
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_compactions_created ON compactions(created_at DESC)"
                )
            if cur < 60:
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS team_mission (
                        topic      TEXT PRIMARY KEY REFERENCES topics(name),
                        body       TEXT NOT NULL,
                        version    INTEGER NOT NULL DEFAULT 1,
                        updated_by TEXT NOT NULL,
                        updated_at REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS team_mission_history (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        topic      TEXT NOT NULL REFERENCES topics(name),
                        version    INTEGER NOT NULL,
                        body       TEXT NOT NULL,
                        changed_by TEXT NOT NULL,
                        changed_at REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_team_mission_history_topic ON team_mission_history(topic, version DESC)"
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS team_rules (
                        id          INTEGER PRIMARY KEY AUTOINCREMENT,
                        topic       TEXT NOT NULL REFERENCES topics(name),
                        rule_num    INTEGER NOT NULL,
                        text        TEXT NOT NULL,
                        source      TEXT,
                        added_by    TEXT NOT NULL,
                        added_at    REAL NOT NULL,
                        dropped_by  TEXT,
                        dropped_at  REAL,
                        drop_reason TEXT,
                        UNIQUE(topic, rule_num)
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_team_rules_topic ON team_rules(topic, rule_num)"
                )
                conn.execute(
                    """
                    CREATE TABLE IF NOT EXISTS team_rules_history (
                        id         INTEGER PRIMARY KEY AUTOINCREMENT,
                        topic      TEXT NOT NULL REFERENCES topics(name),
                        rule_num   INTEGER NOT NULL,
                        action     TEXT NOT NULL,
                        text       TEXT,
                        source     TEXT,
                        why        TEXT,
                        changed_by TEXT NOT NULL,
                        changed_at REAL NOT NULL
                    )
                    """
                )
                conn.execute(
                    "CREATE INDEX IF NOT EXISTS idx_team_rules_history_topic ON team_rules_history(topic, id DESC)"
                )
            if cur < 61:
                mmcols = {r[1] for r in conn.execute("PRAGMA table_info(managed_members)").fetchall()}
                if "offers" not in mmcols:
                    conn.execute("ALTER TABLE managed_members ADD COLUMN offers TEXT")
                if "offers_updated_at" not in mmcols:
                    conn.execute("ALTER TABLE managed_members ADD COLUMN offers_updated_at REAL")
                if "offers_history" not in mmcols:
                    conn.execute("ALTER TABLE managed_members ADD COLUMN offers_history TEXT NOT NULL DEFAULT '[]'")
            if cur < 62:
                if "account" not in {r[1] for r in conn.execute("PRAGMA table_info(managed_members)").fetchall()}:
                    conn.execute("ALTER TABLE managed_members ADD COLUMN account TEXT")
            if cur < SCHEMA_VERSION:
                conn.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")
            conn.execute("COMMIT")
        except BaseException:
            conn.execute("ROLLBACK")
            raise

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
