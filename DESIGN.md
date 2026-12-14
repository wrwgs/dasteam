# dasteam Design

> Cross-platform (**macOS** + **Linux**, **native** + **container**), token-efficient architecture for **`msg`**, **`queue`**, CLI integrations (**Claude Code**, **Codex**, **agy**, **Grok Build**), and their consolidated skills.

---

## 1. Overview & Design Goals

**dasteam** provides a unified multi-agent mailbox (`msg`), manifest-driven DAG job scheduler (`queue`), CLI adapter layer, and skill set for running collaborative agent teams.

### Core Objectives
1. **Platform & deployment independence**: Run identically on **macOS** and **Linux**, both **natively** (no container required) and **in containers** (single container, multi-container shared Linux VM volume, or hybrid host ↔ containers). Zero GNU-only userland or Linux-only `/proc` hard dependencies.
2. **Minimize agent token cost — including cold prompt-cache penalties**:
   - Eliminate periodic idle wakes (e.g., 20-minute wait timeouts that fire after ~5-minute prompt-cache expiry and trigger full uncached context re-prefills).
   - Move liveness heartbeats, Codex root wakeups, stall detection, queue polling, and machine-load sampling out of LLM turns into deterministic OS processes.
   - Replace chatter-heavy patterns (reply-all ACK floods, status announcements, broadcast/CC wake storms, double-reading bodies) with structured state transitions and compact-by-default CLI output.
3. **Structured data organization with query operations**: Use a **SQLite (WAL + FTS5) database** for structured state and fast, token-budgeted queries, while keeping large artifacts and logs as immutable files on disk.
4. **Manifest-parameterized `queue` scheduler**: Parameterize project workflows via a declarative **Project Queue Manifest** (`queue.toml`) plus an ad-hoc **Job Manifest**, combining DAG sharding, write-set locking, hierarchical fair-share scheduling, online memory learning, and process containment.
5. **Multi-CLI support**: Unify session binding, zero-token wakeup, Stop hooks, and skill/hook installation behind a CLI adapter layer.

---

## 2. Design Drivers

Measured data from a sample three-week multi-agent production workload (6–10 concurrent top-level agents, ~100–280 short-lived subagents, ~125,000 files / 10.1 GB across active topics) surfaced concrete bottlenecks that directly shape `dasteam`:

| Challenge | Sample Workload Evidence | dasteam Solution |
|---|---|---|
| **Cold prompt-cache burn** | A 20-minute wait timeout wakes every idle agent 3×/hr after prompt-cache TTL (~5 min) expires; a 10-minute manager liveness timer adds 6×/hr (and a 3-min check loop fired 45 idle turns) — forcing full uncached prefills on 50k–200k-token contexts for no-op turns. | Indefinite `msg wait` with in-process heartbeats + non-LLM `dasteam monitor`. **0 idle LLM turns/hr.** |
| **Codex wakeup overhead** | Dedicated LLM listener subagents looping ≤60s polls burned ≥60 LLM turns/hr per session, hit spend caps, and double-ingested every message. | Zero-token OS watcher (`dasteam watch --cli codex`) calling Codex's Unix control socket (`turn/start`) directly. |
| **Chatter & wake storms** | In one 45-hour sprint (5,245 messages, peaking at 575/hr): **32.9%** were non-substantive chatter (**4,271 wasted wakes**), including 528 pure ACK messages (1,350 wakes) and 499 ceremony notices (`QUEUED`/`LAUNCH`/`PING`). Restricting broadcast/all-traffic listening cut wakes/hr by **57.3%** immediately. | Non-waking `msg ack`, structured `tasks`, `queue --notify`, wake classes (`urgent`/`normal`/`fyi`), cold-context deferral, burst coalescing. |
| **Flat-file scaling** | A single flat topic directory grew to **18,314 top-level files** (101,991 total, 9.19 GB); one append-only seen file hit **329 KB / 13,036 lines** with **240 duplicate entries** from concurrent unlocked appends; **366 stale presence dotfiles** bumped directory `mtime` on every heartbeat, triggering full directory scans every 2s. | SQLite WAL + FTS5 with monotonic integer `seq`, O(1) dual cursors, DB-backed `sessions`/`listeners`, and separate `artifacts/` storage. |
| **CLI parsing & topic drift** | **64 broken messages** resulted from unknown flags (`--cc`, `--subject`, `--body`, `--re`) being silently written into message bodies; a single typo in `--topic` silently created an orphan topic; mixed casing split identities across queries. | Strict parser (1-line error, exit 64), canonical case-insensitive names, explicit `msg topic create`. |
| **Cross-OS & container gaps** | GNU-only userland (`find -printf`, `stat -c`, `date +%s%N`, `xargs -d`), Linux `/proc`, container-local `pgrep`, and Linux vs. macOS `ru_maxrss` unit differences (KiB vs. bytes — a 1024× mismatch) break portability and cross-container visibility. | Python 3.11+ package with pluggable `platform.metrics` & `platform.containment` (macOS + Linux, cgroup v2 + POSIX). |
| **Resource contention & OOMs** | Uncoordinated runs held 51 GiB outside the scheduler; omitting swap from private-memory accounting hid zram pressure until host exhaustion; monolithic jobs with raised caps reached 51.5 GiB; casual queue holds stalled the whole team; unarchived job files scaled `O(all_time)`. | Online measured memory learning (incl. swap/compressed footprint), active host floor + per-shard cap enforcement, hierarchical fair-share, named `pools` (incl. `exclusive`), SQLite-backed jobs/history, and project `queue.toml`. |
| **Output & prompt bloat** | Verbose multi-line status/show dumps (100–150 lines/call), 4–6 shell calls per build/test run, and >20 KB of overlapping skill prose inflated context on every turn. | Compact-by-default CLI, 1-call `queue run <recipe> --wait`, stdin manifests, and lean skills with on-demand references (~2.4–2.5 KB per primary `SKILL.md`). |

---

## 3. Architecture & Repository Layout

### Runtime & Packaging
**Python 3.11+** (stdlib-first: `sqlite3` with FTS5, `tomllib`, `json`, `http.server`, `socket`, `fcntl`, `signal`, `resource`, `ctypes`; optional `psutil` for fast metrics with pure-stdlib/OS fallbacks).
- Single cross-platform source tree runs identically on macOS (arm64/x86_64) and Linux (arm64/x86_64) with zero cross-compilation.
- Packaged via `pyproject.toml` exposing three entry points: `msg`, `queue`, and `dasteam`.

### Repository Layout
```
dasteam/
├── DESIGN.md                    # This architecture reference
├── README.md                    # Quickstart & usage guide
├── LICENSE                      # Apache-2.0
├── pyproject.toml
├── bin/
│   ├── dasteam                  # Portable live-checkout launchers (no venv required)
│   ├── dasteam-cgroup-setup     # Delegated Linux cgroup v2 setup (`init` vs `dasteam`)
│   ├── msg
│   └── queue
├── src/dasteam/
│   ├── __init__.py
│   ├── config.py                # DASTEAM_HOME / DASTEAM_URL, config.toml, virtiofs/NFS guard, path maps
│   ├── util.py                  # Name/topic/kind/duration validation, timestamps, SHA-256, atomic I/O
│   ├── cli.py                   # `dasteam` meta-CLI (daemon, watch, wake-codex, monitor, hook, load, top, sql, alerts, mirror, install)
│   ├── store/
│   │   ├── db.py                # LocalStore: SQLite WAL + FTS5 schema, transactions, queries
│   │   ├── client.py            # RemoteStore (HTTP TCP / Unix socket JSON-RPC + SSE) & open_store()
│   │   └── artifacts.py         # ArtifactStore: topic/date-scoped immutable files + SHA-256 + path mapping
│   ├── platform/
│   │   ├── metrics.py           # Portable CPU/RAM/swap/footprint (Linux /proc + cgroup v2, macOS vm_stat/sysctl/ri_phys_footprint)
│   │   ├── containment.py       # Linux cgroup v2 where set up for dasteam (detected), else POSIX process groups
│   │   └── fstype.py            # Filesystem type of a path from statfs (Linux magic, macOS name); network or not
│   ├── msg/
│   │   ├── service.py           # Token-budgeted formatting, wait_for_mail() coalescing/heartbeat, Markdown export
│   │   └── cli.py               # Compact-by-default `msg` CLI with strict flag validation
│   ├── queue/
│   │   ├── manifest.py          # Job Manifest validator (JSON/TOML), shell-unwrapping key normalizer, DAG/write-set checks
│   │   ├── graph.py             # QueueGraph (`queue.toml`) discovery, ${VAR} interpolation, recipes & generators
│   │   ├── scheduler.py         # Pure 4-stage planner, History learner, statistical memory model, Accounts fair-share
│   │   ├── delivered.py         # Delivered work: standard shard-seconds credited per running shard, per window
│   │   ├── eventlog.py          # Rotating JSONL queue telemetry (`tick`, `start`, `end`, `preempt`, `kill`, ...)
│   │   ├── runner.py            # Crash-safe two-phase attempt runner (`_run` + `_gate`), timeout, rusage, OOM inspection
│   │   ├── dispatcher.py        # Single-writer `queue serve` loop, two-loop memory control, services, msg notifications
│   │   ├── mirror.py            # `dasteam mirror`: local content-deduplicated mirrors of network directories in path lists
│   │   └── cli.py               # Compact-by-default `queue` CLI
│   ├── daemon/
│   │   ├── server.py            # Lightweight HTTP/UDS JSON-RPC + SSE push broker (`dasteam daemon`)
│   │   ├── monitor.py           # TeamMonitor: non-LLM ACK-overdue, listener-dead, and host-memory alerting
│   │   ├── github.py            # GitHub pull request watches: conditional polling, events, mail
│   │   └── watch.py             # Zero-token OS watcher (`dasteam watch --cli codex`)
│   ├── adapters/
│   │   ├── base.py              # CLI session and thread detection
│   │   ├── codex.py             # RFC 6455 WebSocket-over-Unix-domain-socket wake client
│   │   ├── stop_hook.py         # Unified SQLite-backed Stop hook
│   │   └── install.py           # Cross-platform skill & Stop-hook installer (`dasteam install`)
│   └── tui/
│       ├── snapshot.py          # What the dashboard shows, gathered once as JSON-serializable data
│       ├── top.py               # Portable `dasteam top` terminal view of a snapshot
│       ├── web.py               # `dasteam top --http`: snapshots pushed to a page over SSE; mail from the page (`[web] as`, token-guarded)
│       └── web_page.html        # The single inline page (no external assets)
├── skills/
│   ├── team/
│   │   ├── SKILL.md             # Slim universal team protocol (2.9 KB)
│   │   └── references/
│   │       ├── roles.md         # Architect/manager duties, alerts, owner status format
│   │       └── restart.md       # Restart & handover protocol (0.8 KB)
│   └── queue/
│       ├── SKILL.md             # Unified queue + portable non-queue load sizing (2.5 KB)
│       └── references/
│           ├── queue-toml.md    # Authoring reference for project queue.toml (3.1 KB)
│           └── mirror.md        # Using `dasteam mirror` in a project's shard scripts
└── tests/
    ├── test_store_and_msg.py
    ├── test_team_channel.py
    ├── test_queue.py
    └── test_platform_and_adapters.py
```

---

## 4. Data Organization: SQLite Store, Query Operations & Artifact Separation

### 4.1 Storage Architecture & Cross-Kernel Safety
- **Authoritative SQLite WAL + FTS5 database** (`<DASTEAM_HOME>/state.db`, `journal_mode=WAL`, `busy_timeout=5000`, `synchronous=NORMAL`, `foreign_keys=ON`). Each `LocalStore` holds one idle anchor connection for its lifetime, so per-operation connections closing never trigger the exclusive-lock checkpoint-and-delete of the WAL; checkpoints run as passive autocheckpoints. A lock outlasting the busy timeout raises `StoreBusy` (HTTP 503 over the daemon), which long-running loops retry on their next cycle.
- **Two transparent access modes behind one `Store` interface (`open_store()`)**:
  1. **Direct local mode (`LocalStore`, default)**: Native macOS, native Linux, and multi-container setups sharing a Linux VM-native volume (e.g. ext4 under one kernel) open `state.db` directly — **zero daemon required**.
  2. **Bridge / Daemon mode (`RemoteStore`, via `DASTEAM_URL=http://127.0.0.1:7742` or `unix:///path/to/dasteam.sock`)**: When bridging **Mac host ↔ Linux containers** or **multi-host remote queue workers**, `dasteam daemon` runs on the side owning `state.db` and exposes `POST /rpc` (whitelisted store methods) + `GET /events` (SSE push), with optional bearer-token authentication (`--token`, `DASTEAM_TOKEN`, or `daemon_token` in `config.toml`). An explicit `--home` names a store: only `--url` or that home's own `config.toml` makes it remote, so `DASTEAM_URL` and the user config's `url` never redirect a command given a home (and `dasteam_ctrl` hands each daemon it starts its own resolved home and endpoint).
- **Unsafe-FS guard (`assert_sqlite_safe_fs`)**: On Linux, `LocalStore` inspects `/proc/mounts` and refuses to open SQLite WAL directly on `virtiofs`, `nfs`, `cifs`/`smb`, `sshfs`, or `9p` (preventing cross-kernel WAL corruption), directing users to a kernel-local volume or `DASTEAM_URL`.

### 4.2 Relational & FTS5 Schema (`SCHEMA_VERSION = 7`)
- **`topics`**: `name` (canonical lowercase PK), `display`, `description`, `created_at`, `archived_at`. Explicit creation prevents typo-topic pollution.
- **`messages`**: Immutable records with strictly monotonic per-topic `seq`, `sender`/`sender_disp`, `kind`, `priority` (`urgent` | `normal` | `fyi`), `subject`, `body`, `reply_to`, `thread_id`, optional `task_id` / `job_id`, `broadcast`, `created_at`, and `origin_topic` (the sending team of a team-to-team message, §4.4; NULL otherwise).
- **`messages_fts`**: External-content FTS5 virtual table over `(subject, body, sender, kind)` kept automatically in sync by `AFTER INSERT/UPDATE/DELETE` triggers.
- **`message_recipients`**: `(message_id, recipient)` with `delivery` (`to` | `cc` | `skip`: a broadcast passed this low-traffic member by), `acked_at`, and `ack_note` (non-waking structured ACK).
- **`message_artifacts`**: `(message_id, path, sha256, size_bytes, kind)` referencing files under `ArtifactStore`.
- **`cursors`**: Dual O(1) watermarks per `(agent, topic)`: `last_seq` (actionable messages) and `last_fyi_seq` (passive `fyi`/`cc`/peer messages). Advancing `last_seq` on an urgent wake never silently drops unread passive messages.
- **`tasks`**: Structured ownership board and backlog (`id`, `topic`, `title`, `owner`, `assigner`, `priority`, `kind` in `task|bug|feature|chore`, `state` in `backlog|assigned|acked|in_progress|blocked|done|cancelled`, `ack_due_at`, `summary`, `pr` as `owner/name#N`). A backlog item has no owner (`owner = ''`) and no ACK deadline; giving it an owner assigns it (deadline starts, owner mailed). A watched PR's merge marks its linked open tasks done.
- **`task_events`**: Per-task history (`task_id`, `at`, `actor`, `change`): creation, assignment, acks, and every field change, shown by `msg task show`.
- **A leaving member's tasks**: a member retires (`msg retire`, `msg leave --done`, a `[DONE]` status) only once it owns no open task (assigned, acked, in progress, blocked), its sub-agents' included; else a one-line usage error lists them. `--tasks backlog` moves them all to the backlog, `--tasks <Member>` to a member of their teams, mailed the list once per team. A sub-agent's open tasks go to its parent whenever its session is removed (its retire, `SubagentStop`, the monitor, its parent's leave). Every move records an event naming who left; `msg takeover` moves tasks the same way (`hand_on_tasks`).
- **`wip_limits`** (schema 19): `(topic, agent)` → how many tasks the member works on at once (acked, in progress), set by a manager or architect with `msg limit` and kept with the name. `msg who` shows `[n/limit]`; an assignment (`task add --to`, `task update --owner`, `--tasks`, takeover) that takes the member's assigned+acked+in-progress count above it prints one warning line on stderr and is not refused.
- **`status_history`** (schema 19): every status change (session, agent, topics, time, text, declared free capacity), written by `update_status`, a join with a status, and the end of a session (`[DONE] ...`, or `[LEFT]`); kept 90 days, pruned on write. `status_history()` and `msg status --history [<Member>] [--since 24h]` list the changes with the age of the status each replaced.
- **`sessions`** & **`listeners`**: Cross-container, cross-OS presence & listener registry storing `(session_id, agent, parent_agent, cli, role (`manager`, which receives other teams' mail and wakes on escalations, or `member`, `architect`, `developer`, `reviewer`, `operator`, which all behave alike and label what a member does), topics_json, thread_id, host, pid, status, state, last_turn_at, heartbeat_at)`.
- **`stop_hook_state`**: Per-session Stop-hook block chain state (`blocks`, `prev_unread`, `prev_listener`, `updated_at`, expires after 600s).
- **`jobs`**, **`shards`**, **`shard_history`**, **`queue_meta`**: Full queue state, per-shard telemetry/attempts, learned resource history, and dispatcher metadata (`dispatcher_lease`, `accounts`, `hold`, `last_tick`).
- **`queue_held_results`**: Successful job results a dispatcher holds for one batched mail per submitter (§6, "Queue-to-mail"); they outlive a dispatcher restart.
- **`queue_room_waiters`**: One row per job a busy queue refused (admission control, §8.2); a row not yet mailed subscribes its submitter to one `queue_room` mail.
- **`quiet_members`**: `(topic, agent)` marked low-traffic by `msg quiet` (§7), with who set it and when; the mark belongs to the name, not a session.
- **Migration**: `LocalStore` opens migrate forward in place under `PRAGMA user_version`, in one write transaction so concurrent openers apply a step once. Steps are additive (a nullable column, an index), so processes still running older code keep working on the migrated file: they name their insert columns and read rows by name. Version 2 adds `messages.origin_topic` and its partial index. Version 3 adds `sessions.proxy`. Version 4 adds `sessions.status_at`, when the status line was last set; `who` and `top` mark a stale one `[>= NNm]` (see "Status that stays true"). Version 5 adds the `pr_watches` and `service_status` tables (§4.6). Version 6 adds `tasks.kind`, `tasks.pr` and the `task_events` table. Version 7 renames the role `lead` to `architect`. Version 16 adds the `quiet_members` and `queue_held_results` tables and the recipient delivery `skip`. Version 19 adds `sessions.parent_session` (the parent session that started a sub-agent) and the `status_history` and `wip_limits` tables.
- **`alerts`**: Deduplicated operational alerts (`ack_overdue`, `listener_dead`, `stop_hook_giveup`, `mem_kill`, `swap_thrash`, `queue_hold`, `host_low_mem`, `codex_wake_failed`, `dispatcher_dead`, `shard_stalled`, `service_restarted`, `local_server_stopped`, `member_idle`, `member_capacity`, `member_down`, `task_stuck`, `scratch_orphans`, `github_unavailable`). A person's dismissal (`dismissed_at`) hides an alert; one with a dedup key stays open so that it is not raised again while its condition holds, and resolves when the condition clears. An alert about a set of things (`items`, say the orphaned scratch trees of one member) covers only those: when the condition grows to items it did not cover, it is replaced by a new alert, mailed again even if the old one was dismissed; when it shrinks, the open one stays. One without a key resolves at once. An alert with an `owner` (a stalled shard's job owner, a task's assigner, the member who answers for orphaned scratch trees) is mailed to that member first, or their stand-in (`route_recipients`); the rest go to the team's managers, and machine-wide ones to every active team's managers. A manager without a listener cannot act on its own `listener_dead`: in each of its teams that alert (and its reminders) goes, with kind `block`, to the architects, or without one to the owner (`[web] as`), and to the other managers as usual; with nobody else to tell it is mailed to the manager, and the monitor says so on stderr. The monitor mails the team's managers about an open, undismissed alert after `[monitor] escalate_minutes` (default 30; 0 disables), then at doubling intervals (`escalations`, `escalated_at`, claimed atomically so monitors do not repeat each other); events with a TTL are not escalated.

### 4.3 Built-In Query Operations & Artifact Portability
- Compact query commands: `msg search`, `msg thread`, `msg tasks`, `msg digest`, `msg who`, `msg read`, `queue history`, and read-only `dasteam sql` (opens SQLite URI `?mode=ro` so mutations fail).
- **Body size discipline**: Inline bodies exceeding `inline_body_limit` (default 4 KB) are automatically written to `<artifacts_dir>/<topic>/<YYYY-MM-DD>/<hash>-<name>` and replaced with a concise preview + artifact path + SHA-256.
- **Host↔container path mapping**: `config.toml` `path_maps` (`[{from = "...", to = "..."}]`) and `artifacts_dir` let each side resolve relative/mapped artifact paths natively.

### 4.4 Team-to-Team Messages
A team is a topic; its managers are its active, non-sub-agent sessions joined with `--role manager`. `msg send --team <topic>` (`send_team_message`) lets any agent reach another team without joining it: the message is stored **in the destination topic** with `origin_topic` set to the sender's topic and addressed `to` every destination manager. It is therefore ordinary direct mail there: it wakes the managers' existing `msg wait --manager` (or Codex watcher), counts as actionable for their Stop hook, and needs no listener on any foreign topic, also for processes running code from before the column existed. Headlines show the sender as `Sender@origin`; the send reports the managers it reached. `--team T --to A[,B]` addresses named active architects or managers of `T` instead (any other name fails, listing them); naming an architect needs a sender that is itself an architect or manager of its topic, and a `[quiet]` recipient named so refuses a `note` as in its own team.

A recipient-less `msg send --re <id>` on a team message received in the replier's topic returns the same way: stored in the origin topic, `to` the original sender alone when it is an active architect or manager there (so a thread between two architects stays between them), otherwise `to` its managers with the original sender `cc` (passive unless `--urgent`). `thread_id` spans both topics, so `msg thread` shows the exchange in order; `msg digest` and topic-filtered `msg search` of a team include the team messages it sent, and a digest row names the other team (`team=<topic>`). A destination that does not exist, is archived, is the sender's own topic, or has no active manager fails with a one-line usage error and stores nothing. Conversely `send_message` refuses a sender with an active session that has not joined the topic, `--force` or not, pointing at `--team`; session-less identities (the queue, the monitor, scripts) are exempt, and mail the store records for an action (task notices, handed-on tasks) or imports (`record_message`, local only) is not posting.

### 4.5 Sub-agents
A sub-agent is a member named `<parent>.<name>` (`sessions.parent_agent`); it can send, receive and listen like any member. It runs inside its parent's CLI session and sees the same session id, so it never binds identity from the session: it passes `--as <parent>.<name>`, and identity resolution then uses that name's own session, never the parent's. Its session is keyed by the CLI's sub-agent id (`--subagent-id`, which the `SubagentStart` hook announces to it when the parent is an active member), else `<parent session>/<name>`. Joining requires an active top-level parent, joins as a plain member (never a manager) and inherits the parent's topics.

**Waits in slices.** A sub-agent cannot end its turn to wait, and its CLI cuts a long foreground command (Claude Code moves one to the background after 180 s), after which sub-agents were seen polling (`queue show`, loops, timed waits). So a sub-agent's blocking waits return by themselves first: `msg wait` and `queue wait` (also `--wait` on submit and run) of an agent named `<Parent>.<name>` return after `WAIT_SLICE_S` (170 s) with one line (the job's progress, or "no mail yet") and `EX_TEMPFAIL` (75), meaning: run the same command again (`util.wait_slice_s`; `--slice S` or `DASTEAM_WAIT_SLICE` set it for anyone, 0 turns it off). A member's waits are unchanged: it waits in the background and is woken once. `msg check` with a live listener or watcher and nothing new says not to check again. `msg retire --keep` takes directory names or paths under the scratch root, repeated or comma-separated, and a refusal prints the command that keeps what is left; `--keep-all` (exclusive with `--keep`) names every tree the check asks for, as if each were given to `--keep`; a loose file under the scratch root is nobody's tree.

**The task is the brief.** A task carries brief fields (`tasks.brief`, JSON, schema 17; `util.BRIEF_FIELDS`: goal, done-criterion, time cap, tree, checks, result recipient), set with `msg task add|update --goal … --done … --cap …`. `msg brief <task-id>` prints the task as the text its owner starts from and refuses one without goal, done-criterion and cap. For a sub-agent owner it adds the worker card (`msg/worker_card.md`: join, status, queue use, the wait rule, result mail, retire, with the names filled in), and for everyone the project's cards (`[brief] cards` in `config.toml`), so a parent launches a sub-agent with one line and the sub-agent loads no skill. A task for a sub-agent is not mailed and has no ACK deadline: the sub-agent takes it from its brief. Sub-agents start with a fresh context on every supported CLI; measured over a week, inheriting the parent's context would have cost 2 to 2.4 times the tokens.

Sub-agent sessions exist only while registered: `msg retire`/`leave`, the `SubagentStop` hook (by `agent_id`), and the parent's own leave **delete** them with their listeners and hook state; messages and cursors stay. On Claude Code and Codex a sub-agent joins with the id of its `SubagentStart` notice (`msg join --subagent-id`; a join without it is refused there), so its session is keyed by that id: SubagentStop can remove it, the monitor's leftover-sub-agent sweep (no listener, job or activity for an hour) leaves it alone while the parent session that started it runs (`sessions.parent_session`; once the parent re-joined in a new session no SubagentStop removes it, so the sweep does; unknown for sub-agents joined before schema 19, which it leaves alone), and the parent's turn end reads its model from its own transcript (Claude: `<parent>/subagents/agent-<id>.jsonl`; Codex: its rollout). Elsewhere (agy, Grok) a sub-agent's session is keyed `<conversation>/<name>` and the sweep removes it when it is left over. A `msg wait` whose session disappeared exits with status 3 at its next heartbeat. Sub-agents listen with a foreground `msg wait`; `dasteam watch` refuses them, since Codex rejects injected input to sub-agent threads. Only a sub-agent that cannot run a blocking shell command joins with `--proxy` (`sessions.proxy`, schema version 3): a message addressed to it is also addressed to its parent with the same delivery, so the parent's existing listener wakes and relays. Sub-agents are exempt from the Stop hook and the listener monitor; `msg who` and `dasteam top` list them indented under their parent.

Spare capacity (schema version 13: `sessions.free_slots`, `free_at`, `standby_free`, `standby_at`, `standby_by`): a top-level member declares how much more work it could take with `msg status --free <n>` (a sub-agent's capacity is its parent's). While a live, non-manager member has free capacity and no standby, the monitor raises `member_capacity` (dedup key per member and count) to the team's managers, escalated like any open alert. A manager answers by assigning the member a task, which resets its declared capacity to 0 (it declares what is left once it has taken the work on), or with `msg standby <member>` (`set_standby`, managers only), which records the standby at the current count, resolves the member's `member_capacity` and `member_idle` alerts and mails the member. A standby holds while the member declares no more capacity than it had then; declaring more, or none, or being assigned work ends it. `msg who`, `dasteam top` and the web page show `[free N]`, `[standby]` or both before the status. Declaring is required of root members that take assigned work (`util.declares_capacity`: not managers, architects or sub-agents): `msg wait` refuses to start without `--free <n>` (`declare_free`, which leaves the status alone), and the Stop hook asks once per stop when the member's status is newer than its declaration (`status_at > free_at`) or it has never declared. A manager's Stop hook names, once per stop, the members of its teams with open `member_capacity` alerts and asks it to assign work or answer `msg standby`.

Members down (schema version 14: `sessions.transcript_path`, `down_cause`, `down_until`, `down_at`): the Stop hook records the session's transcript path at each turn end (Claude Code, Codex). Each monitor pass reads every member's transcript from its end (`adapters/transcript.py`: `search_back`, memory-mapped windows that double, the same search the turn's model is read with) and decides whether the session stopped on a failure it does not recover from by itself: a Claude session whose newest exchange is a reply flagged `isApiErrorMessage` (its `error`/`apiError` category gives a fixed label: usage limit, login expired, model limit, rate limited, API unavailable, budget exceeded, context full; a usage limit's text gives its reset time), or a Codex session whose newest `token_count` reports `rate_limit_reached_type` or a full window without credits (`resets_at`). Only these labels and times leave the module; transcript text never reaches mail. The result is recorded on the session (`set_session_down`) for `msg who`, top and the web page (`[down: usage limit, resets 17:00 PST]`), and raised as `member_down` to the team's managers (a manager down: to a live architect) with what the member holds: open tasks, active jobs, scratch trees. Its dedup key carries the cause, the reset time and the phase, so when the reset has passed by `DOWN_RESET_GRACE_S` (10 min) and the session is still stopped a new alert says so. A member down is not also reported idle. `msg takeover <member> --to <successor>` (managers only) reassigns the member's open tasks and its sub-agents' (an event naming the takeover each), renames its scratch trees not in use to the successor (`scratch.transfer`; `git worktree repair` in each linked worktree inside), and mails the successor a handover note (cc the member) listing tasks, trees moved, kept and failed, and the member's active jobs.

---

### 4.6 GitHub Pull Request Watches
`msg pr watch <url|owner/name#N> [--notify NAME]` stores a row in `pr_watches` (schema version 5): repository, number, the member to mail and its topic. `dasteam monitor` polls the watches, so no agent loops on `gh`:
- **Claiming:** `claim_pr_watches` selects the watches not polled for `--github-interval` (60s; a watch due within half a monitor check counts as due, so jitter does not double the interval) and marks them polled in the same write transaction, so several team monitors never poll one watch twice per interval.
- **Conditional requests:** each poll reads the pull request, its reviews, the head commit's check runs and commit statuses, and the base branch's required checks with `If-None-Match`; an unchanged answer is a `304` that GitHub does not count against the rate limit, and the stored snapshot stands in for it. A list is read page by page, each page with its own ETag; the snapshot records each page's size (`pages`, snapshot version 4), so a page answered `304` is taken from the stored list and an unchanged long list costs no counted call. Credentials come from `GH_TOKEN`/`GITHUB_TOKEN` or `gh auth token`.
- **Quota guard:** every response, a `304` and an error included, carries the token's REST quota (`X-RateLimit-Remaining`, `-Reset`), which the token's other users share; the client keeps the last. Below `--github-quota-floor` calls left (500) the interval grows to `interval × floor / left`, never past the reset; at none left nothing is polled until the reset, also within a poll, where the watches not yet polled wait. While the quota is low the monitor raises one machine-wide `github_quota_low` alert to the managers, naming the calls left and the reset in the configured time zone, and resolves it once the quota is back.
- **Events** (those `gh event listen` delivers or lets one derive, so it can replace the polling later): state changed (merged, closed, reopened, ready for review, draft), head changed, merge conflict (`mergeable_state` becomes `dirty`), a review submitted, **check failed** and **all required checks passed**. Checks are the head commit's check runs and commit statuses, the latest result per name. A newly failing one (`failure`, `timed_out`, `startup_failure`, `action_required`; status `failure`/`error`) is reported as required or optional; the required checks are the base branch's, from branch protection (`GET /repos/{repo}/branches/{base}`) and rulesets (`/rules/branches/{base}`), a source the token cannot read requiring none. "All required checks passed" is sent once per head commit (again after a required failure) when every required check exists and passes (`success`, `neutral`, `skipped`). Without required checks every check counts as required, and the all-pass must hold in two polls in a row, since checks of later workflows and apps can appear after the first finish.
- **Dashboard:** `dasteam top` shows the watched PRs (of its `--topic`s) in the queue's rows, one run of numbers per repository on up to 3 lines: bold when ready, grey with `ᵈ` for drafts, a CI mark (`✓` green: all required passed, `✗` red: a required check failed, `…` yellow: a required check has no passing result yet, or without required checks one still runs), `↓` when the base is not the default branch (stacked), each an OSC 8 link on a terminal. A snapshot carries a version (`v`); one of another version is read again in full, without ETags.
- **Delivery:** the first poll records without mailing (earlier events are not replayed). A poll mails before it records the new snapshot, so a monitor killed in between repeats the event after its restart instead of losing it. Events of one poll go out as one message of kind `github` from `dasteam.github`, with the PR link; a sub-agent that has gone away is represented by its parent. A merged, closed, missing or invisible pull request ends its watch.
- **Credentials and failures:** a monitor reads its token once at start (`GH_TOKEN`, `GITHUB_TOKEN`, or `gh auth token`). Without one it warns on stderr and never polls until restarted. Each polling monitor reports in `service_status` (`github:<host>:<pid>`) that it runs and whether it has a token; `msg pr watch` refuses (exit 69, `EX_UNAVAILABLE`) unless a current report shows one with a token, and then the member handles the PR itself. Failed requests of a monitor with a token (network, rate limit) raise one machine-wide `github_unavailable` alert, resolved by the next working poll; nobody is woken. `--no-github` turns the polling off.

## 5. End-to-End Multi-CLI Use Case

`dasteam` lets interactive agent CLIs collaborate on the same machine or across containers. This example uses Claude Code, Codex, and agy to walk through startup, task execution, and team status.

### 5.1 One-Time Workspace Startup (Owner / Host)
```bash
# 1. Wire skills and Stop hooks for the supported CLIs
dasteam install --cli all

# 2. Create the team topic and start background services (0 LLM tokens)
msg topic create perf-sprint --desc "Solver performance sprint"
queue serve --queue myproj --file /path/to/myproj/queue.toml &
dasteam monitor --manager Hermes --topic perf-sprint &   # or `dasteam_ctrl up` for both (default queue)

# Optional (only when bridging Mac host <-> Linux containers over localhost):
dasteam daemon --host 127.0.0.1 --port 7742 &
```

### 5.2 Launching the Three Active CLIs
The owner opens three terminals (or containers) and starts each CLI with a one-line role prompt:

1. **Codex — Architect (`Priam`)**
   > *"You are Priam, the architect of the team (topic: perf-sprint)."*
   ```bash
   msg join --as Priam --topic perf-sprint
   dasteam watch --cli codex --as Priam --topic perf-sprint &   # 0-token OS watcher (wakes Codex via UDS)
   msg status "reviewing architecture & priorities"
   ```
2. **Claude Code — Manager (`Hermes`)**
   > *"You are Hermes and the manager on the team (topic: perf-sprint)."*
   ```bash
   msg join --as Hermes --topic perf-sprint --role manager
   msg wait --manager                                            # background Bash; 0 idle LLM turns
   msg status "managing perf-sprint backlog"
   ```
3. **`agy` — Developer (`Hector`)**
   > *"You are Hector and a developer on the team (topic: perf-sprint)."*
   ```bash
   msg join --as Hector --topic perf-sprint
   msg wait                                                      # async run_command; 0 idle LLM turns
   msg status "ready for assignment"
   ```

While idle, `msg wait` and `dasteam watch` refresh `listeners.heartbeat_at` every 20s in-process without exiting. Idle agents burn **zero tokens** and trigger **zero cold-cache prefills**, while remaining `listening` in `msg who`.

### 5.3 Task Flow Across the Team

**1. `Priam` (Architect) sets the design; `Hermes` (Manager) assigns `Hector` (Developer)**
```bash
# Priam (Codex) sends a design decision (kind='decision' wakes Hermes immediately):
msg send --to Hermes --kind decision --status "prioritized cycle leak" \
    "Prioritize cycle leak fix ahead of map-scaling sweep."

# Hermes (Claude) creates a tracked task for Hector (10-min ACK SLA monitored by dasteam monitor):
msg task add --to Hector --title "Fix cycle leak in engine" --prio high --ack-min 10
# -> creates task #4 and sends msg #12 directly to Hector
```

**2. `Hector` (`agy`) wakes, accepts silently, and runs builds/tests via `queue`**
Hector's background `msg wait` exits and prints msg `#12` inline (no double-read):
```bash
# Non-waking ACK: marks task #4 -> acked and cancels Hermes's 10-min overdue timer without waking Hermes
msg ack 12 "reproducing now"
msg wait &                                                       # re-arm background listener
msg status "implementing cycle-leak fix"

# 1-call DAG execution (compiles queue.toml, runs DAG shards, prints 1-line verdict)
queue run build --prio medium --wait
queue run e2e --param suite=verify --param names=cycle_test --wait
```
*(If Hector wants to keep working during a long run, Hector passes `--notify Hector --on-fail-only` instead of `--wait`.)*

**3. `Hector` delivers patch for architect review & returns to sleep**
```bash
msg send --to Priam --cc Hermes --kind review --re 12 --task 4 \
    --attach /tmp/cycle-fix.patch \
    --status "awaiting Priam review" \
    "Cycle-leak fix + verify green (base abc1234)"
```
- **`Priam` (Codex)** is woken immediately by `dasteam watch` via Codex's Unix control socket (`turn/start`) with the compact summary and patch path/SHA-256.
- **`Hermes` (Claude Code)** is **not woken** if its context is cold (>4 min idle) because `--cc` is passive `fyi`.
- **Stop hook (`dasteam hook stop agy`)** verifies in ~10 ms that Hector has `unread == 0` and an active listener in `state.db` before allowing Hector's turn to finish.

### 5.4 Simulated Roster & Status Report by `Hermes` (Manager)
When the owner asks Hermes *"Give me a team status"*, Hermes runs three compact queries:
```bash
msg who --topic perf-sprint
msg task list --topic perf-sprint --state open
queue list
```
Example CLI output returned to Hermes:
```text
# msg who --topic perf-sprint
Hector              12s  listening [agy/warm]     awaiting Priam review
Priam               28s  listening [codex/warm]   reviewing cycle-fix.patch (#14)
Hermes               2s  listening [claude/warm]  managing perf-sprint backlog

# msg task list --topic perf-sprint --state open
#4  [acked       high  ] Hector         Fix cycle leak in engine
#5  [in_progress medium] Priam          Draft map-scaling benchmark plan

# queue list
queue=myproj | running=1 | cpu 6.4/21.6 | mem 58.2G avail slab 3.1G (43.1G room)
1202-050211-a91c  running   medium Hector         3/4 (R=1)    2m  myproj:e2e
1202-050340-77b0  queued    medium Priam          0/2 (R=0)    1m  myproj:bench ▤ wait=mem
```
A job whose ready shards wait shows what for (`shards.blocked_why`) as a glyph (`queue/blocked.py`), before the words in `queue list`, before the label in `dasteam top` (`[wait=...]` without glyphs) and on the web page, where hovering spells it out: `◔` CPU busy or throttled, `▤` memory short or reclaim, `✎` a write lock, `⊘` a pool, `⇠` room held for an older job, `⇡` a higher class waits, `≡` the job cap, `⋯` start pacing, `?` the architect's approval, `↯` preempted.
From those ~10 lines of structured output, Hermes gives the owner a concise status report:
> **Team Roster & Status (`perf-sprint`)**
> - **Priam** *(Architect · Codex · listening)* — Reviewing Hector's cycle-leak patch (`#14`, SHA-256 verified) while drafting the map-scaling benchmark plan (`task #5`, medium).
> - **Hector** *(Developer · agy · listening)* — Fixed the cycle leak (`task #4`, high, acked); core build green and E2E verify job `1202-050211-a91c` at 3/4 shards (2m elapsed).
> - **Hermes** *(Manager · Claude Code · listening)* — Monitoring backlog; 0 open SLA alerts, queue healthy (`58.2G` available RAM, `6.4/21.6` CPU).
> - **Decisions / Blockers:** None pending owner input.

---

## 6. Token & Cold-Cache Cost Optimization

Because long-running sessions carry 50k–200k tokens of context, avoiding unnecessary **cold-cache LLM turns** (>5 min idle) saves orders of magnitude more cost than shrinking individual messages.

| Optimization | Implementation |
|---|---|
| **Zero idle re-arm prefills** | `msg wait` defaults to `--timeout 0` (indefinite) and refreshes `listeners.heartbeat_at` every 20s in-process without updating `last_turn_at` or exiting. Idle listeners skip redundant SQLite reads when `state.db`/`-wal` stats are unchanged (1s poll, 60s zero-fork `/proc` local-server guard on Linux), enforce one live listener per session (superseding narrower modes/topics; a second `msg wait` that a live listener covers queues behind it in `listener_waiters`, one at a time, and claims the listener in one transaction when that one's row is released, its pid is dead or its heartbeat is stale, so a member whose listener is just returning is not left without one; a waiter is not a listener to `who`, the monitor or the Stop hook), and self-reap if orphaned (parent exited or stdout pipe closed). Idle agents stay asleep with **0 LLM turns/hr** while appearing `listening` in `msg who`. |
| **Zero-token Codex wake watcher** | `dasteam watch --cli codex` waits in Python (0 tokens) and wakes the Codex root thread directly via Unix control socket (`turn/start`) only on actionable mail. It refuses a sub-agent name (`<member>.<name>`), whose thread Codex does not let it wake. |
| **Burst coalescing + cold-context deferral** | `msg wait` debounces rapid bursts (`--debounce 2s`, max `5s`) into 1 wake. `sessions.last_turn_at` tracks cache warmth (`cache_warm_s = 240s`). When cold, `--cc`, `--fyi`, and non-escalated manager-observed peer mail remain passive (readable via `msg check --fyi` or `msg digest`) while direct `normal`/`urgent` mail and escalated kinds (`decision`, `block`, `land`, `alert`, `escalate`) wake immediately. (`--wake-all` opts out.) |
| **Non-waking `msg ack` & `tasks`** | `msg ack <id> [note]` records receipt and transitions any linked `assigned` task to `acked` without waking the assigner or manager. `msg send` refuses an acknowledgement mail (`--kind ack`, or a body under 400 bytes opening, after an optional greeting or addressee, with Ack/Received/Thanks/Noted/Understood/… and asking no question, without attachment; `--force "<reason>"` overrides the latter and leads the body with `[forced: <reason>]`). |
| **Status that stays true** | A status is stale once its member has worked `STALE_STATUS_S` (10 min) past it: activity is `sessions.last_turn_at`, set by `msg` commands and by the Stop hook at every turn end, so a member idling in a wait never goes stale and needs no refresh timer. `msg wait --status` and `msg check --status` set the status as `msg status` does before they read mail, so one request both reports and re-arms (or reads); `msg who`/`top` mark stale statuses `[>= NNm]`; `msg send/check/wait` warn the member on stderr; the Stop hook names it, once per stop (never on the continuation it caused), in a notice it gives for another reason; a stale status alone forces no turn, which would cost a full-context request. |
| **Queue-to-mail auto-notifications** | A job's result is mailed when it finishes: by default to its submitter when that is a joined member not blocking on `--wait`, else to `--notify <agent>` (topic from the recipient's session unless `--notify-topic`); `--no-notify` and `--on-fail-only` limit it. Result mail is plain direct mail (a failure wakes its recipient, never the team's managers as `urgent`). By default (`notify_on = batch`) a success waits while its submitter has other jobs queued or running in the queue, and the dispatcher mails all held successes in one mail, one line per job, when the last of them ends or the oldest is 5 minutes old (held in `queue_held_results`, so a restart loses none); an explicit `--notify` or `--each-result` mails each result at once. This replaces status mail and `queue list` polling loops. |
| **Routing by need** | Mail rules held in the store, so every client meets them, for senders joined to the team (the queue, monitor and owner are not): a low-traffic member (joined as `architect`, or marked with `msg quiet`) gets no `note` and no `--cc`, and a broadcast passes it by (`skip`), unless `--force "<reason>"`; kinds `request` and `task` carry a task (`--task`, or `--new-task` creating the one recipient's task). `msg standby` is passive (`fyi`) mail. `msg send` notes on stderr when every recipient already has a message its body cites (`all recipients already have #<id>`). |
| **Non-LLM monitor & load helper** | `dasteam monitor` runs ACK-overdue, listener-dead, idle-member (`member_idle`: no activity, status change, job or sub-agent for 30 min, unless on standby; a status starting "waiting", "blocked on" or "standing by" holds while the member has a job, sub-agent, watched PR or run, or blocked task, and the alert says when it has none), spare-capacity (`member_capacity`: a live member declared it could take more work and no manager answered), member-down (`member_down`: its CLI stopped on a failure, see below), stuck-task (`task_stuck`: in progress, blocked or acked without change for 4 h, to the assigner, with what the owner should do), leftover sub-agent (removed after an hour without listener, job or activity; its open tasks go to the parent, told by FYI mail) and host-memory checks in Python and wakes managers only on deduplicated breaches. `dasteam load --tier <prio>` replaces manual host-load polling with a 1-line portable answer. |
| **Token-budgeted delivery (no double-reads)** | `msg wait`/`msg check` prints full bodies inline when batch ≤ 2 KB and ≤ 3 messages (agent never re-reads); above that threshold, prints compact 1-line headlines so the agent pulls selectively via `msg read <id...>`. |
| **Compact-by-default CLIs & slim skills** | Session-bound `--as`/`--topic`, 1-line strict errors, 1-call `queue run <recipe> --wait`, brief-by-default `queue show`, and lean skills with on-demand references. |

---

## 7. `msg` Reference

```
msg topic create|list|archive ...
msg join   --as NAME --topic T... [--role member|manager|architect|developer|reviewer|operator] [--from-now] [--create]
msg join   --as PARENT.NAME --status LINE [--subagent-id ID] [--proxy]  # sub-agent; topics from the parent
msg pr watch|unwatch REF... [--notify NAME]  /  msg pr list [--all]     # GitHub PR watches, polled by `dasteam monitor`
msg leave  [--done "outcome"]   /   msg retire "outcome"   [--tasks backlog|MEMBER]   # refused while owning open tasks
msg status "what I am doing"   /   msg status --history [MEMBER] [--since 24h]
msg limit  <member> <n> | --off                                      # manager/architect: tasks it works on at once
msg send   [--to A,B] [--cc C] [--broadcast | --team T] --kind K [--subject S] [--re ID] [--task ID | --new-task TITLE] [--job ID]
           [--urgent|--fyi] [--status LINE] [--attach FILE]... [--force REASON] [TEXT / stdin]
msg quiet  <member> [--off]                                          # manager/architect: member gets only what needs it
msg standby <member> [note]                                          # manager: no work for its spare capacity (passive mail)
msg ack    <msg-id> [note]
msg check  [--fyi] [--all] [--manager] [--headlines] [--wake-all] [--status LINE [--free N]]
msg wait   [--timeout 0] [--debounce 2] [--max-debounce 5] [--manager] [--all] [--wake-all] [--headlines] [--status LINE] [--free N]
msg unread [--count] [--all] [--manager] [--include-fyi]
msg read   <id...>
msg thread <msg-id> [--compact]
msg search "<fts5-query>" [--from A] [--kind K] [--since 24h] [--limit 15] [--full]
msg task   add [--to OWNER] [--kind K] [--pr PR] | update ID [--owner|--state|--kind|--prio|--title|--pr|--no-pr] | list [--state backlog|open|...] [--kind K] | show ID
msg who    [NAME] [--since 12h] [--all]
msg digest [--since 1h] [--limit 25]
msg export --out DIR
```

*(Global flags `--as`, `--topic`, `--session`, `--home`, `--url`, `--json` precede the subcommand; `--as` and `--topic` auto-resolve from session binding.)*

---

## 8. `queue` (Manifest-Parameterized DAG Job Scheduler)

### 8.1 Two-Tier Manifest Model
1. **Project Queue Manifest (`queue.toml`)**: Auto-discovered walking up from `cwd` (or `--file` / `QUEUE_FILE`). Declares:
   - `[env]`: `required`, `optional`, and `dispatcher_unset` (env vars stripped from dispatcher so shards never accidentally mutate live checkouts).
   - `[services.<name>]`: Optional shared background services started by `queue serve` outside shard containment (e.g., untagged `sccache --start-server`).
   - `[defaults]`: `cwd_base` (with `${VAR}` interpolation), `idempotent`, `kind`, `timeout_s`, etc.
   - `[nodes.<id>]`: Static DAG nodes with `after`, `cmd`, `cwd`, `outputs`, `cores`, `expected_s`, `long`, `pools`. Compiling any node or recipe automatically pulls its transitive `after` closure.
   - `[generators.<id>]`: Dynamic shard generator commands accepting `--param k=v` and splicing emitted shards into the DAG after prerequisite nodes.
   - `[recipes.<name>]`: Named 1-call workflows (`queue run build --wait`, `queue run e2e --param suite=verify`).
   - `[[submit.rule]]`: project rules checked at submission for every shard (`match`/`unless` regexes over the command, `label` over the job label; `refuse`, overridable with a stored `--allow "<reason>"`; `warn`; `prio`, the default class). Validated when the file is loaded.
   - Full authoring specification: [skills/queue/references/queue-toml.md](skills/queue/references/queue-toml.md).
2. **Ad-hoc Job Manifest (JSON or TOML, file or stdin `-`)**:
   - Top-level `env` and `defaults` inherited by all shards.
   - Learns a per-command memory distribution (`typical_gib` median and `bound_gib` p75 + 25%; commands keyed as described in 8.2, or grouped via optional `profile`); a declared `mem_gib` lowers that estimate (never raises a measured one). Enforces `long_step_s` (300s) against both declared `expected_s` and learned `History` median wall time, and refuses any shard above the `max_shard_s` ceiling (1800s).
   - A hard per-shard wall-clock ceiling `max_shard_s` (1800s): the dispatcher kills a shard there whatever it declares; only the queue's configuration raises it.
   - Submit-time checks and hints (`queue/checks.py`), because prose rules in the skill did not change how members submit: an argv of more than 8 words nearly all one character long (a string split into characters) is refused; a declared `long` is dropped (with a note) when the History median is under 30% of `long_step_s` (no history: it stands); a stderr note names another active job whose queued or running shard writes an ancestor, descendant or the same path as a new shard (they never run together), and a submitter's 3rd job of the same command families (`key_family`) within 10 minutes is told to submit independent runs as one manifest. Shards without `profile` whose command has under 3 runs in the 7-day History while its family has 20 or more under 5 or more commands get one note per job naming up to 3 such families, and their `start` events carry `unprofiled: true`. A finished job's result (its mail, `queue show`, `queue wait`) adds at most three hint lines computed from its shards: cores used under half or over twice the declaration (shards that ran 30s or more), shards over `long_step_s` without `long`, and a successful single shard under 10s. `queue show` names the running shard a `writes` wait is for, computed at display time.
   - First-class `timeout_s` (exit `124`), bounded `mem_cap_gib` (capped by `max_shard_mem_cap_gib`), `always: true` cleanup shards, and named `pools` (e.g. `pools = { exclusive = 1 }` for quiet benchmarks instead of holding the queue). An exclusive shard runs alone on its host (the dispatcher host; remote workers never run one and keep running), so it needs a reason (`--exclusive`) and an architect of the job's team: the job is queued with `approval = pending`, its architects are mailed, and its exclusive shards wait (`approval`) until `queue approve` (`queue deny` cancels the job). An architect's own job is approved at submission; a team without an architect cannot submit one. `--prio high` takes the same path with `--reason`: while pending, or after a denial (which does not cancel it), the job is scheduled as `medium` (`effective_prio`; `queue list` shows `high?`) and never waits for the decision; a job recorded before this rule keeps its class. One approval covers a job that is both high and exclusive (denying it cancels it). The reasons (`high`, `exclusive`, `allow`) are stored in the job's manifest (`reasons`) and shown by `queue show`. `queue prio <job> high|medium|low` moves a queued or running job to another class (`LocalStore.change_job_prio`, one write transaction, refused unless by the job's submitter or a manager or architect of its team): the dispatcher plans its shards that have not started in the new class from its next tick, running shards keep their nice level, and a raise to high takes the submit path above (`_approval`, `_request_approval`; refused for a job with exclusive shards). Each change is appended to the manifest (`prio_changes`, shown by `queue show`) and logged as a `prio` event. Once approved, a waiting exclusive shard drains its host: nothing of its priority or a lower one starts on a worker that may run it until that host is empty and it runs alone there; such shards still start on other workers, and only one with no other eligible worker waits (`drain-for-exclusive`, glyph `◆`). A strictly higher priority still starts anywhere. While it runs, it blocks new starts only on its own host. `queue list` shows an exclusive job as `excl` in the priority column (`excl?` while pending, `excl✗` once denied; `queue show` adds its class), `dasteam top` as `◆` (`◇` while pending). Only when some worker may run the shard, else the drain would never end.

### 8.2 Pure 4-Stage Scheduler & Containment
- **Online `History` learning**: Learns a per-command memory distribution (`typical_gib` median and `bound_gib` p75 + 25%, skipping instant non-OOM crashes `< 2s`) from measured private peaks (`exact` last 20 → `family` ≥3 runs → global `(p50, p90)` → cold default `(2, 4)` GiB). A shard's command is keyed by `normalize_cmd_keys` (`queue/manifest.py`) at submission: `key_exact` is the project part and the first 8 normalized words, `key_family` the project part and the tool with its subcommand or script (`cargo:test`, `python3:run.py`, `bash:wrap.sh`). Shell wrappers are unwrapped: `sh`/`bash -c` setup boilerplate is skipped, and a wrapper script that runs the command it was given (`exec "$@"`, after its `$0` and any `shift`) is keyed on that command. Absolute paths become their basenames, temp paths `<tmp>`, hashes `<hex>`, numbers `<N>`, and a comma-separated list of them `<list>` whatever its length. The project part is the cwd's basename, its numbers and hashes normalized the same way. Values that differ per submission without a marker (a results directory's name after `--results`) still split keys: such shards, or `queue.toml` nodes, declare an explicit `profile` for exact family bucketing.
- **`Accounts` fair-share**: Hierarchical weighted fair-share (`team → class [6:3:1] → member`) over a 30-min rolling window with CPU overrun penalty after `ramp_s=30s`.
- **Decomposed `plan()`**:
  1. Higher-priority class draining at the job cap, which is off unless `job_cap` is configured (`_stage1_jobcap_filter`).
  2. Starvation aging (`aging_s=180s`, every `aging_every=10` dispatches), priority-scoped aged holds (`high` after `aging_s`, `medium` after `2 * aging_s`, `low` never; a hold only blocks same-or-lower priority shards, never higher priority), and EASY backfill on unclamped deficits: under a hold, a same-or-lower priority shard starts only if it writes nothing the held shard writes and ends before the shadow time or leaves the held shard its CPU, memory and pools.
  3. Fair-share candidate selection with statistical memory admission and per-worker start pacing. A worker with a finite queue memory cgroup admits as many starts as its CPU and memory budgets allow. Other workers default to four starts per tick. An explicit `max_starts_per_tick` overrides either default (zero removes pacing). Available memory room is `min(headroom - mem_reserve_gib, queue_mem_room - mem_cgroup_reserve_gib)`, where host headroom is available memory minus reclaimable kernel slab (`MemAvailable - SReclaimable`, capped by any container cgroup limit). Each run's memory averaged over its time is recorded beside its peak (`shard_history.mean_gib`, from the runner's receipt), and a command with 3 or more such runs is expected to hold that mean: its growth term is `max(0, mean - mem)` without the factor, and its tail is the distance from the mean to the bound. A command at its peak only briefly so reserves little, a steady one nearly its peak. For commands without a measured mean, running shards' uncommitted growth is modeled statistically as `min(sum(bound - mem), mem_pending_factor * sum(max(0, typical - mem)) + mem_tail_k * sqrt(sum(max(0, bound - max(mem, typical))^2)))` so peak-to-mean concurrency duty cycle and quadrature tail bursts are accounted for without charging a single shard more than its bound.
  4. Wait reason attribution (`cpu`, `mem`, `writes`, `pool:*`, `jobcap`, `aged-hold`, `pace`, `preempted`, `hold`).
- **Crash-safe two-phase runner (`runner.py`)**: Atomic `O_EXCL` claim → 1-byte pipe-gated `_gate` exec → in-process `os.nice()` + containment attachment → timeout & portable `ru_maxrss_gib` measurement → survivor reaping → cgroup `memory.events` (`oom_killed`) inspection before cleanup → atomic receipt. The receipt also carries the run's resource series (`RunSeries`: per slot, the largest private memory and the mean cores used; 1 s slots, merged pairwise with the interval doubled whenever the run outgrows 240 of them), which the dispatcher appends, with the shard's command keys, kind, declared cores and outcome, to `<logs>/queue-<name>-series.jsonl` (rotated at 256 MiB, one `.1` backup) for modeling each command's behavior over its run; it is kept out of the event log and the store.
- **Run-data file and log archive (`runstore.py`, `rundata.py`)**: when a run finishes the dispatcher also stores its `RunRecord` (`runrecord.py`: full normalized command tokens, `key_exact`, machine, start, wall seconds, end state, the memory and CPU series, and its neighbours: the other runs on its machine overlapping it, at most 128, longest overlap first, each with its tokens and start offset) in `<home>/queue-<name>-runs.bin`, an mmap file on the state volume (refused on a network or shared filesystem): per shard (`key_exact`) a ring of its 16 newest runs, 2,048 shards in 128 sets of 16 ways (least recently written way taken over), 8 KiB slots, at most about 256 MiB, created sparse. One writer under an `flock` writes with `pwrite`; readers map it read-only; every slot and shard entry carries a CRC-32, so a torn write reads as absent. Neighbours come from a tracker fed by the event log as it is written (`start` events carry `tokens`), replayed from the log at the dispatcher's start; `queue run-data rebuild` builds the same records from the event and series logs by the same code, and `queue run-data show` prints them. Cost per finished run: one record encoding (zlib) and one slot write, at most 16 entry reads, one pass over the machine's retained runs; per tick: one pass over the running shards. A rotation moves the previous log file into `<logs>/archive/` (a rename) instead of dropping it; a background thread compresses it to `.gz` and removes the queue's oldest archived files past `[queues.<q>] log_archive_gib` (default 2.0; 0: no archive).
- **Predictor and learned model (`predictor.py`, `model_weights.py`, `dasteam.train`)**: a predictor answers what a set of shards will need on a machine over the next minutes (`need(shards, machine)`: memory and CPU at a typical and a high level, remaining time). `[queues.<q>] predictor` picks it: `default` (the default) gives the numbers admission plans with from `History`; `model` gives the learned model's: the shard vector (the sum of its command tokens' vectors, 1,024 hashed buckets x 16, plus its declared profile's), the mean of the other shards' vectors, `log1p` of elapsed time and of the neighbour count, and the machine's vector pass one hidden layer of 48 to two quantiles each of memory, CPU and remaining time (19,638 parameters). Its forward pass is plain Python over `<home>/queue-<name>-weights.bin`, mapped read-only; the header carries the format version, the dimensions (a resize is a new file) and a SHA-256 of the payload. Without valid weights (absent, older than `predictor_max_age_s`, bad checksum, unknown version) the default applies, each change of reason logged once. `plan()` consults no predictor yet; `queue predictor` shows the one in force and its answer for the running shards. The trainer (`queue train-serve`, package `dasteam.train`, extra `dasteam[train]`, the only code importing PyTorch) runs once per queue (`queue-<name>-train.lock`), takes one clipped Adam step per finished run from the run-data file on the quantile loss of each sample of its series, and replaces the weights file whole (its one writer). Cost: none in the dispatcher; a forward pass is a stat of the weights file, a row read per command token and about 2,100 multiply-adds per shard.
- **Containment**: on Linux with cgroup v2 set up for dasteam (`bin/dasteam-cgroup-setup`, which uses sudo only when there is something to change: the root's processes move to `init`, the cpu, memory and pids controllers are enabled, and `dasteam` is delegated to the dispatcher's user), the dispatcher moves itself into `dasteam/ctl` and runs each shard attempt in `dasteam/work/<queue>/att-<token>`, with `memory.max` at its cap (`memory.oom.group`) and `memory.swap.max` 0, under the queue's own `memory.max` (`[queues.<q>] mem_limit_gib`), soft `memory.high` (`mem_limit_gib - min(mem_cgroup_reserve_gib, 2.0)`, while admission keeps working-set `anon + shmem + file_mapped + swap` within `mem_limit_gib - mem_cgroup_reserve_gib` so clean page cache has breathing room without refault thrashing), and optional hard `cpu.max` (`[queues.<q>] cpu_limit_cores`, capping both kernel CPU bursts and admission `cpu_budget` so multi-threaded shards cannot starve the host), `cpu.weight` at 100 for each declared core (plus default thread-pool env hints such as `RAYON_NUM_THREADS`, `CARGO_BUILD_JOBS`, `OMP_NUM_THREADS`, `TOKIO_WORKER_THREADS`, `GOMAXPROCS` set from declared cores unless overridden), private memory from `memory.stat` (`anon + shmem` + swap, no page cache), reclaim/throttle telemetry (`pgscan_direct`, `workingset_refault_file`, `throttled_usec`, `memory.pressure` PSI where available), `memory.events` OOM inspection, and `cgroup.kill`. Detection is automatic: without that layout, or when it is not writable (macOS, read-only cgroups, `DASTEAM_CGROUP=off`), the POSIX process-group backend runs instead. The setup weights `init` (the agents) 400 against `dasteam` 100: the kernel gives the agents CPU first under contention, so admission no longer holds back the CPU `init` uses (it still does for other containers' load, which nothing here protects). A shard keeps the backend it started under across a dispatcher restart.
- **CPU budget & tick pacing**: each tick, the dispatcher (and each remote worker, for its host) admits shards while their counted cores (the running shards' CPU EMAs, or their expected cores during `ramp_s`) fit `cpu_budget = target_cpu * cores - outside_busy` (at most `cpu_limit_cores`). `outside_busy = busy_cores - queue_busy - protected_busy` is the CPU used beside the queue over the last sample interval: `busy_cores` is the host's busy CPU since the previous tick's sample, `queue_busy` the queue's own over the same interval, and `protected_busy` that of cgroups weighted above the queue (the agents), read at the same moment. `queue_busy` includes shards that ended within the interval, which the host's figure holds too: with cgroup v2 it is the delta of the queue cgroup's `cpu.stat usage_usec` (which keeps the usage of removed shard cgroups), read right after the host sample; elsewhere (`queue_cpu.QueueCpuMeter`) what each shard used since it was last seen, plus the rest of an ended shard's receipt `cpu_s` (a shard killed without a receipt loses its CPU since it was last seen). The first tick, without an interval, counts the running shards' EMAs. Both fields are in each `tick` event (`queue_busy`, `outside_busy`, `protected_busy`) and the worker's state (`queue_busy_cores`, `outside_busy_cores`). `queue serve` ticks every `--interval` (5s), and sooner when a runner it started exits (its receipt is written): each runner holds the only write end of an exit pipe, which the dispatcher waits on between ticks, resting at least `MIN_REST_S` (0.5s) after a tick so a stream of finishes does not spin it. Fair-share debits count the time since a shard was last seen.
- **Delivered work (`delivered.py`)**: to judge the scheduler, the dispatcher credits each running shard with standard shard-seconds: a command's standard duration is the 25th percentile of its recent successful runs' wall time, and a run progresses by the share of the command's median CPU seconds it has used (capped at 1), each tick crediting the progress since the last times the standard duration; a successful run is topped up to exactly its standard, a failed, cancelled or preempted one keeps what it earned, and commands without 3 successful runs are credited wall seconds as `unrated_s`. Each tick event and `last_tick` carry the sums over the trailing `delivered_window_s` (300 s), per worker and in total (shown in the queue header of `dasteam top` and the web page), and a `window` event closes each window aligned to that length.
- **Event log (`eventlog.py`)**: `<logs>/queue-<name>.jsonl` (rotated at 64 MiB with one `.1` backup) records `tick`, `window`, `start`, `end`, `preempt`, `cancel`, `lost`, and `kill` events, a `wait` event each time a waiting shard's reason changes (`old`, `new`), including statistical memory commitment (`committed_typ_gib`, `committed_tail_gib`, unclamped `mem_room_raw_gib`), queue private usage, cgroup PSI, and host/cgroup memory breakdown (`mem_detail`).
- **NFS latency (logged only)**: on Linux, the dispatcher and each worker read the NFS client's per-op counters from `/proc/self/mountstats` every tick (`platform.metrics.NfsSampler`; None on macOS or when unreadable). The tick event carries this host's as `nfs` and each worker's as `workers.<name>.nfs` (also in `worker:<name>:state` and `last_tick`): per NFS mount point with ops in the interval, `ops_s` (all ops) and, for `meta` (every op but data transfer and NULL: lookups, attributes, opens, closes, session ops), `read` (READ, READ_PLUS) and `write` (WRITE, COMMIT), `{ops_s, rtt_ms, exec_ms}`, where `exec_ms` is the mean execute time per op (queue + round trip, what a process waits). The runner snapshots the counters at a run's start and end, so the `end` event and series line carry the host's `nfs_meta_ops_s` and mean `nfs_meta_exec_ms` over the run (host-wide, not only the run's own ops). `dasteam top` shows each worker's mean metadata execute time. Admission does not use these figures yet.
- **Shared services**: a compile server (sccache) is shared by every shard. A managed service, declared in a project's `queue.toml` `[services]` or machine-wide in `config.toml` `[queues.<q>.services.<name>]` (`cmd`, `env`, `procs`), is started by `queue serve` outside every shard and started again (at most once a minute, alert `service_restarted`) when no process of it runs outside the shards. `services = [names]` names unmanaged ones. No shard owns a shared service: the containment backend's `shared_services` keeps such a process, and what it runs, out of a shard's processes even when the shard started it and it carries the shard's `QUEUE_TOKEN` (an auto-started server would otherwise be charged to that shard and killed when it ends, mid-compile for the others).
- **Scratch trees** (`scratch.py`): directories under `[scratch] root`, each owned by the agent it is named after (the longest agent name the entry equals or starts with, followed by `-` or `.`); one a queued or running job's manifest names a path in is in use. Only the owner can tell whether a tree still holds work, so dasteam never deletes one; it makes ending without deciding impossible to miss. The SubagentStop hook holds a sub-agent with trees left once (`decision: block`, recorded in `stop_hook_state`) before removing its session; `msg retire`, `msg leave --done` and a `[DONE]` status refuse while the agent owns trees not named in `--keep`, and record the kept ones in the outcome. The monitor reports trees whose owner ended (a finished sub-agent: to its parent; a retired member: to its team's managers) after `scratch_grace_s` (30 min) as `scratch_orphans`, one alert per member, resolved when they are gone.
- **Local servers**: servers agents run outside the queue (e.g. a language server) are declared machine-wide, outside every queue (`[local] servers = [names]`). Every member's long-lived listener (`msg wait`, `dasteam watch`) guards, at each heartbeat and in its own container, the servers started from its CLI session or a sub-agent's (the owner is the session id in the server's environment; Linux only); the dispatcher guards the orphans in its container (servers whose session has no live listener). A guard (`platform/local_guard.py`) measures each server's process tree, stops one that outgrows `cap_gib` (10) or used no CPU for `idle_minutes` (30) — SIGTERM, SIGKILL on the next check — raises `local_server_stopped`, mails the owner, and reports the memory under `service_status` `local:<host>:<session>`, where `dasteam top` sums it as `local` and where a re-armed listener resumes its idle timers. Queue admission already counts this memory through the host's free memory.
- **CPU display**: each tick the dispatcher publishes every job's measured CPU by host (`last_tick.job_cpu_by_host`: job id → host → cores), where the dispatcher's host is `[queue] local_name` (default: its short host name) and a remote shard's is its worker's name, and a summary of its own host (`last_tick.local`: `name`, `running`, `cpu_meas`, `cpu_used`, `cpu_budget`, memory, `exclusive` while an exclusive shard runs there, `draining` while it drains for a waiting one) beside each worker's (`last_tick.workers`, with the same fields). A shard counts once it has a measured rate, a CPU delta over an interval: until then it counts 0. This is apart from the scheduling EMA, whose first value is the expected cores (counted cores, ramp and throttling rules, accounts are unchanged). A worker reports a unit's measured rate as `meas_cores`, absent until it has one, beside its seeded `ema_cores`; a worker that does not report it adds nothing. `cpu_meas` sums a host's figures in `job_cpu_by_host`; `cpu_used` stays the scheduler's counted cores. `dasteam top` and the web page show cores (`8.6c`), a job's split by host (`[@w×50 3.6c+@local×47 8.6c]`), and one row per host, the local one first, marked `◆` while an exclusive shard holds it and `◇` while it drains for one.
- **Memory display**: each tick the dispatcher publishes every job's current private memory (`last_tick.job_mem_gib`) and each shared service's (`services_mem_gib`): a project-declared service's processes named by its `procs` (default: its command's name), and the process names in the queue's `services` config for services running outside the queue (accounting only) with all their descendants, skipping running shards' process groups (a service's clients run there under the same name). A compile server's compilers are thus charged to the service, not to any shard. `dasteam top` shows current job memory and, in the QUEUE line, `mem: shards, services, local, rest`, which add up to the header's used memory.
- **Stalled shards**: each tick the dispatcher records since when every running shard's CPU EMA has stayed below `STALL_CORES` (0.02 cores, after its ramp) and publishes those shards in `last_tick.stalled`. `dasteam monitor` raises `shard_stalled` for one idle `--stall-minutes` (5; 0 turns it off), naming the shard, its submitter and its reservation, and resolves it once the shard uses CPU or ends. The alert goes to the managers of the job's team (its `--team` topic) over the team channel, or to the monitor's manager for its own or an unknown team. It catches a hung shared service (a deadlocked build cache keeps its clients idle while their reservations block the queue) by its symptom; restarting stays with a person.
- **Active memory protection, backpressure & graceful preemption**: Per-shard runaway kill at the absolute ceiling (`max_shard_mem_cap_gib`, or measured peak plus margin, always fails `exit 3`) + cgroup `memory.high` clean-cache reclaim cushion + admission backpressure (pauses new launches on active host swap-out `>= 4 MiB/s`, cgroup file refault/direct-reclaim spikes, or active `cpu.max` throttling `>= 0.5` cores, flooring `counted_cores` under throttling to prevent over-packing spirals) + closed-loop pressure eviction when host headroom falls below `mem_kill_gib`, queue cgroup working-set room falls below `min(mem_kill_gib, 2.0, 0.5 * mem_cgroup_reserve_gib)`, sustained cgroup reclaim thrash occurs (2 ticks that each have refault `>= 40 MiB/s`, direct-reclaim scan `>= 100 MiB/s` and short memory), or cgroup PSI `full10 >= 10%` is actively growing while memory is short (with a 10s cooldown). Memory is short when host headroom is below `mem_reserve_gib` or queue cgroup room is below `mem_cgroup_reserve_gib + 2` GiB; the dispatcher and remote workers share the predicate (`scheduler.reclaim_thrashing`). Refaults alone are not thrash: a page evicted long ago counts as a refault when a new process reads it back, however much memory is free. Scanning alone is not either: reclaim at `memory.high` or a shard's own cap drops clean cache that nobody reads again. Priority-aware victim selection targets severe overshooters first, then lowest priority, preferring `idempotent` newest shards; `idempotent` shards evicted by aggregate pressure (or queue-level cgroup OOM where `unit_oom` is false and the shard stayed under its own cap) are re-queued cleanly (`ready`, preserving `ready_at`, up to `max_preemptions=3`) instead of failing, recording history only on upward overshoots so early-ramp evictions never pull bounds downward. Non-idempotent victims fail (`exit 3`) with a `mem_kill` alert.
- **Admission control (`queue busy`)**: each tick the dispatcher sums the work its admitted jobs have not started, every `pending` or `ready` shard's expected seconds x cores by the estimate the scheduler plans with (`History.shard_estimate`), and publishes it in `last_tick.busy` (`waiting_core_h`). Above `[queues.<q>] busy_core_h` (0, the default, turns it off) the queue is busy until the work is at or below `room_core_h` (default half), so one crossing makes one episode. While the flag is set and its tick at most 60 s old (`BUSY_STALE_S`: a stopped dispatcher refuses nothing), `queue submit` and `queue run` refuse a job (exit 76, `EX_BUSY`) and subscribe its submitter (`queue_room_waiters`); an approved `high` job is admitted, and a pending one is admitted with `busy_admission = admitted`, starting nothing (`approval`) until approved, while a denial during the episode cancels it as refused (`busy_admission = refused`, its `queue wait` exits 76, its submitter subscribed). While the queue has room the dispatcher mails each subscriber one `queue_room` mail, retried until sent. `last_tick.busy` also carries `since`, today's `episodes`, `refusals` and `rerefusals` (refused again after a room mail), and the `waiters`; `busy` and `room` events go to the event log. Cost: one pass over the not-started shards per tick with one estimate each, the order of the scheduling pass, and two indexed queries.
- **Multi-host remote workers (`queue worker` / `queue workers`)**: Additional hosts sharing the workspace tree (e.g. an NFSv4 mount over Thunderbolt or LAN at the same absolute path, excluding `$DASTEAM_HOME` so SQLite WAL stays strictly local to the dispatcher host) can join an existing queue via `queue worker --name <name> --url http://<dispatcher>:7742 --token <tok>` (accepting `kind = "task"` by default, while `build`, `exclusive` and `remote = false` shards (`queue submit --local-only`) stay on the dispatcher host). `queue unpin <job>[/<shard>]` lifts `remote = false` from a queued job's shards that have not started (`LocalStore.unpin_job`, one write transaction on the stored manifest, recording `unpinned_by` on each shard); the dispatcher re-reads manifests every tick, so remote workers may take them from its next tick, without a restart. Like `queue cancel` it needs no authorization; the job's submitter is told with an `fyi` mail (kind `queue-unpin`), which does not wake a cold session. The dispatcher remains the single scheduler and SQLite writer: workers publish capacity, live unit telemetry, backpressure, and unacknowledged receipts to `queue_meta` (`worker:<name>:state`), and the dispatcher writes declarative `run` / `kill` / `ack_receipts` commands (`worker:<name>:cmd`), which workers reconcile on their heartbeat interval (default 2s; also subscribed to daemon SSE `/events`). `plan()` balances eligible shards proportionally across local and online remote workers while enforcing `writes`, `pools`, `job_cap`, and `Accounts` globally and `exclusive` per host; backpressure or memory pressure on one host pauses or preempts only that host's shards. Setting `[queues.<q>] remote_dir` on the shared mount gives both hosts direct access to remote shard logs and `$QUEUE_OUT` (otherwise workers attach `log_tail` in receipts); stale workers (`> 30s` by the DB server clock) fall through to lost-shard recovery (`idempotent` retry or `exit 137`) and orphan-reap stale units on reconnect.
- **Local mirrors of network directories (`dasteam mirror`, `queue/mirror.py`)**: a remote worker reads the workspace over NFS, where each open is a round trip; a shard tool that opens thousands of build outputs through a search path pays it per process. `dasteam mirror --env VAR -- <cmd>` replaces each entry of the path list `VAR` that is a directory on a network filesystem (`platform/fstype.py`, `statfs`) by a local read-only mirror under `$DASTEAM_MIRROR_ROOT` and execs the command; unset, it changes nothing. The store (one per boot id, so nothing written before a crash is read again) keeps each content once (`objects/`, published by hard-linking a complete temp file to its name) and each snapshot as a tree of hard links (`srcs/<key>/trees/<id>`, built under a temp name, made read-only, renamed into place, never changed after). A snapshot is taken once per queue job and host (`QUEUE_ID`, exported to every shard): the first shard validates under the source's `flock` and records the tree in `jobs/<job>/`; the job's other shards read that record from local disk without touching NFS. Validation opens every source directory and file (close-to-open revalidation; `stat` may be attribute-cached) and reads only files whose (device, inode, size, mtime) from `fstat` is new (not ctime, which a hard link changes; this assumes content changes only with a new inode, size or mtime, as rsync and make do): new to the source's last snapshot and to `idents/` (identity → object symlinks of all sources' snapshots, written by atomic rename, used only while the object exists, pruned by collection to the remaining indexes). For ~4,000 files with a handful changed: ~4,000 OPEN + CLOSE on 8 threads and the changed bytes, once per job and host; a new source whose files are hard links of mirrored ones costs only the opens. Every call holds a shared `flock` on `gc.lock` while it resolves; collection (`--gc`, or the command at most once an hour without waiting) holds it exclusively and removes earlier boots' stores, trees unused for 24 h, their job records and indexes, and objects no tree links. Any failure runs the command with the original value and prints one line. The module docstring states how each property is met.

---

## 9. Cross-Platform & Container Operation

### Platform Metrics (`platform/metrics.py`)
| Metric | Linux (Native & Container) | macOS (Native) |
|---|---|---|
| CPU & cores | `/proc/stat`, capped by cgroup v2 `cpu.max` quota when present | `psutil.cpu_times()` / `sysctl` |
| Available RAM | `/proc/meminfo` `MemAvailable`, capped by cgroup v2 `memory.max - memory.current` | `vm_stat` / `psutil.virtual_memory()` + `kern.memorystatus_vm_pressure_level` |
| Free / cache / slab | `MemFree`, `Active(file) + Inactive(file)`, `SReclaimable`; in a limited cgroup `memory.max - memory.current` and `memory.stat` `file`, `slab_reclaimable` | `vm_stat` free + speculative, file-backed; no slab counter |
| Admission headroom | Available RAM minus reclaimable slab (cgroup cap unchanged, since it charges the cgroup's own cache and slab) | Available RAM |
| Swap / pressure | `/proc/pressure/memory` (PSI) + `/proc/vmstat` `pswpout` | `psutil.swap_memory().sout` + macOS pressure level |
| Process private RAM | `/proc/<pid>/status` (`RssAnon + RssShmem + VmSwap`) or cgroup `memory.stat` (`anon + shmem` + swap) | `proc_pid_rusage` (`ri_phys_footprint` via `ctypes` `libSystem`) / `psutil` `uss` fallback |
| `ru_maxrss` units | KiB (`ru_maxrss / 1024**2`) | Bytes (`ru_maxrss / 1024**3`) |
| Boot ID | `/proc/sys/kernel/random/boot_id` | `sysctl -n kern.bootsessionuuid` |

### Containment (`platform/containment.py`)
- **`CgroupV2Backend`**: Auto-selected on Linux when a writable delegated cgroup v2 subtree is available (exact `memory.stat` private RAM, queue `memory.high` + `memory.max` + `memory.pressure` PSI, per-shard `memory.max` + `memory.oom.group=1` + `memory.events` OOM inspection, `cpu.weight`, atomic `cgroup.kill=1`).
- **`PosixPgidBackend`**: Used on macOS and unprivileged Linux containers (`start_new_session=True`, `pgid` + process tree tracking without requiring macOS `environ()`, optional Linux `QUEUE_TOKEN` orphan check, `killpg(SIGTERM)` → grace → `SIGKILL`).

### Deployment Topologies & Shared Installation Point
1. **Native macOS / Linux**: Direct SQLite WAL at `~/.local/share/dasteam/state.db`.
2. **Multi-container (shared Linux VM volume)**:
   - **Shared runtime state**: `DASTEAM_HOME=/path/on/vm/volume/state/dasteam` — direct SQLite WAL across containers sharing one kernel.
   - **Shared live checkout or `--prefix`**: Every container links directly to one shared checkout via `/path/to/shared/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all` (e.g. in `on-start.sh`), symlinking `~/.local/bin/{dasteam,msg,queue}`, CLI skill directories, and Stop hooks straight to the shared repo so live edits to tools and skills take effect immediately across all containers (preserving any shared config symlinks in place). A decoupled standalone copy is also supported via `--prefix <dir>`.
3. **Hybrid Mac host ↔ Linux containers**: `dasteam daemon --host 127.0.0.1 --port 7742` on the DB-owning side; `DASTEAM_URL=http://127.0.0.1:7742` + `path_maps` on the remote/host side.

---

## 10. Multi-CLI Integration

| Capability | Claude Code | Antigravity (`agy`) | Codex | Grok Build 2.x |
|---|---|---|---|---|
| **Session ID** | `CLAUDE_CODE_SESSION_ID` | `ANTIGRAVITY_CONVERSATION_ID` | `CODEX_SESSION_ID` + `CODEX_THREAD_ID` | `GROK_SESSION_ID` |
| **Idle Wakeup** | Background indefinite `msg wait` | Async indefinite `msg wait` | Zero-token `dasteam watch --cli codex` calling `app-server-control.sock` (RFC 6455 WS JSON-RPC `turn/start` with `S_ISSOCK`/`st_uid` checks) | Shell background task running `msg wait` with `block_until_ms` set to `0` |
| **Stop Hook (`dasteam hook stop <cli>`)** | `~/.claude/settings.json` (`decision: "block"`) | `~/.gemini/config/hooks.json` (`decision: "continue"`, camelCase/nested payload support) | `~/.codex/hooks.json` (top-level `"hooks"` wrapper, `decision: "block"`) | `~/.grok/hooks/dasteam.json` (`decision: "block"` on `end_turn`) |
| **Installer** | `dasteam install --cli claude` (or `--cli all`) | `dasteam install --cli agy` | `dasteam install --cli codex` | `dasteam install --cli grok` |

All Stop hooks check the listener registry through SQLite or HTTP, fail open, and honor `DASTEAM_STOP_HOOK=off`. Their notices contain mail counts and fixed instructions. After three blocks they record an alert and give up on the unread mail they blocked for (`stop_hook_state.gave_up_ids`: the same unread mail does not block again, new mail does). A missing listener is never given up: a member without a listener is held at every turn end until one is armed (or `DASTEAM_STOP_HOOK=off`). A stale status alone holds no turn end; it rides along in a notice given for another reason. Grok may load the installed Claude hooks through its compatibility layer. Those handlers exit immediately when called from a Grok hook process.

---

## 11. Consolidated Skills

Generic skills live in `dasteam` (linked into `~/.claude/skills`, `~/.codex/skills`, `~/.gemini/config/skills`, and `~/.grok/skills` by `dasteam install`), while project-specific skills and `queue.toml` files stay in their own repositories:

- **[skills/team/SKILL.md](skills/team/SKILL.md)** for members: the every-turn loop, join and listener per CLI, one do/never table, delegating to a sub-agent. On demand: [manager.md](skills/team/references/manager.md), [architect.md](skills/team/references/architect.md), [trains.md](skills/team/references/trains.md), [restart.md](skills/team/references/restart.md). Sub-agents read none of it: `msg brief` prints their card (`msg/worker_card.md`).
- **How the skills are written** (from a week of measured behaviour): a rule is one table row (when, the exact command, what never to do); a rule the tool enforces is stated as the tool's behaviour; each rule is stated once, where its reader looks; general principles without a command were not followed.
- **[skills/queue/SKILL.md](skills/queue/SKILL.md)** (2.5 KB) + on-demand [queue-toml.md](skills/queue/references/queue-toml.md) (3.1 KB) and [mirror.md](skills/queue/references/mirror.md) (local mirrors in shard scripts): Scheduler-first rule, 1-call `queue run`, minimal Job Manifest cheatsheet, `queue.toml` authoring reference, `exclusive` pool policy, and portable non-queue sizing via `dasteam load --tier`.
