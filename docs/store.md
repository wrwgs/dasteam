# The store

All structured state is one SQLite database, `$DASTEAM_HOME/state.db`; large bodies, attachments and logs are files beside it. This page describes how it is opened, what it holds and the settings that apply to everything.

## Contents

- [Opening the store](#opening-the-store)
- [Tables](#tables)
- [Migrations](#migrations)
- [Artifacts](#artifacts)
- [Queries](#queries)
- [Top-level settings and environment](#top-level-settings-and-environment)

## Opening the store

SQLite in WAL mode with FTS5 (`busy_timeout` 5 s, `synchronous=NORMAL`, foreign keys on). Each store holds one idle anchor connection for its lifetime, so closing per-operation connections never triggers the exclusive checkpoint-and-delete of the WAL; checkpoints are passive. The store server runs one every second on a thread of its own, so that no commit waits for one; a program's own commit checkpoints only above 16000 WAL pages while the server does (it keeps the file `checkpoints` in the store's home fresh), else above SQLite's 1000. `dasteam status` shows the size of the WAL on the `daemon` line: it stays at 64 MiB or less unless checkpoints do not keep up. A lock that outlasts the busy timeout raises `StoreBusy` (HTTP 503 over the daemon), which long-running loops retry on their next cycle.

There are two access modes behind one interface (`open_store()`):

1. **Direct** (default): native macOS or Linux, and containers sharing a volume under one kernel, open `state.db` directly.
2. **Bridge**: with `DASTEAM_URL=http://host:7742` (or `unix:///path/to/dasteam.sock`), commands call `dasteam daemon`, which runs where `state.db` lives and exposes `POST /rpc` (an allowlist of store methods), `GET /events` (Server-Sent Events that wake listeners), `PUT`/`GET /blob` (queue attempt files), and `PUT`/`GET /artifact` (message, truncated-body and task attachments). An optional bearer token (`dasteam daemon --token`, `DASTEAM_TOKEN`, or `daemon_token` in `config.toml`) guards it. One store server runs per store (its lock `daemon.lock`); with `[daemon] listen = "HOST:PORT"` in the store's `config.toml`, `dasteam up` starts it ([operations.md](operations.md)). The store server reloads `config.toml` when it changes (all settings except its bind address, bearer token, artifact root, and `git_root`), so changes such as `pin_teams`, `[levels]`, or `[web] as` take effect for remote clients without a restart; a file that fails to load keeps the configuration in use. Use this between a Mac host and Linux containers, and for remote queue workers.

An explicit `--home` names a store: only `--url` or that home's own `config.toml` makes it remote, so `DASTEAM_URL` and the user config's `url` never redirect a command given a home. `dasteam up` hands each service it starts its own resolved home and endpoint.

**Unsafe filesystems.** On Linux the store refuses to open `state.db` on virtiofs, NFS, SMB/CIFS, sshfs or 9p, where WAL across kernels corrupts the database, and points to a kernel-local volume or `DASTEAM_URL`. `DASTEAM_ALLOW_UNSAFE_FS=1` overrides it for single-writer testing only.

## Tables

`SCHEMA_VERSION` in `src/dasteam/store/db.py` is authoritative; the schema script there holds the columns.

| Table | Holds |
|---|---|
| `topics` | Teams: canonical lowercase name, description, archived time |
| `messages` | Immutable messages with a per-topic monotonic `seq`, sender, kind, priority (`urgent`, `normal`, `fyi`), subject, body, reply and thread ids, linked task or job, and the origin team of a team-to-team message |
| `messages_fts` | FTS5 index over subject, body, sender and kind, kept in sync by triggers |
| `message_recipients` | Per recipient: delivery (`to`, `cc`, `skip`), ack time and note |
| `message_artifacts` | Files attached to a message, with SHA-256 and size |
| `cursors` | Per member and topic two watermarks: actionable (`last_seq`) and passive (`last_fyi_seq`), so an urgent wake never drops unread passive mail |
| `sessions` | Presence: agent, parent, CLI, role, topics, host, pid, status and its time, model, effort, level, free slots, standby, down state, transcript path |
| `replaced_sessions` | Ids of removed sessions, so an in-flight call of a removed CLI cannot reach the new owner's registration |
| `listeners`, `listener_waiters` | Live listeners with their heartbeats; waits queued behind one |
| `stop_hook_state` | Per-session Stop-hook state (blocks, the mail it gave up on) |
| `status_history` | Every status change with declared free slots, kept 90 days |
| `wip_limits` | Per member and topic, how many tasks it works on at once |
| `quiet_members` | Low-traffic marks (`msg quiet`), kept with the name |
| `tasks`, `task_events` | The task board and backlog, with brief fields and linked PR; every change |
| `owner_questions` | The state of each owner question; its text and exchange are messages |
| `alerts` | Deduplicated alerts: kind, dedup key, owner, items, dismissal, escalations |
| `jobs`, `shards` | Queue state: manifests as submitted and normalized, host, approval, attempts, wait reasons |
| `shard_history`, `shard_history_rewrites` | Finished runs (keys, peak, mean memory, cores, wall time, planned typical, censoring, machine; of a build its inputs and whether its machine had built them); a counter of rows deleted or changed, so the dispatcher's kept history knows when to rebuild |
| `queue_meta` | Dispatcher lease, accounts, hold, last tick, worker state and commands |
| `machine_names` | One row: the dated machine renames every reader of a logged machine name applies, and each queue's coordinator ([operations.md](operations.md#renaming-a-machine)) |
| `queue_held_results`, `queue_room_waiters` | Results held for one batched mail; submitters a busy queue refused |
| `pr_watches`, `run_watches` | GitHub watches with their last snapshot and ETags |
| `service_status` | What background services report they can do (a monitor polling GitHub and whether it has a token) |

## Migrations

Opening the store migrates it forward in place under `PRAGMA user_version`, in one write transaction, so concurrent openers apply a step once. Steps are additive (a column, an index, a table) or drop only what nothing reads, so processes still running older code keep working on the migrated file: they name their insert columns and read rows by name. A store older than the floor (`MIGRATION_FLOOR`, schema version 50) is refused with one line: open it once with a dasteam from before the floor, which migrates it, then with the current one. The steps after the floor are in `_migrate` in `db.py`.

## Artifacts

A message body larger than `inline_body_limit` (4 KB) is stored as a file under `<artifacts_dir>/<topic>/<YYYY-MM-DD>/` (UTC date) on the store host and replaced by a preview, the portable relative path and its SHA-256; `msg send --attach FILE` stores attachments the same way, uploading bytes through `PUT /artifact` when connected to a remote store server (size-capped by `artifact_max_bytes`, default 64 MiB, and guarded by the daemon bearer token). `artifacts_dir` defaults to `$DASTEAM_HOME/artifacts`. Readers print a local filesystem path only when the file is readable under their own `artifacts_dir`; otherwise `msg read`, `msg check`, `msg wait` and `msg task show` direct them to `msg artifact <id or path> [-o FILE]`, which fetches the bytes through `GET /artifact` (rejecting path traversal and symlinks). The dashboard serves artifact previews and raw downloads through `/api/artifact/file` and `/api/artifact/raw` over either a local or remote store.

As with `/rpc`, any bearer-token holder can read any topic's artifacts.

## Queries

Compact, token-budgeted queries: `msg search` (FTS5), `msg thread`, `msg task list`, `msg digest`, `msg who`, `msg read`, `queue history`, `dasteam alerts`, and `dasteam sql "<query>"`, which opens the database read-only (`?mode=ro`) so a mutation fails.

## Top-level settings and environment

`config.toml` (the home's, over `~/.config/dasteam/config.toml`):

| Key | Default | Meaning |
|---|---|---|
| `home` | | The home, in the user config only |
| `url`, `daemon_token` | | Bridge endpoint and token |
| `artifacts_dir` | `$DASTEAM_HOME/artifacts` | Artifact files |
| `timezone` | | Time zone for times in mail and alerts (also `DASTEAM_TZ`) |
| `cache_warm_s` | 240 | Idle seconds after which a session's prompt cache counts as cold |
| `inline_body_limit`, `wait_inline_budget` | 4096, 2048 | Bytes of a body stored inline; of a wake printed inline |
| `artifact_max_bytes` | 67108864 (64 MiB) | Maximum size in bytes of an uploaded artifact (`PUT /artifact`, `msg send --attach`) |
| `wait_debounce_s`, `wait_max_debounce_s` | 2, 5 | Burst coalescing of `msg wait` |
| `listener_stale_s`, `who_stale_s` | 90, 1500 | A listener's heartbeat age at which it is gone; activity age at which a member is silent |
| `allow_unsafe_fs` | false | See above |
| `plain_brand` | false | Use plain ASCII `DasTeam` instead of the Unicode wordmark in terminal output (overridden by `DASTEAM_PLAIN_BRAND`) |
| `[scratch] root` | | Scratch trees ([scratch.md](scratch.md#scratch-trees)) |
| `[scratch] answerer`, `[[scratch.build]]`, `[[scratch.identifier]]` | none, built-in rules, none | Who answers for trees whose owner chain ended; build output and identifier rules of `dasteam scratch report` ([scratch.md](scratch.md)) |
| `[brief] cards` | `[]` | Project files appended to every `msg brief` |
| `[levels]` | built in | Levels by model ([team.md](team.md#levels-and-free-slots)) |
| `[prices."<model>"]` | built in | List prices by model, in dollars per million tokens ([dashboard.md](dashboard.md#what-the-members-spend)) |
| `[local]` | | `servers`, `cap_gib`, `idle_minutes`; `host_cgroups` (the home's own file only) |
| `[monitor]`, `[web]`, `[queue]`, `[queues.<name>]`, `[capabilities]` | | [monitor.md](monitor.md#settings), [dashboard.md](dashboard.md#settings-web), [queue.md](queue.md#queue-settings) |

Environment: `DASTEAM_HOME`, `DASTEAM_URL`, `DASTEAM_TOKEN`, `DASTEAM_ARTIFACTS_DIR`, `DASTEAM_TZ`, `DASTEAM_ALLOW_UNSAFE_FS`, `DASTEAM_PLAIN_BRAND`, `DASTEAM_PREFIX` (install), `DASTEAM_AS` and `DASTEAM_TOPIC` (identity), `DASTEAM_WAIT_SLICE`, `DASTEAM_STOP_HOOK=off`, `DASTEAM_SUBAGENT_HOOK=off`, `DASTEAM_RM_GUARD=off`, `DASTEAM_CGROUP=off`.
