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

SQLite in WAL mode with FTS5 (`busy_timeout` 5 s, `synchronous=NORMAL`, foreign keys on). Each store holds one idle anchor connection for its lifetime, so closing per-operation connections never triggers the exclusive checkpoint-and-delete of the WAL; checkpoints run as passive autocheckpoints. A lock that outlasts the busy timeout raises `StoreBusy` (HTTP 503 over the daemon), which long-running loops retry on their next cycle.

There are two access modes behind one interface (`open_store()`):

1. **Direct** (default): native macOS or Linux, and containers sharing a volume under one kernel, open `state.db` directly.
2. **Bridge**: with `DASTEAM_URL=http://host:7742` (or `unix:///path/to/dasteam.sock`), commands call `dasteam daemon`, which runs where `state.db` lives and exposes `POST /rpc` (an allowlist of store methods) and `GET /events` (Server-Sent Events that wake listeners). An optional bearer token (`dasteam daemon --token`, `DASTEAM_TOKEN`, or `daemon_token` in `config.toml`) guards it. One store server runs per store (its lock `daemon.lock`); with `[daemon] listen = "HOST:PORT"` in the store's `config.toml`, `dasteam up` starts it ([daemons.md](daemons.md)). Use this between a Mac host and Linux containers, and for remote queue workers.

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
| `shard_history`, `shard_history_rewrites` | Finished runs (keys, peak, mean memory, cores, wall time, planned typical, censoring); a counter of rows deleted or changed, so the dispatcher's kept history knows when to rebuild |
| `queue_meta` | Dispatcher lease, accounts, hold, last tick, worker state and commands |
| `queue_held_results`, `queue_room_waiters` | Results held for one batched mail; submitters a busy queue refused |
| `pr_watches`, `run_watches` | GitHub watches with their last snapshot and ETags |
| `service_status` | What background services report they can do (a monitor polling GitHub and whether it has a token) |

## Migrations

Opening the store migrates it forward in place under `PRAGMA user_version`, in one write transaction, so concurrent openers apply a step once. Steps are additive (a column, an index, a table) or drop only what nothing reads, so processes still running older code keep working on the migrated file: they name their insert columns and read rows by name. A store older than the floor (`MIGRATION_FLOOR`, schema version 50) is refused with one line: open it once with a dasteam from before the floor, which migrates it, then with the current one. The steps after the floor are in `_migrate` in `db.py`.

### Deploying a change that migrates

Every process that opens the store with the new code migrates it, and `queue`, `msg` and `dasteam` on every host run the one shared checkout: moving the checkout is the moment of the migration, not the dispatcher's restart. A new schema must never meet an old dispatcher (a step may drop a column the old code still reads). The procedure, in order:

1. Back up the store and the config while it is quiet: the store with sqlite's online backup from `python3 -I` (`Connection.backup`), then `PRAGMA integrity_check` on the copy, the config copied, both mode 600, in the state directory under a name with the date.
2. `queue hold --reason ...` (staff only): running jobs finish, nothing new starts. Wait until no shard is running.
3. Stop the dispatcher (`dasteam down dispatcher`), or move the checkout and `dasteam restart dispatcher` in one command so no `queue` or `msg` call runs between them; then move it: `git fetch` and `git switch --detach <sha>` of the commit to deploy (the live checkout has no branch checked out, see below).
4. Start the dispatcher (`dasteam up dispatcher`), then restart each worker whose code changed (a worker container shares the checkout files and takes the new code at its restart). Check `queue workers` (online, capabilities, checkouts) and the dispatcher log.
5. `queue resume`.

A change that only adds (a column, an index, a table) keeps old processes working on the migrated file, so step 3's order is then a precaution; a change that drops or renames is only safe in this order.

The live checkout has no branch checked out: its `HEAD` is detached at the deployed commit and moves only by step 3's `git switch --detach` of a deploy. A branch there was moved twice on 12-19 by a Graphite `gt submit` run from a scratch worktree of the same repository (it resets the checked-out trunk branch with `git reset --keep`), which for minutes put unreleased code under every `queue` and `msg` call and queued jobs without a commit; with no branch checked out there is none to reset. A `reference-transaction` hook in the live checkout's `.git/hooks` (not in the repository; install it again after a fresh clone) appends one line to `logs/live-checkout-refs.log` of the state directory for every committed move of `HEAD` or a branch made from inside the live checkout: the time, the ref, the old and new commit, the pid, the user and the command lines of the process and its ancestors. When the checkout is not where the last deploy left it, read that log first. The hook reads `/proc` only, calls no git and no network, and always exits 0:

```sh
#!/bin/sh
# Tripwire for the live dasteam checkout: appends one line per committed move of HEAD or a
# branch made from inside LIVE (time, ref, old -> new, pid, user, the ancestor command lines).
# It reads /proc only, calls no git and no network, and always exits 0.
LIVE="${DASTEAM_LIVE_CHECKOUT:-/home/wrw/work/dasteam}"
LOG="${DASTEAM_LIVE_CHECKOUT_LOG:-/home/wrw/work/state/dasteam/logs/live-checkout-refs.log}"
[ "$1" = "committed" ] || { cat >/dev/null; exit 0; }
[ "$(pwd -P)" = "$LIVE" ] || { cat >/dev/null; exit 0; }
chain=""
p=$PPID
n=0
while [ "$p" -gt 1 ] 2>/dev/null && [ "$n" -lt 4 ]; do
  c=$(tr '\0\n' '  ' < "/proc/$p/cmdline" 2>/dev/null | cut -c1-200)
  chain="$chain [$p: $c]"
  p=$(sed -n 's/^PPid:[[:space:]]*//p' "/proc/$p/status" 2>/dev/null)
  n=$((n + 1))
done
while read -r old new ref; do
  case "$ref" in
    HEAD|refs/heads/*)
      printf '%s ref=%s %s -> %s pid=%s user=%s chain:%s\n' \
        "$(date '+%Y-%m-%d %H:%M:%S %Z')" "$ref" "$old" "$new" "$PPID" "${USER:-$(id -un)}" "$chain" \
        >> "$LOG" 2>/dev/null
      ;;
  esac
done
exit 0
```

## Artifacts

A message body larger than `inline_body_limit` (4 KB) is stored as a file under `<artifacts_dir>/<topic>/<YYYY-MM-DD>/` (UTC date) and replaced by a preview, the path and its SHA-256; `--attach FILE` stores attachments the same way. `artifacts_dir` defaults to `$DASTEAM_HOME/artifacts`. The paths are the side's that keeps them; no path is translated between machines.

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
| `wait_debounce_s`, `wait_max_debounce_s` | 2, 5 | Burst coalescing of `msg wait` |
| `listener_stale_s`, `who_stale_s` | 90, 1500 | A listener's heartbeat age at which it is gone; activity age at which a member is silent |
| `allow_unsafe_fs` | false | See above |
| `[scratch] root` | | Scratch trees ([team.md](team.md#scratch-trees)) |
| `[scratch] answerer`, `[[scratch.build]]`, `[[scratch.identifier]]` | none, built-in rules, none | Who answers for trees whose owner chain ended; build output and identifier rules of `dasteam scratch report` ([scratch.md](scratch.md)) |
| `[brief] cards` | `[]` | Project files appended to every `msg brief` |
| `[levels]` | built in | Levels by model ([team.md](team.md#levels-and-free-slots)) |
| `[local]` | | `servers`, `cap_gib`, `idle_minutes`; `host_cgroups` (the home's own file only) |
| `[monitor]`, `[web]`, `[queue]`, `[queues.<name>]`, `[capabilities]` | | [monitor.md](monitor.md#settings), [dashboard.md](dashboard.md#settings-web), [queue.md](queue.md#queue-settings) |

Environment: `DASTEAM_HOME`, `DASTEAM_URL`, `DASTEAM_TOKEN`, `DASTEAM_ARTIFACTS_DIR`, `DASTEAM_TZ`, `DASTEAM_ALLOW_UNSAFE_FS`, `DASTEAM_PREFIX` (install), `DASTEAM_AS` and `DASTEAM_TOPIC` (identity), `DASTEAM_WAIT_SLICE`, `DASTEAM_STOP_HOOK=off`, `DASTEAM_SUBAGENT_HOOK=off`, `DASTEAM_CGROUP=off`.
