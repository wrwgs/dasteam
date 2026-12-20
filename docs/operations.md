# Operations: running, updating and stopping dasteam

How the daemons are started and stopped, what a restart interrupts, how a change is deployed, and
how a machine is drained before a reboot. The two names used here, **machine** and **host**, are
defined in [deployment.md](deployment.md#machine-and-host); what a build server needs is in
[workers.md](workers.md).

## Contents

- [The daemons](#the-daemons)
- [`dasteam serve`](#dasteam-serve)
- [What a restart interrupts](#what-a-restart-interrupts)
- [Logs](#logs)
- [Deploying a change](#deploying-a-change)
- [Reboots and drains](#reboots-and-drains)
- [Operating tips](#operating-tips)

## The daemons

`dasteam up` starts the daemons wanted on this host, detached, with this shell's environment
less the agent session and identity (shards inherit it); `dasteam down`, `restart` and `status`
act on them, each with a daemon's name or, without one, on all wanted here. Each holds a lock
file in `$DASTEAM_HOME` that names its host and pid, so a second one, on any host sharing that
directory, does not start, and `down` works on the host where the daemon runs.

```bash
dasteam up                          # every daemon wanted on this host; prints the dashboard's link
dasteam status                      # where each one runs, its roles, the dashboard's link
dasteam restart dispatcher --queue default
dasteam down worker
```

| Daemon | Command | Lock | Wanted |
|---|---|---|---|
| `serve` | `dasteam serve` | `serve-<hostname>.lock` (one per host) | everywhere |
| `dispatcher` | `queue serve` | `dispatcher-<queue>.lock` (one per queue and store) | everywhere, one per queue in `config.toml` |
| `worker` | `queue worker` | `worker-<queue>-<name>.lock` | where `[queues.<queue>.worker]` exists |
| `trainer` | `queue train-serve` | `queue-<queue>-train.lock` | on the hosts the queue's `train_hosts` names |
| `daemon` | `dasteam daemon` | `daemon.lock` (one per store) | where `[daemon] listen = "HOST:PORT"` is set |

Without names, `down` and `status` also act on a daemon not wanted here whose lock has a holder.

## `dasteam serve`

One process runs four roles. Each keeps its own lock and runs on a thread of its own:

| Role | Lock | Wanted | By hand |
|---|---|---|---|
| `monitor` | `monitor.lock` (one per store) | everywhere | `dasteam monitor` |
| `recovery` | `recovery/<hostname>/service.lock` (one per host) | everywhere | `dasteam recovery` |
| `web` | `web-<hostname>.lock` (one per host) | unless `[web] enabled = false` | `dasteam top --http` |
| `managed` | `managed-<host>.lock` (one per managed host) | on a managed team's host, unless `[managed] enabled = false` | `dasteam managed serve` |

- A role whose lock is held elsewhere waits as standby. Failover is for a holder that is gone,
  not for one restarting: once a standby has seen the lock held, it takes the lock only after it
  has been free for 60 s (longer than a `dasteam restart serve`), so a restarting holder takes it
  back first. A `serve` that finds a role's lock free at its start takes it at once. The monitor,
  one per store, thus fails over to the `serve` of another host.
- Each role reads and writes through a store of its own, opened when the role starts and closed
  when it ends.
- A role not wanted here is asked again every 5 s: a managed team created or rehosted here later
  gets its bridge without a restart.
- A role that raises is logged and runs again alone after a back-off (1 s, doubling to 60 s); the
  others go on.
- SIGTERM and SIGINT are handled once, in the main thread: every role stops and releases its lock.
- The by-hand commands (`dasteam monitor`, `dasteam recovery`, `dasteam top --http`,
  `dasteam managed serve`) take the same locks: while `serve` holds one, the command refuses to
  start and names the holder, and while the command runs, `serve`'s role waits as standby.
- `status` shows each role under `serve`, with the dashboard's link. `up`, `down` and `restart`
  take `serve`; given a role's name they refuse and name `serve`.

### Where the monitor runs

The monitor is one per store, but what it sees is its host's: the GitHub token it polls
watched pull requests with (that host's `gh` login, `GH_TOKEN` or `GITHUB_TOKEN`), the host
memory, swap and disk it samples for alerts (`disk_alert_gib`), and the Lake caches it prunes
(`[monitor] lake_caches`, paths of that host). After a failover these are the standby
host's: give the hosts that may run it the same login and cache paths, or expect those
checks to change with the holder. `dasteam status` names the host that holds the monitor.

## What a restart interrupts

| Restarted | Interrupted | Recovered by |
|---|---|---|
| `serve`: monitor | one pass (30 s) | alerts are deduplicated rows; conditions are read again from the store |
| `serve`: recovery | Codex wakes for the restart's seconds | registrations are files under `recovery/<hostname>/`, read again at start |
| `serve`: web | open pages lose their event stream | pages reconnect by themselves ([managed.md](managed.md#failures)) |
| `serve`: managed bridge | terminal cards detach | cards attach again; tmux sessions run on |
| `dispatcher` | scheduling pauses | running shards go on (workers own them); start estimates are read back from the event log |
| `worker` | nothing while it is back within 30 s | units run on in their cgroups and are attached again; a longer absence marks the worker stale and loses its shards |
| `trainer` | training pauses | the dispatcher keeps the last weights |
| `daemon` | every remote client's calls | clients retry; a worker silent for 30 s is stale |

The dispatcher, the worker, the trainer and the store server stay processes of their own: the
dispatcher's tick is CPU work that would stall the dashboard and the bridge under one
interpreter lock, and it is restarted and drained on its own; the worker runs as the worker user
and owns the host's queue cgroups; the trainer is the only process that imports PyTorch; the
store server should not share the process that dashboard updates restart.

## Logs

Each daemon `dasteam up` starts writes to `$DASTEAM_HOME/logs`: `serve-<host>.log`,
`dispatcher-<queue>.log`, `worker-<queue>-<host>.log`, `trainer-<queue>.log` and `daemon.log`;
each start appends a line with the time and the host. The queue's event, series and shadow logs
are in the same directory ([queue.md](queue.md#logs-and-run-data)).

## Deploying a change

The code is one checkout that every host runs (a shared volume or a shared install,
[deployment.md](deployment.md#shared-installs)). Every process that opens the store with the
new code migrates it: moving the checkout is the moment of a migration, not the dispatcher's
restart. A new schema must never meet an old dispatcher (a step may drop a column the old code
still reads). In order:

1. Back up the store and the config while it is quiet: the store with sqlite's online backup from `python3 -I` (`Connection.backup`), then `PRAGMA integrity_check` on the copy, the config copied, both mode 600, in the state directory under a name with the date.
2. `queue hold --reason ...` (staff only): running jobs finish, nothing new starts. Wait until no shard is running.
3. Stop the dispatcher (`dasteam down dispatcher`), or move the checkout and `dasteam restart dispatcher` in one command so no `queue` or `msg` call runs between them; then move it: `git fetch` and `git switch --detach <sha>` of the commit to deploy (the live checkout has no branch checked out, see below).
4. Start the dispatcher (`dasteam up dispatcher`), then restart each worker whose code changed (a worker that shares the checkout takes the new code at its restart). Check `queue workers` (online, capabilities, checkouts) and the dispatcher log.
5. `queue resume`.

A change that only adds (a column, an index, a table) keeps old processes working on the migrated file, so step 3's order is then a precaution; a change that drops or renames is only safe in this order.

After the checkout moved, restart what serves the old code: `dasteam restart serve` on each
host (the dashboard and a managed team's bridge serve the code they started with), the store
server (`dasteam restart daemon`) where one serves remote clients, whose new calls would
otherwise reach a server that does not have them, and each worker whose code changed.

A store below the schema floor (`MIGRATION_FLOOR` in `store/db.py`) is refused: open it once
with a dasteam from before the floor, which migrates it, then with the current one
([store.md](store.md#migrations)).

**The live checkout has no branch checked out.** Its `HEAD` is detached at the deployed commit
and moves only by a deploy's `git switch --detach`: a tool that resets a checked-out branch
(a stacked-PR tool run from another worktree of the same repository) would otherwise put
unreleased code under every `queue` and `msg` call. A `reference-transaction` hook in the live
checkout's `.git/hooks` (not in the repository) can log every committed move of `HEAD` or a
branch made from inside it, with the process and its ancestors; it reads `/proc` only, calls no
git and no network, and always exits 0:

```sh
#!/bin/sh
# Tripwire for the live dasteam checkout: appends one line per committed move of HEAD or a
# branch made from inside LIVE (time, ref, old -> new, pid, user, the ancestor command lines).
# It reads /proc only, calls no git and no network, and always exits 0.
LIVE="${DASTEAM_LIVE_CHECKOUT:?the live checkout}"
LOG="${DASTEAM_LIVE_CHECKOUT_LOG:?the log file}"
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

## Reboots and drains

Before a reboot of the dispatcher's machine: ask the managers to collect handovers, then stop
new starts and let running shards end:

```bash
dasteam down dispatcher
queue serve --drain                 # starts nothing; exits when the running shards have ended
```

A worker is stopped with `dasteam down worker` on its host; its shards are lost unless it is
back within 30 s ([workers.md](workers.md#stopping-and-draining)). After the reboot, run
`bin/dasteam-cgroup-setup` ([scheduling.md](scheduling.md#containment)) and `dasteam up`.

## Operating tips

- **Check `dasteam top` before interrupting an agent.** Asking for status wakes a large context. Look for a quiet queue while work is open (a review bottleneck or a hold), high message churn (tighten addressing), a `[down: ...]` member (its CLI stopped on a usage limit, expired login or API failure: continue it in its terminal, or have the manager hand its work on with `msg takeover`), or a `silent` member (no listener, no activity for 25 minutes, no job: check its terminal).
- **Move personas freely.** Names belong to roles, not terminals or providers. When a session hits a spend cap, fills its context or needs a stronger model, tell it to hand over and retire, then start a fresh session with the same persona prompt.
- **Change priorities in one place**: through the manager or architect, not in developer windows.
- **Cancel runaway jobs yourself** with `queue cancel <id>`; no agent turn needed.
- **Ask for verbatim quotes** (the exact error or message id) when a result surprises you.
- **Strong models for judgment, fast ones for volume**: architect and reviewers on your strongest models, developers and operators on faster ones.
