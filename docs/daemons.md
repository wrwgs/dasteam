# Daemons: what runs on a machine

A **machine** is one host with its build server, named `[machine] name` (by default its short
host name; [machines.md](machines.md)). A **container** is one of the environments on it that
share the machine's `$DASTEAM_HOME`. What is one per container is keyed by its host name
(`util.host_name`): the `serve`, web and recovery locks, the recovery directory, a session's host,
a lock's holder and the hosts a queue's `train_hosts` names; a managed team's bridge is keyed by
`$DASTEAM_HOST_NAME`, else the host name (`managed_host`).

`dasteam up` starts the daemons wanted on this host, detached, with logs in
`$DASTEAM_HOME/logs`; `dasteam down`, `restart` and `status` act on them. Each holds a lock file
in `$DASTEAM_HOME` that names its host and pid, so a second one, in any container sharing that
directory, does not start, and `down` works where the daemon runs.

| Daemon | Command | Lock | Wanted |
|---|---|---|---|
| `serve` | `dasteam serve` | `serve-<hostname>.lock` (one per container) | everywhere |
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
| `recovery` | `recovery/<hostname>/service.lock` (one per container) | everywhere | `dasteam recovery` |
| `web` | `web-<hostname>.lock` (one per container) | unless `[web] enabled = false` | `dasteam top --http` |
| `managed` | `managed-<host>.lock` (one per managed host) | on a managed team's host, unless `[managed] enabled = false` | `dasteam managed serve` |

- A role whose lock is held elsewhere waits as standby. Failover is for a holder that is gone,
  not for one restarting: once a standby has seen the lock held, it takes the lock only after it
  has been free for 60 s (longer than a `dasteam restart serve`), so a restarting holder takes it
  back first. A `serve` that finds a role's lock free at its start takes it at once. The monitor,
  one per store, thus fails over to the `serve` of another container.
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

The monitor is one per store, but what it sees is its container's: the GitHub token it polls
watched pull requests with (that container's `gh` login, `GH_TOKEN` or `GITHUB_TOKEN`), the host
memory, swap and disk it samples for alerts (`disk_alert_gib`), and the Lake caches it prunes
(`[monitor] lake_caches`, paths of that container). After a failover these are the standby
container's: give the containers that may run it the same login and cache paths, or expect those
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

## After an update

`dasteam restart serve` on each host (the dashboard and the bridge serve the code they started
with), `dasteam restart dispatcher` where it runs, then each worker whose code changed
([store.md](store.md)).
