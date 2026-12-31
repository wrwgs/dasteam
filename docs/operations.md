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
- [Renaming a machine](#renaming-a-machine)
- [Operating tips](#operating-tips)

## The daemons

`dasteam up` starts the daemons wanted on this host, detached, with this shell's environment
less the agent session and identity (shards inherit it); `dasteam down`, `restart` and `status`
act on them, each with a daemon's name or, without one, on all wanted here. Each holds a lock
file in `$DASTEAM_HOME` that names its host and pid, so a second one, on any host sharing that
directory, does not start, and `down` works on the host where the daemon runs.
`dasteam up` reports a running holder wherever it is.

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

A host whose store is remote (`url` set, with a home of its own) runs no daemon that is one per
store: the monitor, the dispatchers, the trainer and the store server run on the store's host,
where their locks are. There `up` refuses them and says where they run, `serve` runs recovery, the
dashboard and the managed bridge, and `status` and `down` show their holders as the store server
reports them, or say that they cannot see them.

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
- A role not wanted here is asked again every 5 s: a managed team created or rehosted here later
  gets its bridge without a restart.
- A role that raises is logged and runs again alone after a back-off (1 s, doubling to 60 s); the
  others go on. SIGTERM stops every role and releases its lock.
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

**Listeners and the store token.** `msg wait`, `queue wait` and `dasteam watch` wait out a restart
of the store server, and a change of its token: refused after they had reached the store (or found
it down), they read `daemon_token` from the config files again (then `DASTEAM_TOKEN`) and retry for
up to 10 minutes, then end with one line. So write the new `daemon_token` to each machine's
`config.toml` within that time, also where the old one came from `DASTEAM_TOKEN`, which a running
process cannot see change. A token given with `--token` is not read again. A listener refused at
its first call ends at once with one line. Everything else reads the token at its start: change
the token where the store server gets it, restart `daemon`, then the daemons and workers of every
machine, and start sessions that carry the old `DASTEAM_TOKEN` again.

## Logs

Each daemon `dasteam up` starts writes to `$DASTEAM_HOME/logs`: `serve-<host>.log`,
`dispatcher-<queue>.log`, `worker-<queue>-<host>.log`, `trainer-<queue>.log` and `daemon.log`;
each start appends a line with the time and the host. The queue's event, series and outcome logs
are in the same directory ([queue.md](queue.md#logs-and-run-data)).

`store-slow.jsonl` there has a line for each store transaction and each daemon request (`/rpc`) of
0.5 s or more, from every process that opens the store: its method, its caller, the process, and
where the time went. For a transaction, `lock_s` is the wait for the write lock, `body_s` its
statements and `end_s` the commit. Of `total_s`, the thread ran for `cpu_s` and was ready but
waited for a core for `core_wait_s` (Linux only); in the rest it was blocked: on the lock, on the
disk, or in a daemon on another thread of its own. The process that held the lock meanwhile is
another line with a long `body_s` or `end_s`. A slow checkpoint of the
store server has `"ev": "checkpoint"`, the WAL's `pages` and those `moved` to the database. Above 4 MiB the file becomes `store-slow.jsonl.1`.

## Deploying a change

The code is one checkout that every host runs (a shared volume or a shared install,
[deployment.md](deployment.md#shared-installs)). Every process that opens the store with the
new code migrates it: moving the checkout is the moment of a migration, not the dispatcher's
restart. A new schema must never meet an old dispatcher (a step may drop a column the old code
still reads). In order:

1. Back up the store and the config while it is quiet: the store with sqlite's online backup from `python3 -I` (`Connection.backup`), then `PRAGMA integrity_check` on the copy, the config copied, both mode 600, in the state directory under a name with the date.
2. `queue hold --reason ...` (staff only): running jobs finish, nothing new starts. Wait until no shard is running.
3. Stop the dispatcher (`dasteam down dispatcher`), or move the checkout and `dasteam restart dispatcher` in one command so no `queue` or `msg` call runs between them; then move it: `git fetch` and `git switch --detach <sha>` of the commit to deploy (the live checkout has no branch checked out, see below), and push it to the git server's `dasteam.git` for the machines without the checkout ([deployment.md](deployment.md#a-machine-without-the-checkout)).
4. Start the dispatcher (`dasteam up dispatcher`), then restart each worker whose code changed (a worker that shares the checkout takes the new code at its restart; a machine without it first fetches the pushed commit, [deployment.md](deployment.md#a-machine-without-the-checkout)). Check `queue workers` (online, the commit of its code, capabilities, checkouts), `dasteam status` (the commit of each daemon's code) and the dispatcher log.
5. `queue resume`.

A change that only adds (a column, an index, a table) keeps old processes working on the migrated file, so step 3's order is then a precaution; a change that drops or renames is only safe in this order.

After the checkout moved, restart what serves the old code: `dasteam restart serve` on each
host (the dashboard, its page included, and a managed team's bridge serve the code they started
with), a dashboard run on its own (`dasteam top --http`, which `dasteam restart` does not manage:
restart its process or container), the store
server (`dasteam restart daemon`; in a container, [`scripts/restart-store-container`](#restarting-a-store-container)) where one serves remote clients, whose new calls would
otherwise reach a server that does not have them, and each worker whose code changed.

**Version 8 of the weights format** (the peak memory as a difference to the history's estimate)
reads version 7 weights, so nothing is retrained. Back up the weights file, stop the trainer before
moving the checkout, and start it again only once the dispatcher runs the new code: the trainer's
first write is version 8, which the old code refuses. To return to the old code, restore the backup
before its trainer and dispatcher start; on a version 8 file its trainer would start afresh.

**Version 9 of the weights format** (the trained range)
adds per output the largest `log1p` target the model was fitted to ([prediction.md](prediction.md#the-trained-range)). It reads version 8 weights as unbounded, so nothing changes until a range is recorded, and a trainer that resumes a version 8 file keeps it unbounded. The live weights get their range **without a retrain** by `queue train-range`, which rewrites the file as version 9 with the parameters byte for byte the same.

**Who reads the weights file** (all must run the new code before the file is version 9): the dispatcher (`Estimator`, `PredictorSwitch`; also logging the outcome predictions), `queue predictor` (on any host that can read the file), the trainer (`train-serve`, `train-init`, `train-eval`: `Trainer`, `read_params`), and `dasteam rename-machine` (`renamed_machine`, which copies the payload, so it handles version 9). Workers do not read it.

**Order:**
1. Merge; update the checkout on every host that runs a dispatcher, the trainer or `queue predictor`, and restart the dispatcher and the trainer on the new code. The trainer stays on the version 8 file: nothing changes yet.
2. Stop the trainer (`dasteam down trainer`; `queue train-range` is refused while `train-serve` holds the trainer lock). Back up `<home>/queue-<queue>-weights.bin`.
3. On the trainer's host, with the live state as home (the queue's weights and logs: `<home>/queue-default-weights.bin`, `<home>/logs`): `queue --queue default train-range` (`queue --home <home> --queue default train-range` off the default home). Needs PyTorch (a host with the `torch` capability). It reads the event and series logs once, read-only, as `train-init` does (about 25 minutes for 650,000 runs, one core; the trainer is stopped for that long and the dispatcher plans on the last weights, which stay valid for `predictor_max_age_s`), prints the runs it used by machine and the range in each quantity's units, and replaces the file atomically; run again over the same logs it changes nothing.
4. Start the trainer (`dasteam up trainer`): it resumes the version 9 file with its range and widens it with the runs it learns. The dispatcher reads the new file on its next tick (it compares inode, mtime and size).

**An old reader must never meet a version 9 file.** What each does if it does: the dispatcher of code before version 9 refuses it (`ModelWeights._parse`: `unknown format version 9`; `PredictorSwitch._current` returns `weights invalid: unknown format version 9`) and plans by the history (`PredictorSwitch.predictor` gives the `DefaultPredictor`, and `est.src` `default (weights invalid: ...)`; each tick event says so, once in the log); the model's predictions are not logged beside the outcomes. No shard fails. An old **trainer** meeting it is worse: `Trainer` takes the refusal for an unusable file, starts afresh and the first save replaces the live weights with a new untrained model; so never start an old trainer once the file is version 9 (restore the backup to return to the old code). `queue predictor` of old code says the weights are invalid.

The weights' time (`written_at`) is unchanged by the rewrite, so the dispatcher's age limit (`predictor_max_age_s`) counts from the trainer's last write before the stop: start the trainer again within it.

**A change of the model's weights format** (its version in `model_weights.py`) that the new code
cannot read across makes the old weights invalid, so the plan uses the default until new
ones are trained and calibrated (`est.src` says so in each tick). With the steps above: back up the weights and the trainer's status files
(`queue-<name>-weights.bin`, `queue-<name>-train-status.json`) beside the store and the config,
since a rollback to the old code needs the old format; stop the trainer (`dasteam down trainer`)
before moving the checkout; after the move, start the dispatcher and workers and resume the queue
without waiting for retraining, and run `queue train-init` once concurrently. `queue train-init`
reads the logs read-only, builds records in memory, holds only the trainer lock, and replaces the
weights file atomically at its end; the dispatcher plans on the default (or existing valid
weights) immediately and switches on the next tick after the new weights appear (`PredictorSwitch`
compares inode, mtime and size). Only the trainer (`dasteam up trainer` / `train-serve`) must wait
until `queue train-init` ends, because both take the trainer lock. Files the new code no longer reads (a collection
permit in the state directory, `workload-v2-roll/` under the state and the logs, an old
`queue-<name>-shadow.jsonl`) are inert; remove or archive them. The runs in flight at the restart
get no line in the outcome log: their `start` events carry the old `shadow` field, which the new
code does not read. The calibration window starts empty, as the old shadow file is not read, so
the model plans only once the calibrator has its minimum of new outcomes (`CAL_MIN_RUNS` in
`calibration.py`); until then each tick plans on the default, and its tick event says so
(`est.src`: `default (uncalibrated: <n> of <min> runs)`, also in the dispatcher log once). `queue
predictor` shows the runs the outcome log has scored since the restart. A rollback is the previous
commit, the backed-up files and the same restarts.

A store below the schema floor (`MIGRATION_FLOOR` in `store/db.py`) is refused: open it once
with a dasteam from before the floor, which migrates it, then with the current one
([store.md](store.md#migrations)).

**The live checkout has no branch checked out.** Its `HEAD` is detached at the deployed commit
and moves only by a deploy's `git switch --detach`, so a tool that moves a branch cannot put
unreleased code under every `queue` and `msg` call. A `reference-transaction` hook in its
`.git/hooks` can log each committed move of `HEAD` or a branch made from inside it.

### Restarting a store container

Restart a store server that runs in a container with a published
port by `scripts/restart-store-container NAME`, on the container's host, not by `docker restart`.
On a VM-based Docker host (seen on OrbStack 2.2.5), the port forward made during a fast restart can
take the published address as its target instead of the container's. Each connection then opens the
next one to the same listener, until the host has no ports left and nothing there reaches the store.
The script stops the container, waits until the address refuses connections, starts it, checks that
the server answers and that the sockets do not grow, and repeats this up to three times. By hand, the
cure is the same: `docker stop`, wait, `docker start`. The `store_ports` alert
([monitor.md](monitor.md#alerts)) reports such a pile-up.

## Reboots and drains

Before a reboot of the dispatcher's machine: ask the managers to collect handovers, then stop
new starts and let running shards end:

```bash
dasteam down dispatcher
queue serve --drain                 # starts nothing; exits when the running shards have ended
```

A worker is stopped with `dasteam down worker` on its host; its shards are lost unless it is
back within 30 s ([workers.md](workers.md#stopping-and-draining)). After a Linux reboot, run
`bin/dasteam-cgroup-setup` ([scheduling.md](scheduling.md#containment)) and `dasteam up`.

**macOS login startup, logout and sleep.** On macOS with FileVault, nothing starts before the
owner logs in, and logging out ends the desktop session's daemons, tmux server and agent CLIs
(lock the screen instead of logging out). Install the per-user LaunchAgent so logging in restores
them automatically:

```bash
dasteam install --service --dry-run # print the LaunchAgent plist (on Linux: start-script guidance)
dasteam install --service           # write ~/Library/LaunchAgents/com.dasteam.up.plist and load it
dasteam install --remove-service    # unload and remove the LaunchAgent
```

The agent runs `/bin/zsh -lc 'dasteam up && dasteam managed restore --all'` (or `dasteam up` when
`[managed] enabled = false`) at login in `gui/<uid>` with `RunAtLoad`,
`KeepAlive = {SuccessfulExit = false}`, `ThrottleInterval = 30` (retrying while a remote store
server is not yet reachable, since `dasteam up` exits non-zero until it answers),
`AbandonProcessGroup = true` (leaving detached daemons running), and output to
`$DASTEAM_HOME/logs/launchagent.log`.

While `dasteam serve` and `queue worker` run on macOS, each holds a sleep assertion
(`/usr/bin/caffeinate -i -s -w <pid>`) so idle sleep cannot interrupt running shards or sessions
(shown in `dasteam status`; disable per machine with `[machine] keep_awake = false`,
[deployment.md](deployment.md#machine)). The assertion ends with the process and returns on every
restart or deploy.

## Renaming a machine

A machine's name ([deployment.md](deployment.md#machine-and-host)) is not an identity across
time: a rename may give an old name to another machine. The logs, the jobs' rows and instance ids
(`B@allegro`) stay as written; every reader that draws a conclusion from a logged machine name
(the run records of the trainer, `queue train-init`, `queue train-eval` and `queue run-data
rebuild`, the dispatcher's neighbours, the outcome log's scores, the trainer's log) and the worker
label of a run (`queue list --shards`, `queue show --full`, the dashboard) read it through the
store's dated renames, at the record's time, applied forward in time one rename at a time. A run
logged without a worker (the dispatcher ran it itself, before workers) is the queue's
coordinator's: the dispatcher records its machine as the queue's coordinator once, at its first
start, and a rename renames it; it is never the reader's own machine.

`dasteam rename-machine OLD NEW` renames the live state, on the store's host, with no job queued or
running and every worker, dispatcher, trainer and the store daemon stopped:

```bash
dasteam down                        # on every host: workers, dispatchers, trainer, store daemon
dasteam rename-machine allegro alo-dev2
queue run-data rebuild              # the trainer refuses the file made before the rename
```

It refuses before changing anything while NEW is a worker's, a coordinator's, a weights row's, a
trainer status key's or a measured speed's name, and while this host's config still names OLD where
it must name NEW (its `[machine] name`, a queue's `train_exclude` key, keeping the bound, a queue's
`timeout_reference`): it prints the line to change,
and runs once the config reads back right. It copies the store, the weights and the trainer's
status to `<home>/rename-machine/<time>-OLD-NEW/`, deletes OLD's worker keys, renames OLD where it
coordinates a queue, gives OLD's row of each weights file to NEW (the row follows the machine),
renames OLD's keys in the trainer's status, gives OLD's measured speed to NEW (the timeout
factor follows the machine, [queue.md](queue.md#timeouts-per-machine)), appends the dated rename,
and removes OLD's stale
worker lock, attempts directory (moved into the copy) and cgroup on this host. It prints what is
owed: the run-data rebuild, and on OLD's own host the config's `[machine] name` and the stale
paths there. A rename is undone by renaming back, the later renames first.
It resolves OLD's open cache-over-cap alerts (`lake_cache_over_cap:OLD:*`, counted in its
report): the worker under NEW raises its own at its next pruning while its cache is over the cap,
and the rename back does not reopen them (resolved is resolved).

A rename stopped after the store's commit (killed before the staged weights and status files,
`.<name>.rename` beside them, are in place) leaves the store renamed and those files under the
old name. The next `dasteam rename-machine` completes it first when the store's newest rename is
the one they were staged for (`<home>/rename-machine/staged.json`), and otherwise refuses,
naming the staged files and the record (the store did not commit them: nothing of them is in place);
remove the named files and the record `staged.json` (it is named only when it exists), then run the
rename again.

The machine names are read from the store server by the RPC `machine_names` (and
`record_coordinator`), which a store daemon from before them refuses: deploy the store server
first. Until it is restarted, a `queue` command that draws a conclusion from a logged name
(`predictor`, `run-data rebuild`, `train-*`) refuses with one line naming the restart; one that
only displays a name (`wait`, `run --wait`, `submit --wait`, `list`, `show`) shows the names as
stored, with one line on stderr naming the restart, as the dashboard does: a wait running across
a deploy does not fail. A dispatcher whose run-data file was made before the newest
rename does not write it (its runs go to the logs) and says that `queue run-data rebuild` is
owed, as the trainer does.

`dasteam forget-machine NAME` deletes the keys of a worker that is gone (state, command, receipt)
and its measured speed (when NAME was the `timeout_reference`, the factor is 1 everywhere until
the reference is measured again); it refuses while the worker runs, while a queued or running job names it, and while it
coordinates a queue.

## Operating tips

- **Check `dasteam top` before interrupting an agent.** Asking for status wakes a large context. Look for a quiet queue while work is open (a review bottleneck or a hold), high message churn (tighten addressing), a `[down: ...]` member (its CLI stopped on a usage limit, expired login or API failure: continue it in its terminal, or have the manager hand its work on with `msg takeover`), or a `silent` member (no listener, no activity for 25 minutes, no job: check its terminal).
- **Move personas freely.** Names belong to roles, not terminals or providers. When a session hits a spend cap, fills its context or needs a stronger model, tell it to hand over and retire, then start a fresh session with the same persona prompt.
- **Change priorities in one place**: through the manager or architect, not in developer windows.
- **Cancel runaway jobs yourself** with `queue cancel <id>`; no agent turn needed.
- **Ask for verbatim quotes** (the exact error or message id) when a result surprises you.
- **Strong models for judgment, fast ones for volume**: architect and reviewers on your strongest models, developers and operators on faster ones.
