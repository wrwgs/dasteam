# Machines: deployment, remote workers, trees and caches

How dasteam runs across containers and hosts: where the state lives, how a second host joins the queue, and how it reads and builds the workspace there.

## Contents

- [Deployment topologies](#deployment-topologies)
- [Shared installs](#shared-installs)
- [Remote workers](#remote-workers)
- [Host trees](#host-trees)
- [Local mirrors of network directories](#local-mirrors-of-network-directories)
- [Lake cache pruning](#lake-cache-pruning)
- [Platform metrics](#platform-metrics)

## Deployment topologies

| Topology | Setup |
|---|---|
| Native macOS or Linux (default) | SQLite WAL at `~/.local/share/dasteam/state.db`; nothing else |
| Several containers on one Linux VM volume | `DASTEAM_HOME=/path/on/vm/volume/dasteam` in each: they share SQLite WAL directly under one kernel |
| Mac host and Linux containers | `dasteam daemon --host 127.0.0.1 --port 7742` on the side owning `state.db`; `DASTEAM_URL=http://127.0.0.1:7742` (and `path_maps` for artifacts) on the other |
| Several hosts | the dispatcher host owns `state.db` and runs `dasteam daemon`; other hosts run `queue worker` against its URL |

SQLite WAL must not cross kernels: on Linux the store refuses to open `state.db` on virtiofs, NFS, SMB/CIFS, sshfs or 9p and points to `DASTEAM_URL` instead ([store.md](store.md)).

## Shared installs

**Shared checkout across containers.** Clone `dasteam` once on a shared volume and run its installer in each container (for example in `on-start.sh`). Everything is symlinked to the checkout, so edits to `src/dasteam/` or `skills/` take effect in every container at once; shared config symlinks (`~/.claude/settings.json`, `~/.codex/hooks.json`) are preserved.

```bash
/path/to/shared/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

**Shared prefix, decoupled from a git tree.** Copy the package once into a prefix, then link each container to it:

```bash
/path/to/dasteam/bin/dasteam install --prefix /path/to/shared/tools/dasteam
/path/to/shared/tools/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

**As a Python tool.** `uv tool install --editable .[metrics]` in the checkout, then `dasteam install --cli all`. The trainer needs the extra `dasteam[train]` (PyTorch).

## Remote workers

A second host sharing the workspace (for example over NFSv4, mounted at the same absolute path, with `$DASTEAM_HOME` kept local to the dispatcher host) joins a queue as a worker:

```bash
queue worker --name mac2 --url http://<dispatcher>:7742 --token <token>
```

The dispatcher stays the single scheduler and the only writer of the store. A worker publishes its capacity, running units, backpressure and unacknowledged receipts (`worker:<name>:state`); the dispatcher writes declarative `run`, `kill` and acknowledgement commands (`worker:<name>:cmd`), which the worker reconciles on its heartbeat (2 s, and on the daemon's push events). A worker connected over HTTP advertises that daemon as `events_url` once its event subscription is connected; the dispatcher writes its commands through the same daemon so their publication generates the push, with the ordinary store write and heartbeat as fallback. A runner's exit closes its inherited exit pipe and wakes the worker to publish the durable receipt at once; the heartbeat remains the fallback, including for a runner rehydrated after a worker restart. After a state write carrying newly published receipts succeeds, the worker writes `worker:<name>:receipt` with their tokens; the dispatcher subscribes to these small arrival events and takes the receipts from the authoritative worker state, rather than treating routine telemetry as new work.

- The plan treats a worker as a host like the dispatcher's own: write locks, pools, the job cap and fair share hold across hosts; backpressure or memory pressure on one host pauses or preempts only that host's shards.
- A worker accepts shard kinds (`--accepts`, default `task`) for jobs that run in the shared workspace, and jobs with builds only into its [host trees](#host-trees). Exclusive shards run only on the dispatcher's host.
- The shards of a job are placed one by one, each on the host where it would finish first by the work queued ahead of it there and the time until the build outputs it needs are there ([queue.md](queue.md#placement)), so one job runs on several hosts at once. A build runs again on each host where a shard that needs its outputs is placed, once per host ([queue.md](queue.md#build-outputs-per-host)): outputs reach a second host only by being built there.
- It has its own CPU and memory settings (`--target-cpu`, `--cpu-limit`, `--mem-limit`, `--mem-reserve`, `--mem-cgroup-reserve`, `--mem-kill`, `--max-starts`), probes the dispatcher's `[capabilities]`, and owns its host's queue cgroups only with `--host-cgroups`.
- With `[queues.<q>] remote_dir` on the shared mount, both hosts read remote shard logs and `$QUEUE_OUT` directly; otherwise receipts carry the log's tail.
- A worker silent for 30 s is stale: its shards are lost (an idempotent shard is retried, any other fails with 137), and it reaps its stale units when it reconnects.
- `queue workers` lists the workers with their state and capabilities; the dashboard shows a chip per host, which opens its card ([dashboard.md](dashboard.md#the-machine-card)).

## Host trees

A worker started with `--host-trees DIR` runs the shards of a job with builds placed on it in a per-job copy of the workspace on its local disk, so the job's builds run there once and the home workspace is not touched.

- The copy is a snapshot of the workspace's content without `.git`, `.lake` and `target`, taken by the job's first shard there (until a build of the job has finished in it; after that every shard there uses that snapshot): source files are read-only hard links into the mirror store (`--mirror-root`, default `$DASTEAM_MIRROR_ROOT`), directories are writable, so a build writes its outputs beside them and a write into a source fails. The tree must be on the store's filesystem. Later shards of the job reuse it and see earlier outputs; a later change of the workspace is not seen.
- For a workspace rooted at a Git checkout, the worker exports `QUEUE_SOURCE_TREE` when `git diff --quiet HEAD` finds no tracked changes and `HEAD^{tree}` is the same before and after the initial sync. Later shards reuse the recorded ID. Tracked changes, unavailable Git metadata or a changed tree leave the variable unset, with the reason in the host-tree record. The queue reserves this name and discards values from shard configuration and its inherited environment. As with the local smoke check, untracked and ignored files, external dependencies, mirror exclusions, copied bytes and changes between or after the checks are outside that evidence.
- `--tree-env NAME=VALUE` sets a variable only for runs in a host tree.
- `--persistent-trees N` keeps up to N host trees from one job to the next ([Persistent generations](#persistent-generations)).
- The worker removes a job's tree when the job ends.
- An exclusive shard, or a build that writes outside the workspace (a Cargo target elsewhere, an artifact cache), runs on the dispatcher's host instead, and so does a task that declares writes (its writes land in the submitter's workspace, not in a host tree), with the shards after them; the job's other shards may still run in a host tree. If the worker goes offline, the job's build outputs there are dropped; if a shard cannot use its tree (exit 69), the job runs no more shards in a tree on that worker; either way the shards are placed again and their builds run where they go ([queue.md](queue.md#build-outputs-per-host)).
- `dasteam tree sync <workspace> <dest>` makes such a tree by hand.

### Persistent generations

A worker started with `--persistent-trees N`, else whose queue config sets `persistent_tree_limit` (default 0: off), keeps up to that many host trees from one job to the next, so a job finds the build outputs of the last one and the build tool's traces decide what is rebuilt. Only a job whose manifest (or `queue.toml` recipe) sets `persistent_tree: true` uses one. Jobs are trusted, as everywhere in the queue.

- A generation is the job's host tree. At the job's first shard on the worker, the worker leases the most recently used ready generation of the job's key: the checkout's real path, the `lean-toolchain` of each build shard's working directory (its Lake package root; a job with a build directory without one gets an ordinary tree), and a hash of the effective shard environment without what the queue injects: its per-shard variables, `QUEUE_SOURCE_TREE`, and the thread counts the dispatcher sets by default (a value the shard's own `env` declares counts). Else it creates one, evicting the least recently used ready one at the limit; with none free the job gets an ordinary tree.
- The first shard refreshes the generation from the workspace: only changed files are written (copies, with the sync time as their mtime), entries the workspace no longer has are removed, and `.lake` and `target` are kept. Later shards of the job reuse it as for an ordinary tree.
- When the job ends, its generation goes back to `ready` where an ordinary tree would be removed, across worker restarts alike. A refresh that failed evicts it; an interrupted one is redone by the next lease.
- The pool is `DIR/.generations.json`, the trees are under `DIR/.generations/`. `queue workers` shows ready/all/limit and the measured size of the ready ones.

## Local mirrors of network directories

A worker reading the workspace over NFS pays a round trip for every file open; a tool that opens thousands of build outputs through a search path pays it per process. Put `dasteam mirror` in front of such a tool in the project's script:

```bash
dasteam mirror --env SEARCH_PATH [--env OTHER_PATH] -- <tool> <args...>
```

Each entry of the named path lists that is a directory on a network filesystem (NFS, SMB/CIFS, AFS, Ceph; detected with `statfs`) is replaced by a read-only mirror under `$DASTEAM_MIRROR_ROOT`, then the tool is exec'd (its exit status and signals are its own). Without `DASTEAM_MIRROR_ROOT` nothing changes, so the same script runs on hosts with a local workspace. If mirroring fails, the tool runs with the original value and one line on stderr says why.

- **Once per job and host.** In a queue job the first shard validates the mirror against its source (`QUEUE_ID` names the job) and the job's other shards reuse that record from local disk; outside the queue every call validates.
- **Validation** opens every source directory and file (close-to-open revalidation) and reads only files whose identity (device, inode, size, mtime) is new. Each content is stored once and each snapshot is a tree of hard links, published atomically and never changed.
- **Collection.** Mirrors unused for 24 hours are removed by the command itself, at most once an hour; `dasteam mirror --gc [--max-idle-hours H]` collects now. Stores of earlier boots are removed whole.

To deploy, set `DASTEAM_MIRROR_ROOT` in the environment of `queue worker` to a directory on that host's local disk (not the network mount). The skill page [mirror.md](../skills/queue/references/mirror.md) shows its use in shard scripts; `src/dasteam/queue/mirror.py` states how each property is met.

## Lake cache pruning

Lake itself has no selective eviction. The current `queue.cache_prune` implementation is unchanged
by the read-only cache planner in [scratch.md](scratch.md#lake-cache-plan-read-only). Its callers
are per host: the dispatcher host's monitor handles `[monitor] lake_caches`, and each worker handles
its own `--cache-dir`, both every 10 minutes on their own threads. `dasteam tree gc --cache DIR`
invokes the same pruner directly. Together these callers cover only the directories configured on
each host; the monitor does not enumerate or prune a worker's cache.

The current rule is cap-driven (`lake_cache_cap_gib` or `--cache-cap`, default 200 GiB), so it does
nothing while the walked artifact size is within the cap. Over it, link-count-1 entries whose newest
of **atime**, mtime and ctime is at least one hour old are removed, least recently used first.
Linked entries and `outputs/` mappings stay; inability to meet the cap raises
`lake_cache_over_cap`, and per-entry results go to `<logs>/lake-cache-prune.log` (a worker's:
`lake-cache-prune-<name>.log`). This timestamp is called last use by the current implementation,
but atime is not a reliable use record, and ctime can refresh when the last external hard link is
removed.

A future apply of the conservative new plan must not reuse those exclusions. At minimum it needs
all of the following, none of which the read-only planner supplies:

- mtime **and** ctime at least the configured age at both plan and apply, with atime excluded;
- the same direct-entry Lake name/type/link rule, then an immediate pre-unlink revalidation of
  regular type, device, inode, link count, size, mtime, ctime and age, with open-file and symlink
  checks and no nested symlink or device traversal;
- an apply-wide queue/monitor lease covering **every host that shares the cache**, preventing new
  Lake/Lean build starts and proving there are no active builds on each host. The current callers
  hold no such shared lease: their second `lstat` and one-hour grace do not close Lake's
  resolve-then-restore race. Unknown or stale host state must skip, never proceed.

Until those controls exist, use only `msg scratch plan --cache DIR` for review; it does not invoke
`cache_prune`, apply its totals, start a monitor or worker, or alter cache configuration.

## Platform metrics

| Metric | Linux (native and container) | macOS |
|---|---|---|
| CPU and cores | `/proc/stat`, capped by cgroup v2 `cpu.max` | `psutil` / `sysctl` |
| Available RAM | `MemAvailable`, capped by the cgroup's `memory.max - memory.current` | `vm_stat` / `psutil` + memory pressure level |
| Admission headroom | available RAM minus reclaimable slab | available RAM |
| Swap and pressure | PSI `/proc/pressure/memory`, `pswpout` | `psutil` swap-out + pressure level |
| Process private RAM | `RssAnon + RssShmem + VmSwap`, or cgroup `anon + shmem` + swap | `ri_phys_footprint` via `proc_pid_rusage` |
| `ru_maxrss` | KiB | bytes |
| Boot id | `/proc/sys/kernel/random/boot_id` | `kern.bootsessionuuid` |

On Linux the dispatcher and workers also log NFS per-op latency from `/proc/self/mountstats` each tick (`dasteam top` shows each worker's mean metadata time); admission does not use it.
