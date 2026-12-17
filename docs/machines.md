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

The dispatcher stays the single scheduler and the only writer of the store. A worker publishes its capacity, running units, backpressure and unacknowledged receipts (`worker:<name>:state`); the dispatcher writes declarative `run`, `kill` and acknowledgement commands (`worker:<name>:cmd`), which the worker reconciles on its heartbeat (2 s, and on the daemon's push events).

- The plan treats a worker as a host like the dispatcher's own: write locks, pools, the job cap and fair share hold across hosts; backpressure or memory pressure on one host pauses or preempts only that host's shards.
- A worker accepts shard kinds (`--accepts`, default `task`) for jobs that run in the shared workspace, and jobs with builds only into its [host trees](#host-trees). Exclusive shards run only on the dispatcher's host.
- It has its own CPU and memory settings (`--target-cpu`, `--cpu-limit`, `--mem-limit`, `--mem-reserve`, `--mem-cgroup-reserve`, `--mem-kill`, `--max-starts`), probes the dispatcher's `[capabilities]`, and owns its host's queue cgroups only with `--host-cgroups`.
- With `[queues.<q>] remote_dir` on the shared mount, both hosts read remote shard logs and `$QUEUE_OUT` directly; otherwise receipts carry the log's tail.
- A worker silent for 30 s is stale: its shards are lost (an idempotent shard is retried, any other fails with 137), and it reaps its stale units when it reconnects.
- `queue workers` lists the workers with their state and capabilities; the dashboard shows a chip per host, which opens its card ([dashboard.md](dashboard.md#the-machine-card)).

## Host trees

A worker started with `--host-trees DIR` runs a job with builds whole in a per-job copy of the workspace on its local disk, so the job's builds run once, there, and the home workspace is not touched.

- The copy is a snapshot of the workspace's content without `.git`, `.lake` and `target`, taken by the job's first shard there: source files are read-only hard links into the mirror store (`--mirror-root`, default `$DASTEAM_MIRROR_ROOT`), directories are writable, so a build writes its outputs beside them and a write into a source fails. The tree must be on the store's filesystem. Later shards of the job reuse it and see earlier outputs; a later change of the workspace is not seen.
- For a workspace rooted at a Git checkout, the worker exports `QUEUE_SOURCE_TREE` when `git diff --quiet HEAD` finds no tracked changes and `HEAD^{tree}` is the same before and after the initial sync. Later shards reuse the recorded ID. Tracked changes, unavailable Git metadata or a changed tree leave the variable unset, with the reason in the host-tree record. The queue reserves this name and discards values from shard configuration and its inherited environment. As with the local smoke check, untracked and ignored files, external dependencies, mirror exclusions, copied bytes and changes between or after the checks are outside that evidence.
- `--tree-env NAME=VALUE` sets a variable only for runs in a host tree.
- The worker removes a normal job's tree when the job ends.
- A job with an exclusive shard, or a build that writes outside the workspace (a Cargo target elsewhere, an artifact cache), runs on the dispatcher's host instead. If the worker goes offline or a shard cannot use its tree (exit 69), the job moves home ([queue.md](queue.md#placement-one-host-per-job)).
- `dasteam tree sync <workspace> <dest>` makes such a tree by hand.

### Persistent Lake generations

**Do not enable persistent generations yet.** A same-boot worker crash before durable stop evidence can leave a pin quarantined indefinitely and exhaust the pool. Recovery and cleanup require review before enablement. Persistent generations are default-off. A queue must enable `persistent_trees_enabled`, list the allowed direct Lake targets in `persistent_lake_targets`, and a job must set `persistent_tree: true` in its manifest. Only qualifying idempotent direct `lake build TARGET...` jobs on a cgroup-v2 worker with host trees can use the pool. Other jobs keep the ordinary per-job behavior. Cargo and builds with undeclared external inputs are not qualified by this switch.

The worker leases one host-local generation to a job, refreshes its source from the frozen snapshot, and keeps its `.lake` outputs for the next compatible lease. Changed source files get the refresh time; unchanged files retain their timestamps. Compatibility includes pinned Lean declarations and a keyed fingerprint of the effective environment. The fingerprint excludes only values the queue itself injects for an attempt, including its legacy `VQ_*` aliases; host or submitter overrides, including the submitter's `QUEUE_WHO`, remain included. Qualified builds must not use the excluded queue values to decide what to build. Lake is responsible for incremental freshness; a build definition must declare inputs that Lake otherwise cannot track.

Jobs are trusted, as in the rest of the queue: cgroups and the host-local fingerprint key are not a security boundary against code running as the worker's user. For a normal completed attempt the worker requires the runner to exit and its held cgroup to be empty with matching attachment evidence before removing its pin. A terminal job releases its lease only after all pins are gone; failed and cancelled jobs release usable generations; dirty or unverified generations are quarantined. After a worker restart, lost handles or incomplete evidence leave pins in place for recovery rather than assuming an attempt stopped. Configured queue-owned shared services retain their normal handling and must write outside the persistent tree.

The pool is bounded by `persistent_tree_limit`. When a new checkout waits at the limit, maintenance evicts the least recently used idle, unpinned generation; concurrent jobs may lease separate generations of the same checkout. Deletion runs outside the worker heartbeat and interrupted eviction is resumed safely. `queue workers` reports the number of ready generations and the sum of measured regular-file logical bytes, plus the number not yet measured. Hard links count for each directory entry, so this figure is not physical disk consumption; active or changed generations are not included as known sizes.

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

Lake never prunes its artifact cache (`LAKE_CACHE_DIR`). The monitor prunes the caches `[monitor] lake_caches` names, and a worker each `--cache-dir`, every 10 minutes on a thread of its own, under a cap (`lake_cache_cap_gib` or `--cache-cap`, default 200 GiB):

- One walk of `artifacts/` sums its size. While it is over the cap, entries with link count 1 (no tree uses them: builds restore artifacts by hard link) last used at least an hour ago go, least recently used first, each logged to `<logs>/lake-cache-prune.log` (a worker's: `lake-cache-prune-<name>.log`).
- Linked entries are never removed. When the rest cannot meet the cap, one `lake_cache_over_cap` alert stays open until a run meets it.
- `outputs/` mappings stay: one naming a removed artifact costs one rebuild.
- `dasteam tree gc --cache DIR [--cap GIB]` prunes now.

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
