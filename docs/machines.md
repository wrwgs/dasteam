# Machines: deployment, remote workers, trees and caches

How dasteam runs across containers and hosts: where the state lives, how a second host joins the queue, and how it reads and builds the workspace there.

## Contents

- [Deployment topologies](#deployment-topologies)
- [Shared installs](#shared-installs)
- [Remote workers](#remote-workers)
- [Host trees](#host-trees)
- [Git server and checkouts](#git-server-and-checkouts)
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

## Git server and checkouts

With `[queues.<q>] git_root` set, a job is a commit: submit turns the Git checkout holding the job's workspace into one commit on the queue's git server, and a worker with host trees and a git URL runs the job there in a checkout of that commit instead of a host tree. A writer's declared writes come back from its checkout as a result commit on the same server ([queue.md](queue.md#writes-and-results-back)), so workers push to it as well as fetch from it. The dispatcher's host still runs from the submitter's tree, and a job without builds still runs in the shared workspace on a remote host. A job without a commit is placed as in a queue without a git server: its shards are spread per shard, a job with builds in host trees.

- **The git server** is one bare repository per project under `git_root` on the dispatcher's host. A project is named by the smallest root commit of its history, so every clone and worktree of one repository shares one object store and a submit sends only the objects the server lacks.
- **Where `git_root` is.** Workers fetch from `git_root` at the dispatcher's path, so it must be a directory every worker sees at that same path, on the shared mount, and outside the dispatcher's state directory (`state/dasteam`), which a worker container sees as an empty masked directory.
- **A worker's git URL** comes from the dispatcher: its command (`worker:<name>:cmd`, key `git_url`) names `[queues.<q>.workers.<name>] git_url` when that is set, else `git_root`; `git_url = ""` gives that worker none, and it runs commits in host trees. The worker's `--git-url URL` wins over both (`--git-url ""`: none). The worker takes a changed URL from its command at the next heartbeat, for the next job's first shard, so turning checkouts on or off for a worker is a change of the dispatcher's config and a restart of the dispatcher, with no change to the worker's container; `queue workers` shows the URL a worker uses (`checkouts.url`). A worker without `--host-trees` has no checkouts and says so once. A URL from the dispatcher is adopted only after a probe: a local path (or `file://`) must be a directory on the worker, else the worker stays on host trees, prints one line to stderr, shows `checkouts: unusable <url>: <reason>` in `queue workers`, and probes again every 60 s or when the URL changes; a remote URL (`ssh://`, `https://`, `git://`, `host:path`) is not probed, since a repository under it can only be named with a project, which the worker lacks before a job; `--git-url` is never probed.
- **Submit records the tree as it is**: tracked changes, untracked files and deletions, with the checkout's own ignore rules (ignored files such as build outputs are not inputs). The commit is made through a temporary index and a temporary object directory, with the checkout's objects as alternates, so the submitter's index, `HEAD`, branch and object store are never written. The temporary index is a copy of the submitter's that keeps its mtime, so git's stat cache spares hashing unchanged files and its check of racily clean entries still sees an edit that kept a file's size and time. The commit's parent is `HEAD`.
- **Refs and expiry.** The commit is pushed with `push.negotiate` to `refs/queue/incoming/<time>-<nonce>` before the job is inserted, so no job names a commit the server lacks, and moved to `refs/queue/<job>` once the store has assigned the id. Promotion also points `refs/queue/base/<parent>` at the snapshot's real `HEAD` parent, then records the submit time in `<project>.git.base-last-used/<parent>` beside the bare repository. These per-base atomic files survive restarts, avoid a shared index or lock, and are refreshed by every submit on that parent. Every hour the dispatcher deletes the refs of jobs no longer queued or running, incoming refs older than a day, and base refs unused for 14 days; a base's last-used file goes with its ref, and the base of an active job is never deleted. Real history therefore stays reachable and is not resent between recent submits, while snapshot-only objects expire under git's **default** garbage-collection policy after their refs go. Fetches stay on Git protocol v2, which serves all objects the server currently holds, including an active job's commit or an object whose ref was swept. A request's `want` is not an object-protection boundary. `uploadpack.allowReachableSHA1InWant` supports older protocol versions; unrestricted any-SHA1 wants are not configured. A ready checkout can outlive its job's server ref because its own mirror retains the fetched objects under `refs/dasteam/checkouts/`; the server does not pin ended-job snapshots for it, and no coordinated server prune is needed.
- **Garbage collection.** No queue git command starts git's automatic gc or maintenance (each passes `gc.auto=0` and `maintenance.auto=false`): the owner of each long-lived repository runs `git gc --auto` in the foreground, which packs and prunes only past the repository's own thresholds (`gc.auto`, `gc.autoPackLimit`) and by git's default expiry. The dispatcher runs it for every bare repository after its hourly ref sweep, both on a thread of their own, one run at a time (the scheduling tick does not wait). No lock is taken there: git's own locking lets a gc run beside a submit's push, a ref update and a worker's fetch, as git's automatic gc did. A worker runs it for each checkout mirror on its hourly collection thread, under the project's fetch lock, so it never runs beside a fetch into that mirror; the checkouts are worktrees of the mirror and hold no objects of their own. Each run logs one line (repository, outcome, elapsed time) to the process's stderr. A fetch reads the server over a shared path, possibly a network filesystem, where the server's gc can remove a pack the fetch has open (`ESTALE`); a fetch is idempotent, and a failed one is run once more before the checkout cannot be had.
- **Size limits.** An untracked file larger than `submit_untracked_max_mib` (default 50) refuses the submit, naming the file, its size and the limit: add it to `.gitignore` or commit it. So do untracked, not ignored files that together total more than `submit_untracked_total_mib` (default 500), naming the total, the limit and the setting. The per-file limit is checked first; nothing is queued and no ref is made.
- **No commit.** A workspace outside a Git checkout, a `HEAD` without a commit, unmerged index entries, a gitlink in the tree (a submodule or an embedded repository, whose content would not be in the commit) or a failure of git or the server leave the job without a commit; submit says why on stderr and the job is placed as in a queue without a git server (in host trees, spread per shard).
- **Checkouts.** Under `--host-trees DIR/.checkouts/` the worker keeps per project a bare mirror fetched from `<git-url>/<project>.git` and a pool of worktrees of it (table `DIR/.checkouts.json`). A prepared checkout's commit is named by `refs/dasteam/checkouts/<checkout id>` in that mirror while it is leased or ready, updated when the checkout switches, and deleted at eviction. These refs are the mirror's `have` side of fetch negotiation. The job's first shard on the host fetches the commit (only the objects the mirror lacks) and leases the ready checkout of the project with the fewest files differing from it (ties: the most recently used), else adds one; it is switched with `checkout --force` and cleaned with `clean -ffd`, which removes the last job's tracked and untracked writes and keeps ignored files, so `.lake` and `target` stay and the next build is incremental. Later shards of the job reuse it; the checkout root takes the place of the submitter's repository root in the shard's working directory, environment and command, and `QUEUE_SOURCE_TREE` is the commit's tree. Paths outside the repository (toolchains, artifacts, a paired aptos-core through `APTOS_CORE_ROOT`) are read and written where a host-tree run reaches them.
- **Pool size.** As many checkouts of a project are leased as jobs of it run on the host at once. When a job ends its checkout goes back to ready; ready ones over `--checkout-limit` (else the queue's `checkout_limit`, default 4) go, least recently used first, and so does one whose preparation never finished.
- **Failures.** A checkout that cannot be fetched or prepared exits 69, as an unusable host tree does: the job runs no more shards in a tree on that worker and its builds run home.
- **What a checkout loses**: git keeps the executable bit and symbolic links, not other modes, owners, empty directories or extended attributes.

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

The read-only planner is a census (`msg scratch plan --cache DIR`): it does not invoke `cache_prune`, apply its totals, start a monitor or worker, or alter cache configuration. An apply would need a cross-host build lease; none is planned, see #199.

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
