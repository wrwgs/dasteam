# Deployment: machines, hosts, the store and the git server

Where dasteam's state lives, how hosts reach it, how a second machine joins, and the git server
every job's commit goes through. Running and updating the daemons is in
[operations.md](operations.md); what a build server needs is in [workers.md](workers.md).

## Contents

- [Machine and host](#machine-and-host)
- [Deployment topologies](#deployment-topologies)
- [The store server](#the-store-server)
- [Shared installs](#shared-installs)
- [`[machine]`](#machine)
- [Git server and checkouts](#git-server-and-checkouts)
- [Platform metrics](#platform-metrics)

## Machine and host

Two names, used the same way on every page:

- A **machine** is a computer with its build server, named `[machine] name` (by default its short
  host name). The jobs submitted on it are applied on it, and its worker, its run records and its
  dashboard row carry that name.
- A **host** is one environment on a machine with its own host name (`util.host_name`, the
  `socket.gethostname()` of the container or of the machine itself). Several hosts of one machine
  may share its `$DASTEAM_HOME`. What is one per host is keyed by the host name: the `serve`, web
  and recovery locks, the recovery directory, a session's and a listener's host, a lock's holder,
  and the hosts a queue's `train_hosts` names. A managed team's bridge is keyed by
  `$DASTEAM_HOST_NAME` when it is set, else the host name (`managed_host`): the name the team's
  members and terminals carry.

## Deployment topologies

| Topology | Setup |
|---|---|
| Native macOS or Linux (default) | SQLite WAL at `~/.local/share/dasteam/state.db`; nothing else |
| Several containers on one Linux VM volume | `DASTEAM_HOME=/path/on/vm/volume/dasteam` in each: they share SQLite WAL directly under one kernel |
| Mac host and Linux containers | `dasteam daemon --host 127.0.0.1 --port 7742` on the side owning `state.db`; `DASTEAM_URL=http://127.0.0.1:7742` on the other |
| Several hosts | the coordinator owns `state.db` and runs `dasteam daemon` and the dispatcher; every host, the coordinator included, runs `queue worker` against its URL |

SQLite WAL must not cross kernels: on Linux the store refuses to open `state.db` on virtiofs, NFS, SMB/CIFS, sshfs or 9p and points to `DASTEAM_URL` instead ([store.md](store.md)).

## The store server

Hosts that cannot open `state.db` directly (another kernel, another machine) reach the store
through `dasteam daemon`, the store server: `POST /rpc` for an allowlist of store methods and
`GET /events` for the events that wake listeners ([store.md](store.md#opening-the-store)). One
runs per store (`daemon.lock`); with `[daemon] listen = "HOST:PORT"` in the store's
`config.toml`, `dasteam up` starts it ([operations.md](operations.md#the-daemons)). A client
names it with `DASTEAM_URL` (or `url` in its config) and its bearer token with `DASTEAM_TOKEN`
(or `daemon_token`).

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

## `[machine]`

What a machine's own `config.toml` says of it, read once by every process on it:

| Key | Meaning |
|---|---|
| `name` | The machine's name (default: the short host name). `[queue] local_name` and a worker table's `name` are read in its stead when it is missing, and named once at the dispatcher's and the worker's start |
| `remote` | The git server's bare repositories as this machine reaches them ([below](#git-server-and-checkouts)) |
| `checkouts`, `cache_dirs`, `cache_cap` | Its worker's checkout directory, Lake caches and their cap in GiB ([workers.md](workers.md#the-checkouts-directory)) |
| `ssh` | The address other machines fetch its build archives from ([workers.md](workers.md#archive-transfer-over-ssh)) |
| `env` | Variables every shard run on this machine gets, over the shard's own (a per-machine tool cache) |
| `exclusive` | Its worker takes exclusive shards (`pools.exclusive`), each alone on it |

## Git server and checkouts

A job is a commit when the submitter's machine names the git server (`[machine] remote`) and the coordinator keeps one (`[queues.<q>] git_root`): submit turns the Git checkout holding the job's workspace into one commit on the queue's git server, and a worker runs every shard placed on it in a checkout of that commit. A writer's declared writes come back from its checkout as a result commit on the same server ([queue.md](queue.md#writes-and-results-back)), so workers push to it as well as fetch from it. Submit refuses a job without a commit, on a machine that names no git server as for any other reason.

- **The git server** is one bare repository per project under `git_root` on the coordinator (the host of the store and the dispatcher), outside the store's home. A project is named by the smallest root commit of its history, so every clone and worktree of one repository shares one object store and a submit sends only the objects the server lacks.
- **Each machine names it** in its own config, `[machine] remote`: the directory of the bare repositories as that machine reaches it, an `ssh://` URL (or any git URL), or the directory itself where the machine sees it, which git reads by path (the fast path, on the coordinator's machine or over a common disk). Submit pushes to `<remote>/<project>.git` and a worker fetches from there (a clean checkout's commit is its `HEAD` itself, which is not pushed when the coordinator already has it: a clean submit costs what `git status` costs, one walk of the checkout's directories and the tracked files by their stat data); no path is shared between machines and the dispatcher sends none. A machine without `remote` submits jobs without a commit; a worker needs both `remote` and `--checkouts DIR`, else it refuses to start, naming why. `queue workers` shows the URL a worker fetches from (`checkouts.url`).
- **The submitter only pushes.** The coordinator creates a project's repository before the push (the store's `queue_project`) and names the job's commit once the job is inserted (`queue_promote`); the submitter needs no write access to the server's directory but its push.
- **Submit records the tree as it is**: tracked changes, untracked files and deletions, with the checkout's own ignore rules (ignored files such as build outputs are not inputs). The commit is made through a temporary index and a temporary object directory, with the checkout's objects as alternates, so the submitter's index, `HEAD`, branch and object store are never written. The temporary index is a copy of the submitter's that keeps its mtime, so git's stat cache spares hashing unchanged files and its check of racily clean entries still sees an edit that kept a file's size and time. The commit's parent is `HEAD`.
- **Refs and expiry.** The commit is pushed with `push.negotiate` to `refs/queue/incoming/<time>-<nonce>` before the job is inserted, so no job names a commit the server lacks, and moved to `refs/queue/<job>` once the store has assigned the id. Promotion also points `refs/queue/base/<parent>` at the snapshot's real `HEAD` parent, then records the submit time in `<project>.git.base-last-used/<parent>` beside the bare repository. These per-base atomic files survive restarts, avoid a shared index or lock, and are refreshed by every submit on that parent. Every hour the dispatcher deletes the refs of jobs no longer queued or running, incoming refs older than a day, and base refs unused for 14 days; a base's last-used file goes with its ref, and the base of an active job is never deleted. Real history therefore stays reachable and is not resent between recent submits, while snapshot-only objects expire under git's **default** garbage-collection policy after their refs go. Fetches stay on Git protocol v2, which serves all objects the server currently holds, including an active job's commit or an object whose ref was swept. A request's `want` is not an object-protection boundary. `uploadpack.allowReachableSHA1InWant` supports older protocol versions; unrestricted any-SHA1 wants are not configured. A ready checkout can outlive its job's server ref because its own mirror retains the fetched objects under `refs/dasteam/checkouts/`; the server does not pin ended-job snapshots for it, and no coordinated server prune is needed.
- **Garbage collection.** No queue git command starts git's automatic gc or maintenance (each passes `gc.auto=0` and `maintenance.auto=false`): the owner of each long-lived repository runs `git gc --auto` in the foreground, which packs and prunes only past the repository's own thresholds (`gc.auto`, `gc.autoPackLimit`) and by git's default expiry. The dispatcher runs it for every bare repository after its hourly ref sweep, both on a thread of their own, one run at a time (the scheduling tick does not wait). No lock is taken there: git's own locking lets a gc run beside a submit's push, a ref update and a worker's fetch, as git's automatic gc did. A worker runs it for each checkout mirror on its hourly collection thread, under the project's fetch lock, so it never runs beside a fetch into that mirror; the checkouts are worktrees of the mirror and hold no objects of their own. Each run logs one line (repository, outcome, elapsed time) to the process's stderr. A fetch reads the server over a shared path, possibly a network filesystem, where the server's gc can remove a pack the fetch has open (`ESTALE`); a fetch is idempotent, and a failed one is run once more before the checkout cannot be had.
- **Size limits.** An untracked file larger than `submit_untracked_max_mib` (default 50) refuses the submit, naming the file, its size and the limit: add it to `.gitignore` or commit it. So do untracked, not ignored files that together total more than `submit_untracked_total_mib` (default 500), naming the total, the limit and the setting. The per-file limit is checked first; nothing is queued and no ref is made.
- **No commit.** A workspace outside a Git checkout, a `HEAD` without a commit, unmerged index entries, a populated gitlink in the tree (a checked-out submodule or an embedded repository, whose content would not be in the commit; a submodule never initialized, its directory empty, stays in the commit as it is, and a checkout of it has the same empty directory) or a failure of git or the server leave the job without a commit; submit refuses it and says why.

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

