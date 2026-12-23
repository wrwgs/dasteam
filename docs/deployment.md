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
| Native host with a remote store | a home of its own and `url` (with `daemon_token`) naming the store server; it runs `dasteam serve` and its worker, and no daemon that is one per store ([operations.md](operations.md#the-daemons)); `serve`'s dashboard role still runs there unless `[web] enabled = false` |

For the first topology, [`scripts/create-workspace`](workspace.md) sets up a self-contained directory, and
[`scripts/create-docker-workspace`](docker-workspace.md) the same inside one container.

SQLite WAL must not cross kernels: where it would, use the store server ([store.md](store.md#opening-the-store)).

## The store server

Hosts that cannot open `state.db` directly (another kernel, another machine) reach the store
through `dasteam daemon`, the store server ([store.md](store.md#opening-the-store)). One runs per
store; with `[daemon] listen = "HOST:PORT"` in the store's `config.toml`, `dasteam up` starts it.
A client names it with `DASTEAM_URL` (or `url`) and its bearer token with `DASTEAM_TOKEN` (or
`daemon_token`). It also serves the queues' git repositories at `/git/<queue>/`, with the same
token ([below](#through-the-store-server)).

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

### A machine without the checkout

A machine that shares no volume with the coordinator gets the deployed commit through the store
server: the deploy pushes it to a bare repository `dasteam.git` under the queue's `git_root`, and
the machine's start fetches it from there and runs it. On the coordinator, once:

```bash
git init --bare <git_root>/dasteam.git
```

and at each deploy, after the live checkout moved ([operations.md](operations.md#deploying-a-change)):

```bash
git -C <live checkout> push --quiet <git_root>/dasteam.git +HEAD:refs/heads/deployed
```

On the machine, at its start, before `dasteam up` (the token reaches git by environment, in no
argv and no configuration; `DASTEAM_TOKEN` is the store connection's token):

```bash
url=http://<coordinator>:7742/git/<queue>/dasteam.git
[ -d ~/dasteam/.git ] || git init --quiet ~/dasteam
GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0="http.$url.extraHeader" \
  GIT_CONFIG_VALUE_0="Authorization: Bearer $DASTEAM_TOKEN" \
  git -C ~/dasteam fetch --quiet --no-tags "$url" deployed
git -C ~/dasteam switch --quiet --detach FETCH_HEAD
~/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

Each daemon names the commit of its code in its lock (`dasteam status`) and each worker in its
state (`queue workers`), so a deploy can see which commit every machine runs.

## `[machine]`

What a machine's own `config.toml` says of it, read once by every process on it:

| Key | Meaning |
|---|---|
| `name` | The machine's name (default: the short host name) |
| `remote` | The git server's bare repositories as this machine reaches them ([below](#git-server-and-checkouts)) |
| `checkouts`, `cache_dirs`, `cache_cap` | Its worker's checkout directory, Lake caches and their cap in GiB ([workers.md](workers.md#the-checkouts-directory)) |
| `ssh` | The address other machines fetch its build archives from ([workers.md](workers.md#archive-transfer-over-ssh)) |
| `env` | Variables every shard run on this machine gets, over the shard's own (a per-machine tool cache) |
| `drop_env`, `pass_env` | Which variables of the worker's environment no shard gets, by the words of their names, and the names exempt from that ([queue.md](queue.md#jobs-shards-and-manifests)) |
| `exclusive` | Its worker takes exclusive shards (`pools.exclusive`), each alone on it |
| `only` | Capabilities: its worker takes only shards that require one of them, and the builds such a shard needs there ([scheduling.md](scheduling.md#placement)) |
| `keep_awake` | On macOS, `dasteam serve` and `queue worker` hold a sleep assertion (`/usr/bin/caffeinate -i -s -w <pid>`) while running (default `true`; no-op elsewhere) |

## Git server and checkouts

Every job is a commit on the queue's git server: submit turns the Git checkout holding the job's
workspace into one commit there, every shard runs in a worker's checkout of it, and a writer's
declared writes come back as a result commit on the same server
([queue.md](queue.md#writes-and-results-back)). How the commit is made, kept and collected is in
[scheduling.md](scheduling.md#the-git-server).

- **The git server** is one bare repository per project under `[queues.<q>] git_root` on the coordinator, outside the store's home, created at the project's first submit. A project is named by the smallest root commit of its history, so every clone and worktree of one repository shares one, and a submit sends only the objects the server lacks.
- **Each machine names it** in its own config, `[machine] remote`: the store server's `http://<coordinator>:7742/git/<queue>` ([below](#through-the-store-server)), the directory itself where the machine sees it, which git reads by path, or any other git URL (`ssh://`). Submit pushes there and a worker fetches from there; a submitter needs push access, nothing else. `queue workers --json` shows the URL each worker fetches from.
- **Size limits.** An untracked file larger than `submit_untracked_max_mib` (default 50) refuses the submit, naming the file, its size and the limit: add it to `.gitignore` or commit it. So do untracked, not ignored files that together total more than `submit_untracked_total_mib` (default 500). Nothing is queued and no ref is made.
- **No commit.** A workspace outside a Git checkout, a `HEAD` without a commit, unmerged index entries, a checked-out submodule or embedded repository (whose content would not be in the commit), a machine without `remote`, or a failure of git or the server leave the job without a commit, and submit refuses it, saying why.

### Through the store server

The store server serves the bare repositories under each queue's `git_root` over git's smart HTTP
protocol, fetch and push, at `/git/<queue>/<repository>.git/`, so a machine needs no mount and no
ssh key: `[machine] remote = "http://<coordinator>:7742/git/<queue>"`. Git's own server side runs
it: each request starts `git http-backend`, which runs `upload-pack` or `receive-pack`.

- **The token.** A request without the store's bearer token is answered 401 before any git process
  starts. The worker and `queue submit` and `apply` send the token they reach the store with
  (`DASTEAM_TOKEN` or `daemon_token`) to git as an `http.<url>.extraHeader` given by environment
  (`GIT_CONFIG_COUNT`), for that URL only: it is in no command line, no repository's
  configuration, no URL and no message. A worker hands it to its runners in their environment;
  a shard's command does not get it.
- **What it serves.** Only the three smart-protocol endpoints (`info/refs` with a service,
  `git-upload-pack`, `git-receive-pack`) of a repository directly under a configured queue's
  `git_root`, named by one path component, that is a directory there once symbolic links are
  resolved; every other path is refused (404) without a git process.
- **What a request costs the server.** One daemon thread (one per connection) and one
  `http-backend` process, with its `upload-pack` and `pack-objects` (a fetch) or `receive-pack`
  and `index-pack` (a push), for the request's duration. Bodies are streamed both ways in 64 KiB
  pieces; `http-backend` holds a fetch's negotiation (at most 10 MB) in memory and streams a
  push's pack. `/rpc` and `/events` are served by their own threads meanwhile.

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

