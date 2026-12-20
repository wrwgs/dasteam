# Workers: what a machine needs to run shards

A **worker** (`queue worker`) is the build server of one queue on one machine. Every machine that
runs shards has one, the coordinator's included; the dispatcher places shards and runs none. This
page states what a machine needs to be a worker, in the order of setting one up. The terms
**machine** and **host** are defined in [deployment.md](deployment.md#machine-and-host).

## Contents

- [What a worker is](#what-a-worker-is)
- [Prerequisites](#prerequisites)
- [The store connection](#the-store-connection)
- [The git remote](#the-git-remote)
- [The checkouts directory](#the-checkouts-directory)
- [Config](#config)
- [Archive transfer over ssh](#archive-transfer-over-ssh)
- [Containment](#containment)
- [Capabilities](#capabilities)
- [Shared services](#shared-services)
- [Starting it](#starting-it)
- [Checking it](#checking-it)
- [Stopping and draining](#stopping-and-draining)
- [Worked example: two machines](#worked-example-two-machines)

## What a worker is

One process per queue per machine. It runs every shard placed on it in a checkout of its job's
commit, fetched from the queue's git server; it shares no directory with the coordinator. The dispatcher stays the single scheduler and the only writer of the store; it places shards and runs none. A worker publishes its capacity, running units, backpressure and unacknowledged receipts (`worker:<name>:state`); the dispatcher writes declarative `run`, `kill` and acknowledgement commands (`worker:<name>:cmd`), which the worker reconciles on its heartbeat (2 s, and on the daemon's push events). A worker connected over HTTP advertises that daemon as `events_url` once its event subscription is connected; the dispatcher writes its commands through the same daemon so their publication generates the push, with the ordinary store write and heartbeat as fallback. A runner's exit closes its inherited exit pipe and wakes the worker to publish the durable receipt at once; the heartbeat remains the fallback, including for a runner rehydrated after a worker restart. After a state write carrying newly published receipts succeeds, the worker writes `worker:<name>:receipt` with their tokens; the dispatcher subscribes to these small arrival events and takes the receipts from the authoritative worker state, rather than treating routine telemetry as new work.

What it does besides running shards:

- The shards of a job are placed one by one, each on the host where it would finish first by the work queued ahead of it there and the time until the build outputs it needs are there ([queue.md](scheduling.md#placement)), so one job runs on several hosts at once. A build runs again on each host where a shard that needs its outputs is placed, once per host ([queue.md](scheduling.md#build-outputs-per-machine)): outputs reach a second host only by being built there.
- It publishes its machine's name (`[machine] name`) and runs the apply rows of the jobs submitted there, in the submitter's workspace, fetching each result from its own `[machine] remote` ([queue.md](queue.md#writes-and-results-back)); every other shard runs in a checkout.
- It starts and keeps the shared services of its machine's config (`[queues.<q>.services.<name>]`, [queue.md](scheduling.md#shared-services-and-local-servers)), finds them outside its own shards, and reports their memory in its heartbeat; the dispatcher runs none.
- It takes exclusive shards only when its machine config says so, `[machine] exclusive = true` (a quiet host for benchmarks); it publishes that. The coordinator's worker needs it too to take them.
- Other build servers fetch the build archives it packs from its own disk over ssh, at the address its machine config names, `[machine] ssh = "user@host"` ([queue.md](scheduling.md#archive-transfer)); it publishes that with its archive directory (`<checkouts>/.archives`), which it keeps under `archive_cache_gib`. Without it, its outputs reach other servers only by building them there.
- It has its own CPU and memory settings (`--target-cpu`, `--cpu-limit`, `--mem-limit`, `--mem-reserve`, `--mem-cgroup-reserve`, `--mem-kill`, `--max-starts`), probes the dispatcher's `[capabilities]`, and owns its host's queue cgroups only with `--host-cgroups`.
- A worker delivers each attempt's log and `$QUEUE_OUT` files to the coordinator at the receipt ([queue.md](queue.md#logs-and-out-files)); no directory is shared, and the receipt carries the log's tail for the live views.
- A worker silent for 30 s is stale: its shards are lost (an idempotent shard is retried, any other fails with 137), and it reaps its stale units when it reconnects.
- `queue workers` lists the workers with their state and capabilities; the dashboard shows a chip per host, which opens its card ([dashboard.md](dashboard.md#the-machine-card)).

## Prerequisites

- Python 3.11 or later, `git`, and a dasteam checkout or install whose `bin` is on `PATH`
  ([deployment.md](deployment.md#shared-installs)).
- `zstd`, when the queue transfers build archives (`archive_transfer = true` under
  `[queues.<q>]`): a dispatcher with archive transfer on refuses to start without it.
- An ssh client, and an ssh server reachable by the other workers, for
  [archive transfer](#archive-transfer-over-ssh).
- Linux with cgroup v2 for kernel-enforced limits ([containment](#containment)); on macOS and
  wherever cgroups are read-only, shards are contained by process groups, without memory limits.
- The toolchains the queue's capabilities probe for ([capabilities](#capabilities)).

## The store connection

A worker on another machine reaches the coordinator's store through its store server
([deployment.md](deployment.md#the-store-server)): `DASTEAM_URL=http://<coordinator>:7742` and
the server's bearer token in `DASTEAM_TOKEN` (or `url` and `daemon_token` in the user config
`~/.config/dasteam/config.toml`, mode 600; `--url` and `--token` on the command line win).
`DASTEAM_HOME` stays a local directory of the worker's machine: its config, its logs and its
attempts' scratch files live there, never on a shared volume. The coordinator's own worker opens
the store directly.

## The git remote

`[machine] remote` names the coordinator's bare repositories as this machine reaches them: an
`ssh://` URL (or any git URL), or the directory itself where this machine sees it, which git reads
by path. The worker fetches each job's commit from `<remote>/<project>.git` and pushes a writer's
result there, so the account it runs as needs read and push access to them
([deployment.md](deployment.md#git-server-and-checkouts)). A worker without a remote takes no shard.

## The checkouts directory

`[machine] checkouts` (or `--checkouts DIR`) is where the worker keeps its mirrors and checkouts.
Put it on local disk with room for the ready checkouts of each project (`checkout_limit` of them,
4 by default, times the project's size with its build outputs) and its archives
(`archive_cache_gib`, 20 by default).

- **Checkouts.** Under `--checkouts DIR` (in `DIR/.checkouts/`) the worker keeps per project a bare mirror fetched from `<remote>/<project>.git` and a pool of worktrees of it (table `DIR/.checkouts.json`). A prepared checkout's commit is named by `refs/dasteam/checkouts/<checkout id>` in that mirror while it is leased or ready, updated when the checkout switches, and deleted at eviction. These refs are the mirror's `have` side of fetch negotiation. A checkout is of one source identity: a job that returns no results joins the leased checkout of its identity when there is one, so every job of that identity on the host runs in it ([queue.md](scheduling.md#build-outputs-per-machine)); a job whose writers return results has its own. Otherwise the job's first shard on the host fetches the commit (only the objects the mirror lacks) and leases the ready checkout of the project that holds the build outputs it relies on, else the one of its identity, else the one with the fewest files differing from it (ties: the most recently used), else adds one; a checkout is switched only when no job holds it, and then it is switched with `checkout --force` and cleaned with `clean -ffd`, which removes the last job's tracked and untracked writes and keeps ignored files, so `.lake` and `target` stay and the next build is incremental. Later shards of the job reuse it; the checkout root takes the place of the submitter's repository root in the shard's working directory, environment and command, and `QUEUE_SOURCE_TREE` is the commit's tree. A second repository of the job ([queue.md](queue.md#jobs-shards-and-manifests), "Second repositories") has a checkout of its own beside it, its root mapped the same way. Submit refuses a shard whose working directory or a declared write lies outside its job's repositories ([queue.md](queue.md#jobs-shards-and-manifests), "Nothing but its repositories"); a per-machine directory (a tool cache) is a variable of the machine's config instead, `[machine] env = { NAME = "<dir>" }`, which every shard the machine runs gets over its own value.
- **Pool size.** As many checkouts of a project are leased as jobs of it run on the host at once. When a job ends its checkout goes back to ready; ready ones over `--checkout-limit` (else the queue's `checkout_limit`, default 4) go, least recently used first, and so does one whose preparation never finished.
- **Failures.** A checkout that cannot be fetched or prepared exits 69: the job runs no more shards on that worker, its outputs there are dropped and its shards are placed again on the other hosts ([queue.md](scheduling.md#build-outputs-per-machine)).
- **What a checkout loses**: git keeps the executable bit and symbolic links, not other modes, owners, empty directories or extended attributes.

**Lake caches.** `[machine] cache_dirs` (or `--cache-dir`, repeatable) lists Lake artifact caches
of this host that the worker prunes every 10 minutes under `[machine] cache_cap` GiB each
(`--cache-cap`). Lake itself has no selective eviction. The current `queue.cache_prune` implementation is unchanged
by the read-only cache planner in [scratch.md](scratch.md#lake-cache-plan-read-only). Its callers
are per host: the dispatcher host's monitor handles `[monitor] lake_caches`, and each worker handles
its own `--cache-dir`, both every 10 minutes on their own threads. `dasteam scratch gc --cache DIR`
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

The read-only planner is a census (`dasteam scratch plan --cache DIR`): it does not invoke `cache_prune`, apply its totals, start a monitor or worker, or alter cache configuration. An apply would need a cross-host build lease; none is planned, see #199.

## Config

A complete minimal `config.toml` of a worker machine (its own `$DASTEAM_HOME`):

```toml
url = "http://coordinator.example:7742"     # the coordinator's store server
daemon_token = "<token>"                     # or DASTEAM_TOKEN

[machine]
name = "builder2"                            # this machine's name; default: its short host name
remote = "ssh://git@coordinator.example/srv/dasteam-git"
checkouts = "/var/cache/dasteam/checkouts"
cache_dirs = ["/var/cache/lake"]             # optional: Lake caches to prune
cache_cap = 200                              # GiB per cache
ssh = "dasteam-builder2"                     # the Host alias other workers fetch archives from
env = {{ LAKE_CACHE_DIR = "/var/cache/lake" }} # every shard run here gets it
exclusive = false                            # true: takes exclusive shards, each alone

[queues.default.worker]                      # this machine is a build server of `default`
checkout_limit = 4

[queues.default.services.sccache]            # a shared service this worker keeps
cmd = ["sccache", "--start-server"]
env = {{ SCCACHE_DIR = "/var/cache/sccache" }}
```

What the coordinator's config holds instead, and a worker never copies: the queue's limits and
scheduling settings (`[queues.<q>]`), the capability probes (`[capabilities]`), `git_root` and
`pin_teams`. The dispatcher sends what a worker needs with its commands, so one change on the
coordinator reaches every worker.

## Archive transfer over ssh

With `archive_transfer = true` under `[queues.<q>]`, a build's outputs reach another build server
as an archive fetched over ssh, when that is sooner than building them there
([scheduling.md](scheduling.md#archive-transfer)). Each worker:

1. **Has its own key pair** for fetching, e.g. `~/.ssh/dasteam-worker` (`ssh-keygen -t ed25519`).
2. **Lets the peers fetch from it, and nothing else.** Each peer's public key goes into this
   worker's `~/.ssh/authorized_keys`, restricted to the forced command:

   ```
   restrict,command="/path/to/dasteam/bin/dasteam-archive-send" ssh-ed25519 AAAA... peer
   ```

   `dasteam-archive-send` runs only the one command a fetching worker sends
   (`archive.source_command`: `python3 -m dasteam.queue.archive send --dir <dir> --key <hex>`)
   and refuses anything else with exit 126; it opens no shell and no forwarding.
   `dasteam install --bin-dir ~/.local/bin` links it beside `dasteam`, `msg` and `queue`.
3. **Names each peer by a `Host` alias** in `~/.ssh/config`, the name the peer's `[machine] ssh`
   gives:

   ```
   Host dasteam-builder1
     HostName builder1.example
     User builder
     IdentityFile ~/.ssh/dasteam-worker
     IdentitiesOnly yes
   ```

4. **Publishes its own address**, `[machine] ssh`, with its archive directory
   (`<checkouts>/.archives`), in its worker state.

**Testing one fetch.** `ssh -o BatchMode=yes dasteam-builder1 true` must fail with
`dasteam-archive-send: refused: not the archive send command` (exit 126): the key is accepted and
the forced command holds. A real fetch shows as an archive row of a job (`queue show <id>`) and
as a `build_hosts` row whose `via` is `fetch:<source host>`.

## Containment

On Linux with cgroup v2, run `bin/dasteam-cgroup-setup` as the user the worker runs as, after
each boot or container start: it moves the root's processes to `init`, enables the cpu, memory
and pids controllers, weights agents 4:1 above the queue and delegates `dasteam` to the user,
asking for sudo only when there is something to set up. In a container the cgroups must be
writable (`--security-opt writable-cgroups=true`, or the runtime's equivalent). The worker then runs each shard in a cgroup under `dasteam/work/<queue>-w-<name>`
with its memory cap ([scheduling.md](scheduling.md#containment)). It writes the queue's
cgroup limits only when it owns them: `--host-cgroups`, or `[local] host_cgroups = true` in its
home's own `config.toml`.

## Capabilities

The coordinator's `[capabilities]` (name to probe command; exit 0: present) are sent to every
worker, which runs the probes and publishes what it found; a shard that `requires` a capability
is placed only on a worker that has it ([queue.md](queue.md#requires-capabilities-of-a-machine)).
Install what the queue's shards require; `queue workers` lists each worker's capabilities.

## Shared services

A process the shards of a machine share (a compile server) is the machine's: a
`[queues.<q>.services.<name>]` table with `cmd` (and optional `env`, `procs`) is a service the
worker starts outside every shard and starts again whenever it is gone, reporting its memory in
its heartbeat ([scheduling.md](scheduling.md#shared-services-and-local-servers)).

## Starting it

On the coordinator's machine, and on any machine whose home names the queue's worker table,
`dasteam up` starts the worker with the other daemons wanted there
([operations.md](operations.md#the-daemons)); `dasteam up worker` starts it alone. Under a
service manager, run it in the foreground as an unprivileged user:

```bash
queue worker --queue default
queue worker --queue default --target-cpu 0.9 --cpu-limit 17 --mem-limit 48
```

The command-line flags (`--name`, `--checkouts`, `--cache-dir`, `--cache-cap`,
`--checkout-limit`, and the CPU and memory overrides) each replace their one value. The log of a
worker `dasteam up` started is `$DASTEAM_HOME/logs/worker-<queue>-<host>.log`.

## Checking it

```bash
queue workers                     # each worker: online, capabilities, running shards
queue workers --json              # with its checkout pool and the git URL it uses
dasteam status worker             # the local worker's lock holder
```

A pinned test job places shards on one worker (`queue submit --pin <machine>`, for teams in
`pin_teams`); the dashboard's machine card shows each worker's load
([dashboard.md](dashboard.md#the-machine-card)).

## Stopping and draining

`dasteam down worker` (or SIGTERM) stops a worker; its running units go on in their cgroups and
are attached again when it is back. A worker silent for 30 s is stale: its shards are lost (an
idempotent shard is retried, any other fails with 137). Before a reboot of a worker's machine,
let its shards end first: hold the queue (`queue hold --reason ...`) or wait until
`queue workers` shows nothing running there, then stop it
([operations.md](operations.md#reboots-and-drains)).

## Worked example: two machines

One possible setup, from the owner's development containers: two Macs, each running a Linux
container.

- **The coordinator machine** runs the store, the dispatcher and its own worker in one container
  (its `[queues.default.worker]` table names the machine). The bare repositories live on its
  disk; its `[machine] remote` is that directory.
- **The second machine** runs only a worker container. Its start script mounts nothing of the
  coordinator's workspace: it reads the token from `~/.config/dasteam/token`, sets
  `DASTEAM_URL` to the coordinator's store server, writes a `[machine]` config with the git
  server as an `ssh://` remote and a local checkouts volume, runs `bin/dasteam-cgroup-setup`, and
  starts `queue worker --queue default` with its CPU and memory flags. The container runs its own
  sshd for archive transfer.
- **Archive transfer**: a script run at each container's start installs that machine's key pair,
  puts the peer's public key into `authorized_keys` with
  `restrict,command="<dasteam>/bin/dasteam-archive-send"`, and writes one `Host` alias per
  machine (`dasteam-<machine>`), which each machine's `[machine] ssh` names.
