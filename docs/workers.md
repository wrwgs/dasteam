# Workers: what a machine needs to run shards

What a machine needs to be a worker (`queue worker`), in the order of setting one up. The terms
**machine** and **host** are defined in [deployment.md](deployment.md#machine-and-host).

## What a worker is

A worker is the build server of one queue on one machine: it runs the shards the dispatcher places
there, each in a checkout of its job's commit fetched from the queue's git server. It shares no
directory with the coordinator, and every machine that runs shards has one, the coordinator's
included. It publishes its capacity, its running shards and their results, and takes the
dispatcher's commands through the store. How it and the dispatcher work together, and how it
keeps its checkouts, is in [scheduling.md](scheduling.md#workers-and-checkouts).

## Prerequisites

- Python 3.11 or later, `git` (with its HTTP transport, for a [remote](#the-git-remote) through
  the store server), and a dasteam install whose `bin` is on `PATH`
  ([deployment.md](deployment.md#shared-installs); a machine without the coordinator's checkout
  fetches the deployed commit [through the store server](deployment.md#a-machine-without-the-checkout)).
- For [archive transfer](#archive-transfer-over-ssh): `zstd`, an ssh client, and an ssh server
  the other workers reach.
- Linux with cgroup v2 for memory limits ([containment](#containment)); elsewhere shards are
  contained by process groups.
- On macOS, `psutil`: a shard's CPU time and the environments the escaped-process scan reads come
  from it there (Linux reads them from `/proc`); a worker without it refuses to start.
- The software the queue's shards require ([capabilities](#capabilities)).

## The store connection

A worker on another machine reaches the coordinator's store through its store server
([deployment.md](deployment.md#the-store-server)): `DASTEAM_URL=http://<coordinator>:7742` and
its bearer token in `DASTEAM_TOKEN` (or `url` and `daemon_token` in the config). `DASTEAM_HOME`
stays a local directory of the worker's machine, never a shared volume. The coordinator's own
worker opens the store directly.

## The git remote

`[machine] remote` names the coordinator's bare repositories as this machine reaches them. The
worker fetches each job's commit and pushes a writer's result there, and `queue submit` and
`queue apply` on this machine push and fetch there; without it the worker does not start
([deployment.md](deployment.md#git-server-and-checkouts)). Three forms:

- **Through the store server** (the usual one for another machine):
  `remote = "http://<coordinator>:7742/git/<queue>"`, the queue's `git_root` as the store server
  serves it, with the same token as the store connection; nothing else to set up.
- **By path**, where this machine sees the directory itself: `remote = "/srv/dasteam-git"` (the
  coordinator's own worker).
- **Any other git URL**, such as `ssh://git@coordinator.example/srv/dasteam-git`, with read and
  push access for the worker's account.

## The checkouts directory

`[machine] checkouts` (or `--checkouts DIR`; required) is where the worker keeps a mirror of each
project, its checkouts of the jobs' commits, and the archives it packs for other workers. Put it on
local disk with room for the checkouts running jobs hold, plus at most `checkout_limit` ready ones
per project (4 by default; `[queues.<q>.worker] checkout_limit` or `--checkout-limit`), each the
project's size with its build outputs; and for the archives, at most `archive_cache_gib` (20 GiB by
default, set on the coordinator). A per-machine directory a shard needs (a tool cache) goes into
`[machine] env`.

**Lake caches.** Each directory in `[machine] cache_dirs` (or `--cache-dir`, repeatable) is a
Lake artifact cache the worker prunes every 10 minutes under `[machine] cache_cap` GiB
(`--cache-cap`, 200 by default). While a cache's artifacts are over the cap, the pruner removes
those no tree links (link count 1) and unused for at least an hour, least recently used first;
when that cannot bring it under the cap it raises `lake_cache_over_cap`. Each removal is logged in
`<logs>/lake-cache-prune-<name>.log`. The monitor prunes the coordinator's caches the same way
(`[monitor] lake_caches`, [monitor.md](monitor.md#settings)), and `dasteam scratch gc --cache DIR`
runs the pruner once; what a cache holds is in [scratch.md](scratch.md#lake-cache-plan-read-only).

## Config

A complete minimal `config.toml` of a worker machine (its own `$DASTEAM_HOME`):

```toml
url = "http://coordinator.example:7742"       # the coordinator's store server
daemon_token = "<token>"                      # or DASTEAM_TOKEN

[machine]
name = "builder2"                             # default: the short host name
remote = "http://coordinator.example:7742/git/default"  # the queue's git_root, through the store server
checkouts = "/var/cache/dasteam/checkouts"
cache_dirs = ["/var/cache/lake"]              # Lake caches to prune
cache_cap = 200                               # GiB per cache
ssh = "dasteam-builder2"                      # the Host alias other workers fetch archives from
env = { LAKE_CACHE_DIR = "/var/cache/lake" }  # every shard run here gets it
exclusive = false                             # true: takes exclusive shards, each alone

[queues.default.worker]                       # this machine is a build server of `default`
checkout_limit = 4
# dynamic_cores = true                        # Linux, shared machine: offer the core limit less the load outside the queue
# dynamic_cores_floor = 4                     # and never fewer cores than this
```

`dynamic_cores` is described in [scheduling.md](scheduling.md#cpu-budget). To read what it did over a day,
take each `tick` event's `workers.<name>` (`cpu_budget`: the offer; `outside_smooth`: the load taken off) and the
`waited_s` of each `start` event with that `worker`, from `<logs>/queue-<q>.jsonl` and the rotated files in
`<logs>/archive`.

The queue's limits and scheduling settings (`[queues.<q>]`), `[capabilities]`, `git_root` and
`pin_teams` are the coordinator's: the dispatcher sends a worker what it needs with its commands.
The exception is what the worker enforces on its own machine: the kernel's caps (`cpu_limit_cores`,
`shard_cpu_cap_factor`, `mem_limit_gib`) are read from this file's `[queues.<q>]`
([queue.md](queue.md#queue-settings)).

## Archive transfer over ssh

With `archive_transfer = true` under `[queues.<q>]`, a build's outputs reach another build server
as an archive fetched over ssh, when that is sooner than building them there
([scheduling.md](scheduling.md#archive-transfer)). Each worker:

1. **Has its own key pair** for fetching, e.g. `~/.ssh/dasteam-worker` (`ssh-keygen -t ed25519`).
2. **Lets the peers fetch from it, and nothing else**: each peer's public key goes into its
   `~/.ssh/authorized_keys` with the forced command, which runs only the archive send or serve a fetching
   worker asks for and refuses anything else with exit 126 (`dasteam install` links it):

   ```
   restrict,command="/path/to/dasteam/bin/dasteam-archive-send" ssh-ed25519 AAAA... peer
   ```

3. **Names each peer by a `Host` alias** in `~/.ssh/config` (with `IdentityFile` its key and
   `IdentitiesOnly yes`), the alias the peer's `[machine] ssh` gives: see the
   [worked example](#worked-example-two-machines).
4. **Names its own alias** in `[machine] ssh`; the worker publishes it.

**Testing the setup.** `ssh -o BatchMode=yes dasteam-mac1 true` from each peer must fail with
exit 126 and `refused: not the archive send command`: the key is accepted and the forced command
holds. No single command tests a real fetch: `queue show <id>` shows one as an archive row of a
job whose shard ran on another machine than the build it needs (`via` `fetch:<source machine>`).

### Archives over plain TCP

On a link that joins the machines alone, a machine may serve its archives without encryption:

```toml
[machine]
ssh = "dasteam-mac1"
archive_tcp = "10.0.0.1:7750-7757"   # this machine's address on that link, and free ports: one per fetch at a time
# archive_tcp_bind = "0.0.0.0"       # in a container that publishes those ports
```

A fetch still starts over ssh. The packing server then listens on that address for the time of the
fetch, for its one archive, and the fetching side gets the port and a one-time token over ssh; each
side proves that it knows the token before any byte of the archive moves. Nothing is encrypted, so
whoever can read the link can read the archive, and whoever can change what is on it can change the
archive. Without the setting, without a free port or when the address cannot be reached, the bytes
come over ssh. The worker reads the setting at its start.

## Containment

On Linux with cgroup v2, run `bin/dasteam-cgroup-setup` as the worker's user after each boot or
container start (it asks for sudo only when there is something to set up); a container needs
writable cgroups (`--security-opt writable-cgroups=true`, or its runtime's equivalent). The worker
then runs each shard in a cgroup of its own at its memory cap
([scheduling.md](scheduling.md#containment)), and sets the queue's cgroup limits only with
`--host-cgroups` or `[local] host_cgroups = true` in its home's own `config.toml`.

A worker that runs as a systemd service (systemd 254 or newer) needs no setup and no sudo. Its unit
delegates its cgroup and names a subgroup to start in:

```
[Service]
User=worker
ExecStart=/path/to/queue worker --queue default
Restart=always
KillMode=process
Delegate=yes
DelegateSubgroup=main
```

The worker moves itself into `<unit>/dasteam/ctl`, enables the controllers in the unit's cgroup and
runs the shards under `<unit>/dasteam/work`; it writes nothing outside the unit. Any subgroup name
but `dasteam` will do. Without `DelegateSubgroup=` the worker says so and uses process groups:
systemd could not start the unit again while a shard of the stopped worker still runs
(`219/CGROUP`).

`dasteam install --service` prints this unit on Linux (for the current user and `queue` on `PATH`),
with `ExecStart=<queue> worker --queue default`: the worker owns its host's queue cgroups through
`[local] host_cgroups = true` in its home's `config.toml`, not through a flag. It writes and installs
nothing. A host's root cgroup is systemd's, and holds the kernel's own
threads, which no write moves, so `bin/dasteam-cgroup-setup` does not set it up: on a host it
refuses (exit 1, nothing written, no sudo) and points here. Run by the unit (`ExecStartPre=`), it
reports the controllers systemd delegated and writes nothing: the worker does the rest. A
container (its own pid namespace and cgroup root) keeps the root-cgroup setup above. Before
systemd 254 there is no `DelegateSubgroup=`: the worker uses process groups, without memory caps.

## Capabilities

Each worker runs the coordinator's capability probes and publishes what it has; a shard that
`requires` a name runs only where it is ([queue.md](queue.md#requires-capabilities-of-a-machine)).
Install what the queue's shards require; `queue workers` lists what each worker has.

## Shared services

A process the shards of a machine share (a compile server) is declared in that machine's config,
`[queues.<q>.services.<name>]` with `cmd` (and optional `env`, `procs`); the worker keeps it running
outside every shard ([scheduling.md](scheduling.md#shared-services-and-local-servers)).

## Starting it

On the coordinator's machine, and on any machine whose home names the queue's worker table,
`dasteam up` starts the worker with the other daemons wanted there
([operations.md](operations.md#the-daemons)); `dasteam up worker` starts it alone. Under a
service manager, run it in the foreground as an unprivileged user:

```bash
queue worker --queue default
queue worker --queue default --target-cpu 0.9 --cpu-limit 17 --mem-limit 48
```

Each flag (`--name`, `--checkouts`, `--cache-dir`, `--cache-cap`, `--checkout-limit`, the CPU and
memory overrides) replaces its one value. Its log is `$DASTEAM_HOME/logs/worker-<queue>-<host>.log`.

## Checking it

```bash
queue workers                     # each worker: online, the commit of its code, capabilities, running shards
queue workers --json              # with its checkout pool and the git URL it uses
dasteam status worker             # the local worker's lock holder
```

The dashboard's Machines card shows every worker's load and detail ([dashboard.md](dashboard.md#the-machines-card)).

## Stopping and draining

`dasteam down worker` (or SIGTERM) stops a worker; its running shards go on and are attached
again when it is back within 30 s, else they are lost (an idempotent shard runs again, any other
fails with 137). Before a reboot of its machine, hold the queue (`queue hold --reason ...`) or
wait until `queue workers` shows nothing running there ([operations.md](operations.md#reboots-and-drains)).

## Worked example: two machines

A development setup with two Macs, each running one Linux container as its worker's host. The
coordinator, `mac1`, runs the store server, the dispatcher and a worker, with the bare
repositories on its disk. `mac2` runs only a worker, mounts nothing of `mac1`'s and reaches the
store and the bare repositories through the store server, with `DASTEAM_URL` and `DASTEAM_TOKEN`. Each container runs an sshd; its start script
installs the machine's key pair, the peer's public key with the forced command and the peer's
alias, then runs `bin/dasteam-cgroup-setup` and `dasteam up`. What each is given:

```toml
# mac1: $DASTEAM_HOME/config.toml
daemon.listen = "0.0.0.0:7742"
queues.default = { git_root = "/srv/dasteam-git", archive_transfer = true, worker = {} }
[machine]
name = "mac1"
remote = "/srv/dasteam-git"                    # the bare repositories, by path
checkouts = "/var/cache/dasteam/checkouts"
ssh = "dasteam-mac1"                           # mac2's alias for mac1
```

```toml
# mac2: $DASTEAM_HOME/config.toml
url = "http://mac1.example:7742"
queues.default.worker = {}
[machine]
name = "mac2"
remote = "http://mac1.example:7742/git/default"  # mac1's git_root, through its store server
checkouts = "/var/cache/dasteam/checkouts"
ssh = "dasteam-mac2"                           # mac1's alias for mac2
```

```
# mac1: ~/.ssh/config                 # mac2: ~/.ssh/config
Host dasteam-mac2                     Host dasteam-mac1
  HostName mac2.example                 HostName mac1.example
  User builder                          User builder
  IdentityFile ~/.ssh/dasteam-worker    IdentityFile ~/.ssh/dasteam-worker
  IdentitiesOnly yes                    IdentitiesOnly yes
```
