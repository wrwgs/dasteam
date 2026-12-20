# Authoring `queue.toml`

A repository's `queue.toml` parameterizes `queue` with its job DAG (builds, tests, E2E suites, benchmarks, gates), write sets, dynamic shard generators, and named 1-call recipes (`queue run <recipe>`).

## Discovery & validation
`queue` locates the manifest in order: `--file <path>` (`-f`) → `$QUEUE_FILE` → walk up from `cwd` for `queue.toml` (stopping at `.git`).

```bash
queue graph                         # list recipes, generators, nodes, required env
queue graph <target>                # dry-run DAG plan
queue graph <target> --print        # emit compiled Job Manifest JSON
```

## Schema

```toml
version = 1
project = "myproj"
queue   = "myproj"                  # logical queue name in state.db

[env]
required         = ["REPO_ROOT"]    # required at compile time; the submitter's value reaches every shard
optional         = ["EXTRA_ROOT"]   # the submitter's value if set, else the shard runs without it (never the host's)
dispatcher_unset = ["REPO_ROOT"]    # stripped from `queue serve` env to protect live checkouts

# [services] is retired (ignored with a note): a shared service is the machine's, in its config.toml

[defaults]
cwd_base   = "${REPO_ROOT}"         # base dir for relative cwd/outputs/inputs (default: file dir)
idempotent = true                   # retry on lost runner (up to 3 attempts)
kind       = "build"
timeout_s  = 600

[nodes.core]
cmd        = ["cargo", "build", "-p", "core", "-j", "{jobs}"]
cwd        = "crates/core"
outputs    = ["target"]             # overlapping outputs require an `after` edge
cores      = 6
expected_s = 60

[nodes.cli]
after      = ["core"]
cmd        = ["cargo", "build", "-p", "cli", "-j", "{jobs}"]
cwd        = "crates/cli"
outputs    = ["target"]
cores      = 4
expected_s = 45

[generators.e2e]                    # dynamic sharding (30–90s shards)
after  = ["cli"]
cmd    = ["python3", "${REPO_ROOT}/scripts/gen-e2e.py"]
params = ["suite", "filter"]        # allowed `--param k=v` keys

[recipes.build]
label = "Build core and CLI"
nodes = ["cli"]                     # transitive `after` deps (`core`) are pulled automatically

[recipes.e2e]
label     = "Run E2E suite"
generator = "e2e"
```

## Submit rules

`[[submit.rule]]` entries are checked, in order, for every shard submitted under this file
(`queue run`, `queue submit`, `queue submit --manifest`, whose `workspace` finds the file).
They steer members away from known misuses of the queue.

```toml
[[submit.rule]]
match   = '(^| )bash .*for .* in '      # regex over the shard command (argv joined by spaces)
unless  = 'gen-shards'                  # optional: a command that also matches is exempt
action  = "refuse"                      # refuse | warn | prio
message = "one shard per item: use the e2e generator"

[[submit.rule]]
label  = 'bisect|census'                # regex over the job label, instead of (or with) `match`
action = "prio"
prio   = "low"                          # the job's class when the submitter passed no --prio
```

- `refuse`: the submission fails with one line naming the shard and the message. `--allow "<reason>"` overrides it; the reason is stored with the job and shown by `queue show`.
- `warn`: the job is queued and the message printed on stderr.
- `prio`: the first matching rule gives the job its class (`medium` or `low`; `high` always needs `--reason` and an architect) unless the submitter passed `--prio`.
- A rule needs `match` or `label` (both must match when both are given); every rule but `prio` needs a `message`. A bad regex, an unknown key or action is an error when the file is loaded.
Two optional conditions select shards by their direct or transitive `after` ancestry for bare commands, ad-hoc manifests and compiled nodes or recipes. An unrelated build elsewhere in the job changes neither condition.

- `no_build_ancestry = true` selects only task shards with no build among their ancestors. A matching build shard is not selected.
- `no_build_ancestry_any_kind = true` makes the same ancestry test, also for a build shard: it ignores the candidate shard's own kind and selects any build or task shard with no build among its ancestors.

```toml
[[submit.rule]]
match = '^check '
no_build_ancestry = true
action = "refuse"
message = "the check needs its producer in the same job"
```

```toml
[[submit.rule]]
match = '^inspect '
no_build_ancestry_any_kind = true
action = "refuse"
message = "the inspection needs its producer in the same job"
```

## Rules & Contracts
- **`${VAR}` interpolation**: works inside strings, arrays, and tables under `[defaults]`, `[nodes]`, and `[generators]`; unset variables fail fast at compile time. `${QUEUE_TOML_DIR}` is the directory of the `queue.toml` itself, for scripts kept beside it.
- **Node fields**: `cmd` (`list[str]` or `str`, supports `{jobs}`), `cwd`, `after` (required for a node that is no build: the build nodes it needs, or `[]` when it needs none), `kind` (`build`|`task`), `outputs` (required non-empty for `build`; omit or `[]` for `task`), `inputs` (the files whose size determines the shard's cost, e.g. the source files it checks; each must exist or lie in an ancestor's `outputs`; their count and total size are taken once at submit and recorded with each run for the resource model; an input not yet written, a directory or one that cannot be `stat`-ed counts as unknown), `cores`, `expected_s`, `timeout_s`, `idempotent`, `always` (runs even if deps failed), `long` (reason string required when `expected_s` or learned median exceeds 300s; it does not lift the queue's 1800s ceiling per shard, which kills), `pools` (e.g. `{ gpu = 1 }`; `{ exclusive = 1 }` empties one host whose machine allows it for the shard (the others continue) and needs an architect's approval), `profile` (optional history profile name for resource learning), `mem_cap_gib`, `env`, `label`.
- **Write-set safety**: two nodes whose `outputs` overlap must have a transitive `after` edge; concurrent overlapping writes are rejected at compile time.
- **Memory**: never declare RAM guesses; `queue` learns private-memory bounds automatically from measured runs.
- **Generator contract**: `queue` runs `cmd` in `cwd_base`, passing each `--param k=v` as both CLI flags `--<k> <v>` and env var `QUEUE_PARAM_<K>=<v>`. The script prints JSON to stdout as `{"shards": [...]}` (or a bare JSON list `[...]`). Generated shards with no `after` automatically depend on the generator's `after` nodes; a generator without `after` writes `after` into each shard that is no build.

## Queue limits: `$DASTEAM_HOME/config.toml`

`queue.toml` describes a project's jobs; the limits of a queue are set once in `config.toml`, in a
`[queues.<name>]` table. The dispatcher reads it when `queue serve` starts, so restart it after a
change (`dasteam restart dispatcher`, where it runs); submissions read it each time. Keep the file valid: every `queue` and `msg` command reads it. What each setting does: [scheduling.md](../../../docs/scheduling.md), [prediction.md](../../../docs/prediction.md#settings), [queue.md](../../../docs/queue.md#queue-settings); a build server's own settings: [workers.md](../../../docs/workers.md#config).

```toml
[queues.default]
max_shard_s = 1800.0           # hard ceiling per shard; no manifest field lifts it
long_step_s = 300.0            # above this a shard must declare `long`
target_cpu = 1.00              # CPU budget as a fraction of the cores
mem_reserve_gib = 8.0          # kept free at admission
mem_kill_gib = 4.0             # headroom below this: the queue kills one of its shards
max_shard_mem_cap_gib = 24.0
# mem_limit_gib = 65           # kernel limit for all shards together (cgroups set up, `dasteam-cgroup-setup`);
                               # admission keeps within it; shards never swap; sets memory.high cushion
# cpu_limit_cores = 20.0       # hard kernel CPU quota (`cpu.max`) for all shards together; caps cpu_budget too
# mem_cgroup_reserve_gib = 2.0 # cushion below mem_limit_gib for memory.high and admission
# mem_pending_factor = 1.0     # uncommitted typical-growth multiplier (<1.0 under cgroup preemption); only for
                               # commands without a measured mean memory (3 runs), which reserve that mean instead
# mem_exceed_target = 0.02     # share of runs allowed past their memory reservation: each shard reserves its
                               # command's peak quantile at 1 - this (`queue/mem_spread.py`), at least the smallest
                               # size at most this share of its last 50 runs went above; replaces mem_tail_k
# max_starts_per_tick = 4      # stagger cap on new shards launched per tick (0 = unlimited)
# max_preemptions = 3          # re-queue budget for idempotent shards evicted under memory pressure
# remote_dir = "/shared/.dasteam-remote" # shared dir for remote `queue worker` logs & QUEUE_OUT (outside DASTEAM_HOME)
# job_cap = 8                  # unset: admission alone limits the running jobs
# delivered_window_s = 300.0   # window the delivered standard shard-seconds are summed over (`dasteam top`, event log)
# log_archive_gib = 2.0        # size bound of the compressed archive of rotated event/series logs (0: none)
# predictor = "default"        # "model": the learned model's weights (`queue train-serve`) estimate what the
                               # scheduler plans with; the default applies without valid weights
# predictor_max_age_s = 86400  # weights written longer ago are stale (the default applies)
# predictor_per_machine = false # true: the model takes a vector per machine; false: one shared (zero) vector
# predictor_shadow = false     # true: the dispatcher logs the model's prediction beside the default's and the
                               # outcome of each shard (<logs>/queue-<name>-shadow.jsonl); deciding nothing
# train_exclude = { builder2 = "all" }  # runs the trainer skips: by machine,
                               # "all" or "before <ISO-8601 time with UTC offset>"
# train_half_life_h = 0        # hours in which a run's weight in `queue train-init` (and the online replay)
                               # halves, its age taken from the newest run in the logs (0, the default: no fading)
# train_replay = 4             # online, each step of `queue train-serve` takes the new runs plus this many
                               # older stored runs drawn with the same fading weights (0: a step per run)
# train_threads = 2            # PyTorch threads of `queue train-init` / `queue train-serve` (run at the low nice)
# train_hosts = ["myhost"]     # hosts on which `dasteam up` runs the queue's trainer (none by default)
# services = ["sccache"]       # shared services running outside the queue: `dasteam top` shows their
                               # memory (with what they run) as `services`; accounting only

# Servers agents run outside the queue (e.g. a language server) are not a queue's: they have their
# own top-level table. `dasteam top` shows them as `local`. The listener of the member whose session
# started one stops it once its process tree outgrows the cap or it used
# no CPU for the idle time (SIGTERM, then SIGKILL), and mails that member.
# [local]
# servers = ["my-lsp", "my-lsp-daemon"]   # process names
# cap_gib = 10.0
# idle_minutes = 30
# host_cgroups = true          # this home owns the host's queue cgroups (dasteam/work/<queue>): its
                               # dispatcher and workers set them up and run shards in them. Read from
                               # this home's own config.toml only (a worker: or `queue worker --host-cgroups`);
                               # without it, no cgroups are touched.

# Or a managed shared service of this machine: its worker starts it outside every shard, starts it
# again when its process is gone (alert `service_restarted`), reports its memory, and no shard owns it.
# optional = false makes a failed start stop the worker.
# [queues.default.services.sccache]
# cmd = ["sccache", "--start-server"]
# env = { SCCACHE_IDLE_TIMEOUT = "0" }   # never idle out, so no shard starts its own server
# procs = ["sccache"]                    # default: the command's name
```
