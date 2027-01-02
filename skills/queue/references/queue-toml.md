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
- `require_env = { KEY = "value" }` (`refuse` and `warn` rules) selects only shards that do not set every listed variable to its value, either in their environment (recipe and submit) or as assignment words at the very start of a command string (`KEY=value cmd ...`; `cd x && KEY=value cmd`, `export` and `env KEY=value` do not count). It catches a forgotten variable, not a command that unsets or changes it later. Nothing is injected. A queue without this field refuses a `queue.toml` that uses it.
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

## Hooks

`[hooks]` declares commands that PreToolUse hooks refuse outside a queue shard:

```toml
[hooks]
queue_only = ["build-tool", "test-tool run", "scripts/run-tests.py ... --run"]
```

- Entries are split with `shlex.split`. A bare command name matches by basename; a path containing `/` matches after normalizing leading `./` and redundant slashes, either exactly or as a `/<path>` suffix.
- Literal tokens match as a prefix after the command. `...` matches zero or more intervening tokens so later flags can be required anywhere after the command (e.g. `scripts/run-tests.py ... --run` refuses `--run` anywhere in the arguments while allowing calls without `--run`). An entry cannot start with `...`.
- Invocations through `python`/`python3` (including versioned names like `python3.12` and flags such as `-u`, `-B`, `-W <arg>`, `-X <arg>`) also match the script and its arguments; `-c` and `-m` are not unwrapped.

## Rules & Contracts
- **`${VAR}` interpolation**: works inside strings, arrays, and tables under `[defaults]`, `[nodes]`, and `[generators]`; unset variables fail fast at compile time. `${QUEUE_TOML_DIR}` is the directory of the `queue.toml` itself, for scripts kept beside it.
- **Node fields**: `cmd` (`list[str]` or `str`, supports `{jobs}`), `cwd`, `after` (required for a node that is no build: the build nodes it needs, or `[]` when it needs none), `kind` (`build`|`task`), `outputs` (required non-empty for `build`; omit or `[]` for `task`; `writes` is accepted as a synonym, not both), `inputs` (the files whose size determines the shard's cost, e.g. the source files it checks; each must exist or lie in an ancestor's `outputs`; their count and total size are taken once at submit and recorded with each run for the resource model; an input not yet written, a directory or one that cannot be `stat`-ed counts as unknown), `cores`, `expected_s`, `timeout_s`, `idempotent`, `always` (runs even if deps failed), `long` (reason string required when `expected_s` or learned median exceeds 300s; it does not lift the queue's 1800s ceiling per shard, which kills), `pools` (e.g. `{ gpu = 1 }`; `{ exclusive = 1 }` empties one host whose machine allows it for the shard (the others continue) and needs an architect's approval), `profile` (optional history profile name for resource learning), `mem_cap_gib`, `env`, `label`. Unknown keys on a shard or in `defaults` are refused (with a close-match suggestion when close to a known key).
- **Second repositories**: `[repositories] lib = { env = "LIB_ROOT", pin = "lib.rev" }` names a repository jobs read, by an `[env]` variable; with the optional `pin` (a file of the workspace whose first word is a full commit id) submit refuses a checkout not clean at that commit, unless given `--unpinned lib --unpinned-reason "<why>"` (for work on that repository itself).
- **Write-set safety**: two nodes whose `outputs` overlap must have a transitive `after` edge; concurrent overlapping writes are rejected at compile time.
- **Memory**: never declare RAM guesses; `queue` learns private-memory bounds automatically from measured runs.
- **Generator contract**: `queue` runs `cmd` in `cwd_base`, passing each `--param k=v` as both CLI flags `--<k> <v>` and env var `QUEUE_PARAM_<K>=<v>`, and sets `QUEUE_CAPABILITIES` to the comma-separated sorted capability names the dispatcher's `[capabilities]` defines (empty when none are defined). The script prints JSON to stdout as `{"shards": [...]}` (or a bare JSON list `[...]`). Generated shards with no `after` automatically depend on the generator's `after` nodes; a generator without `after` writes `after` into each shard that is no build.

## Queue limits: `$DASTEAM_HOME/config.toml`

`queue.toml` describes a project's jobs; the limits of a queue are set once in `config.toml`, in a
`[queues.<name>]` table (`max_shard_s`, `long_step_s`, `target_cpu`, `mem_reserve_gib`, ...). The
dispatcher reads it when `queue serve` starts, so restart it after a change (`dasteam restart
dispatcher`, where it runs); submissions read it each time. Keep the file valid: every `queue` and
`msg` command reads it. Each setting is described where it acts:
[queue.md](../../../docs/queue.md#queue-settings) (limits, logs),
[scheduling.md](../../../docs/scheduling.md) (CPU budget, admission control, containment, shared
services and local servers), [prediction.md](../../../docs/prediction.md#settings) (the predictor
and its trainer) and [workers.md](../../../docs/workers.md#config) (a build server's own).
