# The job queue (`queue`)

How work is described, admitted, placed, run and contained. The `queue` skill teaches agents the everyday use; `queue --help` and `queue <command> --help` list every flag. How the queue estimates what a shard needs is in [prediction.md](prediction.md); remote machines are in [deployment.md](deployment.md).

## Contents

- [Jobs, shards and manifests](#jobs-shards-and-manifests)
- [Timeouts per machine](#timeouts-per-machine)
- [A build's timeout](#a-builds-timeout)
- [Build outcome](#build-outcome)
- [Submit-time checks](#submit-time-checks)
- [Priorities, approval and exclusive shards](#priorities-approval-and-exclusive-shards)
- [`after`: builds a shard needs](#after-builds-a-shard-needs)
- [`requires`: capabilities of a machine](#requires-capabilities-of-a-machine)
- [`pin`: one machine, for a trial, a diagnosis or a stopgap](#pin-one-machine-for-a-trial-a-diagnosis-or-a-stopgap)
- [Writes and results back](#writes-and-results-back)
- [Results by mail](#results-by-mail)
- [Logs and run data](#logs-and-run-data)
- [Queue settings](#queue-settings)

## Jobs, shards and manifests

A **job** is a DAG of **shards**, each one command with its working directory, declared cores, expected seconds, the paths it writes and the shards it runs `after`. A job comes from one of two manifests:

1. **The project's `queue.toml`**, found by walking up from the working directory (or `--file`, `QUEUE_FILE`). It declares `[env]` (required, optional: the project's variables, [carried from the submitter](#jobs-shards-and-manifests); and variables stripped from the dispatcher), `[defaults]`, static `[nodes]`, `[generators]` that emit shards for `--param k=v` (receiving the dispatcher's defined capability names in `QUEUE_CAPABILITIES`, comma-separated and sorted, empty when none are defined), named `[recipes]` (`queue run build --wait`), and `[[submit.rule]]` checks. Compiling a node or recipe pulls in its transitive `after` closure. Authoring reference: [skills/queue/references/queue-toml.md](../skills/queue/references/queue-toml.md).
2. **An ad-hoc job manifest** (JSON or TOML, a file or `-` for stdin): top-level `env` and `defaults` inherited by every shard, then the shards. `queue validate <file>` checks one and prints its plan; `queue graph` dry-runs a `queue.toml` target.

A single command needs no manifest: `queue submit [--cores N] --no-writes --after none -- <cmd>`.

**A shard's environment.** The project's variables, `[env]` `required` and `optional` of the `queue.toml` that governs the job (the one `queue run` compiles; for `queue submit`, `--file`, else the one found from the job's workspace), are the submitter's: at submit each shard records the submitter's value of each one its own `env` does not state, or, when the submitter has none (or an empty one), the name as absent (`unset_env`). The runner, the same code on every worker, gives the command its machine's environment without the agent session, without the queue's per-shard variables and without the absent names, then the shard's `env`: a machine's own value of a project variable never reaches a job, and everything else (`PATH`, `HOME`, toolchain homes, `DASTEAM_*`, `TZ`) is the machine's, except its secrets (next paragraph). A variable no `queue.toml` declares, and every variable of a job whose workspace has no `queue.toml`, still comes from the machine that runs the shard. A carried value that lies inside the job's workspace is rewritten to the checkout the shard runs in on a worker, so it is the submitter's tree there too; a value outside it stays the submitter's path, unless it names a second repository of the job.

**No secret of the worker.** A shard's command, and the programs a pack or fetch of build outputs starts, get the worker's environment without its secrets, which the runner tells by name alone (`runner.secret_env`). Dasteam's own credentials (`DASTEAM_TOKEN`, and the token the runner is handed for git) are always dropped: the runner itself fetches the checkout and pushes results with them. So is every variable with a word of `[machine] drop_env` among the `_`-separated words of its name, plural or not, in either case; the default is `["TOKEN", "PAT", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL", "KEY", "APIKEY"]` (`GH_TOKEN` and `SIGNING_KEYS` go, `PATH`, `TOKENIZERS_DIR` and `SSH_AUTH_SOCK` stay), and a list in the config replaces it. `[machine] pass_env = ["NAME"]` lets a variable through on purpose, by its full name, but none of dasteam's own. What the shard's own `env` sets (the manifest's, the project variables carried from the submitter) and `[machine] env` pass whatever their names. A shard that calls `queue` or `msg` therefore reaches a store that wants a token only where the machine's config file holds `daemon_token`. The rule covers the environment only: a shard runs as the worker's user and can read what that user can. `queue workers` shows how many variables each worker holds back (`secret-env=N`), never which.

**Variables the queue sets for every shard.** They describe that shard alone and are never inherited from the process that runs the queue.

| Variable | Value |
|---|---|
| `QUEUE_ID`, `QUEUE_SHARD`, `QUEUE_ATTEMPT`, `QUEUE_JOBS`, `QUEUE_TOKEN` | the job, the shard, the attempt number, the shard's declared cores and the attempt's token |
| `QUEUE_OUT`, `QUEUE_WORKER`, `QUEUE_WHO` | the attempt's out directory, the worker that runs it and the job's submitter |
| `QUEUE_SNAPSHOT` | the job's commit, the one the shard's checkout is (`source.commit` of the manifest); for a dirty workspace a snapshot commit that exists on the git server only |
| `QUEUE_SNAPSHOT_BASE` | the real-history commit that snapshot was made from, the workspace's `HEAD`: the snapshot's parent, and `QUEUE_SNAPSHOT` itself for a clean workspace |

A tool that records the commit it ran at reads `QUEUE_SNAPSHOT_BASE` for the commit a person can name, and `QUEUE_SNAPSHOT` for the exact sources. Both belong to the workspace's repository, not to a second repository. A name is absent, never empty, where its value is not known: a job with no commit sets neither, and a job submitted before the base was recorded gets `QUEUE_SNAPSHOT_BASE` only when its workspace was clean. Every shard that runs a command gets them (an apply shard runs none). A build's archive key does not read them, so a build whose outputs depend on them is cached across jobs of the same tree.

**Second repositories.** A `queue.toml` may name repositories the project reads beside its own, each by one of its `[env]` variables: `[repositories] lib = { env = "LIB_ROOT" }` (a name is a ref component; a variable `[env]` does not declare is refused at load). At submit, for each one whose variable the job carries, the checkout holding the variable's value becomes a commit of its own, taken as the workspace's is (tracked changes, untracked files not ignored, deletions; through a temporary index; the same untracked limits), pushed to its own project's repository on the git server and named `refs/queue/repos/<name>/<job>`, which the sweep deletes with the job's ref. The manifest records it under `source.repositories.<name>` (`env`, `project`, `commit`, `tree`, `root`). A dirty checkout so runs on a worker as it was at submit. On a worker, the job holds one more checkout per second repository in the same pool (a lease per job and repository, released with the job's, of the job's source identity and build recipe as its workspace's is, [scheduling.md](scheduling.md#build-outputs-per-machine)), and the run has the repository's root mapped to it as the workspace's is: the variable and every path under it name that checkout. Submit refuses the job, with the reason, when a second repository's checkout cannot be taken, when one holds or lies in the workspace's or another's checkout, or when its shards name two values of its variable. A build may run and write in a second repository: on a worker its outputs stay in that repository's checkout, and an archive of them goes back to it on the fetching machine ("Archive transfer"). A build whose outputs are bound to the path they were built at declares `bound_outputs = true`: they are never packed or fetched, only built on each machine that needs them ([scheduling.md](scheduling.md#archive-transfer)). A dispatcher older than the property ignores it and may fetch such outputs, and a submitting CLI older than it drops it from the manifest: the coordinator and every machine that submits such jobs run a version that knows it before a job declares it. Submit refuses a writer that is no build and writes in a second repository: results come back only into the job's own repository; its message says to declare such a shard a build if those are build outputs.

**A second repository at the commit its reader pins.** With `pin`, as in `[repositories] lib = { env = "LIB_ROOT", pin = "lib.rev" }`, the job runs only against the commit the workspace names. `pin` is a file's path relative to the root of the workspace's checkout; it is read from the job's own commit, so an uncommitted edit of it counts, and its first word is a full commit id. A repository the job carries must then be at exactly that commit: its checkout's `HEAD` is the pin, with no tracked change and no untracked file that would travel. Otherwise submit refuses the job and names the checkout, its commit, whether it is clean, and the pin; a missing or malformed pin file refuses it too. The queue fetches and checks out nothing: put the checkout at the pin yourself.

For work on the second repository itself, `queue submit|run --unpinned lib --unpinned-reason "<why>"` (manifest: top-level `unpinned`, a list, and `unpinned_reason`) takes it as it is; the pin file must still name a commit. The manifest records `pin` and `pinned` under `source.repositories.lib`, for a waived pin `pinned: false` and `unpinned_reason`; `queue show` shows a waived pin, and the event `unpinned` logs it. A repository without `pin` is taken as it is. A dasteam from before `pin` refuses a `queue.toml` that has it: update every machine that submits such jobs first.

**Nothing but its repositories.** A shard (a build or a task) whose `cwd` or a declared write lies outside all of the job's repositories (its workspace's checkout and its second repositories', or its workspace when it has no commit) is refused at submit, which names the shard, the path and what to change. No machine's checkouts hold such a path: a per-machine directory, such as a tool cache, is a variable of the machine's config instead, `[machine] env = { NAME = "<dir>" }`, which every shard the machine runs gets over its own value; a job reaches it through the variable, declares no write there, and runs on any machine. For the same reason a shard whose own `env` states, for one of the project's variables, an absolute path that exists on the submitting machine outside those repositories is refused at submit and by `queue validate`: only that machine has the file. A value carried from the submitter's shell is not refused, as the shard may not read it; submit prints one note that names the variable and the path. Another repository the job reads or builds in is named in `queue.toml`'s `[repositories]` (above).

The store assigns the job id (`MMDD-HHMMSS-xxxx`, UTC) in the transaction that inserts the job, so two jobs submitted in the same second never share one. The job keeps its manifest as submitted, for audit, beside the normalized one the planner reads.

Shard fields beyond the basics: `writes` (synonym for `outputs`; specifying both on one shard is refused), `timeout_s` (exit 124), `mem_gib` (lowers the memory estimate, never raises a measured one), `mem_cap_gib` (bounded by `max_shard_mem_cap_gib`), `idempotent` (may be re-queued after preemption), `always` (runs once its prerequisites have ended, whatever their outcome, without the outputs of a build that made none: cleanup shards, checks a failure must not hide), `long` (with a reason, above `long_step_s`), `profile` (groups runs whose command lines differ per submission), named `pools`, `requires` and `inputs`. Unknown keys on a shard or in `defaults` are refused (with a close-match suggestion when one edit away from a known key).

Every shard command has a hard wall-clock ceiling, `max_shard_s` (1800 s): a shard whose expected time is above it is refused, a longer `timeout_s` is clamped to it, and the dispatcher kills a command there whatever it declares. Only the queue's configuration raises it. A checkout's preparation on a worker precedes the command and has its own `tree_prepare_timeout_s` limit; it does not consume the command timeout. The `tree_preparation` event records its duration, absolute `started_at` and `ended_at` on the worker's clock, regular-file count when known, and result. A preparation that exceeds either `tree_prepare_timeout_s` or `tree_max_files` (60,000 regular files by default) is reported as `tree_unusable` with the reason ([scheduling.md](scheduling.md#placement)).

## Timeouts per machine

Every timeout above (a shard's `timeout_s`, a recipe's, the ceiling `max_shard_s` and `tree_prepare_timeout_s`) is written in seconds of one machine, the queue's `timeout_reference`, and each machine scales it by its **factor**: its single-thread time against the reference's, never below 1 (a faster machine does not shorten a timeout) and never above 3 (a slower machine gets 3). With no `timeout_reference`, or before the reference was ever measured, the factor is 1 everywhere. The factor scales for the speed of one thread, not for the number of cores: a machine with fewer cores than the reference is the scheduler's business (its CPU budget), not the timeout's. The one exception is a machine that limits the shard's own CPU below what it is estimated to use: its timeout is stretched there as its predicted time is ([below](#a-cpu-limit-per-shard)).

- **Measured, not configured.** A worker measures its machine at its start and every 30 minutes while it runs, idle or busy: the minimum of 5 runs of a fixed stdlib workload (an interpreter loop, allocation and hashing of small objects, a sort, zlib compression), in CPU seconds of the measuring thread. `python3 -m dasteam.queue.speed` runs it alone and shows each part's minimum. No speed is typed into any config.
- **The minimum of 7 days.** Load only ever adds to a measurement (on a machine that runs two threads per core, a busy sibling inflates even CPU seconds), so a machine's `bench_s` is the smallest of its measurements of the last 7 days: a start under load is corrected by the first quieter measurement, and a slower one changes nothing. A machine that became slower shows it once its last fast measurement is 7 days old. Measurements expire when a new one arrives, so an offline machine keeps its speed. Other hardware (platform, number of CPUs or CPU model, published as `bench_identity`) starts the 7 days anew. `queue workers` shows the minimum with the factor (`bench=0.353s x1.57`), and with the ratio when the factor is capped (`x3.00 (cap; bench is 4.1x)`).
- **Work.** A measurement takes about 1.2 s of one thread on the reference, under 3 s on the slowest machine: under 0.2% of one core. It runs on a thread of its own; a worker's tick does not wait for it, but shares the interpreter with it meanwhile.
- **Naming the reference** is one line in the config of the dispatcher's host (`$DASTEAM_HOME/config.toml`), a name and never a speed, read at the dispatcher's start (`dasteam restart dispatcher --queue default`):

  ```toml
  [queues.default]
  timeout_reference = "alo-dev2"
  ```

  `queue workers` then prints `timeouts in seconds of alo-dev2 (bench 0.225s)` and each machine's factor. Removing the line and restarting the dispatcher makes the factor 1 everywhere again; a shard already placed keeps the timeout it was placed with.
- **Kept in the store.** The dispatcher keeps each machine's `bench_s` with its time and the later measurements that can still become the minimum (the queue's `machine_speed` key; usually a handful, at most the 336 of 7 days), so the factor is defined while the reference's worker is offline. `dasteam rename-machine` carries a machine's entry to its new name (and refuses while the config's `timeout_reference` names the old one); `forget-machine` drops it.
- **Fixed at placement.** When a shard is placed on a machine, its effective timeout there (the declared one under the ceiling, times the factor and the stretch of a CPU limit that binds) and its checkout preparation's limit are fixed and recorded on the attempt (`attempt_timeout`); `queue show` prints `timeout 900 s x1.47 = 1323 s on adagio` under the shard when it was scaled or the attempt timed out (nothing otherwise), and a timeout's kill names both numbers, in the attempt's log (`dasteam timeout: killed after 1323 s: timeout 900 s x1.47 = 1323 s on adagio`), in `queue show` (`timed out: ...`) and in the `end` event (`timeout`). The scheduler's remaining-time arithmetic takes the effective timeout; the predictor is not changed.
- **A change is news.** A minimum that moves by more than 15% raises one `machine_speed_changed` alert (a slower measurement does not move it), which resolves itself after 30 minutes ([monitor.md](monitor.md)).

Not scaled: the wait in the queue (the monitor's SLA alerts), the capability probes and service checks, the monitor's alert for a shard that uses no CPU (an alert, not a limit), and the kill and lost-worker graces. Scaling for load is not part of the factor: contention is the scheduler's and the predictor's business.

## A build's timeout

A build that must do its work can need far longer than the timeout its submitter saw it finish in where its outputs were there. So the queue raises a build's declared timeout, never lowers it: the timeout is the larger of the declared one and twice the 90th percentile of the wall time of its last 20 runs that did work (more than 10 CPU seconds), under `max_shard_s`; then the machine's factor applies as to any timeout. The percentile is the larger of the command's and its family's, each of 3 or more runs. A run ended by its timeout counts with the time it had, a lower bound. It holds for every build, also one expected to find its outputs there ([prediction.md](prediction.md#two-estimates-for-a-build)): a wrong expectation must not kill a real build. `queue show` names the limit and why: `timeout 1000 s (declared 300 s, raised for the p90 500 s of 20 builds that did work) x1.60 = 1600 s on adagio`. A shard that is no build keeps its declared timeout.

## Build outcome

A shard can report what happened by writing `$QUEUE_OUT/outcome.json` as
`{"version": 1, "work_done": false}` when every requested target was already up to date.
Compiling, linking, or restoring a cache counts as work (`true`). The runner clears an old
outcome before each attempt. Missing, malformed, or unknown-version files and unsuccessful or
memory-killed runs count as work; invalid files are noted in the shard log. This report never
changes the exit code or dependencies.

A tagged build can add `build_mode` to the same version-1 report.
Report `full` only with evidence the build started without reusable target artifacts. Report
`incremental` only when the build reused prior artifacts and did work. Both require
`work_done: true`. Use `unknown` or omit the mode when the evidence is unavailable.
Compilation time and cache hits alone do not establish the mode. An inconsistent report is
treated as unknown.

Any shard can add `quantities`, the work it measured: an object of at most 32 printable names
of 1 to 64 bytes (the project's, such as `modules_built` or `cases_run`) with finite nonnegative
numbers. The receipt and the attempt's `end` event (and its series line) carry it as `work`, for
every attempt that left it, failed and timed-out ones too; the core checks its shape and reads no
name. A count only the producer has belongs there: a successful link or cache restore can do work
and build zero modules. For a timeout to show the work done before it, write the file as the work
goes (to a temporary file, then rename). No file, no `quantities` or an invalid object give no
`work` key, never zero; an invalid object is dropped, noted in the shard log, and the rest of the
report stays. `work_done` is optional (absent means unknown). The older `built_modules` is still
read, as `quantities.modules_built`, with its rule that it be zero when `work_done` is false.

A successful reported no-op enters no memory history or spread; it still counts toward CPU and
duration history. `memory_predictor = "history"` takes memory estimates from that history alone,
leaving the model's CPU and duration predictions in place when `predictor = "model"`.

## Submit-time checks

Submission checks what the skill asks for:

- An argv of more than 8 words nearly all one character long (a string split into characters) is refused.
- A declared `long` is dropped, with a note, when the command's history median is under 30 % of `long_step_s`.
- A note names another active job whose shard writes an ancestor, descendant or the same path as a new shard (they never run together).
- A submitter's third job of the same command family within 10 minutes is told to submit independent runs as one manifest.
- Shards without `profile` whose command has fewer than 3 runs while its family has 20 or more under 5 or more commands get one note per job.
- A finished job's result adds at most three hints: cores used under half or over twice the declaration, shards over `long_step_s` without `long`, a successful single shard under 10 s.
- Project rules (`[[submit.rule]]`: `match`/`unless` regexes over the command, `label` over the job label) refuse (overridable with a stored `--allow "<reason>"`), warn, or set the default class. Two optional conditions select by direct or transitive `after` ancestry. `no_build_ancestry = true` selects only non-build shards with no build ancestor; `no_build_ancestry_any_kind = true` makes the same ancestry test, also for a build shard: it ignores the candidate shard's own kind and selects any build or task shard with no build ancestor. Both apply to bare commands, manifests and recipes, and an unrelated build in the job changes nothing. `require_env = { KEY = "value" }` selects only shards that do not set those variables, in their environment or as leading `KEY=value` words of a command string.

For example, the first rule selects only task checks, while the second also selects a build-kind inspection without a build predecessor:

```toml
[[submit.rule]]
match = '^check '
no_build_ancestry = true
action = "refuse"
message = "the check needs its producer in the same job"

[[submit.rule]]
match = '^inspect '
no_build_ancestry_any_kind = true
action = "refuse"
message = "the inspection needs its producer in the same job"
```


## Priorities, approval and exclusive shards

There are three classes, `high`, `medium` and `low`, shared by fair share with weights 6:3:1. A class acts in two places:

- **When a shard starts.** Ready shards of approved `high` jobs are taken before `medium` and `low` ones of any team, whatever their team has used; fair share orders the `high` ones among themselves, and the `medium` and `low` ones among themselves ([scheduling.md](scheduling.md#the-scheduler), stage 3). They still need room: nothing running is stopped for them.
- **How much CPU it gets on a busy machine.** With cgroup v2, a shard's `cpu.weight` is 100 per core it was admitted with (at least one), times its class's weight over `medium`'s: with 6:3:1, twice that for `high` and a third for `low`. So of three one-core shards that compete, one of each class, `high` gets 60%, `medium` 30% and `low` 10%; a machine with idle cores holds none of them back. Shards also run at nice 5, 12 and 19, but nice orders processes only within one cgroup, so between shards it counts only on machines without cgroup containment (macOS, or Linux without the delegated cgroup).

- **High priority** needs `--reason` and an architect of the job's team. While approval is pending, or after a denial (which does not cancel the job), the job is scheduled as `medium`; `queue list` shows `high?`. It never waits for the decision. If a job ends while its approval is still pending, the request lapses (`approval = lapsed`), `queue show` reports it as lapsed in the class it ran in, and one passive (`fyi`) follow-up is appended to the request thread.
- **Exclusive shards** (`pools = { exclusive = 1 }`, for quiet benchmarks) run alone on a machine whose config allows them (`[machine] exclusive = true`, [workers.md](workers.md#what-a-worker-is)), the coordinator's as any other; a machine that does not say so takes none (`no-exclusive`). They need `--exclusive "<reason>"` and an architect: the job is queued with approval pending, its architects are mailed, and its exclusive shards wait until `queue approve` (`queue deny` cancels the job). An architect's own job is approved at submission; a team without an architect cannot submit one.
- Once approved, a waiting exclusive shard **drains** its machine: nothing of its priority or lower starts there until the machine is empty. A strictly higher priority still starts. While it runs, it blocks new starts only on its own host.
- `queue prio <job> high|medium|low` moves a queued or running job to another class (its submitter, its parent for a sub-agent, or a manager or architect of its team). Shards not started are planned in the new class from the next tick; running shards keep their CPU share and nice level; a raise to `high` takes the approval path above. Each change is recorded in the manifest (`queue show`) and the event log.
- `queue cancel <job>[/<shard>]` requires the same submitter, parent, manager or architect as a priority change. The cancellation-request event records both the job's submitter and the actor who requested it.
- `queue hold --reason R` stops admission for the whole queue until `queue resume`. Only a manager or architect of any team may place or clear a hold, because it stops every team's work and needs the owner's approval. Both commands record the resolved actor; the hold metadata and `queue list` show who held and why, and the resume event records who had held it.

## `after`: builds a shard needs

Every shard that is not a build states `after`: the build shards of its own job it needs, or `after = []` when it needs none. A manifest with a shard that states no `after` is refused at submit (and by `queue validate` and `queue graph`), naming the shard and its job. A single command states it with `--no-writes --after none`.

There is no sharing of builds between jobs: a job that needs a build names one of its own, which Lake makes a no-op or a cache hit when the tree is already built. This keeps a job self-contained, so it can run whole on one machine (below).

## `requires`: capabilities of a machine

A shard that needs installed software only some machines have states `requires` (`"requires": ["torch"]`, or `["torch", "node"]` for more than one; single command: `--requires torch`, repeated for each name). The names are defined once, in the dispatcher's `config.toml`, each with a probe command:

```toml
[capabilities]
torch = "python3 -c 'import torch'"   # exit 0: present
node = "node --version"
```

A test that skips when its software is missing passes on a machine without it, so a shard that runs it states the name too: otherwise it may land on such a machine and the test does not run.

Each machine runs the probes at its start (the dispatcher for its own host; each worker the dispatcher's probes, which it receives with its commands), each under a 60 s timeout on a thread of its own, and publishes the set it has (`queue workers`, the dashboard). A machine that has not finished probing has none. A shard is placed only on a machine that has every name it requires; while no online machine has them it waits (`queue show`: `needs torch: no online host has it`, glyph `⚙`). A name the config does not define is refused at submit; `queue run` and `queue graph` pass the defined names to `[generators]` in `QUEUE_CAPABILITIES` (comma-separated, sorted; empty when none are defined) so a generator can omit names an installation does not define. An ordinary manifest never names a machine ([`pin`](#pin-one-machine-for-a-trial-a-diagnosis-or-a-stopgap) is for a trial, a diagnosis or a manager's stopgap).

The store rechecks each requirement against the dispatcher's published names when it inserts a job. An empty published map admits only jobs without requirements. Before the first publication the CLI knows no names, while direct store submissions can still initialize a queue with jobs.

When withdrawing a name, check active jobs for that requirement immediately before and after publication. Jobs committed under the previous map keep their requirements and can wait indefinitely. If any still need the name, restore its probe until those jobs finish.

## `pin`: one machine, for a trial, a diagnosis or a stopgap

A trial (a test of the queue itself: placement, a worker's behaviour), a diagnosis of one machine, or a manager's stopgap may need a job on one named machine. Only those name a machine; a pin is never a way to get a faster machine, as placement is the queue's. The reason says which of the three it is. The job states it at the top of its manifest, `"pin": "<host>"` with `"pin_reason": "<why>"` (single command, or over a manifest's: `--pin HOST --pin-reason WHY`). Every shard of the job is placed only on that machine: the pin is a machine filter in the same place as `requires` (a machine that is not the pinned one is not eligible), so the pinned machine is chosen even where another would finish sooner, and the shard still meets that machine's own rules (its capabilities, its checkouts).

When a shard of a pinned job has waited 10 minutes for cores or memory on the pinned machine while another machine that could run it had room for it in every tick of those minutes, the dispatcher mails the submitter and their managers, once per job (event `pin_cost`): the pin, its reason, the wait, and the machine with room. The room is checked for the job's longest-ready waiting shard. Nothing is unpinned by itself; `queue unpin <job>` takes the pin off a queued or running job (the same people as `queue prio`; event `pin_removed`).

- **The reason is required**: a pin without `pin_reason` (or with an empty one), and a reason without a pin, are refused at submit.
- **Only a team in `pin_teams` may pin**: `[queues.<q>] pin_teams = ["<team>", ...]` names the teams whose jobs may pin (by default none). The coordinator’s config decides this, including for remote submissions. The team is the job's (`--team`, else the submitter's), and a pin from any other is refused at submit (`pin refused: team 'X' is not in this queue's pin_teams`). A job without a pin is unaffected.
- **The machine must be the queue's**: a registered worker, online or not (`queue workers`); any other name is refused at submit, naming the machines.
- **An offline machine makes the job wait**, as a shard whose capabilities no online machine has does (`queue show`: `pinned to m2: it is not online`, glyph `⚙`); when the pinned machine is online but may not run a shard whatever the load, the shard waits with that machine's reason (`pinned to mac2, which may not run it: it lacks torch`).
- **Recorded on the job and shown**: the manifest keeps `pin` (`{"host", "reason"}`); `queue show` and `queue list` print `pinned to <host> by <who>: <reason>` under the job, `queue load` one such line per queued or running pinned job, from the dispatcher's last tick (`--json`: `tick.pinned`, `[{job, who, host, reason}]`; a dispatcher that has not ticked since the submit shows the pin one tick late), the dashboard marks the job 📌`<host>` beside its submitter, with the line in its card; every start event of the job carries `pin`.
- **The team's managers are told**: at submit the queue sends the managers of the job's team one passive mail (kind `queue-pin`, priority fyi: it wakes no one) per job, from `queue.<q>`: who pinned which job to which machine, and why. A job without a team (a submitter in none), or whose team has no manager, sends none, and the submit's note says so.

## Writes and results back

In a job with a commit and builds, a task that declares writes (its `outputs`) runs in a checkout on any machine, like the rest of its job, and its declared writes come back to the submitter's workspace as a patch; writers of different jobs do not share a tree, so they do not wait for each other.

- **The result** of a writer W is one commit `R` on the job's bare repository, `refs/queue/results/<job>/<shard>.<attempt>`. Its parent is W's base: the job's commit overlaid, in `after` order, with the results of the writers W runs after (the job's commit itself when there are none), so that two writers of one path, which run in order, both apply. Its tree is the base with W's declared paths taken from the tree W ran in: new, changed and deleted files, as blobs (binary-safe), with git's modes (regular, executable, symbolic link; not other modes, owners or empty directories). Its commits have fixed names and dates, so equal inputs give equal commit ids. It is made after the command exits, whatever its exit code, through a temporary index (the tree's own copied only as git's stat cache) and a temporary object directory, and pushed to the git server; the size limits of submit (`submit_untracked_max_mib`, `submit_untracked_total_mib`) apply to its files. A result that cannot be made or returned fails the attempt with exit 74 (`EX_IOERR`) and the reason in its log; the shard is not run again (a push that fails in transport, the connection or the network, is tried three times in all; a rejected ref, a denied access or an object error fails at once).
- **Only a done writer's result is applied.** A writer whose final attempt failed or was cancelled leaves its result kept, with the reason (`kept: the shard failed`), for `queue apply`; an attempt that is run again (preempted, its tree unusable) has its result dropped (its ref goes at the sweep), and the next attempt starts from its base again.
- **Ignored files.** A file under a declared path that the checkout's ignore rules exclude (other than the job's build outputs) is not in the result (no `add -f`: its base is not in the job's commit); its count and first names are reported as `N not returned (ignored)` on the writer's row, in its log, in `queue status` and in the result mail.
- **The apply.** When W is done, the dispatcher claims its result and adds the row `W#apply@<host>` on the machine that holds the job's workspace, the one it was submitted on (submit records its name, `[machine] name`, as `source.machine`): the worker that publishes that machine (an instance row of the job, which does not wait for a free core ([scheduling.md](scheduling.md#cpu-budget)), with W's writes as its writes, so it never runs beside a writer of the same paths of its job there; a worker fetches the result from its own machine's git server, as `queue apply` does). It is the one row that runs in the submitter's workspace, not in a checkout: its `tree` is `home`, every other row's `host`. Apply rows of two jobs run at once; when their results touch the same file, the check below applies one and keeps the other with the clash. No path of the workspace is assumed visible anywhere else. When no worker of that machine is online, the result is **kept** for `queue apply` there (`kept: no worker of machine M is online`). It first refuses a result that is not W's as its job's manifest declares it (another job's or shard's, or a file outside W's declared paths), touching nothing. It checks every file of the patch: a parent component in the workspace that is no directory (a symbolic link, a file) is a clash even with `--force`, and no write or delete goes through one (each parent is opened without following a link); the workspace's file must be as in the base (absent for a new file; else the same type, executable bit and content, hashed with the checkout's filters), or already as in the result (a second job that wrote the same baseline is no clash). Then it writes all of them, or, when one clashes, none: the result is **kept**, with the clashing files. The write is all or nothing too: each new file is first written beside its target under a temporary name (from a checkout of the result outside the workspace: git's modes, links and filters), then the targets are renamed aside and the new files linked into place (a hard link, which fails where a file appeared; a file system that refuses hard links fails the apply), and only then the targets aside (the deleted files among them) are removed, with the directories below a declared path left empty; a failure on the way puts everything back and is reported, and a target the user changed, created or removed since the check (its `lstat` differs) puts everything back too and keeps the result with that file as the clash. The apply is a function of the workspace, the result commit and the bare repository alone, and writes no index, `HEAD`, stash or object of the submitter's. A job ends once its apply rows have ended. An apply row that ends without an outcome (cancelled with its job) leaves the result kept.
- **The submitter is told**: `queue status`, `queue show` and the result mail say per writer `applied N files`, `kept: clash in a, b (queue apply <job> --shard W)`, or why the writes did not come back; events `writes_result`, `writes_applied`, `writes_kept`.
- **`queue apply <job> [--shard W]... [--force] [--diff]`** applies each kept result (by default every one not applied) on the submitter's machine with the same check, fetched from the git server at that machine's `[machine] remote` into a temporary repository that borrows the workspace's objects (the workspace's object store is not written, and nothing of the server's directory need be visible there), and records the outcome on the writer's row; it and the apply row each claim the result first (one transaction), and an outcome is recorded only by the claim's holder, so a `queue apply` while the apply row holds it is refused and a late outcome of the row does not overwrite one of `queue apply`; `--force` writes the clashing files too and names each one whose edits it overwrote (a directory where the result has a file stays a clash); `--diff` prints the result as `git diff --binary`, for `git apply --3way` by hand. A result's ref goes at the hourly sweep once its job has ended and every result of it is applied; a kept one stays 14 days after the job ended (`results.RESULT_TTL_S`), then `queue apply` says it expired.
- **A shard after a writer** sees its writes wherever it runs. In a checkout, before it starts, the results of the writers it runs after that the checkout does not hold yet are fetched and applied to it (index and working tree under each writer's paths), the same on a fresh and a reused checkout; a writer's own declared paths are first restored to the checkout's index, so a retried attempt does not see the partial writes of the one before. A worker without checkouts takes no writer and no shard after one (`no-checkouts`).
- **The job's writes, once.** What every run of a job must know of the whole job's writes (`job_paths`, `build_paths`) stands once per job in the worker's command (`job_writes`), not in each run: a job of 700 writers has 280 KB of it. A worker that does not say it takes them so gets them in each run.
- **Undeclared writes.** After every shard in a checkout, what changed in it outside the job's declared writes (a tracked file changed, an untracked file not ignored) is reported on the shard's row and in its log, once per checkout lease, naming the shards that ran there beside it (a shared checkout cannot tell which of two wrote it). It is never in a result, so never applied.
- **Not yet**: results per repository. Submit refuses a writer that declares a write in a second repository, or outside all of the job's repositories (a results directory), naming what to change.

## Results by mail

A job's result is mailed to its submitter (when that is a joined member not blocking on `--wait`), or to `--notify <agent>`. `--no-notify` and `--on-fail-only` limit it. A failure is mailed at once. A success, by default, waits while the submitter has other jobs in the queue, and all held successes come in one mail when the last ends or the oldest is 60 seconds old; `--notify` or `--each-result` mails each result at once. Held results survive a dispatcher restart.

The submitter is, in precedence order: `--who`, `QUEUE_WHO`, the active registered CLI session, then `DASTEAM_AS`. Claude root and sub-agent shells share their session id and child-session marker, so the queue cannot infer which one is calling. A root with active registered sub-agents must therefore pass `--who` (its own name) or prefix the command with `QUEUE_WHO=NAME`, just as a sub-agent must name itself; an unscoped acting command is refused even with only one child, never credited to that child. In Claude Code an `export QUEUE_WHO=...` does not reach the next command, since shell state does not persist between tool calls: name yourself on each command. The identity is resolved only where it is used, by `run`, `submit`, `cancel`, `hold`, `resume`, `prio`, `approve`, `deny` and `wait` (whose default `--slice` depends on whether the waiter is a sub-agent; an explicit `--slice` needs no identity), each of which takes `--who`. Read-only commands (`list`, `show`, `status`, `workers`, `load`, `graph`, `validate`, `history`, ...) resolve none and are never refused; `list --who` is a filter by submitter. The recorded submitter owns the job and receives its room and approval-decision mail and, by default, its results. Inherited `DASTEAM_AS` does not override a registered session. An explicit `--notify` changes only the result recipient, not the submitter.

## Logs and run data

All in `$DASTEAM_HOME/logs` unless noted:

| File | What |
|---|---|
| `queue-<name>.jsonl` | Event log: `tick`, `start`, `end`, `wait`, `host_waits`, `preempt`, `cancel`, `lost`, `kill`, `window`, `busy`, `room`, `prio`, `limits_restored`, [the life of a job](#the-life-of-a-job-in-the-log), ... (rotated at 64 MiB) |
| `queue-<name>-series.jsonl` | Each run's memory and CPU per time slot, for modeling (rotated at 256 MiB) |
| `queue-<name>-outcomes.jsonl` | The model's and the default's predictions beside each outcome ([prediction.md](prediction.md#the-outcome-log-and-calibration)) |
| `archive/` | Rotated logs, compressed, oldest removed past `log_archive_gib` (2) |
| `$DASTEAM_HOME/queue-<name>-runs.bin` | Run-data file: per command its 16 newest runs with their series and the runs that overlapped them (`queue run-data show\|rebuild`) |

Each tick also publishes a summary to the store (`last_tick`): per machine the running shards, measured CPU and budget, memory, and delivered work (standard shard-seconds credited per running shard, summed over 5-minute windows), and the queued and running [pinned](#pin-one-machine-for-a-trial-a-diagnosis-or-a-stopgap) jobs (`pinned`), which `queue load` shows.

### Logs and out files

Each attempt runs on a worker, which writes its log and gives the command a directory of its own, `$QUEUE_OUT`, on its own disk. At the receipt the worker delivers both to the coordinator: the log as the attempt's file `log`, each regular file under `$QUEUE_OUT` as `out/<path>` (the store's `attempt_files`; a worker on another machine sends them to the daemon, `PUT /blob`). That copy is what `queue show` (the error lines and the tail of a shard's last attempt), `queue out JOB SHARD [NAME]` (an attempt's out files: their list, or one file's bytes) and result mails read. No directory is shared between machines. The receipt keeps its log tail for the live views.

Limits (`[queues.<q>]`), the coordinator's own: a file is at most `attempt_file_cap_mib` (64) and all files of a job together at most `attempt_job_cap_mib` (1024). The daemon refuses an upload over the file cap (413) before it reads it, and the store keeps no file that would take its job over the job cap; a client sends no cap. The worker cuts a log over the file cap to its head and tail, with a line between them saying how much is not kept, before it sends it, and sends no out file over it. Each file not kept as it is gets a note in the receipt (`delivered`) and an `attempt_files` event; nothing is cut silently.

The files are files on the coordinator, beside the artifacts (`<artifacts>/../attempts/<job>/<shard>/<attempt>/<name>`, written under a temporary name and renamed); the store keeps each one's name, size, sha256, note and path, not its bytes. They go with the job's history: the hourly sweep of the git server (the one that deletes a job's refs) removes the files of jobs that ended more than `attempt_keep_days` (7) ago (`attempt_files_swept` event).

### Host CPU in the tick event

The `tick` event records `duration_ms`, the monotonic elapsed time from entering the dispatcher tick through publishing its summary to the store. The `phase_ms` object splits that same interval into milliseconds spent in `inputs`, `reconcile`, `memory_pressure`, `plan_and_start`, `publish` and `summaries`.

`phase_cpu_ms` gives, for the same phases, the CPU milliseconds of the thread the tick runs in (the whole tick runs in one). What a phase's `phase_ms` has above it, the tick spent waiting: for a core on a busy machine, for the interpreter's lock while another thread of the dispatcher held it, for the disk or the store. The CPU time of the dispatcher's other threads is not in it. `fn_ms` gives the time of the plan's longest functions, all within `plan_and_start`: `_Placement.run` (each ready shard's host), `_aged_hold` and `_fair_share`, each as `[elapsed ms, thread CPU ms, calls]` summed over the tick; a function the plan did not reach (no shard is ready) is absent. `placed_touched` is the number of ready shards the placement pass placed (a row bound to a machine, such as a build asked for there, counts too), `placed_left` the number it left where an earlier plan had placed them ([scheduling.md](scheduling.md#what-a-plan-places-anew)), `ready_missing` how many of the ready times it computed (one per shard and machine) had a build missing there, `placed_unknown` how many waiting shards the plan had no placement of (0 unless the planner has a fault; the next plan places them), and `placed_started` the number the plan started; all five are absent when it placed none. `est` counts the estimates asked: `rolls` made and their `ms`, and `memo_hits`, the kept ones, of which `reread` were read against the history again because a run was recorded or scored since. All are for the log only: no decision reads them.

In a tick of more than 1 s (`duration_ms`), `fn_ms` also has the parts of `plan_and_start`, in the same form. Each has the time of all that runs within it, so a part inside another counts in both:

| Where | Parts |
|---|---|
| Before the plan | `probes`, `worker_views`, `read_jobs` (the active jobs from the store), `shared_builds`, `estimator` (its preparation for the tick), `fetch_sources` |
| The plan, beside the three functions | `candidates`, `admission`, `drop_too_large`, `placement_facts`, `host_waits` (the log's summary) |
| Within `_Placement.run` | `ready_times` (when the builds a shard needs are on a host), `memory_walk` (making and extending the memory over a host's predicted ends), `core_sums` (summing its free cores again), `memory_search` (a shard's first end with room), `tail` (shards simulated from the tail of a host, one call each; the parts above run within it, and it may run within `ready_times`), `tail_left` (no time: its calls are the shards left unsimulated) |
| After the plan | `starts`, `asks`, `withdrawals`, `failures` (of builds and of shards too large), `rolls_left` (the model's rolls due of the shards the plan left where they were) |
| Within any of them | `estimates` (one call per shard and host asked, the memo's hits included), `events` (records appended to the event log) |

Each entry of the `tick` event's `workers` gives that worker's host CPU as the worker measured it: `busy_cores` (the host's busy cores, the queue's included), `queue_busy` (the queue's own, shards that ended in the interval and the managed services included), `services_busy` (the managed services' part of `queue_busy`, off the CPU budget), `outside_busy` (beside the queue, less what cgroups give the agents first: the `outside_busy` of the CPU budget), `outside_smooth` (only while the worker offers its cores by `dynamic_cores`: the smoothed load outside the queue, the agents included, that its `cpu_budget` is less by) and `cpu_throttled_cores`; a key is absent when the worker does not report it.

### Attempt times

The event that consumes an attempt's receipt (`end`; `kill`, `preempt` and `tree_unusable` where one does) logs `times`, the epoch seconds of each step from the worker's receipt of a run command to the dispatcher's receipt of its result, so startup, execution and result handoff can be split. Readers ignore keys they do not know.

| Key | When | Clock |
|---|---|---|
| `dispatcher_publish_at` | The dispatcher had written the command with this attempt for its worker (absent after a dispatcher restart meanwhile) | the dispatcher's |
| `worker_received_at` | A remote worker read the declarative command containing this attempt | the worker's |
| `worker_launch_at` | The worker prepared its runner token, immediately before spawning the runner | the worker's |
| `runner_start_at` | The runner started, before spawning its gated child | the shard's host |
| `exec_at` | The gated child reached the command's `exec`, after tree preparation | the shard's host |
| `exit_at` | The runner saw the command exit (it polls every 0.25 s), or a timeout's kill ended it. Its final reap (`kill_unit`, up to `reap_grace_s`) starts here; it has no time of its own | the shard's host |
| `reap_end_at` | The runner's final reap and the unit's cleanup ended | the shard's host |
| `receipt_at` | The runner had the command's receipt; the return of its writes starts here | the shard's host |
| `writes_back_at` | The return of its writes ended (absent: a shard without a commit, or whose checkout was unusable) | the shard's host |
| `worker_read_at` | A worker read the receipt; its own reap of the unit follows | the worker's |
| `worker_publish_at` | The worker's first state write that carried it (taken just before that write) | the worker's |
| `dispatcher_at` | The dispatcher's tick took the receipt (the event's `t` is the tick's start) | the dispatcher's |

A receipt the worker made itself (a shard killed at its memory cap, a start that failed) has only the phase keys it reached. The `times` of an attempt come from different machines' clocks: compare only differences taken on one machine, or state the skew.

### The life of a job in the log

From its submission to the reading of its result, each step of a job is an event or a field of one. All fields are in the docstring of `queue/eventlog.py`.

| Step | Where in the log |
|---|---|
| Submission: manifest, commit, job stored | `submitted`: `submit` (`at`, `compile_s`, `commit_s`, `recipe`), `t` |
| A second repository not held to its pin | `unpinned`: `repository`, `pin`, `commit`, `reason` |
| Refused by a busy queue; room mail | `refused`; `room_mailed` |
| Approval | `submitted` with `approval` `pending`; `approval` |
| A shard is ready and waits | `start`: `ready_at`, for a build on a second host also `asked_at`; `wait`: `host`, and for `only:<host>` `hosts`, why each host may not run it |
| Another job's build outputs become usable | `build_usable` |
| Start, run, result handoff | `start`; `end` and its `times` (above) |
| Checkout | `tree_preparation`: `duration_s`, of it `lock_s` (waits for locks), `fetch_s`, `switch_s` |
| A build's own steps | `end`: `work`, what its recipe measured (`quantities` in `outcome.json`) |
| Writes applied in the workspace | `writes_applied`: `fetch_s`, `write_s` |
| A planned start refused, its builds not done on that host | `start_refused`: `host`, `builds` |
| A shard that never starts | `skipped`, `host_build_failed`, `too_large` |
| End, result mail, its reading | `job_end`; `result_held`, `result_mailed`; `result_read` |

The store writes `submitted`, `unpinned`, `refused`, `approval` and `result_read`; `submit` is by the submitter's clock.

### CPU counters in the end event

The runner reads the unit's cgroup when the command has ended, before its reap, and its receipt and `end` event carry what the kernel recorded there, beside `cpu_s`. A key is absent where its file or line is (a POSIX unit, a kernel without PSI); nothing is printed.

| Key | Meaning | Source |
|---|---|---|
| `stall_us` | Microseconds some of the unit's tasks were runnable but not running | `cpu.pressure`, `some` `total` |
| `usage_us` | CPU microseconds the unit used | `cpu.stat` `usage_usec` |
| `nr_throttled` | Periods in which `cpu.max` throttled the unit | `cpu.stat` `nr_throttled` |
| `throttled_us` | Microseconds `cpu.max` throttled the unit | `cpu.stat` `throttled_usec` |
| `run_delay_us` | Only where there is no `stall_us`: microseconds the unit's threads were runnable but not running, summed over the threads and read once a second, so a lower bound; not comparable with `stall_us`, which counts a moment once however many threads wait | `/proc/<pid>/task/<tid>/schedstat` |
| `mem_stall_us` | Microseconds some of the unit's tasks were stalled on memory | `memory.pressure`, `some` `total` |
| `refault_pages` | File pages read again after their reclaim | `memory.stat` `workingset_refault_file` |
| `direct_scan_pages` | Pages the unit's own tasks scanned to reclaim memory | `memory.stat` `pgscan_direct` |
| `cap_cores` | The unit's own `cpu.max` in cores ([below](#a-cpu-limit-per-shard)); null: it had none, and the two throttle counters stay 0 | the unit as created |

### Files a Lake permission failure names

A failed command whose log has Lake's `permission denied (error code: 13)` followed by a `  file: <path>` line leaves the tree in a state that is gone once its checkout is cleaned. So the runner, on the machine of the tree, right after the command exits and before the receipt is delivered, looks at each such path (the distinct ones, at most 8) and at its directory with `lstat`, read-only, and no contents: it appends one line per path to the attempt's log,

```
dasteam: perm_denied <path> mode=0444 nlink=2 ino=123 uid=1000 mtime=1766700000 size=18 symlink=no; directory <dir> mode=0755 ...
```

(`absent` for a path that no longer exists; `unreadable (<reason>)` where `lstat` itself failed), and its receipt and the `end` event carry the same as `perm_denied`, a list of at most 8 objects: `path`, `mode` (octal permission bits), `nlink`, `ino`, `uid`, `mtime` (seconds), `size`, `symlink`, or `absent` or `error`, and `parent`, the same for the directory. Only a failed shard whose log has the error gets the field (about nine events in 25 hours); it is absent otherwise. A shard that failed this way beside another of its job is run again ([scheduling.md](scheduling.md#placement), "A build that collided with another").

## Queue settings

`config.toml`, per queue (`[queues.<name>]`; the defaults apply to `default` when there is no table):

| Key | Default | Meaning |
|---|---|---|
| `target_cpu` | 1.0 | Share of the host's cores the queue may use |
| `cpu_limit_cores` | none | Kernel CPU cap of all shards (`cpu.max`) |
| `shard_cpu_cap_factor` | 0 (off) | Kernel CPU cap of each shard by itself: its declared `cores` times this, at least 2 cores ([below](#a-cpu-limit-per-shard)) |
| `core_env` | none | Table of environment variable name to floor: the dispatcher sets each in every shard to its declared `cores` rounded up, at least the floor ([below](#thread-count-variables-from-the-declared-cores)) |
| `mem_limit_gib` | none | Kernel memory cap of all shards (cgroups) |
| `mem_reserve_gib` | 8 | Host memory kept free of new starts |
| `pressure_groups` | none | Extra room kept free on workers sharing a Mac ([below](#mac-memory-pressure)) |
| `mem_cgroup_reserve_gib` | 2 | Cushion below `mem_limit_gib` |
| `mem_kill_gib` | 4 | Host headroom below which a shard is evicted |
| `mem_pending_factor` | 1.0 | Weight of running shards' growth to their typical peak |
| `memory_predictor` | `model` | `history` uses history for memory while retaining model CPU and duration |
| `private_memory_admission` | false | Reserve a qualifying shard by the spread of its private peaks and charge mapped files once per checkout ([above](prediction.md#versioned-memory-measurements)) |
| `workload_identity` | false | Key the memory history of tagged shards by their workload, once it has 5 measured runs or from the first for `workload_identity_profiles` ([prediction.md](prediction.md#tagged-workload-identity)) |
| `mem_exceed_target` | 0.02 | Share of runs allowed past their reservation ([prediction.md](prediction.md#memory-reservation)) |
| `mem_doubt` | true | A command with few runs starts on a low reservation, and runs again on the cautious one when killed above it ([prediction.md](prediction.md#a-command-with-few-runs)) |
| `max_shard_mem_cap_gib`, `shard_cap_margin` | 30, 1.25 | Per-shard memory cap |
| `long_step_s`, `max_shard_s` | 300, 1800 | `long` threshold; hard per-shard ceiling |
| `tree_prepare_timeout_s` | 600 | Separate ceiling in seconds of a run's checkout preparation on a worker |
| `timeout_reference` | unset | The machine whose seconds the timeouts are written in; each machine scales them by its measured factor ([above](#timeouts-per-machine)); unset: factor 1 everywhere |
| `git_root` | unset | Directory of the git server's bare repositories on the coordinator, where the store creates a project's repository and names a job's commit; each machine reaches it at its own `[machine] remote` ([deployment.md](deployment.md#git-server-and-checkouts)) |
| `submit_untracked_max_mib` | 50 | Largest untracked file a job's commit takes; a larger one refuses the submit |
| `submit_untracked_total_mib` | 500 | Most the untracked, not ignored files together may total in a job's commit; more refuses the submit |
| `checkout_limit` | 4 | Ready checkouts a worker with a git server keeps, unless started with `--checkout-limit` |
| `max_starts_per_tick` | auto | Start pacing |
| `placement_touch_cap` | 64, and while there is room up to 4 per free core | How many waiting shards of one class a plan places anew ([scheduling.md](scheduling.md#what-a-plan-places-anew)). `placement_touch_cap = 1000000` turns the bound off: every plan places every waiting shard |
| `job_cap` | none | Running jobs at once |
| `max_preemptions`, `max_attempts` | 3, 3 | Re-queues of an idempotent shard after eviction; its attempts when its worker goes stale |
| `aging_s`, `aging_every`, `ramp_s` | 180, 10, 30 | Aging and CPU ramp |
| `class_weights`, `nice_by_prio` | 6:3:1, 5/12/19 | Per class; `class_weights` sets both the fair share and the CPU share of a running shard |
| `teams`, `pools` | `{}`, `{exclusive = 1}` | Fair-share weight per team (`teams.<topic>.weight`, 1); named pools |
| `busy_core_h`, `room_core_h` | 0 (off), half | Admission control (waiting core-hours) |
| `busy_shards`, `room_shards` | 2000, half (0: off) | Admission control (waiting shards) |
| `pin_teams` | `[]` (none) | Teams whose jobs may [pin](#pin-one-machine-for-a-trial-a-diagnosis-or-a-stopgap) a machine |
| `services` | `[]` | The machine's shared services (names, or `[queues.<q>.services.<name>]` tables), which its worker starts and keeps |
| `attempt_file_cap_mib`, `attempt_job_cap_mib`, `attempt_keep_days` | 64, 1024, 7 | [Logs and out files](#logs-and-out-files) a worker delivers: per file, per job; how long they are kept after their job ended |
| `archive_transfer`, `archive_cache_gib` | false, 20 | [Archive transfer](scheduling.md#archive-transfer) of build outputs between build servers; each server's cache cap |
| `delivered_window_s`, `log_archive_gib` | 300, 2 | Delivered-work window; log archive size |
| `predictor`, `train_*` | | [prediction.md](prediction.md#settings) |

The kernel's caps (`cpu_limit_cores`, `shard_cpu_cap_factor`, `mem_limit_gib`) are set where the shards run: each worker reads them from its own machine's `config.toml` at its start, so they are per machine.

Machine-wide: `[machine] name` (this machine's name, by default its short host name: where the results of a job submitted here are applied; its worker publishes it), `[machine] checkouts`, `cache_dirs` and `cache_cap` (its worker's data, [deployment.md](deployment.md)), `[capabilities]`, `[local]`, `[machine] remote` (the git server as this machine reaches it, [deployment.md](deployment.md#git-server-and-checkouts)). A key the code does not read is ignored and named at the dispatcher's start.

### Mac memory pressure

A native macOS worker can report pressure for workers inside a VM on the same Mac.
On the dispatcher, name the native reporter and list each affected worker with its own
reserve. Groups must be disjoint. Calibrate all values against observed memory use before
enabling this setting. These example numbers are illustrative.

```toml
[queues.default.pressure_groups.native]
compressor_gib = 10
swap_used_gib = 5
reserves_gib = { vm = 4, sibling = 1 }
```

Either threshold activates the reserves. Both signals must fall below 80% of their
thresholds to clear them. A missing, stale or invalid reading clears that group's
reserves immediately. Only new starts are restricted, including oversized starts
on idle workers. Running shards and physical capacity checks are unchanged.
Compare the worker's `avail_room_gib` with `pressure.effective_room_gib` in tick
events, alongside the reporter, signals and reserve.

### Thread-count variables from the declared cores

A build tool may start one process or thread per CPU of the host whatever a shard declares, and a shard declaring 4 cores then starts as many as a shard declaring 40. If the tool reads its count from an environment variable, give the variable's name and a floor in `core_env` of the queue: the dispatcher sets each listed name in every shard to the shard's declared `cores` rounded up, but at least the floor, as a decimal integer (floor 2: `cores` 4 gives `4`, a declared 2.5 gives `3`, `cores` 1 gives `2`). The floor is there because some tools stall with a single worker thread, so it keeps at least that many. A shard whose own `env` sets the name keeps its value. The names are `[A-Za-z_][A-Za-z0-9_]*` and a floor is an integer >= 1, else the config is refused. A list of names, `core_env = ["THREADS_VAR"]`, is shorthand for floor 1 each. The default is empty: nothing is set. The queue knows no tool: the deployment's `config.toml` names the variables it needs.

```toml
[queues.default]
core_env = { THREADS_VAR = 2 }   # each shard gets THREADS_VAR=<its declared cores, rounded up, at least 2>
```

It is read by the dispatcher, so `dasteam restart dispatcher` applies it to the shards dispatched from then on. Beside it, the default thread-pool variables ([scheduling.md](scheduling.md)) are set from the declared cores too.

### A CPU limit per shard

A shard sees every hardware thread of its machine, and a tool that sizes its thread pool by them draws far more than it declared; `cpu_limit_cores` then throttles all shards together. With `shard_cpu_cap_factor` set, each shard's cgroup has a `cpu.max` of its own: its declared `cores` times the factor, at least 2 cores. A shard above its cap is throttled alone, and `cpu_limit_cores` stays as the last guard. It is off by default, and set per machine, in the `config.toml` of the machine whose worker applies it:

```toml
[queues.default]
shard_cpu_cap_factor = 1.5   # a shard declaring 8 cores gets at most 12, one declaring 1 gets 2
```

`dasteam restart worker` there applies it to the shards started from then on; a running shard keeps the cap it started with. Removing the line and restarting the worker turns it off.

- **By the declaration.** The cap follows the declared `cores`, never the learned estimate a shard was admitted with. A shard cannot use idle cores above its cap, so one that declares too little runs longer. Archive `pack` and `fetch` shards are exempt: they declare one core for admission, and `archive_parts.workers()` already bounds their worker pool.
- **In the plan.** The worker publishes its factor (`shard_cpu_cap_factor` in its state, only where it can set the limit), and the scheduler plans the shard on that machine under the cap: a shard whose estimated cores are above it counts with the cap's cores and is predicted to run longer by estimate / cap (its CPU work stays the same). Admission, placement, the backfill and the waits read this one estimate. A worker that publishes no factor is planned as if it had none.
- **In the timeout.** The shard's timeout there is stretched by the same quotient, but at most 3 times (`CPU_STRETCH_MAX`; the predicted time has no such bound), so that a wrong estimate does not keep a hung shard running for long. The stretch is recorded as `cpu_stretch` in `attempt_timeout` and in the `start` event's `est`, and named by `queue show` and a kill: `timeout 900 s x1.61 x1.47 (CPU cap) = 2130.8 s on adagio`. It follows the estimate, so it is only as good as the cores the command was measured to use. A run its cap throttled in at least half of its 100 ms periods was given its cores, not measured to need them, and only raises that figure ([prediction.md](prediction.md)); a command that has only ever run under a cap is not known to want more.
- **What it shows.** Each receipt and `end` event carries `cap_cores` beside `nr_throttled` and `throttled_us` ([above](#cpu-counters-in-the-end-event)): a capped shard with much `throttled_us` wants more cores than it declares.
- **cgroup v2 only.** A worker with process groups (macOS, a host without the cgroup setup) ignores the key and says so once at its start.
