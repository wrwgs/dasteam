# The job queue (`queue`)

How work is described, admitted, placed, run and contained. The `queue` skill teaches agents the everyday use; `queue --help` and `queue <command> --help` list every flag. How the queue estimates what a shard needs is in [prediction.md](prediction.md); remote hosts are in [machines.md](machines.md).

## Contents

- [Jobs, shards and manifests](#jobs-shards-and-manifests)
- [Workload metadata](#workload-metadata)
- [Submit-time checks](#submit-time-checks)
- [Priorities, approval and exclusive shards](#priorities-approval-and-exclusive-shards)
- [`after`: builds a shard needs](#after-builds-a-shard-needs)
- [`requires`: capabilities of a host](#requires-capabilities-of-a-host)
- [`pin`: one host, for the queue's own tests](#pin-one-host-for-the-queues-own-tests)
- [The scheduler](#the-scheduler)
- [Placement](#placement)
- [Writes and results back](#writes-and-results-back)
- [Admission control](#admission-control)
- [CPU budget](#cpu-budget)
- [Memory protection and preemption](#memory-protection-and-preemption)
- [Containment](#containment)
- [Shared services and local servers](#shared-services-and-local-servers)
- [Results by mail](#results-by-mail)
- [Logs and run data](#logs-and-run-data)
- [Queue settings](#queue-settings)

## Jobs, shards and manifests

A **job** is a DAG of **shards**, each one command with its working directory, declared cores, expected seconds, the paths it writes and the shards it runs `after`. A job comes from one of two manifests:

1. **The project's `queue.toml`**, found by walking up from the working directory (or `--file`, `QUEUE_FILE`). It declares `[env]` (required, optional: the project's variables, [carried from the submitter](#jobs-shards-and-manifests); and variables stripped from the dispatcher), `[defaults]`, static `[nodes]`, `[generators]` that emit shards for `--param k=v`, named `[recipes]` (`queue run build --wait`), and `[[submit.rule]]` checks. Compiling a node or recipe pulls in its transitive `after` closure. Authoring reference: [skills/queue/references/queue-toml.md](../skills/queue/references/queue-toml.md).
2. **An ad-hoc job manifest** (JSON or TOML, a file or `-` for stdin): top-level `env` and `defaults` inherited by every shard, then the shards. `queue validate <file>` checks one and prints its plan; `queue graph` dry-runs a `queue.toml` target.

A single command needs no manifest: `queue submit [--cores N] --no-writes --after none -- <cmd>`.

**A shard's environment.** The project's variables, `[env]` `required` and `optional` of the `queue.toml` that governs the job (the one `queue run` compiles; for `queue submit`, `--file`, else the one found from the job's workspace), are the submitter's: at submit each shard records the submitter's value of each one its own `env` does not state, or, when the submitter has none (or an empty one), the name as absent (`unset_env`). The runner, the same code on every worker, gives the command its host's environment without the agent session, without the queue's per-shard variables and without the absent names, then the shard's `env`: a host's own value of a project variable never reaches a job, and everything else (`PATH`, `HOME`, toolchain homes, `DASTEAM_*`, `TZ`) is the host's. A variable no `queue.toml` declares, and every variable of a job whose workspace has no `queue.toml`, still comes from the host that runs the shard. A carried value that lies inside the job's workspace (such as `VEREX_ROOT`) is rewritten to the checkout the shard runs in on a worker (`mirror.rewrite_run_spec`), so it is the submitter's tree there too; a value outside it stays the submitter's path, unless it names a second repository of the job.

**Second repositories.** A `queue.toml` may name repositories the project reads beside its own, each by one of its `[env]` variables: `[repositories] lib = { env = "LIB_ROOT" }` (a name is a ref component; a variable `[env]` does not declare is refused at load). At submit, for each one whose variable the job carries, the checkout holding the variable's value becomes a commit of its own, taken as the workspace's is (tracked changes, untracked files not ignored, deletions; through a temporary index; the same untracked limits), pushed to its own project's repository on the git server and named `refs/queue/repos/<name>/<job>`, which the sweep deletes with the job's ref. The manifest records it under `source.repositories.<name>` (`env`, `project`, `commit`, `tree`, `root`). A dirty checkout so runs on a worker as it was at submit. On a worker, the job holds one more checkout per second repository in the same pool (a lease per job and repository, released with the job's), and the run has the repository's root mapped to it as the workspace's is: the variable and every path under it name that checkout. Submit refuses the job, with the reason, when a second repository's checkout cannot be taken, when one holds or lies in the workspace's or another's checkout, or when its shards name two values of its variable. A build may run and write in a second repository: on a worker its outputs stay in that repository's checkout, and an archive of them goes back to it on the fetching host ("Archive transfer"). Submit refuses a writer that is no build and writes in a second repository: results come back only into the job's own repository; its message says to declare such a shard a build if those are build outputs.

**Nothing but its repositories.** A shard (a build or a task) whose `cwd` or a declared write lies outside all of the job's repositories (its workspace's checkout and its second repositories', or its workspace when it has no commit) is refused at submit, which names the shard, the path and what to change. No host's checkouts hold such a path: a per-machine directory, such as a tool cache, is a variable of the machine's config instead, `[machine] env = { NAME = "<dir>" }`, which every shard the machine runs gets over its own value; a job reaches it through the variable, declares no write there, and runs on any host. Another repository the job reads or builds in is named in `queue.toml`'s `[repositories]` (above).

The store assigns the job id (`MMDD-HHMMSS-xxxx`, UTC) in the transaction that inserts the job, so two jobs submitted in the same second never share one. The job keeps its manifest as submitted, for audit, beside the normalized one the planner reads.

Shard fields beyond the basics: `timeout_s` (exit 124), `mem_gib` (lowers the memory estimate, never raises a measured one), `mem_cap_gib` (bounded by `max_shard_mem_cap_gib`), `idempotent` (may be re-queued after preemption), `always` (cleanup shards), `long` (with a reason, above `long_step_s`), `profile` (groups runs whose command lines differ per submission), named `pools`, `requires` and `inputs`.

Every shard command has a hard wall-clock ceiling, `max_shard_s` (1800 s): a shard whose expected time is above it is refused, a longer `timeout_s` is clamped to it, and the dispatcher kills a command there whatever it declares. Only the queue's configuration raises it. A checkout's preparation on a worker precedes the command and has its own `tree_prepare_timeout_s` limit; it does not consume the command timeout. The `tree_preparation` event records its duration, absolute `started_at` and `ended_at` on the worker's clock, regular-file count when known, and result. A preparation that exceeds either `tree_prepare_timeout_s` or `tree_max_files` (60,000 regular files by default) is reported as `tree_unusable` with the reason and the job falls back to its home tree. The file limit is checked during the walk before copying any file; older workers that cannot enforce it do not receive host-tree builds.

## Build outcome

A shard can report what happened by writing `$QUEUE_OUT/outcome.json` as
`{"version": 1, "work_done": false}` when every requested target was already up to date.
Compiling, linking, or restoring a cache counts as work (`true`). The runner clears an old
outcome before each attempt. Missing, malformed, or unknown-version files and unsuccessful or
memory-killed runs count as work; invalid files are noted in the shard log. This report never
changes the exit code or dependencies.

A tagged build can add `build_mode` and `built_modules` to the same version-1 report.
Report `full` only with evidence the build started without reusable target artifacts. Report
`incremental` only when the build reused prior artifacts and did work. Both require
`work_done: true`. Use `unknown` or omit the mode when the evidence is unavailable.
Compilation time and cache hits alone do not establish the mode. Record `built_modules`
only when the producer has a count. It must be a nonnegative integer, and it must be
zero if `work_done` is false. A successful link or cache restore can do work and compile
zero modules. An inconsistent report is treated as unknown.

With `exclude_noop_build_memory = true`, successful reported no-ops do not enter memory history
or spread. Runs recorded before the outcome field existed count as work, so filtering takes
full effect only after they leave the seven-day history window. They still contribute to CPU
and duration history. The existing trained model may
already reflect earlier no-ops; select `memory_predictor = "history"` for memory estimates based
entirely on the filtered history. This leaves model CPU and duration predictions in place when
`predictor = "model"`.

## Versioned memory measurements

Attempt receipts and run-data records carry `memory_v1`: the sampled private peak, raised
when possible by the largest child's maximum RSS minus the largest sampled per-process mapped
file size, and the largest sampled per-process mapped size. `source` identifies an adjusted
RSS measurement, a conservative RSS fallback, or a sampled-only result. The maximum RSS and the
maximum mapped sample may come from different processes, so their difference can understate the
private peak; the recorded value is never below the sampled private peak. Missing mapped data is
reported as null rather than zero; on platforms without that measurement the RSS fallback is
kept conservative. Rebuilding old series marks their sampled private maximum `sampled_only`.
Existing `peak_gib` and `anon_gib` retain their previous meaning. These fields do not change
admission unless `private_memory_admission` is on. Worker status also reports per-tree mapped
samples and the cgroup working set, so a replay can compare `file_mapped` with the charge.

With `private_memory_admission = true` (default false), a qualifying shard reserves the spread
of its private peaks and the queue charges mapped files once per checkout. The private typical
and the mapped expectation come from the same level only: the command's own runs when those
include an `rss_adjusted` mapped figure, otherwise its family when the family has one and at
least three non-censored private peaks, otherwise the global level: the median of the last
2,000 non-censored private peaks of all commands and the largest adjusted mapped figure among
the runs read, made again with the global private fit (every 200 runs recorded). The bound
is that typical under the same spread rule as the combined reservation: the command shrunk to its family, the family to the global
private fit, at the same exceedance target. A private peak cannot exceed the overall peak,
so the private reservation is the minimum of that spread and the combined reservation of
the same start. A run's score compares its private peak with the
private typical that level would have planned from earlier private peaks (the last twenty,
the same median, 0.25 GiB floor and rounding), not with the stored combined `typ_gib`. A run
with no such prior typical is not scored; the global level plans no scored typical, so a
command on it is bounded by the global private fit of the runs scored at their own or their
family's level. The order statistic applies only once the
command's own window defines one. The levels are ordered, exact > family > global: a
command takes the first that qualifies, whether or not it has a completed run of its own,
and a censored run floors its bound: one with a split at the private size that run recorded,
one without a split at the total size it reached (an upper bound on its private size). A level with no private
spread fit, or no level with an adjusted mapped figure, keeps today's combined reservation
and adds no tree charge. The charge key is the git checkout of `cwd`, or the
job's workspace when `cwd` is outside one (`checkout.charge_key`). A qualifying shard
with a charge key takes the private reservation and one tree charge on that key, either
kind of key. No charge key keeps the combined reservation and adds no tree charge. On a
worker, where a job runs in its own checkout, the job id prefixes the key. The checkout is the working tree the shard's `cwd` belongs to
(`checkout.checkout_root`), not the job's workspace. A `.git` directory or a
linked-worktree gitfile ends the walk. A verified submodule gitfile does not, so
the submodule belongs to its owner. A gitfile that cannot be verified stays its
own root.
`rss_conservative` rows and rows with no `memory_v1` stay out of the private series.
`sampled_only` private peaks enter the spread only once the history holds an adjusted
mapped figure, and a level still needs its own adjusted figure to qualify.
When the predictor is the model, cores and expected seconds stay the model's; its memory
numbers, which were fitted to combined peaks, are replaced for a qualifying shard that
has a charge key, and that reservation is capped by the model's combined bound. A shard
with no charge key keeps the model's memory and adds no tree charge.

Every start records `private_shadow` on its `start` event whether or not admission uses it:
`typical_gib`, `bound_gib`, `source`, `checkout` and `mapped_gib` of the private profile,
beside `actual_bound_gib` and `actual_src` of the reservation the start used. `bound_gib`
is that private spread capped by `actual_bound_gib`. The private typical is not capped.
`status` is `reserved` when the level qualifies and there is a charge key, and
`unavailable` otherwise. `checkout` records that key. A missing profile leaves the
private numbers null. No charge key leaves `checkout` null. A failure of the shadow is
`error` and does not stop the start. Admission stays on the combined reservation while
the flag is off. With the flag on, a qualifying shard with a charge key reserves the
capped private bound and is charged once on that key. The host commits the smaller of
two upper bounds of that same memory. Today's is the quadrature of each shard's
combined reservation, with no tree charge, because that reservation already contains
the shard's mapped files. Stage 2 is the quadrature of the private reservations plus
one charge per key. One helper computes both wherever the tree charge enters, so
stage 2 never commits more than today.

The charge for a key is its largest expected mapped size minus the largest size resident
in one of its shards, and at least zero. The key is the git checkout, or the job workspace
when `cwd` is outside one. That amount is linear and is not scaled by
`mem_pending_factor`, and it does not enter the quadrature of the private tails. The
commitment above takes it only on the stage-2 side. One
maximum per checkout is an assumption: shards of one tree that map disjoint libraries (a
`verex-move` package and a `verex-rust` package) can need more than that maximum. Two
checkouts that share files are both charged. A job running in a checkout on a worker is charged
on its own key, because it maps its own copy. The per-shard kill cap stays on the combined
peak (`mem_peak_gib` over `anon_gib`).

## Workload metadata

A shard in a job manifest, a static queue node, or a generator's output may declare a stable logical workload
alongside its history profile.

```json
{
  "profile": "smoke/fixtures/development-compiled",
  "workload": {
    "version": 1,
    "items": ["maps/insert", "maps/remove"],
    "categories": {"suite": "maps"},
    "quantities": {"case_count": 2}
  }
}
```

- Use integer version `1` and an ordered list of 1–128 logical item names. Repeated items
  are allowed and affect identity. Sort the list in the generator if execution order
  is immaterial. Use stable names that include semantic variants and survive checkout
  moves and input-list reordering.
- Profile, item and feature names and categorical values are printable strings of 1–256
  UTF-8 bytes without leading or trailing whitespace. Keep secrets and transient paths
  out of these strings because the queue logs them.
- `categories` and `quantities` are optional objects with up to 32 entries each. Quantities
  are finite nonnegative numbers. Recipe authors define the units and should use names
  such as `case_count` and `archive_bytes`. An absent quantity has a different meaning
  from zero. Input-file counts and bytes are measured separately from declared `inputs`.
- `key_workload` is `workload:v1:` followed by the SHA-256 digest of compact UTF-8 JSON
  `[profile, items]`. The normalized profile and the ordered item names determine the
  digest. The queue records both history keys, the workload digest and its original
  features with the attempt. Pair the event and series records by `job`, `shard` and
  `attempt`. The queue retains its existing admission and training behavior.

For a build, use producer-verified logical items such as `["lake", "VerexIR", "VerexSL"]`
and include meaningful build flags. Keep checkout paths, output directories, attempt IDs and
source revisions out of these items. Opaque wrappers can leave the workload untagged. Build
`categories` may include `build_tree` (`fresh`, `reused` or `unknown`) and `artifact_cache`
(`enabled`, `disabled` or `unknown`). Declare these only from conditions known at submit
time, and omit them if the conditions may change before the attempt starts. The queue's
`tree` placement (`home` or `host`) does not establish whether build artifacts can be reused.

To analyze collected builds, select tagged build start events with a `workload_model`
payload. That payload remains subject to the existing profile allowlist and collection
permit. Join the terminal event and any series line by `job`, `shard` and `attempt`.
The terminal records carry optional outcome details and `memory_v1` when measured.
Failed and preempted attempts carry no build outcome and can contribute censored
measurements. An unmatched start or missing peak remains unknown. The outcome fields
are recorded only after execution and are excluded from predictor inputs.

## Submit-time checks

`queue/checks.py` turns rules that prose in the skill did not enforce into checks at submission:

- An argv of more than 8 words nearly all one character long (a string split into characters) is refused.
- A declared `long` is dropped, with a note, when the command's history median is under 30 % of `long_step_s`.
- A note names another active job whose shard writes an ancestor, descendant or the same path as a new shard (they never run together).
- A submitter's third job of the same command family within 10 minutes is told to submit independent runs as one manifest.
- Shards without `profile` whose command has fewer than 3 runs while its family has 20 or more under 5 or more commands get one note per job.
- A finished job's result adds at most three hints: cores used under half or over twice the declaration, shards over `long_step_s` without `long`, a successful single shard under 10 s.
- Project rules (`[[submit.rule]]`: `match`/`unless` regexes over the command, `label` over the job label) refuse (overridable with a stored `--allow "<reason>"`), warn, or set the default class. Two optional conditions select by direct or transitive `after` ancestry. `no_build_ancestry = true` selects only non-build shards with no build ancestor; `no_build_ancestry_any_kind = true` makes the same ancestry test, also for a build shard: it ignores the candidate shard's own kind and selects any build or task shard with no build ancestor. Both apply to bare commands, manifests and recipes, and an unrelated build in the job changes nothing.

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

There are three classes, `high`, `medium` and `low`, shared by fair share with weights 6:3:1 and run at nice 5, 12 and 19.

- **High priority** needs `--reason` and an architect of the job's team. While approval is pending, or after a denial (which does not cancel the job), the job is scheduled as `medium`; `queue list` shows `high?`. It never waits for the decision.
- **Exclusive shards** (`pools = { exclusive = 1 }`, for quiet benchmarks) run alone on a host whose machine config allows them (`[machine] exclusive = true`, [machines.md](machines.md#remote-workers)), the coordinator's as any other; a host that does not say so takes none (`no-exclusive`). They need `--exclusive "<reason>"` and an architect: the job is queued with approval pending, its architects are mailed, and its exclusive shards wait until `queue approve` (`queue deny` cancels the job). An architect's own job is approved at submission; a team without an architect cannot submit one.
- Once approved, a waiting exclusive shard **drains** its host: nothing of its priority or lower starts there until the host is empty. A strictly higher priority still starts. While it runs, it blocks new starts only on its own host.
- `queue prio <job> high|medium|low` moves a queued or running job to another class (its submitter, or a manager or architect of its team). Shards not started are planned in the new class from the next tick; running shards keep their nice level; a raise to `high` takes the approval path above. Each change is recorded in the manifest (`queue show`) and the event log.
- `queue cancel <job>[/<shard>]` requires the same submitter, manager or architect as a priority change. The cancellation-request event records both the job's submitter and the actor who requested it.
- `queue hold --reason R` stops admission for the whole queue until `queue resume`. Only a manager or architect of any team may place or clear a hold, because it stops every team's work and needs the owner's approval. Both commands record the resolved actor; the hold metadata and `queue list` show who held and why, and the resume event records who had held it. The dashboard's owner-authorized paths are unchanged.

## `after`: builds a shard needs

Every shard that is not a build states `after`: the build shards of its own job it needs, or `after = []` when it needs none. A manifest with a shard that states no `after` is refused at submit (and by `queue validate` and `queue graph`), naming the shard and its job. A single command states it with `--no-writes --after none`.

There is no sharing of builds between jobs: a job that needs a build names one of its own, which Lake makes a no-op or a cache hit when the tree is already built. This keeps a job self-contained, so it can run whole on one host (below).

## `requires`: capabilities of a host

A shard that needs installed software only some hosts have states `requires` (`"requires": ["torch"]`, or `["torch", "node"]` for more than one; single command: `--requires torch`, repeated for each name). The names are defined once, in the dispatcher's `config.toml`, each with a probe command:

```toml
[capabilities]
torch = "python3 -c 'import torch'"   # exit 0: present
node = "node --version"
```

A test that skips when its software is missing passes on a host without it, so a shard that runs it states the name too: otherwise it may land on such a host and the test does not run.

Each host runs the probes at its start (the dispatcher for its own host; each worker the dispatcher's probes, which it receives with its commands), each under a 60 s timeout on a thread of its own, and publishes the set it has (`queue workers`, the dashboard). A host that has not finished probing has none. A shard is placed only on a host that has every name it requires; while no online host has them it waits (`queue show`: `needs torch: no online host has it`, glyph `⚙`). A name the config does not define is refused at submit. An ordinary manifest never names a host ([`pin`](#pin-one-host-for-the-queues-own-tests) is for the queue's own tests).

## `pin`: one host, for the queue's own tests

A test of the queue itself (dasteam's own tests: placement, a worker's behaviour) may need its job on one named host. Only those name a host; ordinary work never does, as placement is the queue's. The job states it at the top of its manifest, `"pin": "<host>"` with `"pin_reason": "<why>"` (single command, or over a manifest's: `--pin HOST --pin-reason WHY`). Every shard of the job is placed only on that host: the pin is a host filter in the same place as `requires` (a host that is not the pinned one is not eligible), so the pinned host is chosen even where another would finish sooner, and the shard still meets that host's own rules (its capabilities, its checkouts).

- **The reason is required**: a pin without `pin_reason` (or with an empty one), and a reason without a pin, are refused at submit.
- **Only a team in `pin_teams` may pin**: `[queues.<q>] pin_teams = ["<team>", ...]` names the teams whose jobs may pin (by default none). The team is the job's (`--team`, else the submitter's), and a pin from any other is refused at submit (`pin refused: team 'X' is not in this queue's pin_teams`). A job without a pin is unaffected.
- **The host must be the queue's**: a registered worker, online or not (`queue workers`); any other name is refused at submit, naming the hosts.
- **An offline host makes the job wait**, as a shard whose capabilities no online host has does (`queue show`: `pinned to m2: it is not online`, glyph `⚙`); when the pinned host is online but may not run a shard whatever the load, the shard waits with that host's reason (`pinned to mac2, which may not run it: it lacks torch`).
- **Recorded on the job**: the manifest keeps `pin` (`{"host", "reason"}`), `queue show` prints `pinned to <host>: <reason>`, and every start event of the job carries `pin`.

## The scheduler

The dispatcher (`queue serve`) is the queue's single scheduler and its only writer of queue state. It places shards and runs none: every shard runs on a worker (`queue worker`), the coordinator's machine's included ([machines.md](machines.md#remote-workers)). Each tick (every 5 s, and sooner when a shard ends) runs a pure plan in four stages:

1. **Job cap.** A higher class drains first at the job cap, which is off unless `job_cap` is set.
2. **Aging and backfill.** A shard that waited `aging_s` (180 s; `medium` after twice that, `low` never) holds room for itself against same-or-lower priorities, checked every `aging_every` (10) dispatches. Under a hold, a shard starts only by EASY backfill: it writes nothing the held shard writes in the same landing tree, and ends before the held shard's predicted start or leaves it its CPU, memory and pools.
3. **Fair share and admission.** Candidates are taken by hierarchical weighted fair share (team, then class 6:3:1, then member) over a 30-minute window, with a CPU overrun penalty after the ramp (`ramp_s`, 30 s). Each is admitted against the CPU budget and the memory room of its host ([prediction.md](prediction.md#admission)). Starts per tick are paced: a worker with a queue memory cgroup admits as many as its budgets allow, others four (`max_starts_per_tick` overrides; 0 removes pacing).
4. **Wait reasons.** Each ready shard that does not start records why (`shards.blocked_why`), shown as a glyph and words: `◔` CPU busy or throttled, `▤` memory short or reclaim, `✎` a write lock, `⊘` a pool, `⇠` room held for an older job, `⇡` a higher class waits, `◆` an exclusive job waits for its host to empty, `≡` the job cap, `⋯` start pacing, `?` an architect's approval, `↯` preempted, `⚙` a capability no online host has (or its pinned host is offline or may not run it), `⚒` its builds run on the host it was placed on (or, failing, a build it needs failed on every host that may run it: the shard fails).

Shards that write the same path, or an ancestor or descendant of it, never run together in one job's tree on one host (its checkout there, or its submitter's workspace for its apply rows). Writes of different jobs, or of one job on different hosts, are in different trees and never exclude each other; two writers of one job whose declared writes overlap are refused at submit unless `after` orders them.

The dispatcher keeps the history of finished runs from tick to tick and reads only the runs recorded since its last tick; it rebuilds from the whole 7-day window only when a row was deleted or changed, the table's last id went back, a run was recorded out of order, or the clock went back.

## Placement

Placement is the queue's; a manifest names no host (`remote`, `per_host` and `host_tree` are accepted and ignored, with one note; so is a job's `persistent_tree`, with its own: a project's `queue.toml` is versioned with it, and its old commits still run), except a [`pin`](#pin-one-host-for-the-queues-own-tests) of the queue's own tests.

Each tick, every ready shard goes to the host where it would finish first, and may start this tick only there, by the admission rules; nothing binds a job to a host, so one job runs on several hosts at once. For a shard s on an eligible host h:

```
start(s, h)  = max(drain(h, s), ready(s, h), memory(s, h))
drain(h, s)  = (sum over the work q ahead of s on h of cores(q) x dur(q)) / cores(h)
memory(s, h) = the first predicted end of work ahead on h at which admission's memory check admits s
finish(s, h) = start(s, h) + dur(s, h)
```

- **Ahead** is, in the order stage 3 takes candidates (fair share, then class, then readiness), all jobs counted: the host's running shards for their predicted remaining time, the shards placed on it earlier in the tick (a build run again there, below, included), and the waiting rows bound to it (a build's instance there, an apply row, below). So a second large job sees the first one's queue rather than an empty slot. `cores(h)` is the host's CPU budget; `dur` and `cores` are the plan's estimates, which learn per command from runs on any host ([prediction.md](prediction.md)): the hosts differ in capacity (cores, memory), not in how long a command runs.
- **ready** is the time until the outputs of the builds the shard needs (every build before it in `after`, through shards of any kind) are on h ([below](#build-outputs-per-host)): 0 when they are, the remaining time of a build running there, the predicted duration there of one asked for there and not started, never for one that failed there, else the build's predicted duration there after the builds before it. When one placement requests several missing builds, each retains its own finish time for the placements after it; they do not all inherit the first shard's latest readiness time.
- **memory** is 0 when admission has memory room now, otherwise the first predicted end of the host's running work or of work placed there earlier in the pass at which the same admission memory check admits the shard. At each end the walk removes that work's reservation and returns the measured memory of a running shard to the host's room.
- **The least finish wins**, comparing the exact predicted finish times without rounding. An exact tie goes to the host with more free cores; times rounded in a placement report are display only, not inputs to this comparison.
- **Revised each tick.** A shard that has not started is placed again at the next tick, by the work then; a started shard never moves.
- **Admission bounds the start from below:** a shard whose writes overlap those of a running shard in the same landing tree starts there only after that shard has ended; a host under backpressure (CPU throttling, memory reclaim, swapping) admits nothing before its first predicted end, and never while nothing runs there; a host running an exclusive shard, nothing before its running shards have ended; a host draining for an exclusive shard ahead, nothing before that shard has run there too. A host that would not admit the shard even when empty (its memory room) is never chosen. Memory and cores are admitted as before ([prediction.md](prediction.md#admission)).

On a remote worker every shard runs in a checkout of its job's commit ([machines.md](machines.md#git-server-and-checkouts)). Every job has one, and every shard lies in its job's repositories: submit refuses a job without a commit, a shard outside its repositories ([above](#jobs-shards-and-manifests), "Nothing but its repositories"), and a writer whose writes cannot come back as a result ([below](#writes-and-results-back)): one in a second repository, or one the checkout's ignore rules exclude (checked with `git check-ignore`; a producer of ignored files is a build, whose outputs stay with the host that built it and travel as archives). So no shard is bound to a host by where it reads or writes.

What stays bound:

- **Exclusive shards** run only on the hosts that allow them (`[machine] exclusive`); such a host drains for one waiting there, except for the builds it waits for ([below](#build-outputs-per-host)); **capabilities** bind a shard to the hosts that have every name it `requires`; a **pin** binds every shard of its job to the pinned host.
- **A checkout that could not be used**: when a shard cannot use its job's checkout on a worker (exit 69: it cannot be fetched or prepared, or the checkout is gone under outputs recorded there), the job runs no more shards on that worker (`jobs.tree_unusable`), its build outputs there are dropped, and the shard is placed again on the hosts left; it fails when no host is left.

### Build outputs per host

A build's outputs are on the host that ran it, in that worker's checkout of the job's commit. The store keeps, per job, build and host, where they are (`build_hosts`: `pending`, asked for and not started; `running`; `done`; `failed`; with the shard that builds them there, the tree, and when it started and ended).

- **One checkout per source identity, one build per key.** A build server keeps checkouts by source identity (the job's commit tree and its second repositories', `source_identity`), not by job: every job of one identity on a server runs in the checkout of that identity there, at once or one after another. A job whose writers return results changes its tree, so its tree is its own identity and its checkout its own. Writes exclude each other per checkout and host (`checkout_key`), so writers of the jobs sharing a checkout exclude each other as within one job. A checkout records the build keys whose outputs it holds (`archive.build_key`: the identity, the command, `cwd`, outputs and environment), kept until it is switched to other sources, and its worker publishes those of the checkouts a job may use (`build_keys`). So a build runs once per key per build server, across jobs: a build of a job that shares its checkout has its outputs on every server that holds its key (a row `via` `key`), its own build shard is done without running (`build_shared` event), and while another job's build of that key runs it waits for it (`same-key-build`); of the ready builds of one key the plan starts one per tick, in its own order (class, then fair share), never by submission. The job's shards there run in the checkout that holds them; a shard that relies on outputs no checkout holds any more when it starts (the checkout was switched after its worker reported them) is a miss, as a refused fetch: those rows go (`build_keys_lost`), the shard is placed again and the builds run there. A checkout's keys name outputs of exactly its tree: a job whose writers return results may change its sources, so its lease holds none, from its lease to its release. A checkout is switched only when no job holds it; cancelling or failing one job of a checkout leaves the others in it running. Undeclared writes are reported by the shard that found them, and what any job holding the checkout declared is none.

- **A shard placed where its builds' outputs are not waits there** (`host-build`, `⚒`) while they are built there: the placement asks for each missing build once per (job, build, host), and only when the outputs bind the shard's start there (they come no sooner than the work ahead of it, its core floor and memory allow it to start): a shard that waits there longer for those may still be placed elsewhere, since placement is revised every tick. A build asked for on a host that no shard placed in a tick needs there, and not started, is withdrawn (`host_build_withdrawn`), its row cancelled and asked again when a shard placed there needs it; so is a pack no fetch waits for any more. The dispatcher runs a build asked for there as the build's instance `B@H`, the job's own build command in that host's checkout, admitted like any shard of the job (fair share, memory, cores, pacing). Shards placed on the same host later, in the same tick or later ones, see it in flight; a second build there starts only after outputs there were lost. A build that has run on a host is not run there again.
- **An instance decides nothing about its job**: the job's state is its own shards'; once they have all ended, an instance not started is cancelled and a running one stopped, and the job ends when none runs. An instance that fails makes its host never ready for the shards that need that build; a shard for which every eligible host is never ready fails (`host-build-failed`), so that nothing waits for outputs that will not come.
- **Lost outputs**: when a worker goes offline, its rows are dropped (`build_outputs_lost`); its running shards are handled by the lost-shard rule (an idempotent shard runs again, placed afresh; any other fails with 137), and a shard placed afterwards asks for the builds it needs where it goes. The same holds for the outputs of a worker whose tree a shard could not use (above).
- **Read back at a restart**: the rows are in the store, so a restarted dispatcher sees the builds asked for, running or done on each host, and asks for none twice.
- Build outputs travel between hosts by building them there again, or, with archive transfer on, as the archive of the host that built them ([below](#archive-transfer)); a build that is not inside the workspace never runs on a worker.

Why per host: a job's builds held a whole job on one host, so its shards waited for that host's cores while the other host was free (the 737 one-core shards of 2026-12-18 00:46 PST). With outputs kept per host, a shard goes where it finishes first, paying for a build there when that is still sooner.

Why: on 2026-12-18 one host sat idle for 51 core-h of 6.2 h with work queued, 46 of them while that work was bound to the other host by a whole-job binding (737 one-core shards at 00:46 PST with 15 free cores on the idle host); and the previous predicted wait was off by 228 s at p90. A shard placed by the work queued ahead of it on each host fills the free host; the drain term is the simple, all-jobs measure of that queue.

The plan records its choice: the `start` event of a shard placed on its own carries `placed` (`host`, its predicted `start_s` and `run_s` there, `ready_s` when its builds were not there, and `finish_s` per eligible host); a build asked for on a host is the `host_build` event (`job`, `build`, `host`, `shard`: the instance). For a job queued or running at the upgrade (schema 43), the migration writes a `done` row for each build shard that is `done` and whose row records where it ran (`attempt_host`) and its tree, on that host (`run_host`), and for no other build: a shard placed where such a build ran asks for nothing, while a build without that record, or not done, runs again where a shard needs its outputs. A job that has ended gets no rows.

### Archive transfer

Off by default (`[queues.<q>] archive_transfer = true` turns it on; the dispatcher does not start with it on unless the `zstd` binary is on its `PATH`, and names it). A build server that lacks a build's outputs may get them as one archive of the server that built them, fetched from it directly, instead of building them, when its sources are the same; the plan takes whichever is done sooner. No directory is shared between machines: an archive stays on the disk of the server that packed it.

- **Same sources.** A tree's source identity is the Git tree of its whole checkout as it is, tracked changes, untracked files and deletions included, ignored files not: written through a temporary index and object directory, so the checkout's index, `HEAD` and objects are never touched. The whole checkout, not the build's directory: a build reads more than its `cwd` (a Lake package reads its path dependencies), and it is the tree of the commit submit makes of the same workspace (step 3); within one job every host has the same tree, so it costs no fetch. The runner records it for every run of a job with builds, from the live workspace at home and, on a worker, at the sync of its copy (before and after; a copy's sources are read-only, so it holds for the copy's life). A build's `build_hosts` row keeps the identity it ran with (`source`); a dirty workspace ships, a tree differing in one source file does not, wherever in the checkout it is. A job's second repositories (`source.repositories`) are part of it: the identity is the workspace's tree, then `<name>:<tree>` of each in name order, unknown when any part is, so outputs are shared only between the same contents of every repository a build may read. Paths outside them (toolchains) are not in it.
- **Pack on ask.** When a placement fetches a build's outputs to a host, the building host packs them once per (job, build, source host): the row `B#pack@S`, a unit of the job on S, admitted like any shard (one core, in S's drain, the build's outputs as its writes, so no build writing them runs beside it). It refuses (exit 65) when the tree's identity changed since the build (a workspace edited since), and packs nothing. It takes the build's outputs as they are when it runs: what a later build of the job changes in them after the pack is not in the archive. The pack row and the fetches waiting for it carry the identity of the outputs they pack (`shards.archive_source`), so what they run never depends on S's `build_hosts` row: when S goes offline, its rows are dropped (Lost outputs), and the pack ends like any shard of a lost worker, running or not.
- **One file per archive** on the packing server's own disk: `<checkouts>/.archives/<key>.tar.zst` (tar, zstd level 3), written under a temporary name and renamed without an fsync (it is made again from the outputs when lost, and a torn one is refused at the fetch), then its record `<key>.json` (size, identity, when, which host); an archive without its record is not there. Each output is named by the repository it lies in and its path there (`self/<path>` in the job's own, `repos/<name>/<path>` in a second one), and pack and fetch get each repository's tree on their host, so an output goes back to its repository wherever that tree is. The key hashes the source identity, the build's command, `cwd`, outputs and environment, paths named the same way, and the layout of the archive: it names no job and no host. A host without `zstd` packs or fetches nothing, and the build runs there instead.
- **Over ssh.** A server's archives are fetched from it at the address its machine config names (`[machine] ssh = "user@host"`, [machines.md](machines.md#remote-workers)), which its worker publishes with its archive directory and its interpreter; a server whose machine names none is no source, and its outputs reach other servers only by building them there. The fetching server initiates: its fetch row runs `ssh -o BatchMode=yes <address>` with the packing server's `python -m dasteam.queue.archive send`, which writes the record as one line and then the archive, and decompresses and extracts the stream as it comes. The installation lets each fetching machine's key in at each packing machine. A source whose worker is offline is none; a fetch whose server goes away mid-stream ends torn (zstd's frame check, the tar's end) and is a miss.
- **Fetch.** The instance `B@H` of a fetched build has `via` `fetch:S` on its row: it waits for the pack (`after`), then fetches the archive from S into H's tree when H's identity equals the archive's in every directory the build reads, replacing files rather than writing through hard links. No archive, other sources, an unknown identity or a stream that S did not complete: it exits 65 and is built there instead (`archive_miss` event, with its reason); so is one whose pack failed or did not run, or whose source host lost its outputs. Its row then records a build (`via` null). A fetched row records the identity of its tree, so it may ship to a third host.
- **Choice.** Ready by fetch = the builds before it there, then the later of them and the pack (0 packed, a running pack's remaining time, else the pack's estimate on its host), plus the fetch's estimate on the fetching host; ready by build as above. The pack and the fetch are estimated as any shard, from their own history (`queue-archive:pack`, `queue-archive:fetch`) on that host, so the choice compares measurement with measurement; before their first runs they are a second plus the bytes of the outputs at the 2026-12-19 rates (9.28 GB read and compressed in 13 s, unpacked in 7.5 s; a fetch streams the archive into its unpack): a build records the bytes of its outputs at its end (`build_hosts.out_bytes`), and its pack and fetch rows carry them (`archive_bytes`); outputs of unknown size count as those 9.28 GB. A source whose pack failed is none. A host that holds the outputs as another job's build of the same key (`via` `key`) is a source too: the job's pack runs there in the checkout that holds them.
- **Cache.** Each server's worker keeps its archives under its own `archive_cache_gib` (20), least recently used out first (a send touches the record), never one a pack or fetch of an active job has yet to use (the dispatcher lists them in each worker's command, `archives_in_use`); an evicted key is packed or built again, never assumed present.

Why: a build of 11 min (p90) on the second host kept shards home that would finish sooner there; its outputs came in 77 s as one archive on 12-18. One archive is one sequential stream between the two servers, not the many small operations of a tree, and no machine reads another's disk.

## Writes and results back

In a job with a commit and builds, a task that declares writes (its `outputs`) runs in a checkout on any host, like the rest of its job, and its declared writes come back to the submitter's workspace as a patch; writers of different jobs no longer share a tree, so they do not wait for each other. The code is `queue/results.py`.

- **The result** of a writer W is one commit `R` on the job's bare repository, `refs/queue/results/<job>/<shard>.<attempt>`. Its parent is W's base: the job's commit overlaid, in `after` order, with the results of the writers W runs after (the job's commit itself when there are none), so that two writers of one path, which run in order, both apply. Its tree is the base with W's declared paths taken from the tree W ran in: new, changed and deleted files, as blobs (binary-safe), with git's modes (regular, executable, symbolic link; not other modes, owners or empty directories). Its commits have fixed names and dates, so equal inputs give equal commit ids. It is made after the command exits, whatever its exit code, through a temporary index (the tree's own copied only as git's stat cache) and a temporary object directory, and pushed to the git server; the size limits of submit (`submit_untracked_max_mib`, `submit_untracked_total_mib`) apply to its files. A result that cannot be made or returned fails the attempt with exit 74 (`EX_IOERR`) and the reason in its log; the shard is not run again (a push that fails in transport, the connection or the network, is tried three times in all; a rejected ref, a denied access or an object error fails at once).
- **Only a done writer's result is applied.** A writer whose final attempt failed or was cancelled leaves its result kept, with the reason (`kept: the shard failed`), for `queue apply`; an attempt that is run again (preempted, its tree unusable) has its result dropped (its ref goes at the sweep), and the next attempt starts from its base again.
- **Ignored files.** A file under a declared path that the checkout's ignore rules exclude (other than the job's build outputs) is not in the result (no `add -f`: its base is not in the job's commit); its count and first names are reported as `N not returned (ignored)` on the writer's row, in its log, in `queue status` and in the result mail.
- **The apply.** When W is done, the dispatcher claims its result and adds the row `W#apply@<host>` on the host of the machine that holds the job's workspace, the one it was submitted on (submit records its name, `[queue] local_name`, as `source.machine`): the worker that publishes that machine (an instance row of the job, one core, with W's writes as its writes, so it never runs beside a writer of the same paths of its job there; a worker fetches the result from its own machine's git server, as `queue apply` does). It is the one row that runs in the submitter's workspace, not in a checkout: its `tree` is `home`, every other row's `host`. Apply rows of two jobs run at once; when their results touch the same file, the check below applies one and keeps the other with the clash. No path of the workspace is assumed visible anywhere else. When no worker of that machine is online, the result is **kept** for `queue apply` there (`kept: no worker of machine M is online`). It first refuses a result that is not W's as its job's manifest declares it (another job's or shard's, or a file outside W's declared paths), touching nothing. It checks every file of the patch: a parent component in the workspace that is no directory (a symbolic link, a file) is a clash even with `--force`, and no write or delete goes through one (each parent is opened without following a link); the workspace's file must be as in the base (absent for a new file; else the same type, executable bit and content, hashed with the checkout's filters), or already as in the result (a second job that wrote the same baseline is no clash). Then it writes all of them, or, when one clashes, none: the result is **kept**, with the clashing files. The write is all or nothing too: each new file is first written beside its target under a temporary name (from a checkout of the result outside the workspace: git's modes, links and filters), then the targets are renamed aside and the new files linked into place (a hard link, which fails where a file appeared; a file system that refuses hard links fails the apply), and only then the targets aside (the deleted files among them) are removed, with the directories below a declared path left empty; a failure on the way puts everything back and is reported, and a target the user changed, created or removed since the check (its `lstat` differs) puts everything back too and keeps the result with that file as the clash. The apply is a function of the workspace, the result commit and the bare repository alone, and writes no index, `HEAD`, stash or object of the submitter's. A job ends once its apply rows have ended. An apply row that ends without an outcome (cancelled with its job) leaves the result kept.
- **The submitter is told**: `queue status`, `queue show` and the result mail say per writer `applied N files`, `kept: clash in a, b (queue apply <job> --shard W)`, or why the writes did not come back; events `writes_result`, `writes_applied`, `writes_kept`.
- **`queue apply <job> [--shard W]... [--force] [--diff]`** applies each kept result (by default every one not applied) on the submitter's host with the same check, fetched from the git server at that machine's `[machine] remote` into a temporary repository that borrows the workspace's objects (the workspace's object store is not written, and nothing of the server's directory need be visible there), and records the outcome on the writer's row; it and the apply row each claim the result first (one transaction), and an outcome is recorded only by the claim's holder, so a `queue apply` while the apply row holds it is refused and a late outcome of the row does not overwrite one of `queue apply`; `--force` writes the clashing files too and names each one whose edits it overwrote (a directory where the result has a file stays a clash); `--diff` prints the result as `git diff --binary`, for `git apply --3way` by hand. A result's ref goes at the hourly sweep once its job has ended and every result of it is applied; a kept one stays 14 days after the job ended (`results.RESULT_TTL_S`), then `queue apply` says it expired.
- **A shard after a writer** sees its writes wherever it runs. In a checkout, before it starts, the results of the writers it runs after that the checkout does not hold yet are fetched and applied to it (index and working tree under each writer's paths), the same on a fresh and a reused checkout; a writer's own declared paths are first restored to the checkout's index, so a retried attempt does not see the partial writes of the one before. A worker without checkouts takes no writer and no shard after one (`no-checkouts`).
- **Undeclared writes.** After every shard in a checkout, what changed in it outside the job's declared writes (a tracked file changed, an untracked file not ignored) is reported on the shard's row and in its log, once per checkout lease, naming the shards that ran there beside it (a shared checkout cannot tell which of two wrote it). It is never in a result, so never applied.
- **Not yet**: results per repository. Submit refuses a writer that declares a write in a second repository, or outside all of the job's repositories (a results directory), naming what to change.

## Admission control

Off by default. With `[queues.<q>] busy_core_h = 8` (and optionally `room_core_h`, by default half), each tick sums the work the admitted jobs have not started (expected seconds times cores, by the scheduler's estimates). Above `busy_core_h` the queue is busy until the work is at or below `room_core_h`, so one crossing makes one episode.

While busy (and its tick at most 60 s old: a stopped dispatcher refuses nothing), `queue submit` and `queue run` refuse a job with exit status 76 and subscribe its submitter; each gets one `queue_room` mail when there is room. An approved `high` job is admitted. The dispatcher reads the setting at start: `dasteam_ctrl restart dispatcher` after a change.

## CPU budget

Each tick, the dispatcher admits shards on each worker while their counted cores fit the budget the worker publishes for its host, `cpu_budget = target_cpu * cores - outside_busy`, at most `cpu_limit_cores`. Counted cores are a running shard's CPU average, or its declared cores during the ramp. `outside_busy` is the CPU used beside the queue in the last interval, less what the agents use where cgroups weight them above the queue (they get CPU first anyway). Under contention a shard gets CPU in proportion to the cores it declared, however many threads it starts; default thread-pool variables (`RAYON_NUM_THREADS`, `CARGO_BUILD_JOBS`, `OMP_NUM_THREADS`, `TOKIO_WORKER_THREADS`, `GOMAXPROCS`) are set from the declared cores unless the shard sets them.

## Memory protection and preemption

Admission keeps the predicted memory of running shards within the room ([prediction.md](prediction.md#admission)). When reality overshoots:

- **Per-shard cap.** A shard is killed at its cap (its measured peak plus a margin, at most `max_shard_mem_cap_gib`, 24 GiB); it fails with exit 3.
- **Backpressure.** New starts pause on active host swap-out, cgroup refault or direct-reclaim spikes, or CPU throttling.
- **Pressure eviction.** When host headroom falls below `mem_kill_gib`, the queue cgroup's room runs short, reclaim thrashes for two ticks, or memory pressure (PSI) keeps growing while memory is short, the worker on that host evicts a shard: severe overshooters first, then the lowest priority, preferring the newest `idempotent` shards. An idempotent victim is re-queued (up to `max_preemptions`, 3); any other fails with a `mem_kill` alert.
- A run ended by a memory path (a cap kill, a kernel OOM kill, a cgroup OOM preemption, a pressure eviction: host or cgroup floor, thrash, PSI) is censored: it counts as a lower bound in its command's memory spread, so a kill widens that command's next reservation ([prediction.md](prediction.md#memory-reservation)), and its size floors that command's next reservations. A run that failed otherwise (its exit code, a timeout, a tool error) is an ordinary run for memory: its peak counts as a success's does.

## Containment

**Linux with cgroup v2.** Run `bin/dasteam-cgroup-setup` after each boot or container start (it asks for sudo only when there is something to set up: it moves the root's processes to `init`, enables the cpu, memory and pids controllers, and delegates `dasteam` to the dispatcher's user), then `dasteam_ctrl restart dispatcher`. A container needs writable cgroups.

- The dispatcher moves itself into `dasteam/ctl` and runs each shard attempt in its own cgroup with `memory.max` at its cap, no swap, and `memory.oom.group`, so the kernel enforces the cap and kills the whole shard.
- `[queues.<q>] mem_limit_gib` caps the queue's shards together (`memory.max`, with a soft `memory.high` below it), and `cpu_limit_cores` caps their CPU (`cpu.max`).
- Agents (`init`) are weighted 4:1 above the queue (`dasteam`), so the queue fills the CPU agents leave idle and gives it back when they need it.
- A process outside the queue can rewrite these limits; the dispatcher and each worker read them every tick and write back any that differ, with a `limits_restored` event.
- Only the home whose own `config.toml` says `[local] host_cgroups = true` (or a worker started with `--host-cgroups`) touches the host's queue cgroups. Any other home (a test's temporary one) uses process groups, so it can never rewrite a live queue's limits.

**Elsewhere** (macOS, read-only cgroups, `DASTEAM_CGROUP=off`) the queue uses POSIX process groups: `killpg` with a grace period, process-tree tracking, and on Linux a `QUEUE_TOKEN` check for orphans.

On Linux every shard runs with transparent huge pages disabled (`prctl(PR_SET_THP_DISABLE)` in the gate process before it execs the command, inherited by everything the shard starts): the kernel's synchronous compaction for huge pages cost allocation-heavy builds kernel time. A failing call prints one `dasteam thp:` line and the shard runs.

## Shared services and local servers

**Shared services.** A compile server is a process of one machine, shared by the shards that run there, so it belongs to the machine's config: a managed service is declared in `config.toml` `[queues.<q>.services.<name>]` (`cmd`, `env`, `procs`), and the machine's worker starts it outside every shard and starts it again (at most once a minute, alert `service_restarted`, naming the worker) when no process of it runs outside the worker's shards; a shard's client of the same name is not the service. `services = [names]` names unmanaged ones. No shard owns a shared service: a server a shard started is kept out of the shard's processes, so it is neither charged to the shard nor killed when the shard ends. The worker's heartbeat reports each service's memory (`services_mem_gib`), and the dashboard shows it as `services` on the machine's card and, for the machine it runs on, in the header. The dispatcher starts and measures none. A project's `queue.toml` `[services]` is a retired key: a job submitted under it gets one note naming the machine config key, and it is otherwise ignored.

**Local servers.** Servers agents run outside the queue (a language server) are declared with `[local] servers = [names]`. Each member's listener guards the servers its session started: one that outgrows `cap_gib` (10) or uses no CPU for `idle_minutes` (30) is stopped, its owner mailed and `local_server_stopped` raised. Their memory shows as `local`.

## Results by mail

A job's result is mailed to its submitter (when that is a joined member not blocking on `--wait`), or to `--notify <agent>`. `--no-notify` and `--on-fail-only` limit it. A failure is mailed at once. A success, by default, waits while the submitter has other jobs in the queue, and all held successes come in one mail when the last ends or the oldest is 5 minutes old; `--notify` or `--each-result` mails each result at once. Held results survive a dispatcher restart. This replaces status mail and `queue list` polling.

The submitter is, in precedence order: `--who`, `QUEUE_WHO`, the active registered CLI session, then `DASTEAM_AS`. Claude root and sub-agent shells share their session id and child-session marker, so the queue cannot infer which one is calling. A root with active registered sub-agents must therefore pass `--who` (its own name) or prefix the command with `QUEUE_WHO=NAME`, just as a sub-agent must name itself; an unscoped acting command is refused even with only one child, never credited to that child. In Claude Code an `export QUEUE_WHO=...` does not reach the next command, since shell state does not persist between tool calls: name yourself on each command. The identity is resolved only where it is used, by `run`, `submit`, `cancel`, `hold`, `resume`, `prio`, `approve`, `deny` and `wait` (whose default `--slice` depends on whether the waiter is a sub-agent; an explicit `--slice` needs no identity), each of which takes `--who`. Read-only commands (`list`, `show`, `status`, `workers`, `load`, `graph`, `validate`, `history`, ...) resolve none and are never refused; `list --who` is a filter by submitter. With no active children, root resolution is unchanged. The recorded submitter owns the job and receives its room and approval-decision mail and, by default, its results. Inherited `DASTEAM_AS` does not override a registered session. An explicit `--notify` changes only the result recipient, not the submitter.

## Logs and run data

All in `$DASTEAM_HOME/logs` unless noted:

| File | What |
|---|---|
| `queue-<name>.jsonl` | Event log: `tick`, `start`, `end`, `wait`, `host_waits`, `preempt`, `cancel`, `lost`, `kill`, `window`, `busy`, `room`, `prio`, `limits_restored`, ... (rotated at 64 MiB) |
| `queue-<name>-series.jsonl` | Each run's memory and CPU per time slot, for modeling (rotated at 256 MiB) |
| `queue-<name>-shadow.jsonl` | Shadow predictions beside outcomes ([prediction.md](prediction.md#shadow-predictions-and-calibration)) |
| `archive/` | Rotated logs, compressed, oldest removed past `log_archive_gib` (2) |
| `$DASTEAM_HOME/queue-<name>-runs.bin` | Run-data file: per command its 16 newest runs with their series and the runs that overlapped them (`queue run-data show\|rebuild`) |

Each tick also publishes a summary to the store (`last_tick`): per host the running shards, measured CPU and budget, memory, and delivered work (standard shard-seconds credited per running shard, summed over 5-minute windows). On Linux it logs NFS latency per mount (logged only; admission does not use it).

### Logs and out files

Each attempt runs on a worker, which writes its log and gives the command a directory of its own, `$QUEUE_OUT`, on its own disk. At the receipt the worker delivers both to the coordinator: the log as the attempt's file `log`, each regular file under `$QUEUE_OUT` as `out/<path>` (the store's `attempt_files`; a worker on another machine sends them to the daemon, `PUT /blob`). That copy is what `queue show` (the error lines and the tail of a shard's last attempt), `queue out JOB SHARD [NAME]` (an attempt's out files: their list, or one file's bytes) and result mails read. No directory is shared between machines. The receipt keeps its log tail for the live views.

Limits (`[queues.<q>]`), the coordinator's own: a file is at most `attempt_file_cap_mib` (64) and all files of a job together at most `attempt_job_cap_mib` (1024). The daemon refuses an upload over the file cap (413) before it reads it, and the store keeps no file that would take its job over the job cap; a client sends no cap. The worker cuts a log over the file cap to its head and tail, with a line between them saying how much is not kept, before it sends it, and sends no out file over it. Each file not kept as it is gets a note in the receipt (`delivered`) and an `attempt_files` event; nothing is cut silently. `remote_dir`, the shared directory that logs and `$QUEUE_OUT` were written to before, is ignored with a note.

The files are files on the coordinator, beside the artifacts (`<artifacts>/../attempts/<job>/<shard>/<attempt>/<name>`, written under a temporary name and renamed); the store keeps each one's name, size, sha256, note and path, not its bytes. They go with the job's history: the hourly sweep of the git server (the one that deletes a job's refs) removes the files of jobs that ended more than `attempt_keep_days` (7) ago (`attempt_files_swept` event).

### Host CPU in the tick event

Each entry of the `tick` event's `workers` gives that worker's host CPU as the worker measured it: `busy_cores` (the host's busy cores, the queue's included), `queue_busy` (the queue's own, shards that ended in the interval included), `outside_busy` (beside the queue, less what cgroups give the agents first: the `outside_busy` of the CPU budget) and `cpu_throttled_cores`; a key is absent when the worker does not report it (an earlier version has no `busy_cores`). Cost: about 90 bytes per worker and tick.

### Why a host takes no work

A `wait` event gives a shard's reason, as the plan decided it over all hosts; it does not say why a host that stayed empty took none of the waiting shards. The `host_waits` event does, per host, over the tick's ready shards (not those held by `queue hold` or waiting for approval), each counted as `[shards, estimated cores]`. Cores are in the scheduler's own units: the history estimate it planned with on that host, with the declaration only where the plan has no estimate.

- `ready`: all of them; `untargeted`: those without a host to start on this tick (their job is not bound and was not weighed onto a host, e.g. at the job cap).
- `hosts.<host>`: `eligible`, those it could take (its job bound to it, or not bound and allowed there whatever the load); `target`, those whose job is bound to it or was weighed onto it this tick; `started`, those the plan starts there; and `why`, every other one by the reason it did not start there.

The reason is, in this order: why it may not run there whatever the load (`no-commit` (a worker, for a job without a commit), `no-checkouts` (a worker that publishes no checkouts), `tree-unusable` (a worker whose checkout of the job could not be used), `needs:<capabilities>` this host lacks, `no-exclusive` (an exclusive shard on a host whose machine config does not allow them), `bound-to-other-host` (a build's instance, which runs on the host it names), `pinned-to-other-host` (its job is pinned to another host)); else `target-other-host`, placed onto another host this tick (by earliest predicted finish, [above](#placement)); else this host's last admission check of it (`cpu`, `mem`, `writes`, `pace`, `aged-hold`, `pool:<name>`, or the host's backpressure: `cpu_throttled`, `reclaim`, `swap_out`, `preempted`); else `drain-for-exclusive`; else its `wait` reason (`jobcap`, `drain-for-higher-prio`, `aged-hold-writes`, ...).

It is logged at a tick when it differs from the last one logged and at least 6 ticks have passed since that one (the first tick of a dispatcher logs it), so it holds from its `t` until the next, except for changes that lasted under 6 ticks. Cost: its size grows with the hosts and the distinct reasons, not with the shards (about 300 to 500 bytes for two hosts); at most one per 6 ticks, about 80 bytes per tick at most beside the tick event's 1.5 KB. Logging only: no decision reads it.

### Attempt times

The event that consumes an attempt's receipt (`end`; `kill`, `preempt` and `tree_unusable` where one does) logs `times`, the epoch seconds of each step from the worker's receipt of a run command to the dispatcher's receipt of its result, so startup, execution and result handoff can be split. Readers ignore keys they do not know; events from before carry no `times`.

| Key | When | Clock |
|---|---|---|
| `worker_received_at` | A remote worker read the declarative command containing this attempt | the worker's |
| `worker_launch_at` | The worker prepared its runner token, immediately before spawning the runner | the worker's |
| `runner_start_at` | The runner started, before spawning its gated child | the shard's host |
| `exec_at` | The gated child reached the command's `exec`, after tree preparation | the shard's host |
| `exit_at` | The runner saw the command exit (it polls every 0.25 s), or a timeout's kill ended it. Its final reap (`kill_unit`, up to `reap_grace_s`) starts here; it has no time of its own | the shard's host |
| `reap_end_at` | The runner's final reap and the unit's cleanup ended | the shard's host |
| `receipt_at` | The runner wrote the receipt | the shard's host |
| `worker_read_at` | A worker read the receipt; its own reap of the unit follows | the worker's |
| `worker_publish_at` | The worker's first state write that carried it (taken just before that write) | the worker's |
| `dispatcher_at` | The dispatcher's tick took the receipt (the event's `t` is the tick's start) | the dispatcher's |

A receipt the worker made itself (a shard killed at its memory cap, a start that failed) has only the phase keys it reached. The `times` of an attempt come from different hosts' clocks: compare only differences taken on one host, or state the skew. Cost: one object of at most ten numbers, at most about 450 bytes, per consuming event.

### `worker`: the coordinator's worker and `dasteam_ctrl`

A queue may opt into a worker outside `queue worker` by setting `[queues.<q>.worker]`:

```toml
[queues.default.worker]
checkouts = "/var/lib/dasteam/checkouts"
```

The table's presence, not an `enabled` key, marks this host a build server for that queue. With no table, `up` starts no worker and `up worker` explicitly says so. `down worker`, `status worker` and `restart worker` preserve lock ownership and manual stop behavior. The actual singleton is `<home>/worker-<q>-<name>.lock`, already acquired by `queue worker`; the controller uses that path, and a second copy cannot start.

Every table row names only worker-local values: `checkouts` (the directory of its Git mirrors and checkouts), `name` (defaults to hostname), `mirror_root`, `cache_dirs`, `cache_cap` and `checkout_limit`. Any other key is rejected. The worker reads it directly; command-line `--checkouts`, `--name`, `--mirror-root`, `--cache-dir`, `--cache-cap` and `--checkout-limit` each override that one value (`--cache-dir` replaces the table's list). More than one `cache_dirs` entry is allowed; the worker prunes a cache only for a listed directory. The queue's target CPU/memory/group limits remain in `[queues.<q>]` rather than duplicated here; `[machine] env`, `[machine] exclusive` and `[local] host_cgroups` stay in their own keys. `[machine] remote` names the git server and must be set independently.

This supports a hand `queue worker`, a service script and `dasteam_ctrl` on the same configuration. It does not introduce a bootstrap executor or special coordinator execution path: the coordinator still schedules without running shards, and a missing worker remains a worker whose heartbeat is absent. The worker's own heartbeat, `worker:<name>:state`, receipt acknowledgement and `MachineServices` continue to own those responsibilities. The controller does not supervise shards or start a service for them. See [machines.md](machines.md#remote-workers) for the single lock and lifecycle.

## Queue settings

`config.toml`, per queue (`[queues.<name>]`; the defaults apply to `default` when there is no table):

| Key | Default | Meaning |
|---|---|---|
| `target_cpu` | 1.0 | Share of the host's cores the queue may use |
| `cpu_limit_cores` | none | Kernel CPU cap of all shards (`cpu.max`) |
| `mem_limit_gib` | none | Kernel memory cap of all shards (cgroups) |
| `mem_reserve_gib` | 8 | Host memory kept free of new starts |
| `mem_cgroup_reserve_gib` | 2 | Cushion below `mem_limit_gib` |
| `mem_kill_gib` | 4 | Host headroom below which a shard is evicted |
| `mem_pending_factor` | 1.0 | Weight of running shards' growth to their typical peak |
| `memory_predictor` | `model` | `history` uses history for memory while retaining model CPU and duration |
| `exclude_noop_build_memory` | false | Exclude successful reported no-ops from memory history and spread |
| `private_memory_admission` | false | Reserve a qualifying shard by the spread of its private peaks and charge mapped files once per checkout ([above](#versioned-memory-measurements)) |
| `workload_model_collect` | false | Collect tagged workload training and prospective estimates before enabling workload planning |
| `workload_identity` | false | Use tagged workload identity in memory planning ([prediction.md](prediction.md#tagged-workload-identity)) |
| `mem_exceed_target` | 0.02 | Share of runs allowed past their reservation ([prediction.md](prediction.md#memory-reservation)) |
| `max_shard_mem_cap_gib`, `shard_cap_margin` | 24, 1.25 | Per-shard memory cap |
| `long_step_s`, `max_shard_s` | 300, 1800 | `long` threshold; hard per-shard ceiling |
| `tree_prepare_timeout_s` | 600 | Separate ceiling in seconds of a run's checkout preparation on a worker |
| `git_root` | unset | Directory of the git server's bare repositories on the coordinator, where the store creates a project's repository and names a job's commit; each machine reaches it at its own `[machine] remote` ([machines.md](machines.md#git-server-and-checkouts)) |
| `submit_untracked_max_mib` | 50 | Largest untracked file a job's commit takes; a larger one refuses the submit |
| `submit_untracked_total_mib` | 500 | Most the untracked, not ignored files together may total in a job's commit; more refuses the submit |
| `checkout_limit` | 4 | Ready checkouts a worker with a git server keeps, unless started with `--checkout-limit` |
| `max_starts_per_tick` | auto | Start pacing |
| `job_cap` | none | Running jobs at once |
| `max_preemptions`, `max_attempts` | 3, 3 | Re-queues of an idempotent shard after eviction; its attempts when lost |
| `aging_s`, `aging_every`, `ramp_s` | 180, 10, 30 | Aging and CPU ramp |
| `class_weights`, `nice_by_prio` | 6:3:1, 5/12/19 | Per class |
| `teams`, `pools` | `{}`, `{exclusive = 1}` | Fair-share weight per team (`teams.<topic>.weight`, 1); named pools |
| `busy_core_h`, `room_core_h` | 0 (off), half | Admission control |
| `pin_teams` | `[]` (none) | Teams whose jobs may [pin](#pin-one-host-for-the-queues-own-tests) a host |
| `services` | `[]` | The machine's shared services (names, or `[queues.<q>.services.<name>]` tables), which its worker starts and keeps |
| `attempt_file_cap_mib`, `attempt_job_cap_mib`, `attempt_keep_days` | 64, 1024, 7 | [Logs and out files](#logs-and-out-files) a worker delivers: per file, per job; how long they are kept after their job ended |
| `archive_transfer`, `archive_cache_gib` | false, 20 | [Archive transfer](#archive-transfer) of build outputs between build servers; each server's cache cap |
| `delivered_window_s`, `log_archive_gib` | 300, 2 | Delivered-work window; log archive size |
| `predictor`, `predictor_shadow`, `train_*` | | [prediction.md](prediction.md#settings) |

Machine-wide: `[queue] local_name` (this machine's name: where the results of a job submitted here are applied; its worker publishes it), `[capabilities]`, `[local]`, `[machine] remote` (the git server as this machine reaches it, [machines.md](machines.md#git-server-and-checkouts)). A removed key (`mem_tail_k`, the per-worker `workers` table) is ignored and named at the dispatcher's start.
