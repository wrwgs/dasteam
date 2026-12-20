# Prediction: what a shard will need

The queue admits and places work by predicted memory, CPU and time. This page covers where the predictions come from: the history of finished runs, the memory reservation built on it, and the optional learned model. How admission and placement use them is in [queue.md](queue.md).

## Contents

- [Command keys](#command-keys)
- [The history](#the-history)
- [Memory reservation](#memory-reservation)
- [Admission](#admission)
- [Start estimates](#start-estimates)
- [The predictor: default or model](#the-predictor-default-or-model)
- [The trainer](#the-trainer)
- [Shadow predictions and calibration](#shadow-predictions-and-calibration)
- [Tagged workload identity](#tagged-workload-identity)
- [Evaluating by replay](#evaluating-by-replay)
- [The model's status](#the-models-status)
- [Versioned memory measurements](#versioned-memory-measurements)
- [Workload metadata](#workload-metadata)
- [Settings](#settings)

## Command keys

A shard's command is keyed at submission (`normalize_cmd_keys` in `queue/manifest.py`):

- `key_exact`: the project part and the first 8 normalized words.
- `key_family`: the project part and the tool with its subcommand or script (`cargo:test`, `python3:run.py`, `bash:wrap.sh`).

Shell wrappers are unwrapped: `sh`/`bash -c` setup is skipped, and a wrapper script that runs the command it was given (`exec "$@"`) is keyed on that command. Absolute paths become basenames, temp paths `<tmp>`, hashes `<hex>`, numbers `<N>`, comma-separated lists `<list>`. The project part is the working directory's basename, normalized the same way. Values that differ per submission without such a marker (a results directory's name) still split keys: such shards declare a `profile`, which groups them.

## The history

Every finished shard is recorded in `shard_history`: its keys, private memory peak (with swap), memory averaged over its time, mean cores, wall seconds, exit, and the typical peak admission planned it with. Estimates come from the last 7 days.

- **Typical peak**: the median peak of the command's last 20 runs not ended by a memory path; else of its family's; else the median of the queue's last 200 runs (once there are 20); else 2 GiB.
- **Expected seconds and cores**: the median wall time of the command's (else its family's) last 20 successful runs, and the mean of their cores.
- **Mean memory**: the median of the recent runs' time-averaged memory, once 3 runs have it.

The dispatcher keeps the history from tick to tick: each tick it reads only the runs recorded since the last one (by primary key) and drops those that left the window. It rebuilds from the whole window only when a row was deleted or changed (counted by triggers in `shard_history_rewrites`), the last id went back, a run was recorded out of order, or the window's start went back. Cost per tick: O(new runs + runs leaving the window), instead of O(window).

## Memory reservation

Each shard reserves memory up to a **bound**: the peak that its command's next run passes with a chance of at most `mem_exceed_target` (`alpha`, default 2 %). The rule is in `queue/mem_spread.py`; in short:

- **Score.** A run's score is `s = log1p(peak) - log1p(typ)` (GiB in, `log1p` units out), `typ` the typical peak admission planned the run with. A run ended by a memory path (kernel OOM, the per-shard cap, a floor, thrash or PSI eviction, a preemption) is right-censored: its peak was at least its size at the kill.
- **Fit.** A command's scores are fitted as a Student-t with 2 degrees of freedom, with right-censoring, by EM. A command's fit (its last 50 scored runs) is shrunk by 3 pseudo-runs to its family's (last 200), and that to the global fit (last 2,000, refitted every 200 runs). A command without scored runs takes its family's fit (3 or more runs), else the global one.
- **Order-statistic bound.** Once a command's last `n` scored runs (at most 50) are enough, its own peak sizes bound the next run without assuming a tail: with `r = ceil((1 - alpha) (n + 1))`, the bound is the `r`-th smallest size (GiB), a run ended by a memory path counted as infinite. For exchangeable runs it is the predictive bound for the next run: a next run passes it with a chance of at most `(n + 1 - r) / (n + 1) <= alpha`, whatever their distribution (at 50 runs the largest size, passed with 1 / 51 = 1.96 %). At 2 % that needs 49 or more runs and no memory kill in the window; otherwise the t's quantile at `1 - alpha` applies.
- **Floor.** The reservation is also at least the command's floor: over the same window, the smallest size that at most `floor(alpha * n)` of its runs went above (a killed run counted at the size it reached). With fewer than 50 runs that is the largest; one kill in 50 runs does not lift it.
- **Reservation.** Where the order-statistic bound is defined, `bound = max(typ, size_r)`, `size_r` that bound: no scaling from the typical and no floor (the floor is never above it). Otherwise `bound = max(typ, floor, expm1(log1p(typ) + max(0, s)))`, `s` the t's quantile. Either way capped at the shard's cap (a reservation beyond the cap protects nothing).

Why the sizes and not the scores: a bound on the scores, scaled from the typical, assumes that `peak / typical` is one distribution across a command's runs. A key that mixes no-op runs (0.14 GiB) and real builds (5 to 7 GiB) breaks that: a build planned at the no-ops' typical has a large score, and scaled from a larger typical it reserved 10 to 24 GiB, where the sizes themselves bound the next run at the largest real build. The typical still drives admission. The guarantee holds per command only as far as its runs are exchangeable: fixture sweeps, one command over many fixtures in order, passed the bound at 3 to 3.7 % in a replay of 15,102 starts (2.0 % for commands with 49 to 99 runs). Telling those runs apart needs a finer command identity (backlog task 3385), not a larger bound.

So a kill widens its command's reservation (and ends its order-statistic bound until the kill leaves the window) and leaves its typical peak alone. Until the global fit has 50 scored runs, the bound is the predictor's own high estimate (the 75th percentile of recent peaks plus 25 %, capped by the largest).

A declared `mem_gib` caps a measured estimate and replaces a guessed one; it never raises a measured one.

**Cost.** A command's fit is made again only after a run of its command or family was recorded or left the window: O(50 x 10 EM iterations + 200 x 10) per run end, plus three sorts of at most 50 values (the floor and the order-statistic bounds of the sizes and of the scores), cached with the fit. The global fit costs O(2,000 x 10) once per 200 runs. A lookup at an unchanged version is O(1); nothing is refitted per tick.

## Admission

A host's memory room is `min(headroom - mem_reserve_gib, queue_mem_room - mem_cgroup_reserve_gib)`, where headroom is available memory less reclaimable kernel slab (capped by a container's cgroup limit) and the queue's room is its cgroup limit less its working set.

A new shard is admitted when the running shards' committed memory plus its own fits the room:

- A command with 3 or more runs that measured their mean memory is expected to hold that mean: its growth term is `max(0, mean - mem)`, its tail the distance from the mean to the bound. A command at its peak only briefly reserves little; a steady one nearly its peak.
- Otherwise the running shards' uncommitted growth is `min(sum(bound - mem), mem_pending_factor * sum(max(0, typical - mem)) + sqrt(sum(max(0, bound - max(mem, typical))^2)))`.

Since every bound is its shard's peak at the same quantile, for independent shards the quadrature of the tails is the sum's tail at that quantile: the factor on it is 1. (The former `mem_tail_k` is ignored and named at the dispatcher's start.) An empty machine admits any need once its room is at least 1 GiB.

With `private_memory_admission`, a qualifying shard's bound is the spread reservation of that level's private typical, and the mapped files of its checkout are one charge beside `committed_mem_gib`: linear, not scaled by `mem_pending_factor`, and outside the tail quadrature ([queue.md](#versioned-memory-measurements)).

## Start estimates

A running shard is planned with the estimate made at its start (typical and reserved peak, mean memory, cores, expected seconds), not with the history grown since. The `start` event records it, so a restarted dispatcher reads the running shards' estimates back from the event log; a shard whose start it does not find gets the default estimate.

## The predictor: default or model

A predictor answers what a set of shards will need on a machine over the next minutes: memory and CPU at a typical and a high level, remaining time, and the peak memory over the rest of the run. `[queues.<q>] predictor` picks it:

- **`default`**: the history above.
- **`model`**: a learned model. Its inputs are the shard's command tokens (hashed into 1,024 buckets of 16-dimensional vectors, plus its profile's), the mean vector of the other shards on the machine, elapsed time and neighbour count, the default's estimate at the shard's start (so the model learns a correction on top of it), the size of the shard's named `inputs`, and the machine's vector (one shared vector unless `predictor_per_machine`). One hidden layer of 48 gives quantiles 0.5 and 0.9 of memory, CPU and remaining time over the next interval and of the peak over the rest of the run. Its high estimates are moved by the calibrator's margins (below).

The forward pass is plain Python over `<home>/queue-<name>-weights.bin`, mapped read-only; its header carries the format version, dimensions, the machine mode and a SHA-256. Without valid weights (absent, older than `predictor_max_age_s`, bad checksum, another version or mode) or a calibrated high estimate (50 runs in the calibrator's window), the default applies, and the reason is logged once per change.

The plan uses one predictor per tick for all shards, through the same admission, floors, declared `mem_gib` rule and backfill; the kill cap and admission control stay on the history. A roll is made once per (shard not started, machine) and kept while the shard waits, so a tick rolls only for shards new to it, and for all after new weights; running shards roll nothing. A tick whose rolls take more than 1 s raises `est_slow`.

`queue predictor` shows the predictor in force and its answer for the running shards.

## The trainer

The trainer (package `dasteam.train`, the extra `dasteam[train]`, the only code importing PyTorch) runs once per queue, as the `trainer` service on the machines in `train_hosts`, at the low class's nice with `train_threads` threads.

- **`queue train-serve`** takes clipped Adam steps on the quantile loss of each run's time series, from the run-data file: each step the runs finished since the last look plus `train_replay` (4) older runs drawn by their fading weights, so rare commands keep being learned. It replaces the weights file whole (its one writer).
- **`queue train-init`** trains afresh on the event and series logs, read-only and in memory, for `--epochs` passes; it is refused while `train-serve` runs.
- Old runs fade with `train_half_life_h` (0, the default: no fading); `train_exclude` names runs to skip, by machine (`all`, or `before <time>`).
- The trainer writes its status (`queue-<name>-train-status.json`: runs learned per machine, steps, loss by hour) with each weights write, and its loss over time to `<logs>/queue-<name>-train.jsonl`.

## Shadow predictions and calibration

With `predictor_shadow = true` and valid weights, the dispatcher asks both the model and the default about each shard it starts and, when the shard ends, logs both beside the outcome in `<logs>/queue-<name>-shadow.jsonl`. The shadow decides nothing.

The model's high estimates of peak, CPU and remaining time are calibrated by split conformal prediction: each is moved, in `log1p` units, by the margin that would have made it cover 90 % of the runs scored in the last two hours (none before 50 runs). The dispatcher holds one calibrator, used by the shadow and by the model predictor alike.

## Tagged workload identity

The queue records the admitted workload key alongside the legacy command and family
keys in each tagged attempt's history row. A row without one keeps the command key only
and contributes to family and global fallback. The queue starts collecting tagged rows even with the feature off.

Set `workload_identity = true` under a queue to opt in. To begin with a single
profile, list its exact name in `workload_identity_profiles`. An empty list
allows all tagged profiles. Eligible shards use the
profile and ordered items digest for exact memory history. Their memory estimate
still uses the existing family and global fallbacks, censoring, reservation target,
and declaration handling. CPU and duration estimates, shard kill caps, execution
commands, build keys, and legacy log fields use their existing inputs. Untagged
shards stay on the legacy path.

With the model selected, tagged shards use a separate workload-v2 predictor for
memory. Its input includes the digest, item tokens, named category tokens,
and named quantity embeddings scaled by `log(1 + quantity)`.
The recipe defines the units for each name. A supplied zero gets a token and an
omitted quantity contributes none. The model still receives the declared profile,
existing measured input size and worker and neighbour context. All four
default inputs use the workload digest with existing family and global
fallbacks. That includes the history-derived cap used in the model's upper
default input. Admission and containment continue to use the legacy shard
cap. Commands and output destinations are absent from the tagged
shard's own feature list. Untagged neighbours use a namespaced legacy token list.

The workload model collects its training inputs where `workload_identity` and
`workload_identity_profiles` enable it. An optional prediction failure leaves the start
and its available training inputs intact.

#### Fixed collection window

New versioned records require a local permit in addition to
`workload_identity`. The operator defines one absolute UTC deadline before
starting the dispatcher. Create the permit in the dispatcher's own clock
namespace and native state directory. For example, from the approved
checkout:

```sh
PYTHONPATH=src python3 - /path/to/state default <deadline, as YYYY-MM-DDTHH:MM:SSZ> <<'PYTHON'
from datetime import datetime, timezone
from pathlib import Path
import sys
from dasteam.queue.collection_window import arm, permit_path

deadline = datetime.fromisoformat(sys.argv[3])
if deadline.utcoffset() != timezone.utc.utcoffset(None):
    raise SystemExit("the deadline must be in UTC")
arm(permit_path(Path(sys.argv[1]), sys.argv[2]), deadline.timestamp())
PYTHON
```

The permit also stores the boot identity and the corresponding deadline
on the suspend-inclusive boot clock. Both clocks must still be before their
deadlines. The absolute deadline assumes the wall clock was accurate when
the operator created the permit. The dispatcher checks at startup and at each start, including a
final check before logging a prepared payload. Same-boot restarts reuse
the original deadlines. A changed boot, unavailable boot clock, invalid
permit, or missing permit closes collection. This prototype requires
`CLOCK_BOOTTIME` and a native boot identity. The dispatcher never creates
or extends a permit. A remote worker may receive its start assignment
later than the dispatcher records that decision.

To stop early, run the following on the dispatcher machine. Collection
stops for subsequent start decisions. The dispatcher still processes
receipts for already-recorded starts, including after restart when the
start is in its event replay window. Older retained starts can be combined
with the series logs by the offline trainer.

```sh
PYTHONPATH=src python3 - /path/to/state default <<'PYTHON'
from pathlib import Path
import sys
from dasteam.queue.collection_window import permit_path, stop

stop(permit_path(Path(sys.argv[1]), sys.argv[2]))
PYTHON
```

Observed expiry removes the permit and syncs the directory. If the removal
cannot be made durable, the current dispatcher still closes collection.
Before restarting after a revocation error, verify durable removal. A
storage rollback that restores an old permit is outside the guarantee.
A forward wall-clock excursion between checks may go unobserved, but
cannot extend the boot-clock deadline. On reboot, a new collection requires
a new explicit permit. Do not replace an active permit in place.

For a binary rollback to a release that predates these checks, stop the
dispatcher, durably remove the permit, and disable the workload flags
before launching the prior release. Retained workload starts and series
still support offline reconstruction in the newer release. The permit
does not change admission, placement, or the ordinary tagged history rows.

Workload identity records a versioned `workload_model` entry with
each eligible start. The entry records the exact neighbour token lists used in
the workload roll, including any context retained with a cached prediction.
Both online training records and the offline rebuild use that snapshot at
every slot, matching the roll's fixed neighbour context. Later starts remain in
the event log. Starts that lack the snapshot are skipped and counted during offline training.
The workload model keeps its own `workload-v2-roll` directory and weights flag for training and
calibration. To train the workload model, use `queue train-init --workload-model`
after recording representative runs. The trainer requires a matching versioned
start for each training series. It writes weights under `<state>/workload-v2-roll/`.
Both `train-init` and `train-serve` select the original model by default.
`queue train-serve --workload-model` follows the separate workload-v2 run store.
The feature flag embedded in each weights file protects against opening a legacy
file in the workload-v2 path or the reverse. A tagged training record that
exceeds the online ring's slot size remains available via the logs for
`train-init --workload-model`. The dispatcher records a `workload_training_drop`
event with the attempt and reason. Separate shadow
scores under `<logs>/workload-v2-roll/` calibrate the new weights when
`predictor_shadow` is enabled. A tagged shard uses its workload-aware history
estimate until valid workload-v2 weights and sufficient calibration are available.
CPU and duration use the legacy predictor. A legacy weights file belongs only in the
legacy location; the workload model (version 2) has its own checkpoints, training and
calibration paths.

To roll back, set `workload_identity = false` and restart the dispatcher. New
starts select the legacy model and memory keys, and collection stops. Running attempts retain the
estimate recorded at their start. Both history keys remain available for later
use, and no database rewrite or legacy weight reset is needed.

## Evaluating by replay

Settings are chosen by replaying the queue's own history, split in time and never at random:

- **`queue train-eval [--half-life H] [--replay K] [--cutoff T] [--logs DIR]`** trains as `train-init` would up to the cutoff (default: the start of the most recent 20 % of runs), then follows the rest as `train-serve` does, and scores each later run at its start as the shadow does: median error of the typical estimate and coverage of the high one, for peak, CPU and remaining time, for the calibrated model, the raw model and the default. It also reports how fast the model learns a command it had not seen. It is read-only; `--logs` reads a frozen copy.
- **The switch rule** (`holdout.switch_rule`): the queue moves to the model only when, on each of peak, CPU and remaining time, the calibrated model's high estimate covers at least 90 % and its typical error is at most the default's. `train-eval` ends with this verdict.
- The memory spread's constants (the t's degrees of freedom, the windows) were chosen the same way: by replaying recorded starts and counting the share of runs past their reservation at the target `alpha`.

## The model's status

`queue predictor` (`--window hour|day`, `--machines`, `--details`), the dashboard's Model card and `dasteam top` state in plain words whether the model is shadowing, active, not ready or off; when the current weights went live; per window and machine the typical error of model and default and how often their high estimate holds (target 90 %), with a verdict; the hourly trend; and the training window.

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

Admission stays on the combined reservation while
the flag is off. With the flag on, a qualifying shard with a charge key reserves the
capped private bound and is charged once on that key. The machine commits the smaller of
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
maximum per checkout is an assumption: shards of one tree that map disjoint libraries (two
packages of one workspace) can need more than that maximum. Two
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

For a build, use producer-verified logical items such as `["lake", "LibA", "LibB"]`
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

## Settings

Per queue (`[queues.<name>]` in `config.toml`):

| Key | Default | Meaning |
|---|---|---|
| `mem_exceed_target` | 0.02 | Share of runs allowed past their reservation, in (0, 0.5) |
| `mem_pending_factor` | 1.0 | Weight of the running shards' growth to their typical peak |
| `predictor` | `default` | `default` or `model` |
| `predictor_max_age_s` | 86400 | Weights older than this are stale |
| `predictor_per_machine` | false | A model vector per machine |
| `predictor_shadow` | false | Log model and default predictions beside outcomes |
| `workload_identity` | false | Use tagged workload memory history and the versioned workload predictor |
| `workload_identity_profiles` | `[]` | Allowlisted profiles for workload identity. An empty list allows every tagged profile |
| `train_hosts` | `[]` | Hosts where `dasteam up` runs the trainer |
| `train_threads` | 2 | PyTorch threads |
| `train_replay` | 4 | Older runs replayed per online step (0: none) |
| `train_half_life_h` | 0 | Fading of old runs in hours (0: none) |
| `train_exclude` | `{}` | `{ <machine> = "all" }` or `{ <machine> = "before <ISO time with offset>" }` |