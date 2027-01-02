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
- [The outcome log and calibration](#the-outcome-log-and-calibration)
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
- **Expected seconds**: the median wall time of the command's (else its family's) last 20 successful runs.
- **Cores**: the CPU seconds of the command's (else its family's) last 20 runs over their wall seconds, so a real build counts for the time it runs and one with nothing to do for its second. A run whose machine's CPU was full or throttled for at least half of it, or that its own CPU limit ([queue.md](queue.md#a-cpu-limit-per-shard)) throttled for at least half of it (both `cpu_contended`), used what it was given: such runs (and older ones, of which that is not known) are averaged apart and only raise the figure. A command with no other runs, nor three in its family, counts for at least one core, or its declared cores if fewer: commands that are always starved would else count for ever less. The model's cores are at least this figure.
- **A build's seconds and cores** are of one kind of its runs: [below](#two-estimates-for-a-build).
- **Mean memory**: the median of the recent runs' time-averaged memory, once 3 runs have it.

The dispatcher keeps the history from tick to tick: each tick it reads only the runs recorded since the last one (by primary key) and drops those that left the window. It rebuilds from the whole window only when a row was deleted or changed (counted by triggers in `shard_history_rewrites`), the last id went back, a run was recorded out of order, or the window's start went back. Cost per tick: O(new runs + runs leaving the window), instead of O(window).

A tick asks the history for every waiting shard on every machine, so what an estimate needs of a command's or family's runs (its last 20 peaks, means, times and cores, its largest mapped size, its kill floor) is derived once per change of those runs and kept (`History._of_runs`), never read from the runs again per shard. A new lookup must do the same: a family holds tens of thousands of runs. Nor may a run that leaves the 7-day window cost a pass over it: a past run's private typical is kept with the oldest run it was made from (`queue/private_typicals.py`), and only the typicals and fits made from a run that left are made again (`tests/test_private_typicals.py`). `tests/test_tick_work.py` counts the history rows a plan reads and the calls it makes at a backlog of 800 shards, and fails when either grows with the backlog.

### Two estimates for a build

A build command's runs are of two kinds: about a second where its outputs are there already, minutes where they are not. One median over both fits neither, so a build has two estimates, chosen per host (`queue/build_estimates.py`). They replace the predictor's seconds and cores, the default's or the model's; memory stays the predictor's.

- **The record** is "this host has built this command on these inputs": a successful run in the history with the same `build_inputs` on the same `worker`. `build_inputs` is a digest of the normalized command and of the Git trees of the directories the build and the builds before it work in, taken at submit from the job's commit. A run stored before these columns has none and counts as "must build", as does a host's first run, a host after a rename, and a job submitted by older code. The record does not see a cache that was pruned since. Whether it held is stored with the run (`outputs_there`).
- **A build with `bound_outputs`** has no `build_inputs`: its outputs are in one checkout, which the host does not tell. It always counts as "must build".
- **With the record**: the median seconds and the cores of the last 20 successful runs that used at most 10 CPU seconds (a no-op).
- **Without it**: those of the last 20 that used more, if at least a quarter of the last 20 successful runs without the record did; else the no-op's, since many builds find nothing to do for reasons the record does not see.
- The runs are the command's, else (fewer than 3 of that kind) its family's; with fewer than 3 there too the predictor's figures stand.

A build's declared timeout is raised by the same runs ([queue.md](queue.md#a-builds-timeout)). Cost: the record is a lookup in the history the dispatcher holds, no query; the runs of each kind are derived once per change of the command's or family's runs.

**No estimate is longer than a run may last**: `max_shard_s` times 3, the most a machine's timeout factor can be. The model's output is an exponential without a bound of its own, of a sum over the command's tokens, and commands of over a thousand tokens have got up to billions of seconds; an estimate above the limit is cut to it and logged once per attempt (`est_clamped`). It is the physical guard; what the model cannot know is kept out by [the trained range](#the-trained-range) before it.

## Memory reservation

Each shard reserves memory up to a **bound**: the peak that its command's next run passes with a chance of at most `mem_exceed_target` (`alpha`, default 2 %). The rule is in `queue/mem_spread.py`; in short:

- **Score.** A run's score is `s = log1p(peak) - log1p(typ)` (GiB in, `log1p` units out), `typ` the typical peak admission planned the run with. A run ended by a memory path (kernel OOM, the per-shard cap, a floor, thrash or PSI eviction, a preemption) is right-censored: its peak was at least its size at the kill.
- **Fit.** A command's scores are fitted as a Student-t with 2 degrees of freedom, with right-censoring, by EM. A command's fit (its last 50 scored runs) is shrunk by 3 pseudo-runs to its family's (last 200), and that to the global fit (last 2,000, refitted every 200 runs). A command without scored runs takes its family's fit (3 or more runs), else the global one.
- **Order-statistic bound.** Once a command's last `n` scored runs (at most 50) are enough, its own peak sizes bound the next run without assuming a tail: with `r = ceil((1 - alpha) (n + 1))`, the bound is the `r`-th smallest size (GiB), a run ended by a memory path counted as infinite. For exchangeable runs it is the predictive bound for the next run: a next run passes it with a chance of at most `(n + 1 - r) / (n + 1) <= alpha`, whatever their distribution (at 50 runs the largest size, passed with 1 / 51 = 1.96 %). At 2 % that needs 49 or more runs and no memory kill in the window; otherwise the t's quantile at `1 - alpha` applies.
- **Floor.** The reservation is also at least the command's floor: over the same window, the smallest size that at most `floor(alpha * n)` of its runs went above (a killed run counted at the size it reached). With fewer than 50 runs that is the largest; one kill in 50 runs does not lift it.
- **Reservation.** Where the order-statistic bound is defined, `bound = max(typ, size_r)`, `size_r` that bound: no scaling from the typical and no floor (the floor is never above it). Otherwise `bound = max(typ, floor, expm1(log1p(typ) + max(0, s)))`, `s` the t's quantile, and at most the bound of few runs: for a command with 5 to 48 runs and no kill, its largest size times a margin that is 2.9 at 5 runs, 1.5 at 20 and 1 at 49 (`mem_spread.py`, "Bound of few runs"). Either way capped at the shard's cap (a reservation beyond the cap protects nothing).
- **Cap by the command or family.** A key (a command, or a command's tag) has too few runs of its own for the order-statistic bound, or a kill in its window, and then the t's quantile can reserve far above anything its command has been seen to use (61 to 220 GiB for tags of 3 runs or with one kill, cut at the cap 24.0). Where its command (for a tag; else its family) has 49 or more recent runs and no kill among them, the reservation is at most that command's or family's order-statistic bound, combined and private each at its own, unless the key's own runs exceed it or one of them is a kill that widens (below). A key without runs takes it too. A key with an order-statistic bound of its own keeps it. The one place that reads it is `MemSpread.key_bound`. (For qualifying family-only private admission, a separate `W_FAM` p99 floor applies and survives a smaller combined bound; see [Versioned memory measurements](#versioned-memory-measurements).)
- **Kills, by cause.** A run ended by a memory path stores why in the column `censored`: 1 at its own limit (its memory cap, its own cgroup maximum, or the memory of a host on which it ran alone and had taken most of the room, [scheduling.md](scheduling.md#a-shard-starts-where-its-memory-fits)), 2 for the pressure of its host (a pressure eviction, any other queue memory kill of a shard inside its reservation). A kill at its own limit leaves its size unknown above what it reached, so it widens as above, also past the bound of its command or family. A kill for host pressure says nothing about the key: it is not one of its runs unless it reached more than that bound, and then it widens as any kill does. A row of another or unknown cause (every row recorded before the cause was) counts as at its own limit (`mem_spread.kill_widens`).

Why the sizes and not the scores: a bound on the scores, scaled from the typical, assumes that `peak / typical` is one distribution across a command's runs. A key that mixes no-op runs (0.14 GiB) and real builds (5 to 7 GiB) breaks that: a build planned at the no-ops' typical has a large score, and scaled from a larger typical it reserved 10 to 24 GiB, where the sizes themselves bound the next run at the largest real build. The typical still drives admission. The guarantee holds per command only as far as its runs are exchangeable: fixture sweeps, one command over many fixtures in order, passed the bound at 3 to 3.7 % in a replay of 15,102 starts (2.0 % for commands with 49 to 99 runs). Telling those runs apart needs a finer command identity (backlog task 3385), not a larger bound.

So a kill at its own limit widens its key's reservation (and ends its order-statistic bound until the kill leaves the window) and leaves its typical peak alone; one for host pressure does so only past the bound of its command or family. Until the global fit has 50 scored runs, the bound is the predictor's own high estimate (the 75th percentile of recent peaks plus 25 %, capped by the largest).

A declared `mem_gib` caps a measured estimate and replaces a guessed one; it never raises a measured one.

### A command with few runs

The bound of a command without runs comes from the spread of all commands, and is then often most of a machine. Where the machine's kernel holds each shard to a memory cap of its own (`containment` `cgroupv2`), such a shard gets the benefit of the doubt: it starts as a **doubt run** on a low reservation, and is killed when it goes out of range (`PlanEstimate.doubted`, `History.doubt_size_gib`).

- **Which.** Its memory key is young: fewer than 5 scored runs, none killed at its own limit in the last 50, and no bound of its command or family caps it. It has no declared `mem_gib`, and may be run again: a build, or `idempotent`.
- **Reservation.** Without a run, the 90th percentile of the last 200 runs of its kind (builds, or other shards; of all when fewer than 20 are of that kind); with runs, 1.5 times the largest. At least its typical peak; where that is no less than the bound above, the bound stands.
- **Cap.** Twice the reservation, at least 4 GiB above it, at most the shard's usual cap.
- **Killed.** At that cap it runs again, at most `max_attempts` times, without a failure of the job. The kill is recorded as one at its own limit, so the command is not young any more and reserves the bound above, at least the size it had reached. So does a kill for the pressure of its host once it is above its reservation.

On a machine without such caps nothing changes: the estimate is per machine, so one shard may be a doubt run on one and cautious on another. The `start` event's `est` has `src` `doubt`, `doubt_cap` and `cautious`; the `kill` event has `reason` `doubt_cap`; `queue predictor` counts the doubt runs started, killed, and passed when run again. `mem_doubt = false` turns it off.


## Admission

A host's memory room is `min(headroom - mem_reserve_gib, queue_mem_room - mem_cgroup_reserve_gib)`, where headroom is available memory less reclaimable kernel slab (capped by a container's cgroup limit) and the queue's room is its cgroup limit less its working set.

A new shard is admitted when the running shards' committed memory plus its own fits the room:

- A command with 3 or more runs that measured their mean memory is expected to hold that mean: its growth term is `max(0, mean - mem)`, its tail the distance from the mean to the bound. A command at its peak only briefly reserves little; a steady one nearly its peak.
- Otherwise the running shards' uncommitted growth is `min(sum(bound - mem), mem_pending_factor * sum(max(0, typical - mem)) + sqrt(sum over families F of (sum over the shards of F of max(0, bound - max(mem, typical)))^2))`: the tails of the shards of one key family add linearly, those of different families in quadrature. A shard without a key family is its own family.

Since every bound is its shard's peak at the same quantile, for independent shards the quadrature of the tails is the sum's tail at that quantile: the factor on it is 1. Shards of one key family are not independent: they run the same command on the same fixtures, in the same phase, and peak together (2026-12-24: twelve verify shards of one family were admitted at once because their tails, added as if independent, came to 7 GiB where they add to 24; they then held 42-46 GiB and the host fell below its floor). Their tails therefore add linearly. (The former `mem_tail_k` is ignored and named at the dispatcher's start.) An empty machine is held to its room as any other is; only a need above the room of every machine that may run it starts on the largest of them while that is empty, once its room is at least 1 GiB ([scheduling.md](scheduling.md#a-shard-starts-where-its-memory-fits)).

With `private_memory_admission`, a qualifying shard's bound is the spread reservation of that level's private typical, and the mapped files of its checkout are one charge beside `committed_mem_gib`: linear, not scaled by `mem_pending_factor`, and outside the tail quadrature ([Versioned memory measurements](#versioned-memory-measurements)).

## Start estimates

A running shard is planned with the estimate made at its start (typical and reserved peak, mean memory, cores, expected seconds), not with the history grown since. The `start` event records it, so a restarted dispatcher reads the running shards' estimates back from the event log; a shard whose start it does not find gets the default estimate.

## The predictor: default or model

A predictor answers what a set of shards will need on a machine over the next minutes: memory and CPU at a typical and a high level, remaining time, and the peak memory over the rest of the run. `[queues.<q>] predictor` picks it:

- **`default`**: the history above.
- **`model`**: a learned model, one for every shard. Its inputs are the shard's model tokens (hashed into 1,024 buckets of 16-dimensional vectors, plus its profile's): for a shard with a workload tag ([below](#tagged-workload-identity)) its workload tokens, else its command tokens, each prefixed `legacy:`; the mean vector of the other shards on the machine, elapsed time and neighbour count, the default's estimate at the shard's start (so the model learns a correction on top of it), the size of the shard's named `inputs`, and the machine's vector (zero for every machine unless `predictor_per_machine`; [below](#per-machine-vectors)). One hidden layer of 48 gives quantiles 0.5 and 0.9 of memory, CPU and remaining time over the next interval and of the peak over the rest of the run. Its high estimates are moved by the calibrator's margins (below).

**The model's peak memory is a difference to the history's estimate.** The network's hidden layer gives two learned values for it, which are added, in `log1p` units, to the default's estimate at the shard's start (the typical and the high peak above, as the start event records them, rounded to 0.01 GiB). A model that has learned no difference answers exactly the history's estimate. A command without history gets a difference to what the default falls back on: its family's runs, else the queue's recent runs, else 2 GiB typical and 4 GiB high. The differences read the hidden layer but do not train it, so memory, CPU and remaining time are the same as without them. With `memory_predictor = "history"` admission reserves by the history and this peak is only logged and scored.

The forward pass is plain Python over `<home>/queue-<name>-weights.bin`, mapped read-only; its header carries the format version, dimensions, the machine mode and a SHA-256, and the machine names with their rows follow the parameters. A version 7 file, from before the peak was a difference, is read with zero differences: its other outputs are unchanged, and the trainer's next write is a version 8 file, which older code refuses. Keep a copy of the version 7 file to be able to return to that code: its trainer starts afresh on a version 8 file. Version 9 adds the trained range ([below](#the-trained-range)); a version 8 file reads as unbounded, and a trainer that resumes one writes it unbounded. A file from before the one vocabulary (version 5 or older) or with the flag of the retired separate workload model is invalid and says why. Without valid weights (absent, older than `predictor_max_age_s`, bad checksum, another version or mode) or a calibrated high estimate (50 runs in the calibrator's window), the default applies, and the reason is logged once per change.

The plan uses one predictor per tick for all shards, through the same admission, floors, declared `mem_gib` rule and backfill; the kill cap and admission control stay on the history. A roll is made once per (shard not started, machine) and kept while the shard waits, so a tick rolls the shards new to it. After new weights, or when new runs change a shard's default estimate (an input of the model), kept rolls are made again, at most 100 a tick and the oldest first (`estimator.REFRESH_ROLLS`): the trainer replaces the weights every few seconds, and each would else roll every waiting shard in one tick. What the history bounds (floors, spreads, private sizes) is read anew with every run. Running shards roll nothing. A tick whose rolls take more than 1 s raises `est_slow`.

### The trained range

The network's outputs are `expm1` of a linear function of the sum of the command's token vectors, and nothing bounds them: a command with over a thousand tokens (a build naming every module) is a sum far beyond any the model was fitted to, and its outputs are meaningless (up to billions of seconds, thousands of GiB, millions of cores; the history of the same command says a few seconds). So the model answers only within what it has seen.

- **The range.** The trainer keeps, for each of the 8 outputs, the largest `log1p` target it has fitted that output to (the target of a quantity is the same for its two quantiles): the memory, CPU and remaining time of any slot of a run it learned from, and the peak. A run it does not learn from (cancelled, excluded, outside the vocabulary, without a default's estimate) does not widen it. The 8 maxima follow the parameters in the weights file (format version 9; stored as float32, rounded up) and are widened by every run the trainer learns from, also after a resume.
- **Out of range is no answer, by quantity.** A quantity is answered only when both its quantiles are within the range (with the high quantile at 4,989,948 cores, the median of the same quantity is no answer either). A figure above its maximum is not clamped to it (the maximum is as wrong as the output) and not used: it is the history's, as where the model has no answer. `ModelWeights.answered` gives, for the 8 outputs, one answer per quantity, and `model_plan_estimate` takes from `History` what each output that is not an answer made:

  | Quantity (outputs) | Plan figure made of it | When not answered |
  |---|---|---|
  | Memory (0, 1) | the mean memory (0) | the history's mean memory |
  | CPU (2, 3) | the cores (2) | the cores of `History.shard_estimate` |
  | Remaining time (4, 5) | the expected seconds (4) | the seconds of `History.shard_estimate` |
  | Peak memory (6, 7) | the typical and reserved memory (6, 7) | all the memory fields as for `memory_predictor = "history"` |

  The raw roll, which the outcome log and the calibrator read, is not changed.
- **Unbounded.** A file before version 9 has no range, and a trainer that resumes one cannot know what it was trained on: it keeps the range unbounded (infinity, `max(inf, x)` stays infinity) and writes it so. Retraining from scratch (`queue train-init`) records the range, but changes every estimate. To give weights a range without changing them, run `queue train-range` ([operations](operations.md): version 9 of the weights format): it takes the range of the runs `train-init` would learn from (`train.init.selected`: finished, with a series, not excluded, with a default's estimate, started since the event log) over the queue's logs, and rewrites the file as version 9 with the parameters, machine names, step count and time byte for byte the same (`model_weights.with_limits`), so every answer inside the range is what it was.
- **The limit of a run stays.** The estimate is still cut to the longest a run may last (below), for what is inside the range and wrong: the range keeps out only what the model cannot know.

`queue predictor` shows the predictor in force and its answer for the running shards.

### Per-machine vectors

Machines differ in how long a command runs and what it takes, not only in capacity: another chip, instruction set or operating system changes both. With `predictor_per_machine` the model has a vector of 4 values per machine, which moves its estimates for that machine; everything else it learns is shared.

- **Rows by assignment.** The weights file holds a table from machine name to row (16 rows). A machine gets the first free row at the first run the trainer learns from it, and keeps it; no two machines share one. A machine without a row (not learned from yet, or the table full, which the trainer logs) has the zero vector.
- **Switching on needs no retraining.** Every row starts at zero, which is what a machine-generic model uses for every machine. So the trainer, restarted with the setting on, resumes the machine-generic weights, writes them at once as per-machine ones with the same predictions, and the rows then learn from the runs that finish. Restart the trainer and the dispatcher together: each refuses the other mode's file.
- **Switching off starts afresh**: the shared weights have by then adjusted to the vectors. Keep a copy of the weights file from before the switch to be able to return to it.
- **The default's estimate is not per machine.** The history is kept per command over the runs of all machines, and this estimate is an input of the model: a slower machine's runs move it for the others, and the model corrects for that through the machine's vector.

## The trainer

The trainer (package `dasteam.train`, the extra `dasteam[train]`, the only code importing PyTorch) runs once per queue, as the `trainer` service on the machines in `train_hosts`, at the low class's nice with `train_threads` threads. It trains the one model from every shard's run.

- **`queue train-serve`** takes clipped Adam steps on the quantile loss of each run's time series, from the run-data file: each step the runs finished since the last look plus `train_replay` (4) older runs drawn by their fading weights, so rare commands keep being learned. It replaces the weights file whole (its one writer).
- **`queue train-init`** trains afresh on the event and series logs, read-only and in memory, for `--epochs` passes; it is refused while `train-serve` runs.
- Each run's training record is built from the logs alone, by the neighbour tracker the dispatcher rolls with: its model tokens and key from the fields its `start` event and series line carry, and as neighbours the runs that ran beside it (those of the run, not those of the roll its start was planned with, which a cached roll may have made earlier). A tagged run whose series line predates the workload fields trains as untagged.
- The trainer records the trained range of the outputs ([above](#the-trained-range)) with each weights write; `queue train-init` over the logs records the range of the runs it uses; `queue train-range` takes that range over the logs for existing weights, without training (refused while `train-serve` runs, as `train-init` is).
- Old runs fade with `train_half_life_h` (0, the default: no fading); `train_exclude` names runs to skip, by machine (`all`, or `before <time>`).
- The trainer writes its status (`queue-<name>-train-status.json`: runs learned per machine, steps, loss by hour) with each weights write, and its loss over time to `<logs>/queue-<name>-train.jsonl`.

## The outcome log and calibration

Whenever valid weights exist, whatever predictor is in force, the dispatcher has both the model and the default predict each shard it starts (the start event records them as `predicted`) and, when the shard ends, logs both beside the outcome in `<logs>/queue-<name>-outcomes.jsonl`. So each line has the model's peak memory (`raw`, and `model` with the calibrated high value; typical and high at the indices 6 and 7) next to the history's (`default`), whichever of them admission reserves by, and `model_version`; a line without one was written before version 8. `queue predictor --details` compares the two in its `memory` line. Under `predictor = model` the model's prediction is the roll the shard was planned with.

The model's high estimates of peak, CPU and remaining time are calibrated by split conformal prediction: each is moved, in `log1p` units, by the margin that would have made it cover 90 % of the runs scored in the last two hours (none before 50 runs). For the peak that is the history's high value plus the learned difference: the margin moves the sum. The window may hold scores of the weights before a change of the model's form, for two hours at most. The dispatcher holds one calibrator, read back from the outcome log at its start, which the log adds to and the model predictor applies. The shadow log of earlier versions (`queue-<name>-shadow.jsonl`) is not read: its scores belong to older weights, and new weights earn their own calibration. A margin that moves does not touch an estimate whose reservation comes from the history ([scheduling.md](scheduling.md#what-a-plan-keeps)).

## Tagged workload identity

A shard may carry a workload tag, its profile and ordered items ([Workload metadata](#workload-metadata)).
Each tagged attempt's history row records the workload key beside the command and family keys,
whether or not the feature is on; a row without one has the command key only and counts toward
the family and global fallbacks.

**Memory history.** `workload_identity = true` under a queue turns it on. A
tagged shard's memory history is then keyed by its profile and items digest, with the same family and
global fallbacks, censoring, reservation target and declaration handling as any shard:

- of a profile in `workload_identity_profiles` (empty: every tagged profile) from the first run;
- of any other profile once its workload has 5 measured runs in the window (not ended by a memory path,
  and with a private peak under private admission). Until then its command's runs plan it, as if untagged;
  under private admission, where the command has no such run, the workload's 1 to 4 own runs come before
  the family: the shard reserves the largest of their private peaks.
  A command key can stand for many workloads (a shell wrapper that ends in `exit $rc` is one command
  whatever it ran), and its bound is then that of the largest of them: 17 runs of up to 19 GiB among
  2,097 reserved 19 GiB for each of 2,007 workloads with a median peak of 0.2 GiB.

CPU and duration estimates, kill caps, commands, build keys and log fields are as without it, and so is
every untagged shard.

These two settings decide only the memory history's key. Admission and containment keep the
shard cap.

**In the model.** The one model knows every tagged shard by its workload, whatever the two
settings say: its tokens are the digest, the item tokens, named category tokens and named
quantities embedded as `log(1 + quantity)` (the recipe defines each name's units; a supplied zero
gets a token, an omitted quantity none), and its profile is the declared one. Commands and output
destinations are no features of a tagged shard. The model's input of the default's estimate is the
default's own for the shard, on its memory key above (one estimate, the one the `start` event
records). An untagged shard, and a neighbour that is not tagged, is known by its command tokens
prefixed `legacy:`.

**Turning it off.** Set `workload_identity = false` and restart the dispatcher: new starts use the
command key for memory; running attempts keep the estimate of their start, and both history keys
stay. The model is unchanged.

## Evaluating by replay

Settings are chosen by replaying the queue's own history, split in time and never at random:

- **`queue train-eval [--half-life H] [--replay K] [--cutoff T] [--logs DIR] [--machine-vectors off|on|switch]`** trains as `train-init` would up to the cutoff (default: the start of the most recent 20 % of runs), then follows the rest as `train-serve` does, and scores each later run at its start as the outcome log does: median error of the typical estimate and coverage of the high one, for peak, CPU and remaining time, for the calibrated model, the raw model and the default. It also reports how fast the model learns a command it had not seen. It is read-only; `--logs` reads a frozen copy; `--machine-vectors switch` trains machine-generic up to the cutoff and per machine from there, as the live switch does, to compare with `off`.
- **The switch rule** (`holdout.switch_rule`): the queue moves to the model only when, on each of peak, CPU and remaining time, the calibrated model's high estimate covers at least 90 % and its typical error is at most the default's. `train-eval` ends with this verdict.
- The memory spread's constants (the t's degrees of freedom, the windows) were chosen the same way: by replaying recorded starts and counting the share of runs past their reservation at the target `alpha`.

## The model's status

`queue predictor` (`--window hour|day`, `--machines`, `--details`), the dashboard's Model card and `dasteam top` state in plain words whether the model is shadowing, active, not ready or off; when the current weights went live; per window and machine the typical error of model and default and how often their high estimate holds (target 90 %), with a verdict; the hourly trend; and the training window.

## Versioned memory measurements

Attempt receipts and run-data records carry `memory_v1`: the sampled private peak, raised where
possible by the largest child's maximum RSS less the largest sampled per-process mapped file size,
and the largest sampled per-process mapped size. Its `source` says whether the peak is an adjusted
RSS measurement (`rss_adjusted`), a conservative RSS fallback (`rss_conservative`) or sampled only
(`sampled_only`). The maximum RSS and the largest mapped sample may come from different processes,
so their difference can understate the private peak; the recorded value is never below the sampled
private peak. Missing mapped data is null, not zero, and where the platform has no such
measurement the RSS fallback stays conservative. A series rebuilt from runs recorded without these
fields marks its sampled private maximum `sampled_only`. Worker status also reports per-tree mapped
samples and the cgroup working set, so a replay can compare `file_mapped` with the charge.

With `private_memory_admission = true` (default false), a qualifying shard reserves the spread of
its private peaks, and the queue charges mapped files once per checkout:

- **Level.** The private typical and the mapped expectation come from one level, the first that
  qualifies (exact, workload, family, global), whether or not the command has a completed run: its own
  runs when they include an `rss_adjusted` mapped figure; else the 1 to 4 runs of its workload, when
  they do ([Tagged workload identity](#tagged-workload-identity)); else its family, when the family has one and
  at least three non-censored private peaks; else the global level, the median of the last 2,000
  non-censored private peaks and the largest adjusted mapped figure among the runs read, made
  again with the global private fit (every 200 runs recorded). `rss_conservative` rows and rows
  without `memory_v1` stay out of the private series; `sampled_only` peaks enter the spread only
  once the history holds an adjusted mapped figure, and a level still needs its own to qualify. A
  level with no private spread fit, or no level with an adjusted mapped figure, keeps the combined
  reservation and adds no tree charge.
- **Bound.** The typical under the same spread rule as the combined reservation (the command
  shrunk to its family, the family to the global private fit, at the same exceedance target), and
  at most the combined reservation of the same start, since a private peak cannot exceed the
  overall one, with three exceptions: combined clipping does not cut a workload's own runs
  (`workload(n)`), the global level (`global(n)`), or the family-only p99 floor below.
  For qualifying family-only admission (`family(n)`, when the command has no qualifying exact runs),
  the bound is floored at the nearest-rank `p99` of the raw valid uncensored private peaks in the
  latest `W_FAM` (200) such samples of the family (`History.family_private_p99_gib`, cached by the
  family history version), with no universal 2 GiB minimum for small homogeneous families.
  That floor is bounded by the shard's cap (`mem_cap_gib`) and any declared `mem_gib`, and survives
  a smaller combined reservation of the same start (a spread estimate above the floor is still
  clipped down to `max(combined_bound_gib, floor)`). Exact commands remain clipped by the combined
  reservation. A run's score compares its private peak with the private typical its level would
  have planned from earlier private peaks (the last twenty, the same median, 0.25 GiB floor and
  rounding), not with the stored combined `typ_gib`; a run with no such typical is not scored, so a
  command on the global level is bounded by the global private fit of the runs scored at their own
  or their family's level. The order statistic applies once the command's own window defines one.
  The workload level has no spread: its bound is the largest private peak of its runs, at most the
  shard's cap, and the combined reservation, which is then the family's, does not cut it.
  A censored run floors its bound: at the private size it recorded when split, else at the total
  size it reached, preserved above the cap, declaration, and family p99 floor.
- **Charge key.** The git checkout the shard's `cwd` belongs to (a `.git` directory or a
  linked-worktree gitfile ends the walk; a verified submodule gitfile does not, so a submodule
  belongs to its owner; a gitfile that cannot be verified is its own root), else the job's
  workspace. On a worker the job id prefixes the key, since each job maps its own copy. A shard
  without a key keeps the combined reservation and adds no tree charge.
- **Charge.** Per key, the largest expected mapped size less the largest size resident in one of
  its shards, at least zero: linear, not scaled by `mem_pending_factor`, and outside the quadrature
  of the private tails. One maximum per checkout assumes the shards of one tree map the same files;
  shards that map disjoint libraries (two packages of one workspace) can need more. Two checkouts
  that share files are both charged.
- **Commitment.** The machine commits the smaller of two upper bounds of the same memory: the
  quadrature of each shard's combined reservation (by key family, as above), with no tree charge (that reservation contains
  the shard's mapped files), and the same sum of the private reservations plus one charge per
  key. One helper computes both wherever a charge enters, so the private side never commits more
  than the combined one.
- **With the model**, cores (at least what the history measured) and expected seconds stay the model's; its memory figures, fitted to
  combined peaks, are replaced for a qualifying shard with a charge key, capped by the model's
  combined bound.
- **The per-shard kill cap** stays on the combined peak (`mem_peak_gib` over `anon_gib`).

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
  `attempt`.

For a build, use producer-verified logical items such as `["lake", "LibA", "LibB"]`
and include meaningful build flags. Keep checkout paths, output directories, attempt IDs and
source revisions out of these items. Opaque wrappers can leave the workload untagged. Build
`categories` may include `build_tree` (`fresh`, `reused` or `unknown`) and `artifact_cache`
(`enabled`, `disabled` or `unknown`). Declare these only from conditions known at submit
time, and omit them if the conditions may change before the attempt starts. The queue's
`tree` placement (`home` or `host`) does not establish whether build artifacts can be reused.

To analyze recorded builds, select build start events with a `key_workload` and their
`workload`. Join the terminal event and any series line by `job`, `shard` and `attempt`.
The terminal records carry optional outcome details and `memory_v1` when measured.
Failed and preempted attempts carry no build outcome and can contribute censored
measurements. An unmatched start or missing peak remains unknown. The outcome fields
are recorded only after execution and are excluded from predictor inputs.

## Settings

Per queue (`[queues.<name>]` in `config.toml`):

| Key | Default | Meaning |
|---|---|---|
| `mem_exceed_target` | 0.02 | Share of runs allowed past their reservation, in (0, 0.5) |
| `mem_doubt` | true | Start a command with few runs on a low reservation where its machine caps each shard's memory ([above](#a-command-with-few-runs)) |
| `mem_pending_factor` | 1.0 | Weight of the running shards' growth to their typical peak |
| `predictor` | `default` | `default` or `model` |
| `predictor_max_age_s` | 86400 | Weights older than this are stale |
| `predictor_per_machine` | false | A model vector per machine ([Per-machine vectors](#per-machine-vectors)) |
| `workload_identity` | false | Key the memory history of tagged shards by their workload |
| `workload_identity_profiles` | `[]` | Profiles whose tagged shards `workload_identity` keys by their workload from its first run; those of any other profile from its 5th measured run. An empty list: every tagged profile from the first |
| `train_hosts` | `[]` | Hosts where `dasteam up` runs the trainer |
| `train_threads` | 2 | PyTorch threads |
| `train_replay` | 4 | Older runs replayed per online step (0: none) |
| `train_half_life_h` | 0 | Fading of old runs in hours (0: none) |
| `train_exclude` | `{}` | `{ <machine> = "all" }` or `{ <machine> = "before <ISO time with offset>" }` |

`predictor_shadow` is no longer read: with valid weights the predictions are always logged beside each outcome. A config that sets it is accepted, and the dispatcher names the key at its start.