---
name: queue
description: Schedule builds, tests, benchmarks, and gates via `queue` (`queue.toml` DAG scheduler) and size non-queue CPU/memory work portably across macOS and Linux.
---

# Shared Machine & Job Queue (`queue`)

Every build, test suite, benchmark or verification run goes through `queue`: work run beside it is invisible to its memory and fair-share admission. A probe of a few seconds stays in your shell. The one other exception: a direct build that the project's own skill or rules name (a queued job cannot update your tree), sized and declared as non-queue work. An agent that does not follow these guidelines is throttled.

## What to submit
| You want to run | Submit |
|---|---|
| Something the project has a recipe for | `queue graph` lists them; `queue run <recipe> [--param k=v]` |
| One short command (under 5 minutes) | `queue submit --cores <n> --cwd <dir> [--writes <path> \| --no-writes --after none] --label "<what>" -- <cmd...>` (`--after none`: it needs no build) |
| Several independent items (fixtures, modules, files, seeds, sweep points, bisect candidates) | One manifest, **one shard per item**: `queue submit --manifest <file\|->` |
| A build, then checks that use it | One manifest: the build shard, then one shard per check with `"after": ["build"]` |
| Tests of a tree you already built | Still one manifest with the builds the tests need as its first shards, each test `"after"` its build (a no-op or a cache hit when built) |
| Every shard that is no build | States `"after"`: the build shards of its own job it needs, or `"after": []` when it needs none; `queue submit` refuses a shard without it |
| A command that needs installed software only some hosts have (PyTorch: `queue train-eval`, `queue train-init`, `queue train-range`; Node; also tests that skip without it) | `requires` names installed software only, never a platform, an architecture or a machine: the scheduler chooses those (owner, 2026-12-29; exception: the infrastructure team's own jobs that test the infrastructure). Its shard states `"requires": ["torch"]` (single command: `--requires torch`, repeated per name), names the dispatcher's `[capabilities]` defines (`queue workers` lists them and which host has each); the job runs only on a host that has them, and waits (`queue show`: `needs torch: ...`) while none online does. Never a host name |
| A trial, a diagnosis or a manager's stopgap that must run on one named host (never to get a faster machine) | `--pin HOST --pin-reason WHY` (manifest: top-level `pin` and `pin_reason`); the reason is required and says which of the three; the host must be the dispatcher's or a registered worker, and the job's team must be in the queue's `pin_teams` (none by default). The pin is shown with you and the reason, and your team's managers get an fyi of it. If shards then wait 10 minutes while another host had room, you and the managers are mailed: `queue unpin JOB` when the reason no longer holds |
| The same check on several trees or commits | One manifest or several jobs, **submitted together**, not one after the other |

### Manifest (JSON or TOML)
```json
{
  "version": 1,
  "label": "short description",
  "workspace": "/path/to/repo",
  "env": {"KEY": "VALUE"},
  "defaults": {"cores": 1, "idempotent": true, "timeout_s": 300},
  "shards": [
    {"id": "build", "kind": "build", "cmd": ["cargo", "build"], "outputs": ["target"]},
    {"id": "test-foo", "after": ["build"], "cmd": ["cargo", "test", "foo"]},
    {"id": "test-bar", "after": ["build"], "cmd": ["cargo", "test", "bar"]},
    {"id": "lint", "after": [], "cmd": ["python3", "scripts/lint.py"]}
  ]
}
```
`queue validate <file>` checks it without submitting. To write or change a project's `queue.toml` (nodes, generators, recipes, services, submit rules), read the [queue.toml reference](references/queue-toml.md).

## Shape and declarations
| Rule | Do | Never |
|---|---|---|
| The queue balances by starting shards | A shard per independent item, each 30–90 seconds of work; group items of mere seconds a few per shard | A loop, a worker pool (`--jobs 8`, `xargs -P`) or several steps chained inside one shard |
| No shard runs over 30 minutes | Split it; declare `"long": "<why>"` only on a shard that really runs over 5 minutes | `long` by default (it is dropped when history says the command is short) |
| `cores` is what the shard uses | 1 for a single-threaded command; the measured number otherwise | 4 or 8 "to be safe": the result mail tells you `declared 8, used 1.0` |
| `writes` is what the shard changes | The narrowest paths it writes | A tree root, when other shards write files under it: they will not run together |
| A recurring command's history is learned under its key | Declare `--profile <name>` / `"profile"` on a shard that recurs with changing arguments or directories; the queue notes one missing | Recurring shards without `profile`: each variant learns alone |
| Memory is learned from measured runs | Declare `--mem <GiB>` / `mem_gib` only when you measured less than history suggests | Declaring memory you have not measured |
| A job failed | Read `queue show <id>` (error lines; `--full` for raw tails), fix the cause, submit once | Submitting the same command again unchanged |

## Priority
| Class | For | How |
|---|---|---|
| `medium` | Everything routine, including checks before a push | The default |
| `low` | Censuses, bisects, sweeps, background gates | `--prio low`: it waits for room and never holds others |
| `high` | A result someone is blocked on right now | `--prio high --reason "<why>"`; runs as `medium` (`high?`) until an architect of your team runs `queue approve <job>`. Submitted while the queue is busy, it starts nothing until approved, and a denial while the queue is busy refuses it as below |
| exclusive | A measurement that needs its host quiet; it runs alone on a host whose machine allows it, the others continue (rare: interleaved A/B runs in one job need none) | `--exclusive "<why>"` with `"pools": {"exclusive": 1}`; waits for `queue approve` (`excl?` in the list, then `excl`); `queue deny` cancels it |

To move a queued or running job to another class: `queue prio <job> high|medium|low` (its submitter, or a manager or architect of its team). Shards not yet started run in the new class from the next plan; running shards keep theirs. `high` needs `--reason "<why>"` and runs as `medium` until approved, as at submit.

Only a manager or architect of any team may `hold` or `resume`: a hold stops every team's work. Never place the queue on `HOLD` without the owner's approval.

## When the queue is busy
When the queue holds more waiting work than it can start soon, `queue submit` and `queue run` refuse with `queue busy` (exit 76). The refused job is not queued, and you get one `queue_room` mail when the queue has room again. `queue list` shows `[BUSY]` and the waiting core-hours.

| When | Do | Never |
|---|---|---|
| A submit returns `queue busy` (exit 76), or `queue wait` does for a high job denied while busy | Set your status to "waiting on queue room". Switch to work without builds: reading, design, review, writing code you do not build. Keep your `msg wait` listener | Resubmitting before the mail; a loop or `sleep`; running the build or test in your shell instead; `--prio high` to get past it |
| The `queue_room` mail arrives | Submit the refused job once, together with anything else you held back, as one manifest | Submitting held-back items one after the other |
| You have no source work left | Report to whoever assigned the work and wait on `msg wait --status "..."` | Heavy work outside `queue` (`dasteam load` does not make it right) |

## Results and waiting
A job's result is mailed to its submitter: a failure at once, successes together when your last job in the queue ends (at most 60 seconds later). So keep your `msg wait` listener and do other work.

| When | Do | Never |
|---|---|---|
| You must block on one job | One `queue wait <id>` (Claude Code: in the background; Codex, agy: blocking) | `queue show`/`list` on a running job, `sleep`, a loop, a polling Monitor |
| `queue wait` returns "run again" (exit 75; sub-agents, every 3 minutes) | Run the same command again | Anything in between |
| You need every result at once | `--each-result`, or `--notify <Name>` | |
| Someone else should get the result | `--notify <Name> [--on-fail-only]` | "Queued" or "saw job X" mail |
| No joined session in this shell | `--who <Name>` (or the prefix `QUEUE_WHO=<Name> queue ...`) | A job without a submitter: it is refused |

Identity precedence is `--who`, `QUEUE_WHO`, the active registered CLI session, then `DASTEAM_AS`. A sub-agent names itself on every queue command that acts (`run`, `submit`, `cancel`, `hold`, `resume`, `wait`, `prio`, `approve`, `deny`): `--who <Name>`, or the one-call prefix `QUEUE_WHO=<Name> queue ...` (an `export` does not persist between Claude Code tool calls). A root with active registered sub-agents must do the same: root and sub-agent shells cannot be distinguished, so an unscoped acting command is refused rather than credited to even an only child. Read-only commands (`list`, `show`, `status`, `workers`, `load`, `graph`, `validate`, ...) use no identity and are never refused; `list --who` only filters by submitter. Inherited `DASTEAM_AS` does not redirect a registered session. `--notify` independently chooses the result recipient.

## What the tool tells you
- **A refusal** naming a `queue.toml` rule: run what it says instead. Override only with `--allow "<reason>"`; the reason is stored with the job.
- **At submit:** "3rd similar job in 10 min" (submit them as one manifest); "writes X contains job J's Y" (they will not run together); "`long` dropped".
- **In the result:** `cores:` (declared against used), `long:` (shards over 5 minutes without it), `ran 4s` (too short to need the queue). Use them for the next job.

## Work outside `queue`
For the little that runs beside it, size it with `dasteam load --tier high|medium|low [--mem-per-job 2]` instead of reading `vmstat` or `free`: it prints how many jobs fit and the `nice` to use. Scale back on `backoff`. Demote with `nice`/`renice` (it does not free memory); never `SIGSTOP`/`SIGCONT`.
