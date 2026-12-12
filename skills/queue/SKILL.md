---
name: queue
description: Schedule builds, tests, benchmarks, and gates via `queue` (`queue.toml` DAG scheduler) and size non-queue CPU/memory work portably across macOS and Linux.
---

# Shared Machine & Job Queue (`queue`)

## 1. Use `queue` first
Route every non-trivial build, test suite, benchmark, or verification run through `queue`. Work run outside `queue` is invisible to its memory floor and fair-share admission.

- **Repo with `queue.toml` (1-call workflow):**
  ```bash
  queue graph                                           # list recipes & nodes
  queue run <recipe> [--param k=v] [--prio P] --wait    # compile, submit, wait
  ```
  To author or edit a project's `queue.toml` (nodes, generators, recipes, services), read [queue.toml reference](references/queue-toml.md).
- **Short one-off command** (<5 min):
  ```bash
  queue submit --prio medium --cores 4 --cwd <dir> [--writes <p>|--no-writes] --wait -- <cmd...>
  ```
- **Custom multi-shard DAG** (steps >5 min must split into 30–90s shards, or declare `long`; **no shard may run over 30 min**: it is refused or killed whatever it declares):
  ```bash
  queue submit --manifest <file|-> [--notify <Name> --on-fail-only]
  ```
- **Split work as finely as it naturally divides:** the queue balances by starting shards, never by growing one. Give independent items (fixtures, modules, seeds, sweep points) a shard each, with `after` only for real dependencies, not one shard running its own worker pool or loop: a fixed pool cannot spread over an idle machine and keeps its cores when the machine is busy. Stop where a shard would do mere seconds of work or repeat a costly setup; group such items a few per shard.
- **Wait without polling:** a job's result is mailed to its submitter (`--who`, by default your joined name), so a team member simply keeps its `msg wait` listener. A failure is mailed at once; a success waits while you have other jobs in the queue and comes in one mail with theirs when your last one ends (at most 5 minutes later). `--notify <Name>` or `--each-result` mails each result at once. To block on one job, run one `queue wait <id>` (or submit with `--wait`):
  - **Claude Code:** run it in the background; you get one notification when it ends (a foreground wait is moved to the background after a few minutes anyway).
  - **Codex / agy:** one blocking `queue wait <id>` in the shell.
  - **Sub-agents (any CLI):** `queue wait <id>` in the foreground; it returns after about 3 minutes with the progress and exit 75 while the job runs: run the same command again, nothing else.
  Never loop on `queue list/show/status`, `sleep`, until-loops or a polling Monitor, and never send `QUEUED` mail. Inspect failures with `queue show <id>` (brief + focused error lines by default; `--full` for raw tails).

### Minimal Job Manifest (JSON or TOML)
```json
{
  "version": 1,
  "label": "short description",
  "workspace": "/path/to/repo",
  "env": {"KEY": "VALUE"},
  "defaults": {"cores": 4, "idempotent": true, "timeout_s": 300},
  "shards": [
    {"id": "build", "kind": "build", "cmd": ["cargo", "build"], "outputs": ["target"]},
    {"id": "test-1", "kind": "task", "after": ["build"], "cmd": ["cargo", "test", "foo"]}
  ]
}
```
- **Low priority never holds others:** a `--prio low` shard that does not fit just waits for room.
- **High priority needs an architect's yes:** `--prio high --reason "<why>"`; the job runs as `medium` (`queue list`: `high?`) until `queue approve`; `queue deny` keeps it at medium.
- **Project rules:** a `queue.toml` may refuse, warn about, or lower the priority of commands at submit time. Run what a refusal says instead; override only with `--allow "<reason>"` (stored with the job).
- **Hints:** submission notes on stderr (`long` dropped when history says the command is short, writes that overlap another job's, a 3rd similar job in 10 min: submit them as one manifest) and the result's `cores:`/`long:`/`ran Ns` lines say how to declare the next job.
- **Name the submitter:** a job without one is rejected. Pass `--who <Name>` unless the shell is a joined `msg` session (or sets `QUEUE_WHO` / `DASTEAM_AS`).
- **Memory:** learned from measured private footprint (shell wrappers are unwrapped automatically; set `"profile": "<name>"` or `--profile` to group custom commands). If you know a shard needs less than history suggests, declare it (`--mem <GiB>`, manifest `mem_gib`): admission uses the lower of the two. Growing past it is allowed; under host/queue pressure an `idempotent` shard is re-queued cleanly instead of failing, while per-shard runaway caps (24 GiB) always fail. Do not declare memory you have not measured.
- Exclusive shards (`"pools": {"exclusive": 1}`) stop the whole machine, so they are rare: wall time is seldom the goal, and A/B comparisons interleaved in one job need no quiet machine. One needs a reason (`--exclusive "<why>"` on `queue run`/`submit`; one approval covers it and `--prio high`) and waits (`wait=approval`) until an architect of the job's team runs `queue approve <job>` (or `queue deny <job> "<reason>"`, which cancels it). Never place the queue on `HOLD` without owner approval.

## Trains
A validation train (see the team skill, `references/trains.md`) is a set of queue jobs on one tree. Resource rules for it:

- **Snapshot the tree per departure.** Jobs of one departure run against a fixed commit in their own scratch tree, never against a tree someone is still composing. The report names that commit.
- **Separate composing from measuring.** One operator applies changes and runs each step's own controls; another runs the departure's suites and prepares the tables. Neither waits on the other's jobs.
- **Normal priority, short shards.** A train is routine work: default priority, split as finely as it divides. `high` needs the architect's yes like any other job.
- **Submit under the operator's name** (`--who`), so results are mailed to the operator who reports the departure; the report, not the job mail, goes to the authors.
- **Bisecting a red control** is one job per candidate commit, submitted together; do not walk the commits one job at a time.
- **Comparing two trees** (a candidate against its parent) needs both sides captured by the same runner in the same way; record the runner and its definition of "equal" with the result.

## 2. Work outside `queue` (portable macOS + Linux)
- Size concurrency via the portable 1-line helper instead of manual `vmstat`/`free` parsing:
  ```bash
  dasteam load --tier high|medium|low [--mem-per-job 2]
  ```
- Floors: **high** (25% idle CPU, 6 GB free, nice 0), **medium** (45%, 10 GB, nice 10), **low** (65%, 16 GB, nice 19).
- Delegate priority only; scale back on `backoff`; never use `SIGSTOP`/`SIGCONT`; demote with `nice`/`renice` (remember demotion does not free memory).
