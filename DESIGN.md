# DasTeam Design

DasTeam lets ordinary agent CLI sessions (**Claude Code**, **Codex**, **agy**, **Grok Build**) work as one team on **macOS** and **Linux**, natively or in containers: a mailbox (`msg`), a job queue (`queue`), a monitor, a dashboard, and the hooks and skills that tie them to each CLI.

This document holds the goals, the problems that shaped them, the architecture and the decisions with their reasons. How each part behaves in detail, with its settings, is on the pages under [docs/](docs/); the [README](README.md) is the quick start.

## Contents

1. [Goals](#1-goals)
2. [Design drivers](#2-design-drivers)
3. [Architecture](#3-architecture)
4. [Decisions: the mailbox](#4-decisions-the-mailbox)
5. [Decisions: the queue](#5-decisions-the-queue)
6. [Decisions: monitor, GitHub and dashboard](#6-decisions-monitor-github-and-dashboard)
7. [Decisions: platforms and machines](#7-decisions-platforms-and-machines)
8. [Skills](#8-skills)

---

## 1. Goals

1. **Platform and deployment independence.** Run the same on macOS and Linux, natively and in containers (one container, several sharing a Linux VM volume, or a host bridged to containers), and across hosts. No GNU-only userland, no hard dependency on Linux `/proc`.
2. **Minimal agent token cost, including cold prompt-cache penalties.** No periodic idle wakes. Liveness, wake-ups, stall detection, queue polling and load sampling run in deterministic OS processes, not in LLM turns. Structured state transitions and compact output replace chatter.
3. **Structured state with queries.** One SQLite database (WAL, FTS5) for structured state and token-budgeted queries; large artifacts and logs as files.
4. **A queue for heavy compute.** Project workflows declared once (`queue.toml`) and run in one call; DAG sharding, write-set locking, hierarchical fair share, memory learned from measured runs, admission and placement by prediction, and kernel containment.
5. **Multi-CLI support.** Session binding, zero-token wake-ups, Stop hooks and skill installation behind one adapter layer, so a persona can move between CLIs and models.

---

## 2. Design drivers

Measured on a three-week multi-agent production workload (6-10 concurrent top-level agents, about 100-280 short-lived sub-agents, about 125,000 files and 10 GB across topics), before dasteam:

| Problem | Evidence | Answer |
|---|---|---|
| **Cold prompt-cache burn** | A 20-minute wait timeout woke every idle agent 3 times an hour after the cache TTL (about 5 min) expired; a 10-minute manager liveness timer added 6 an hour (a 3-minute check loop fired 45 idle turns), each a full uncached prefill of a 50k-200k token context. | Indefinite `msg wait` with in-process heartbeats and a non-LLM monitor: no idle LLM turns. |
| **Codex wake overhead** | LLM listener sub-agents looping on 60 s polls burned 60 or more turns an hour per session, hit spend caps and read every message twice. | A zero-token OS watcher (`dasteam watch --cli codex`) that starts a turn through Codex's Unix control socket. |
| **Chatter and wake storms** | In one 45-hour sprint (5,245 messages, up to 575 an hour) 32.9 % were non-substantive (4,271 wasted wakes), including 528 pure ACKs and 499 ceremony notices. Restricting broadcast listening cut wakes an hour by 57.3 % at once. | Non-waking `msg ack`, structured tasks, queue result mail, wake classes, cold-context deferral, burst coalescing, routing by need. |
| **Flat-file scaling** | One topic directory grew to 18,314 top-level files; an append-only seen file collected duplicates from unlocked concurrent appends; presence dotfiles bumped the directory's mtime on every heartbeat and forced full scans every 2 s. | SQLite WAL and FTS5 with a monotonic `seq`, O(1) cursors, presence and listeners in tables, artifacts apart. |
| **CLI parsing and topic drift** | 64 broken messages from unknown flags silently written into bodies; a `--topic` typo silently created an orphan topic; mixed casing split identities. | Strict parsers (one-line error, exit 64), canonical case-insensitive names, explicit `msg topic create`. |
| **Cross-OS and container gaps** | GNU-only tools, Linux `/proc`, container-local `pgrep`, and `ru_maxrss` in KiB on Linux but bytes on macOS (a 1024x mismatch). | A Python 3.11+ package with a platform layer for metrics and containment. |
| **Resource contention and OOMs** | Runs outside any scheduler held 51 GiB; private memory without swap hid zram pressure until the host ran out; monolithic jobs with raised caps reached 51.5 GiB; casual queue holds stalled the whole team. | Memory learned from measured peaks (swap included), active host floor and per-shard caps, fair share, pools, kernel containment, store-backed jobs and history. |
| **Output and prompt bloat** | Status dumps of 100-150 lines a call, 4-6 shell calls per build, over 20 KB of overlapping skill prose loaded every turn. | Compact output by default, one-call `queue run <recipe> --wait`, stdin manifests, skills as tables with references on demand. |

---

## 3. Architecture

### Components

```
 agent CLI sessions                         daemons on a host (dasteam up)
 ┌───────────────┐    msg / queue    ┌─────────────────────────────────────────────┐
 │ Claude Code   │ ────────────────▶ │ state.db (SQLite WAL + FTS5), or the store  │
 │ Codex, agy,   │ ◀── listener ──── │ server (dasteam daemon) in front of it      │
 │ Grok Build    │   (msg wait,      └──▲───────────────▲──────────────▲───────▲───┘
 └──────┬────────┘    dasteam watch)     │               │              │       │
        │ Stop / Subagent hooks   dasteam serve      dispatcher      worker   trainer
        └─────────────────────────(monitor, recovery, (queue serve, (queue   (queue
                                   web, managed        one per       worker,  train-serve,
                                   bridge)             queue)        one per  optional)
                                                            │ run / kill  machine)
                                                            └────────────▶
```
- **`msg`** reads and writes the store directly (or through `dasteam daemon` across kernels). There is no mail server: a message is a row, a wake is a listener noticing a new row.
- **Listeners** (`msg wait`, `dasteam watch`, the `recovery` service for Codex, the Claude channel) block outside the model and end their CLI's wait only for actionable mail.
- **Hooks** run at each turn end (Stop) and at sub-agent start and stop: they hold a member that has no listener or unread mail, register sub-agents, and record the session's model and transcript.
- **The dispatcher** (`queue serve`) is the only scheduler and the only writer of queue state; remote **workers** publish their state and carry out its commands.
- **`dasteam serve`** runs four roles in one process, each with its own lock: **the monitor** turns conditions into deduplicated alerts and polls GitHub; **recovery** keeps Codex listeners alive; **the dashboard** gathers one snapshot and renders it as a web page (or, by hand, in a terminal); a managed team's terminal **bridge**. They are I/O-bound loops. The dispatcher, the worker, the trainer and the store server stay processes of their own: the dispatcher's tick is CPU work that would stall those loops under one interpreter lock, the worker owns the host's queue cgroups, the trainer alone imports PyTorch, and the store server outlives the restarts of the dashboard ([docs/operations.md](docs/operations.md#what-a-restart-interrupts)).
- **The trainer** (optional, PyTorch) learns a model of shard resource use from the run logs, outside the dispatcher.
- **Managed teams** (optional) give every root member a tmux session on the team's host; a terminal **bridge** there attaches the dashboard's terminal cards to them.

A typical task: the manager adds a task (`msg task add`), which mails the owner; the owner's listener wakes it; it acks without waking anyone, runs `queue run build --wait` or submits and goes back to waiting; the dispatcher mails the result; the owner sends a review request, which wakes the reviewer's listener; the Stop hook makes sure every member ends its turn with a listener armed.

### Repository layout

The packages and what each holds:

```
bin/                 launchers (dasteam, msg, queue, dasteam-archive-send) and dasteam-cgroup-setup
src/dasteam/         the `dasteam` command, configuration, identity, levels
  subagents.py       the rule that a sub-agent has a brief and a registration
  adapters/          one adapter per CLI: hooks, transcripts, install, launch command lines
  daemon/            dasteam up/serve, the store server, monitor, GitHub watches, recovery
  fans/              the optional fan service (one stand-alone root program), its install and `dasteam fans`
  managed/           managed teams: commands, tmux, the terminal bridge
  msg/               the mailbox command and its waiting and formatting
  platform/          metrics, containment, locks and processes per platform
  queue/             manifests, the scheduler, dispatcher, worker, runner, checkouts and git
                     server, archives, the predictor and its records
  scratch/           dasteam scratch: report, plans, apply
  store/             the SQLite store (one module per domain) and its remote client
  train/             the trainer (PyTorch)
  tui/               the dashboard: snapshot, terminal view, web page
skills/              team/ and queue/: SKILL.md and references/
docs/                one page per part (see the README)
tests/               unittest suite, one module per feature
```

---

## 4. Decisions: the mailbox

Details: [docs/team.md](docs/team.md), [docs/store.md](docs/store.md).

**4.1 One SQLite file, no server.** State is `state.db` in WAL mode, opened directly by every command. A server would be one more process to keep alive, and every client would depend on it. WAL is unsafe across kernels, so the store refuses virtiofs, NFS, SMB and similar filesystems; only then does `dasteam daemon` bridge the store over HTTP or a Unix socket, with Server-Sent Events for wake-ups.

**4.2 Additive migrations.** The schema migrates forward in place, in one transaction, and only adds (or drops what nothing reads). Several CLIs and services run code of different ages against one file at once; additive steps let the older ones keep working.

**4.3 Listeners outside the model.** A member waits in a blocking command (`msg wait`) or an OS watcher (`dasteam watch` for Codex), never in an LLM loop. Heartbeats are written by that process every 20 s, so liveness costs no turn. One session has one live listener; a second wait queues behind it and takes over when it ends, so a member whose listener is just returning is never without one.

**4.4 Wake by need.** Mail is classified so that only what needs a member wakes it: direct `normal` and `urgent` mail and escalating kinds wake; `--cc`, `fyi` and observed peer mail stay passive while the receiver's prompt cache is cold (idle over 240 s), because waking a cold context costs a full prefill. Bursts are coalesced into one wake. Acknowledgements are a state change (`msg ack`), not mail, and `msg send` refuses mail that is only an acknowledgement. Routing rules (low-traffic members, kinds that carry a task) live in the store, so every client obeys them.

**4.5 Bodies inline only when small.** A wake prints bodies inline when the batch is small (2 KB, 3 messages), else headlines to read selectively; a large body is stored as an artifact with a preview. A member never reads the same text twice.

**4.6 Status that stays true without timers.** Every re-arm of a root member's listener sets its status (`msg wait --status`), so status costs no extra call. A status is stale only after the member has worked 10 minutes past it; a member idling in a wait never goes stale. A stale status is named in notices given for other reasons and never forces a turn on its own.

**4.7 Tasks are structured, and a task is a brief.** Ownership, ACK deadlines, states, backlog and linked PRs are rows, not mail threads. A task's brief fields (goal, done-criterion, cap) make `msg brief` print everything a sub-agent needs, with a worker card, so a sub-agent starts with a fresh context and loads only the skills its brief names (the team skill, and the repository's own): inheriting the parent's context cost 2 to 2.4 times the tokens when measured over a week.

**4.8 Sub-agents wait in slices.** A sub-agent cannot end its turn to wait, and CLIs cut long foreground commands, after which sub-agents were seen polling. So a sub-agent's waits return after 170 s with exit status 75, meaning "run the same command again": one cheap call per slice instead of an improvised loop.

**4.9 Capacity is declared, by level.** A member declares its free slots by level (`--free L7=1,L6=2`) whenever it re-arms; levels come from a table of models and efforts. The monitor tells the managers when slots stay free and the manager assigns work or answers `msg standby`. Without declarations, idle capacity was invisible until someone asked, which costs a turn.

**4.10 Teams talk through managers.** A team-to-team message is stored in the destination topic, addressed to its managers, so it is ordinary direct mail there and no one listens on a foreign topic. A member with a session cannot post into a topic it has not joined. This keeps each team's context its own and puts the decision who acts with the receiving manager.

**4.11 Strict command lines.** An unknown flag or topic is a one-line error (exit 64). Silently accepted flags once ended up in message bodies, and a typo created topics.

**4.12 Owner questions are messages.** A question for the owner is a message of kind `owner_question` plus a small state row; answers, follow-ups and withdrawals are replies that move the state in the same transaction. Asker, team, text and time are stored once, and the exchange reads like any thread.

**4.13 Scratch trees are never deleted by the tool.** Only the owner knows whether a tree holds work. dasteam makes ending without a decision impossible to miss (a held sub-agent stop, a refused retire, an orphan alert) instead.

---

## 5. Decisions: the queue

Details: [docs/queue.md](docs/queue.md), [docs/scheduling.md](docs/scheduling.md), [docs/prediction.md](docs/prediction.md), [docs/workers.md](docs/workers.md).

**5.1 One scheduler, one writer.** The dispatcher is the only process that plans and writes queue state; submitters write a job, workers write their own state. The plan itself is a pure function of the queue state, the history and the machines' measurements, which makes it testable and replayable.

**5.2 Two manifests.** A project declares its builds and tests once as a DAG of nodes, generators and recipes (`queue.toml`), so an agent runs a whole workflow in one call; ad-hoc work comes as a job manifest. Both compile to the same jobs.

**5.3 Rules the tool enforces, not prose.** Checks at submission (a string split into characters, a `long` that is not long, overlapping writes, repeated single submits, project `[[submit.rule]]`s) and hints in the result replaced skill prose that did not change how members submit.

**5.4 Every shard states what it needs: `after`.** A shard that is no build names the build shards of its own job it needs, or none. There is no sharing of builds between jobs: a job is self-contained, so its builds can run again on any machine where a shard needs their outputs, and a re-run build in an already built tree is a Lake no-op or cache hit.

**5.5 Placement per shard, by predicted finish.** Each ready shard goes to the machine where it would finish first: its start is the work queued ahead of it there (running, bound, and placed earlier in the tick, all jobs, in priority order) over the host's cores, or later when the build outputs it needs are not there yet; an exact tie goes to the machine with more free cores. Unstarted shards are placed again each tick, of a long backlog the first of each class and the others in turn (docs/scheduling.md, "What a plan places anew"), so a backlog goes to whichever machine frees first. Run times are learned per command over all machines; only the model can tell machines apart, by a vector per machine (`predictor_per_machine`), and without it only capacity is per machine. Writing tasks of a job with builds stay home, where their writes land. Build outputs are kept per machine: a shard placed on a machine its builds have not run on waits there while they run there, once per job, build and machine; so one job runs on several machines at once. The manifest never names a machine.

**5.6 Capabilities by probe.** A shard that needs installed software states `requires`; each machine probes the names the dispatcher's config defines and publishes what it has. Placement then needs only a set inclusion, and an unknown name is refused at submit. A pin (`pin` with a required `pin_reason`, for a trial, a diagnosis or a manager's stopgap, never to get a faster machine, accepted only from a team in the queue's `pin_teams`, shown with its submitter and reason and mailed to the team's managers) is a machine filter in the same place: its job's shards are eligible only on the pinned machine.

**5.7 Memory reserved at a quantile, learned per command.** Each shard reserves the peak its command's next run passes with a chance of `mem_exceed_target` (2 %): the order-statistic bound of the command's own peak sizes once it has enough runs (no tail assumption, the predictive bound for its next run), else a censored Student-t fit shrunk to its family and the whole queue, and at least an empirical floor. A run killed for memory counts as a lower bound, so a kill widens its command's reservation instead of lowering it. Because every bound is a peak at the same quantile, independent tails add in quadrature with factor 1 (those of shards of one key family, which peak together, add linearly), and a command whose memory averaged over its run is low reserves little. This replaced a fixed tail factor that had no meaning per command.

**5.8 Active memory protection.** Admission is a prediction; the dispatcher also reacts: per-shard caps (kernel-enforced in cgroups), backpressure on swap-out, reclaim or CPU throttling, and eviction under pressure, newest idempotent shards first, re-queued rather than failed. A machine must not run out of memory because a prediction was wrong.

**5.9 Kernel containment where available.** On Linux with cgroup v2 each shard runs in its own cgroup with its memory cap and no swap, the queue under its own limits, and the agents weighted 4:1 above the queue so the queue fills idle CPU and yields it. The limits are re-applied every tick, since a process outside the queue can rewrite them. Only the home that declares it owns the host's cgroups touches them, so a test's temporary home can never change a live queue. Elsewhere process groups do the job.

**5.10 Estimates frozen at start, history kept incrementally.** A running shard is planned with the estimate made at its start, recorded in its start event, so its plan does not drift as history grows and a restarted dispatcher reads it back. The history of finished runs is kept from tick to tick and advanced by the runs recorded since, because rebuilding a week of runs every tick cost most of the tick.

**5.11 A learned model only when it is better.** The default predictor uses the measured history. A learned model (one hidden layer over hashed command tokens, the machine and the default's own estimate) can replace it, but the dispatcher stays free of PyTorch: a separate trainer writes a weights file, the dispatcher runs the forward pass in plain Python, falls back to the default without valid, calibrated weights, and logs both predictions beside outcomes in shadow mode. The switch rule is explicit: the model takes over only when its calibrated high estimate covers at least 90 % and its typical error is at most the default's, on peak, CPU and time, judged by replaying the history split in time.

**5.12 Admission control at submit.** With `busy_core_h` set, the queue refuses new jobs while the work admitted but not started exceeds a limit, and mails each refused submitter once when there is room. An unbounded backlog hides that the team is over capacity; a refusal tells the submitter at once.

**5.13 Approval for exclusive and high priority.** An exclusive shard (a quiet benchmark) or high priority affects everyone, so it needs a reason and an architect's approval. A high job runs as medium until approved and never waits for the decision.

**5.14 The store assigns job ids.** Ids keep their readable form (`MMDD-HHMMSS-xxxx`), but the store picks a free one in the transaction of the insert, since ids drawn by clients collided now and then.

**5.15 Results come by mail, batched.** A job's result is mailed to its submitter; successes wait while the submitter has more jobs in the queue and come in one mail. This replaced status mail and polling of `queue list`.

**5.16 No directory is shared between machines.** A tool reading a directory over a network filesystem pays a round trip per file open. Every shard runs in a checkout of its job's commit on the worker's own disk, and logs and out files reach the coordinator through the worker.

**5.17 A job is a commit.** With a git server (`git_root` on the coordinator, which each machine reaches at its own `[machine] remote`, over ssh or by path), submit turns the workspace, dirty or not, into a commit through a temporary index, never writing the submitter's repository, and pushes it to a bare repository per project on the coordinator under `refs/queue/<job>`. A worker runs every shard in a checkout of its job's commit, leased from a pool per project and reused from job to job, so ignored build outputs stay and builds are incremental; only the job's own repository is replaced, paths outside it are reached as before. A large untracked file, or untracked files that together are large, refuse the submit rather than slowing it. A job that gets no commit (a workspace outside Git, a submodule, a failure of git) runs only on the dispatcher's host.

---

## 6. Decisions: monitor, GitHub and dashboard

Details: [docs/monitor.md](docs/monitor.md), [docs/dashboard.md](docs/dashboard.md), [docs/managed.md](docs/managed.md).

**6.1 A non-LLM monitor.** Overdue ACKs, dead listeners, idle or unresponsive members, free capacity, members down, stuck tasks, stalled shards, a dead dispatcher, low memory or disk: each is a condition the monitor checks in Python and turns into a deduplicated alert. Managers are woken only when a condition trips, not to look.

**6.2 Alerts go to who can act.** An alert about something a member answers for goes to that member first; the rest to the team's managers, machine-wide ones to every team's. A manager's own missing listener goes to its architect or the owner. An alert nobody handles escalates at doubling intervals; a dismissed one stays quiet while its condition holds.

**6.3 Members down are read from transcripts.** A CLI that stopped on a usage limit, an expired login or an API failure does not recover by itself and looks idle. The monitor reads the end of the session's transcript and reports a fixed label and reset time, never transcript text.

**6.4 GitHub by conditional polling.** The monitor polls watched pull requests and runs with ETags, so unchanged answers do not count against the rate limit; a pull request is read once however many members watch it; polling slows in proportion as the token's quota runs low. The events are those `gh event listen` can deliver, so polling can be replaced later. A poll mails before it records the new snapshot, so a crash repeats an event rather than losing it.

**6.5 One snapshot, two views.** The dashboard gathers one snapshot of store and host and renders it as a live web page (pushed over Server-Sent Events) or in a terminal. The page listens on localhost, answers only requests addressed to an allowed host name (DNS rebinding), and writes only with a token only the page can read (CSRF).


**6.6 Managed teams: one tmux session per member.** A managed team is bound to one host and owns a tmux server there (one server and socket per team, so a host can have several teams and none can end another's), with a session per root member named after it: the owner attaches by name from a terminal or opens it as a card on the dashboard, and closing either view does not end the member. The server is started by the `dasteam managed` commands only, outside every service, so no service restart ends a session. Restarts resume the member's conversation by default; a member already running elsewhere on the host is moved between turns, not refused. The dashboard relays terminals and controls to the host's bridge, so the page talks to one origin, and checks the page's token and Origin on every terminal. Details: [docs/managed.md](docs/managed.md).
### Managed teams

1. **One tmux server per team.** Several managed teams can share a host, and `kill-server` ends one of them only. The store records each team's socket, so a server from when a host had one fixed socket is found where it is and moves when it next starts. "Attach by member name" still needs no team argument, since a name is in one team of a host.
2. **Session name = member display name.** It is what the owner types. Matching in `dasteam managed attach` ignores case, as `msg` does; plain `tmux attach -t` is case-sensitive.
3. **Joins enforced inside the session.** Without invariant 3, a member could run outside its session, and its terminal would attach to an empty or stale terminal.
4. **The server starts outside dasteam services.** Services are restarted routinely, and a session must outlive every restart .
5. **The dashboard relays; the browser never talks to hosts.** That means one origin, one TLS endpoint behind `tailscale serve`, and one place for the origin and token checks. The cost is one hop through the dashboard process, which is negligible for terminal traffic.
6. **Resume by default.** The Stop hook already records each member's CLI session id, so restarting a member keeps its context. A fresh start is the exception and has to be asked for.
7. **Lifecycle buttons on the page from the start**. Restarting an exited member should not need a terminal: its row has **Start**.
8. **Running members are moved, not refused**. Making a team managed must not cost the members their context.
9. **A first-prompt template per team**. Teams differ in what a new member reads first; the template says it once.
10. **Members can be added from the page**. Adding runs the command's own code on the team's host. Removing a member stays on the command line, so it cannot happen by a stray click.
11. **A terminal card per member; the roster a navigator**. The user sizes and places each terminal like any card, several at once; the roster shows each member once, and a managed member that is not on the roster still has a row to open and start it from.
12. **A blank name is the model's, from the team's names**. The model recognises the theme of the existing names; dasteam keeps no name pool and reads no theme from the topic. Only existing members, active or sleeping, hold their names; a new member under a removed one's name gets none of its mail, open tasks, conversation or alerts. The name is chosen before launch, so nothing that keys on it is ever renamed.
13. **A remote CLI keeps its local terminal**. Only the pane command crosses SSH. Cards, attach, layout and the single bridge are unchanged; there is no remote tmux, helper process, second bridge or lease. The remote-only registration exception to the join socket rule authenticates the registration's latest start token, not a hostname or DNS result.
14. **Plain shells are sessions, not members**. The session name under a prefix no member can take is the shell's only record: it survives every restart the session does, a reload re-lists it from the host's state, and nothing in the store must be kept in step with it. A closed number is reused (the lowest free), so the names stay `shell-1` to `shell-N`.

### Managed teams: where each part is

| Part | Where |
|---|---|
| Store tables and methods (`create_managed_team`, `add_managed_member`, `update_managed_member_start_token`, `cli_session`, `end_turn`, ...) | `store/db.py` |
| The commands, moving a running member, the first prompt, join enforcement (`join_refusal`, called by `msg join`) | `managed/team.py`, `managed/cli.py` |
| The tmux server and its configuration | `managed/tmux.py`, `managed/tmux.conf` |
| The CLIs' command lines (`launch_argv`, `resume_id`, `exit_signal`, the gateway `PROXIES`) | `adapters/launch.py` |
| The Stop hook's process id and turn end | `adapters/stop_hook.py`, `platform/process.py` |
| The bridge and its WebSocket subset | `managed/bridge.py`, `managed/websocket.py`; daemon `managed` in `daemon/roles.py` |
| `managed_session_exited` | `daemon/monitor.py` |
| The relay, the terminal cards, xterm.js 5.5.0 with its fit (0.10.0) and web-links (0.11.0) add-ons (MIT, `LICENSE-xterm.txt` with a part for each package), markdown-it 14.3.4 (MIT), DOMPurify 3.5.1 (Apache-2.0) and highlight.js 11.13.0 (BSD-3-Clause), each with its `LICENSE-*.txt` | `tui/web.py`, `tui/web_page.html`, `tui/static/` |

Details the design left open, as built:

- **CLIs.** A managed team runs Claude Code, Codex, agy and Grok Build, each through an adapter whose launch and resume command lines were verified by a real launch (`adapters/launch.py`, `MANAGED_CLIS`); a CLI without one is refused by `add` and the bridge's `/add`. A CLI started for the first time in a directory, or agy for the first time through the gateway, asks in its terminal to trust the directory or accept its terms; whoever opens the terminal answers once.

- **Host and socket.** A team's host is `$DASTEAM_HOST_NAME` there, else `socket.gethostname()` (`managed_host`, `Managed.host`); a CLI's session row records `socket.gethostname()`, which `add` compares to decide whether a running member is on this host. The socket is `$TMUX_TMPDIR/tmux-<uid>/dasteam-<team>` (`team_socket`; `dasteam` for a server from before), so a test with its own `TMUX_TMPDIR` has its own server. Every command gives tmux that path (`-S`), not the name (`-L`): by name, tmux falls back to `/tmp` when the directory is gone, and a test's `kill-server` would reach the host's team.
- **Scope.** `systemd-run --user --scope` is used where the user manager's private socket (`$XDG_RUNTIME_DIR/systemd/private`) exists; elsewhere (a container without systemd, macOS) tmux daemonizes itself.
- **Exact targets.** tmux matches a target by prefix (`-t Her` finds `Hermes`), so every command names a session as `=NAME` after matching its name without case.
- **The pane's command.** `dasteam managed run NAME --team T` with the store's `--home` (and `--url`); it names its team, so it does not depend on the host name of whoever runs it. For a remote member (whose working directory is a path on its host: the local pane starts in the home directory), one remote command changes to the member's `shlex.quote`d working directory and runs `exec env DASTEAM_MANAGED=TEAM/NAME DASTEAM_MANAGED_START=TOKEN` followed by that `shlex.join`-quoted argv, through the fixed SSH options above. The local pane's process is `ssh` in that case. A local pane receives the token through tmux's `-e` option. The wrapper strips every other agent's identity from the environment, sets `DASTEAM_MANAGED`, `DASTEAM_HOME` and `DASTEAM_URL`, preserves `DASTEAM_MANAGED_START`, and execs the CLI, so a local pane's process is the CLI's.
- **Resume.** The resume id is that of the newest top-level session of the member on its CLI (`cli_session`): for Codex its thread id, else its session id (agy: `ANTIGRAVITY_CONVERSATION_ID`; Grok Build: `GROK_SESSION_ID`); a session `msg` made up (`local-...`) or recorded on another host is not resumed. Resume command lines: `claude --resume ID ... PROMPT`, `codex resume ... ID PROMPT`, `agy --conversation ID ... --prompt-interactive PROMPT` and `grok --resume ID ... PROMPT`. Fresh starts pass the first prompt as the last argument (agy: as `--prompt-interactive PROMPT`, its option for a first prompt that keeps the session). The model flag is `--model` for all four. With a gateway, `--proxy=<gateway>` comes first.
- **The first prompt.** Only the nine placeholders are filled (a regular expression, not `str.format`), so a template may contain other braces. `run` ends every start's prompt with the member's recorded sub-agent allowance, read then. The Add member popup sends a prompt only when it was edited away from the template.
- **Exit.** Every CLI's exit signal is `SIGHUP` (its terminal hanging up), then `SIGTERM` after 10 s; a CLI still running 10 s later is reported, not killed. Each exits on it in about a second at most, keeping its conversation for resume (Claude Code with status 129, agy and Grok Build with 0). The signal goes to the CLI's process: `stop` sends it to the process the Stop hook recorded when that runs in the member's pane, else to the pane's process. A launcher that runs the CLI as its child, as `agent-dispatch` runs agy, is the pane's process; hung up itself, it would end before the CLI and skip its own step after it (agy's state backup).
- **Between turns.** The Stop hook records the CLI's process (the first ancestor of the hook that is not a shell or Python) at each turn end, and the time of each turn end it lets happen (`turn_end_at`; not when it continues the turn). A member is between turns when it has a live listener that started no later than that time: a listener armed after it belongs to a turn in progress. A member whose recorded CLI process, on this host, no longer exists is between turns too, whatever ended it (by hand, a crash): no turn runs, so none can be cut off, and `add` skips ending the process and resumes the conversation (no `msg leave` needed first). `add` polls this once a second; when it gives up, it unregisters the member and removes the session it made, so nothing starts the conversation twice.
- **Retired.** `remove` refuses while the member has an active session in `msg` in the team's topic (`get_session`); a member that never joined counts as retired.
- **State.** The bridge publishes through `report_service` (`service_status`, fresh for 30 s). `managed list` reads tmux itself on the team's host and the published state elsewhere; the dashboard always reads the published state. The monitor resolves `managed_session_exited` when the pane runs again or the member retires; while the host is offline, an open alert stays.
- **Bridge.** It refuses to listen on all interfaces; one process on one port serves every managed team of its host (`HostBridge`, a `Bridge` per team), telling requests apart by the team's token and `?team=`; it records its address as each team's `bridge_url` and rereads the teams every publication, so a team created after it started is served. The tmux client runs in a new pseudo-terminal that is its controlling terminal (so a resize reaches it as `SIGWINCH`); closing the connection sends it `SIGHUP`, which detaches it. A WebSocket carries the initial size as `?cols=&rows=`.
- **Dashboard.** The page sends its token as `?token=` on the WebSocket (browsers cannot set headers there) and as `X-Dasteam-Token` on the controls and file reads; an `Origin` is required on the WebSocket. The terminal cards are cards of the layout ([docs/dashboard.md](docs/dashboard.md#layout)); a member's msg state is its roster state, or `not joined`.

---

## 7. Decisions: platforms and machines

Details: [docs/deployment.md](docs/deployment.md), [docs/workers.md](docs/workers.md), [docs/operations.md](docs/operations.md).

**7.1 A platform layer.** Metrics (CPU, memory, swap, pressure, private memory per process, boot id) and containment (cgroup v2, else POSIX process groups) are behind one interface, with Linux and macOS implementations. The rest of the code never reads `/proc` or calls a GNU-only tool.

**7.2 Private memory includes swap.** A process's memory is its private resident memory plus swap (or macOS's physical footprint), and admission uses available memory less reclaimable slab. Leaving swap out hid zram pressure until the machine was exhausted.

**7.3 Transparent huge pages off in shards.** Shards run with transparent huge pages disabled (one `prctl` per shard start in the gate process): synchronous compaction for huge pages, which mostly fails, cost allocation-heavy builds kernel time.

**7.4 Services are single, guarded by lock files.** Each service holds a lock file naming its host and pid in the shared home, so a second one in any container refuses to start. A dispatcher refuses to start while shards it cannot see (another container's) run.

**7.5 Shared installs are symlinks.** The installer links launchers, skills and hooks to one checkout or prefix and writes through configuration symlinks, so an edit takes effect in every container and shared configurations stay shared.

---

## 8. Skills

Generic skills live in dasteam and are linked into each CLI by `dasteam install`; project-specific skills and `queue.toml` files stay in their repositories.

- **[skills/team/SKILL.md](skills/team/SKILL.md)** for members: the every-turn loop, joining and the listener per CLI, one do/never table, delegating to a sub-agent. On demand: [manager.md](skills/team/references/manager.md), [architect.md](skills/team/references/architect.md), [trains.md](skills/team/references/trains.md), [restart.md](skills/team/references/restart.md). A sub-agent loads it first: `msg brief` tells it to, and prints its card.
- **[skills/queue/SKILL.md](skills/queue/SKILL.md)**: the queue first, one-call `queue run`, the job manifest, the exclusive pool, and sizing work outside the queue with `dasteam load`. On demand: [queue-toml.md](skills/queue/references/queue-toml.md).

**How the skills are written**, from a week of measured behaviour: a rule is one table row (when, the exact command, what never to do); a rule the tool enforces is stated as the tool's behaviour; each rule is stated once, where its reader looks; general principles without a command were not followed.
