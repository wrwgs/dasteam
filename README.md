# dasteam

Cross-platform (**macOS** + **Linux**, **native** + **container**), token-efficient multi-agent coordination mailbox (`msg`), manifest-parameterized DAG job queue (`queue`), and CLI integration toolkit for **Claude Code**, **Codex**, **Antigravity (`agy`)**, and **Grok Build 2.x**.

Example of the DasTeam web dashboard:

<img src="docs/dasteam-web.png" alt="DasTeam web dashboard" width="100%">

## Architecture

- **Plain CLI sessions, not a framework.** Team members are ordinary Claude Code, Codex, Antigravity, and Grok Build sessions that you start and prompt as usual. Each keeps its own login, model, permissions and tools; `dasteam` only adds message passing between them, so you can mix CLIs and move a persona to another CLI or model at any time.
- **Built for heavy compute.** The target is long, CPU- and memory-hungry work such as Lean or Rust builds and test suites. Agents run these through a shared job queue that admits work by measured CPU and memory, shares the machine fairly between members and teams, and kills runaways before the host runs out of memory.
- **No tokens while idle.** A waiting session costs nothing: listeners block outside the model and wake a session only for mail that needs it. Acknowledgements, status updates and FYIs never wake anyone.
- **No infrastructure.** Python standard library and one SQLite file; no daemon, server or account. It runs on macOS and Linux, natively or in containers, and you watch everything in a live web dashboard (or `dasteam top` in a terminal).

See [DESIGN.md](DESIGN.md) for the complete architecture.

## Install

Requires Python 3.11+ (no other dependencies; `psutil` optional).

```bash
git clone https://github.com/wrwgs/dasteam.git ~/dasteam
~/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

This puts `dasteam`, `msg`, and `queue` on your `PATH` (`~/.local/bin`) and installs the `team` and `queue` skills plus Stop hooks for all four CLIs. Use `--cli grok` to install the Grok Build integration on its own. State lives in `~/.local/share/dasteam/` — no daemon needed.

Grok Build 2.x is the unified CLI. To migrate an existing Cursor CLI, follow the [Grok Build upgrade guide](https://docs.grok.com/build/whats-new). The dasteam installer uses `$GROK_HOME` when set and `~/.grok` by default.

## Running a Team

### 1. Start the shared services (once)
```bash
msg topic create perf-sprint --desc "Solver performance sprint"
dasteam_ctrl up        # monitor, queue dispatcher, listener recovery and web dashboard, detached; prints the dashboard's link
```
Open the printed link, `http://localhost:8765/` (in a VS Code terminal, opening it also forwards the port out of a container). `dasteam top` shows the same dashboard in a terminal. `dasteam_ctrl down|restart|status [monitor|dispatcher|web|recovery|trainer]` manages the daemons; a queue's model trainer (`trainer`, `queue train-serve`, needs the extra `dasteam[train]`) runs only on the hosts its `[queues.<q>] train_hosts` names.

`dasteam_ctrl` runs one non-LLM monitor (SLA/ACK/stall/memory alerts, watched PRs) and one dispatcher (`queue serve`) for every team, and a web dashboard in the container where you run it. Each holds a lock file in `$DASTEAM_HOME` naming its host and pid, so a second one, in any container sharing that directory, refuses to start; `down` works where the daemon runs. Each alert goes to the managers of its team, or of every team the member is in (and to a task's assigner), as they are when it fires: those who are there, else those still joined; a machine-wide one (memory, dispatcher) to the managers of every active team. A finished team's leftover tasks alert nobody. Optionally, in `config.toml`:
```toml
[monitor]
# manager = "Hermes"   # gets alerts that would reach nobody who is there
# topic = "ops"        # its team
# disk_alert_gib = 150 # minimum free GiB on the filesystem containing DASTEAM_HOME; 0 disables the alert
# Event alerts (swap_thrash, host_low_mem, mem_kill, ...) are resolved once this old; 0 keeps one.
# alert_ttl_minutes = { swap_thrash = 5, mem_kill = 30 }
# escalate_minutes = 30 # remind the managers of an alert still open after this, then after twice as long each time; 0 disables
# lake_caches = ["/path/to/lake-cache"]  # Lake caches (LAKE_CACHE_DIR) of this host to prune under a cap
# lake_cache_cap_gib = 200               # size cap of each one's artifacts
```
Every 10 minutes the monitor prunes each of `lake_caches` under the cap: the least recently used artifacts that no tree links (link count 1) and that no build used in the last hour go first, each logged to `<DASTEAM_HOME>/logs/lake-cache-prune.log`; when the rest are in use, one `lake_cache_over_cap` alert says so until the cap is met again. A remote `queue worker` does the same for its own `--cache-dir` (cap `--cache-cap`, alert key with the worker's name).
The dashboard shows free and total space on the filesystem containing `DASTEAM_HOME` before swap out. Below the disk limit, the monitor alerts active team managers once and resolves the alert when free space returns to the limit.

Use **Clear** on an alert in the web dashboard (or `dasteam alerts --resolve ID`) to dismiss it. A dismissed alert stays hidden while its condition persists and is not raised again; it resolves when the condition clears, and a later recurrence alerts again. Alerts that only report an event resolve at once. An alert about something a member answers for (a stalled shard's job, a task they assigned, scratch trees they inherit) goes to that member first, or their stand-in when they are away; the rest go to the team's managers. An alert nobody resolves or dismisses goes to the team's managers after `escalate_minutes`, then again after twice as long each time; events that expire are not escalated.

**Scratch trees.** Agents name each scratch tree (checkout, build or evidence directory) after themselves: the name is the owner's, or starts with it and `-` or `.` (`Hector-parser`, a sub-agent's `Hector.fix-tests`). Name the directory they live in, and dasteam keeps them from piling up:
```toml
[scratch]
root = "~/work/scratch"
```
A sub-agent that finishes with trees left is held once and asked to remove them or name the ones it keeps in its report; a member retires only after removing its trees or naming the kept ones (`msg retire --keep A,B "outcome"`, or `--keep-all`). Trees whose owner has ended for half an hour are reported to the member who answers for them (the finished sub-agent's parent; a retired member's team managers). Nothing is deleted automatically, and a tree a queued or running job uses is left alone.
**CPU and memory limits (Linux).** With cgroup v2 writable (a container needs writable cgroups), run `bin/dasteam-cgroup-setup` after each boot or container start (it asks for sudo only when there is something to set up), then `dasteam_ctrl restart dispatcher`. Each shard then runs in its own cgroup: the kernel enforces its memory cap, without swap, and `[queues.<q>] mem_limit_gib` caps the queue's shards together, and under contention it gets CPU by the cores it declared, however many threads it starts. Agents' own processes are weighted 4:1 above the shards, so the queue fills CPU they leave idle and gives it back when they need it. Without it (macOS, read-only cgroups, `DASTEAM_CGROUP=off`) the queue uses process groups, as before.
A dispatcher cannot see shards another container started: it refuses to start while such shards run. Move it by draining the old one (`queue serve --drain` there) first.

**Admission control (off by default).** With `[queues.<q>] busy_core_h = 8` (and optionally `room_core_h = 4`, by default half), the queue refuses new jobs (`queue busy`, exit 76) while the work its admitted jobs have not started exceeds 8 core-hours, until it is at or below 4; each refused submitter gets one `queue_room` mail when there is room. The dispatcher reads it at start: `dasteam_ctrl restart dispatcher` after a change.

**Web dashboard.** `dasteam_ctrl up` runs it (`dasteam top --http 127.0.0.1:8765` by hand): the dashboard as a live web page, pushed to the browser every second: expandable jobs and messages (full bodies, artifacts), stacked PRs with CI marks linking to GitHub, open tasks, CPU and swap sparklines, a memory bar split into shards, services, local servers and the rest, and filters by team and text. With `[web] as` set, a **Mail** button opens a panel to write to a team's managers and read their replies (mail to that name); a reply goes to whoever wrote the message. It listens on localhost unless given a host, answers only requests addressed to a local name, and accepts mail only from its own page. Each container may run one (the page is reachable only from where it listens). Its settings, all optional:
```toml
[web]
# enabled = false           # `dasteam_ctrl up` then leaves it out
# listen = "127.0.0.1:8765" # needs a restart (`dasteam_ctrl restart web`); the rest applies live
# interval = 1              # seconds between pushes
# list_max = 20             # messages shown
# team = "perf-sprint"      # the team a browser starts with (until it picks one)
# theme = "system"          # light | dark | system (until a browser picks one)
# pr_links = "graphite"     # where dashboard and terminal PR links open: github (default) | graphite, or per repository:
# pr_links = { myrepo = "graphite" }
# as = "Ada"               # your name for mail from the page (one no agent uses); unset: no Mail button
# layout = { left = ["team", "prs", "tasks"], right = ["queue", "alerts", "messages"] }  # left 60%, right 40%; also `top`; omit a section to hide it
```
`dasteam_ctrl status web` prints the page's link again.

Placement is the queue's: each job runs on one host, bound when its first shard starts, on the host where it is predicted to finish first (when that host has room for it, by the predicted remaining time of what runs there, plus its predicted duration there; the dispatcher's on a tie); until then it waits unbound and is weighed again each tick, so a backlog goes to whichever host frees first. `queue status` shows the host (`@host`). On a remote worker with host trees a job runs whole in that worker's copy of its workspace, so its builds run once, there. Every shard that is no build states `after`: the build shards of its own job it needs (when the tree is built, Lake makes such a build a no-op or a cache hit), or `after = []` when it needs none. A submit with a shard that states no `after` is refused, naming the shard and its job; a single command that needs no build says so with `queue submit --no-writes --after none -- <cmd>`. A job that names no build runs on either host, on a remote worker in the shared workspace. A shard that needs installed software only some hosts have states `requires` (`"requires": ["torch"]`; single command: `--requires torch`): names the dispatcher's config defines once, each with a probe command (`[capabilities]`, `torch = "python3 -c 'import torch'"`; exit 0: present). Each host runs the probes at its start (the dispatcher for its own host, each worker the dispatcher's probes, which it gets in its command), each under a 60 s timeout on a thread of its own, and publishes the set it has (`queue workers`, the dashboard); a host that has not finished its probes has none. A job is placed only on a host that has every name its shards require; while no online host has them it waits (`queue show`: `needs torch: no online host has it`), and a name the config does not define is refused at submit. A manifest never names a host.

The dashboard shows each job's CPU as measured, in cores (`8.6c`; a shard counts once the dispatcher or its worker has measured a rate), split by host when it runs on several, and a row per host: the dispatcher's own host first, then each remote worker, with running shards, measured CPU against the host's budget and memory. The dispatcher's host is named by its short host name, or:
```toml
[queue]
# local_name = "buildbox"  # what the dashboard calls the dispatcher's host
```
No project configuration is needed up front. As work recurs, agents author a `queue.toml` in your repo (you can also ask the architect to set one up). It defines the project's builds and tests as a dependency graph of named recipes, so agents run a whole workflow in one call (`queue run build`) that the queue can safely parallelize across the team.

### 2. Launch agent CLIs with role prompts
```bash
# Terminal 1 (Codex — Architect)
codex "You are Priam, the architect of the team on topic perf-sprint."

# Terminal 2 (Claude Code — Manager)
claude "You are Hermes and the manager on the team on topic perf-sprint."

# Terminal 3 (Antigravity — Developer)
agy "You are Hector and a developer on the team on topic perf-sprint."

# Terminal 4 (Grok Build — Reviewer)
grok "You are Iris and a reviewer on the team on topic perf-sprint."
```
Following the installed `team` skill, each agent automatically binds its session and arms a zero-idle-token listener (`dasteam watch --cli codex` for Priam; background `msg wait --manager --status "..." --free L6=1` for Hermes; async `msg wait --status "..." --free L6=1` for Hector). You can now assign work through Priam or Hermes — Hector silently confirms via `msg ack`, runs builds/tests via `queue run`, and sends patches for review without waking cold sessions on FYI updates.

### 3. Talk to the team
> **You:** *"Give me the team roster and status."*
>
> *(Hermes runs `msg who --topic perf-sprint`, `msg task list --topic perf-sprint --state open`, and `queue list`, then replies:)*
>
> **Hermes:**
> - **Priam** *(Architect · Codex · listening)* — Reviewing Hector's solver cycle-leak patch (`#14`) and drafting the map-scaling benchmark plan (`task #5`, medium).
> - **Hector** *(Developer · agy · listening)* — Fixed the solver cycle leak (`task #4`, high, acked); core build green, E2E job `1202-050211-a91c` running (`3/4` shards, `2m`).
> - **Hermes** *(Manager · Claude Code · listening)* — Tracking backlog; `0` open SLA alerts, queue healthy (`58.2G` avail RAM, `6.4/21.6` CPU).
> - **Decisions / Blockers:** None pending your input.

### 4. Operator commands
Beyond creating the topic, you rarely need `msg` yourself; these are the commands useful to a human:
```bash
dasteam_ctrl status web              # the web dashboard's link
dasteam top                          # the dashboard in a terminal
queue list                           # jobs
queue show <id>                      # inspect a job
queue cancel <id>                    # cancel a runaway job
queue prio <id> high|medium|low     # move it to another class (high: --reason, approval)
queue serve --drain                  # drain the queue before a reboot
dasteam load --tier medium           # portable 1-line concurrency helper
```

## Running Several Teams

One state directory serves any number of teams: each team is a topic, and all teams share the job queue and the machine.

### Set up
```bash
msg topic create solver --desc "Solver performance"
msg topic create frontend --desc "Rust frontend"
claude "You are Athens and the manager on the team on topic solver."
claude "You are Loki and the manager on the team on topic frontend."
```
- **Names:** use distinct agent names across teams, so that `dasteam top` and `queue list` stay readable.
- **Roles:** only the manager joins with `--role manager` and receives other teams' mail. The architect (`--role architect`: design, soundness rulings and reviews, no implementation), developers, reviewers and operators all behave like members. Mail from other teams goes to every active manager of a team, so keep at least one joined while the team runs; an architect or manager of another team may also name a team's architect.
- **Monitor:** a single monitor (`dasteam_ctrl up`) serves all teams: each team's alerts (dead listeners, stalled jobs, overdue tasks) go to its own active managers; machine-wide ones (memory, dispatcher) to the managers of every live team; the monitor's manager gets those that would reach nobody.

### Talking across teams
Agents stay in their own topic and use the team-to-team channel:
```bash
msg send --team frontend --kind question "Are you changing the parser this week?"
msg send --re 42 "Yes, until Friday"   # answers a team message; goes back to the sending team
msg send --team frontend --to Odin --kind question "Is the IR frozen?"  # an architect or manager to their architect
```
- The message reaches the other team's manager as ordinary direct mail, shown as `Sender@solver`. Neither side joins or listens on the other topic.
- `--to` names the other team's architect or managers instead. Anyone may name a manager; only an architect or manager names an architect. Any other name fails, listing the team's architect and managers.
- A reply to an architect or manager goes back to that sender only; a reply to anyone else goes to the origin team's managers, with the original sender copied.
- The send fails, and stores nothing, if the other team does not exist, is archived or has no active manager (or no such named recipient).
- Do not post into another team's topic or address its members directly: a member with a session cannot send into a topic it has not joined, and the manager decides who acts.

To you, this means one rule: ask your own team's manager to pass things on ("ask the solver team whether ..."), instead of copying messages between terminals.

### Sharing the machine
- Pass `--team <topic>` to `queue run` and `queue submit`. The queue shares capacity fairly between teams first, then by priority class and member. Jobs without it all count as one team, `default`.
- There is one dispatcher and one `config.toml`: restarting the dispatcher or changing a limit affects every team, so let one manager do it and tell the others.
- Scratch trees, caches and disk are shared too. Each team removes only what it created.
- `dasteam top`'s QUEUE line splits the used memory into the queue's running shards, its services (a shared compile server with the compilers it runs), declared servers agents run outside the queue (`local`, e.g. language servers; each agent's listener stops its own server once it passes its memory cap or stays idle) and the rest (agents, editors, everything else).
- `dasteam top --topic <topic>` shows one team's members (each marked by role: `★` architect, `◆` manager, `·` developer, `◇` reviewer, `▫` operator; no mark for a plain member), messages and alerts next to the whole queue; `dasteam alerts --topic <topic>` lists its alerts. Machine-wide alerts (memory, queue) show for every team.

## GitHub pull requests and workflow runs (optional)

Agents can wait on a pull request without polling it: `msg pr watch <PR URL>` mails the agent when the PR is merged, closed, reopened, marked ready or draft, pushed, gets a merge conflict or a review (including bots such as Cursor Bugbot), or when a check fails (marked required or optional) or all required checks pass. A merged or closed PR ends the watch.

- **Setup:** run `dasteam monitor` where `gh` is logged in (`gh auth login`) or `GH_TOKEN` is set. The monitor checks this once at start and warns if there is no token; log in and restart it. One monitor serves every team on the same state directory, polling each watched PR every 60 seconds (`--github-interval`) with conditional requests, of which an unchanged answer does not count against GitHub's rate limit. When the token's REST quota runs low (`--github-quota-floor`, 500 calls left), it polls less often until the reset, stops at zero, and raises one `github_quota_low` alert to the managers.
- **Without it:** `msg pr watch` is refused with the reason, and agents check their PRs themselves at their natural steps.
- `msg pr list --all` shows every watch and when it was last polled. `dasteam top` lists the watched PRs under the queue: bold numbers for ready PRs, grey ones with `ᵈ` for drafts, a green `✓` when all required checks passed, a red `✗` when one failed, a yellow `…` while they are pending, `↓` when stacked on another PR; each number links to its PR.

For a specific GitHub Actions run, use `msg run watch <run URL>` or `msg run watch owner/repo#RUN_ID`. This works for manually dispatched runs on a branch. The monitor mails the conclusion, branch, commit and run link when the run completes, even if it finished before the first check. The watch then ends. Use `msg run list` to inspect subscriptions and `msg run unwatch <run URL>` to cancel one. The monitor needs read access to Actions in the repository.

## Operating Tips

- **Mostly talk to the manager and architect.** Use the manager terminal for status, re-prioritizing, staffing changes, and unblocking; use the architect terminal for design and technical direction. You rarely need to type into developer terminals unless one is stuck, needs a restart, or you want to steer something directly.
- **Check `dasteam top` before interrupting an agent.** Asking an agent for status wakes a large context window. `dasteam top` lets you silently spot the three most common operational issues:
  - *Quiet queue while work is open* — usually a review/approval bottleneck or an unexpected `HOLD`; nudge the manager.
  - *High message churn* — rapid-fire chatter burns tokens fast; tell the manager to tighten addressing.
  - *A `[down: ...]` member* — its CLI stopped on a failure the monitor read from its transcript (usage limit with its reset time, expired login, API unavailable). It does not resume by itself: continue it in its terminal (after `/login`, or on another model or CLI). If it cannot wait, the manager hands its work on with `msg takeover`.
  - *A `silent` member or open alert* (silent: no mail listener, no activity for 25 min and no queued or running job) — check that terminal directly; it may be waiting on a prompt for you.
- **Move personas across CLIs or models freely.** Names belong to roles, not a specific terminal or provider. If a session hits a spend cap, fills its context, or needs a stronger model, tell it to hand over and retire, then open a fresh session with the same persona prompt (`"You are Hector..."`).
- **Change priorities in one place.** Tell the architect or manager rather than contradicting assignments in individual developer windows, so the team doesn't split effort.
- **Cancel runaway jobs yourself when needed.** If `dasteam top` shows a job hogging memory or stuck, you can inspect (`queue show <id>`) or cancel it directly (`queue cancel <id>`) without waiting for an agent turn.
- **Ask for verbatim quotes when something matters.** When reviewing a surprising result, soundness issue, regression, or vanished test failure, ask the manager to show the exact error or message ID rather than a summary.
- **Coordinate clean stops before reboots or container rebuilds.** Tell the manager to pause and collect handovers before shutting down terminals or draining the queue (`queue serve --drain`) so unlanded patches aren't left stranded in scratch trees.
- **Assign stronger models to judgment, cheaper models to volume.** At launch time, give the architect/reviewer terminals your strongest reasoning models and developers/operators faster coding models. You can mix all four CLIs in the same topic.

## How Agents Use It

The installed `team` and `queue` skills teach agents these commands; they are listed here for reference and debugging, not for day-to-day human use.

### Mailbox (`msg`)
```bash
msg join --as Alice --topic sprint-1
msg wait --status "waiting on Bob" --free 0  # sets the status (required) and arms the listener: 0 idle LLM turns
                                           # (--free: free slots by level, e.g. L6=1 or L7=1,L6=2; 0 if none;
                                           #  required of members and managers, not of architects)
msg send --to Bob --kind review "Check PR #42"
msg send --team rust-sprint --kind question "Is the API frozen?"  # to another team's manager(s)
msg send --re 7 "Yes, until Friday"       # a reply to team mail returns to the origin team's manager
msg ack 1 "on it"                          # non-waking receipt + task acceptance
msg search "memory" --since 24h            # FTS5 search
msg task add --to Bob --title "Fix parser" --prio high
msg task add --kind bug --title "Flaky e2e test"   # no --to: goes to the backlog
msg task add --to Bob.fix --title "Fix parser" --goal "..." --done "..." --cap 90m   # a sub-agent's brief: `msg brief <id>`
msg pr watch https://github.com/org/repo/pull/42   # mail on merge/close, push, conflict, review, check failed, required checks passed
msg ask-owner "Ship the API change?" --task 12      # a decision only the owner can make: on the dashboard until answered
msg ask-owner --reply 57 "The next release."      # answers the owner's follow-up (mailed to you, --re 57)
msg ask-owner --withdraw 57 "answered in chat"      # the answer comes as a decision mail (--re 57)
```

### Job queue (`queue`)
```bash
queue run build --wait                     # 1-call recipe run from queue.toml
queue submit --prio medium --cores 4 --wait -- pytest -q
queue submit --manifest - --notify Alice --on-fail-only < job.json
```

A tool in a shard that opens many files of a network workspace through a path-list variable (module or library search path) can read them from a local mirror on remote workers instead: `dasteam mirror --env <VAR> -- <tool> <args...>` (see [Local mirrors for remote workers](#local-mirrors-for-remote-workers)).

### Wake mechanisms
Each CLI arms a zero-idle-token listener per the `team` skill. Codex uses `dasteam watch --cli codex --as <name> --topic <topic>`. Claude Code, `agy`, and Grok Build run `msg wait --status "..."` (members and managers add their free slots by level, `--free L6=1`; architects do not) in their background command tools. In Grok Build, run it in the Shell tool with `block_until_ms: 0` and read the output file named by the tool when the task completes.

#### Recovering a missing listener

Start `dasteam_ctrl up recovery` on each host or container that runs Codex agents. The normal `dasteam_ctrl up` includes this service. With the service running, the usual `dasteam watch` command registers the session, thread, socket, topics and delivery mode and returns. The service owns the listener independently of the CLI's background tasks. To enroll an existing session, run its watch command once with the same options. Add `--recover` to require supervision. Without the service, ordinary `watch` continues in the foreground.

The service waits for the original thread to be loaded on its original socket. It yields to an existing listener, restores coverage when that listener disappears, and sends a fixed `msg check` notice when actionable mail reaches an idle thread. Registrations and the last attempted wake survive service restarts. An ambiguous send failure raises a dashboard alert and leaves the mail unread for manual recovery. Leaving or retiring ends supervision.

Claude Code supports recovery through a one-way Claude Channel enabled at launch. Start Claude with a fresh UUID bound to both the CLI and the channel:

```bash
sid=$(python3 -c 'import uuid; print(uuid.uuid4())')
claude --session-id "$sid" \
  --mcp-config "{\"mcpServers\":{\"dasteam\":{\"command\":\"dasteam\",\"args\":[\"claude-channel\",\"--session\",\"$sid\"]}}}" \
  --dangerously-load-development-channels server:dasteam
```

Accept the local channel at startup, join the team, and arm the usual background `msg wait --status "..."`. If the whole listener disappears for ten seconds and actionable mail is pending, the channel asks that session to check mail and re-arm. Custom channels require a Claude configuration that permits them. Grok and Antigravity retain the manager alert and pending mail when the whole background task disappears.

## Advanced Setups

### Python tool install
```bash
cd ~/dasteam && uv tool install --editable .[metrics]
dasteam install --cli all
```

### Shared checkout across containers
Clone `dasteam` once on a shared volume and run the install from each container (e.g. in `on-start.sh`). Everything is symlinked to the checkout, so edits to `src/dasteam/` or `skills/` take effect in all containers immediately. Shared config symlinks (e.g. `~/.claude/settings.json`, `~/.codex/hooks.json`) are preserved.
```bash
/path/to/shared/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

### Shared prefix (decoupled from a git tree)
```bash
/path/to/dasteam/bin/dasteam install --prefix /path/to/shared/tools/dasteam
/path/to/shared/tools/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

### Local mirrors for remote workers
A remote `queue worker` that reads the workspace over NFS pays a round trip for every file open. For a tool that opens thousands of build outputs through a search path, put `dasteam mirror` in front of it in the project's script:
```bash
dasteam mirror --env SEARCH_PATH [--env OTHER_PATH] -- <tool> <args...>
```
Each entry of the named path lists that is a directory on a network filesystem (NFS, SMB/CIFS, AFS, Ceph; detected with `statfs`) is replaced by a read-only mirror under `$DASTEAM_MIRROR_ROOT`, then the tool is exec'd (its exit status and signals are its own). Without `DASTEAM_MIRROR_ROOT` (unset or empty) nothing changes, so the same script runs on hosts with a local workspace. In a queue job a mirror is checked against its source once per job and host (`QUEUE_ID`); outside the queue on every call. If mirroring fails, the tool runs with the original value and one line on stderr says why.

To deploy on a worker host, set `DASTEAM_MIRROR_ROOT` in the environment of `queue worker` to a directory on that host's local disk (not the network mount). Mirrors unused for 24 hours are removed by the command itself, at most once an hour; `dasteam mirror --gc [--max-idle-hours H]` collects now.

### Deployment topologies
- **Native macOS / Linux** (default): direct SQLite WAL at `~/.local/share/dasteam/state.db` — no daemon required.
- **Multi-container on shared Linux VM volume**: set `DASTEAM_HOME=/path/on/vm/volume/dasteam` — all containers share SQLite WAL directly under one kernel.
- **Hybrid Mac host ↔ Linux containers**: run `dasteam daemon --host 127.0.0.1 --port 7742` on the DB-owning side and set `DASTEAM_URL=http://127.0.0.1:7742` on the other side (avoids SQLite-over-virtiofs corruption and provides SSE push wakeups).
