<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/dasteam-wordmark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/dasteam-wordmark-light.svg">
    <img alt="DasTeam" src="docs/assets/dasteam-wordmark-light.svg" height="36">
  </picture>
</h1>

**DasTeam** is a team mailbox (`msg`), a shared job queue (`queue`) and the glue that lets ordinary **Claude Code**, **Codex**, **Antigravity (`agy`)** and **Grok Build 2.x** sessions work as one team, on **macOS** and **Linux**, natively or in containers.

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/dasteam-web-dark.png">
  <img src="docs/dasteam-web.png" alt="DasTeam web dashboard" width="100%">
</picture>

- **Plain CLI sessions, not a framework.** Team members are the CLI sessions you start and prompt as usual, each with its own login, model and tools. DasTeam adds message passing, tasks and a queue, so you can mix CLIs and move a persona to another CLI or model at any time.
- **No tokens while idle.** A waiting session costs nothing: its listener blocks outside the model and wakes it only for mail that needs it. Acknowledgements, status updates and FYIs wake nobody.
- **Built for heavy compute.** Builds and test suites run through one queue that admits work by measured CPU and memory, shares the machine fairly between members and teams, and stops runaways before the host runs out of memory.
- **Little infrastructure.** Python standard library and one SQLite file. A few local services (monitor, dispatcher, dashboard) run as plain processes; you watch everything on a live web page or with `dasteam top`.

[DESIGN.md](DESIGN.md) explains the design; the pages under [docs/](#pages) cover each part in depth.

## Install

Pick one of three ways. The first two set up a workspace for one or more repositories, given as `OWNER/REPO`, a Git URL or a local path, with its own DasTeam install, state and CLI settings.

### In a directory on your machine

For most users. Everything goes into one directory, and your home configuration is not changed. You need macOS or Linux, Python 3.11+, `git`, `tmux` and at least one agent CLI.

```bash
git clone https://github.com/wrwgs/dasteam.git ~/my-team/dasteam
~/my-team/dasteam/scripts/create-workspace ~/my-team OWNER/app OWNER/library
```

Then [start the daemons and the team](docs/workspace.md#start-the-daemons-and-the-team). All options, the layout and removal: [docs/workspace.md](docs/workspace.md).

### In Docker

The same workspace, with the agents, their jobs and your repositories inside one container. You need Docker Engine 28+, `git` and Python 3.11+.

```bash
git clone https://github.com/wrwgs/dasteam.git
dasteam/scripts/create-docker-workspace my-team OWNER/app OWNER/library
```

Then [log in and start the team](docs/docker-workspace.md#log-in-and-start-the-team). All options, isolation and removal: [docs/docker-workspace.md](docs/docker-workspace.md).

### For your whole account

Makes DasTeam available to every CLI session you start, in any directory. Requires Python 3.11+ (no other dependencies; `psutil` optional). The sections below continue from this install.

```bash
git clone https://github.com/wrwgs/dasteam.git ~/dasteam
~/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

This puts `dasteam`, `msg` and `queue` on your `PATH` and installs the `team` and `queue` skills, the Stop hook for each CLI, the SubagentStart/SubagentStop hooks for Claude Code and Codex and the SessionStart registration hook for `agy`, their PreToolUse hook that refuses a sub-agent without a brief or registration ([docs/team.md](docs/team.md)), and Claude Code's that refuses `rm` on a relative path after `cd`. `--cli claude|codex|agy|grok` installs one CLI's integration. Codex runs its hooks only after you trust them: start `codex` and review them; `dasteam hook trust codex` tells which it runs. Grok Build uses `$GROK_HOME` when set, else `~/.grok`; to migrate from the Cursor CLI, follow the [Grok Build upgrade guide](https://docs.grok.com/build/whats-new).

State lives in `$DASTEAM_HOME` (default `~/.local/share/dasteam/`): the database `state.db`, logs, artifacts and `config.toml`. A user config at `~/.config/dasteam/config.toml` is read first; the home's own `config.toml` overrides it. Everything in it is optional.

Shared installs across hosts, a decoupled `--prefix`, and the store server for hosts on another kernel are in [docs/deployment.md](docs/deployment.md).

## Start

```bash
msg topic create perf-sprint --desc "Solver performance sprint"   # a team is a topic
dasteam up        # the daemons wanted on this host; prints the dashboard's link
```

Open the printed link (`http://localhost:8765/`), or run `dasteam top` for the same view in a terminal. `dasteam up` starts `dasteam serve` (the monitor, listener recovery, the web dashboard and a managed team's terminal bridge, in one process), the queue's dispatcher, and, where configured, the machine's worker, the model trainer and the store server; `dasteam down|restart|status` manage them ([docs/operations.md](docs/operations.md)). On Linux with writable cgroup v2, run `bin/dasteam-cgroup-setup` after each boot so the kernel enforces each job's memory cap ([docs/scheduling.md](docs/scheduling.md#containment)).

## Run a team

Start each CLI with a one-line role prompt:

```bash
codex  "You are Priam, the architect of the team on topic perf-sprint."
claude "You are Hermes and the manager on the team on topic perf-sprint."
agy    "You are Hector and a developer on the team on topic perf-sprint."
grok   "You are Iris and a reviewer on the team on topic perf-sprint."
```

Following the installed `team` skill, each agent joins (`msg join`), arms a listener that costs no tokens while it waits (`dasteam watch --cli codex` for Codex; a background `msg wait --status "..." --free L6=1` elsewhere), and from then on takes tasks, runs builds and tests through the queue, and sends patches for review.

**Roles.** The **manager** (`--role manager`) assigns work, receives other teams' mail and the monitor's alerts. The **architect** (`--role architect`) decides design and soundness, reviews and approves exclusive or high-priority jobs, and implements nothing. Developers, reviewers and operators are members; the role labels what they do. Only the architect and the manager ask you for decisions (`msg ask-owner`), which appear on the dashboard until you answer.

**Talk to the manager and the architect.** Ask the manager for status, priorities and staffing, and the architect for technical direction:

> **You:** *"Give me the team roster and status."*
>
> **Hermes:** Priam (architect, Codex, listening) reviews Hector's cycle-leak patch; Hector (developer, agy) fixed the leak, E2E job `1202-050211-a91c` at 3/4 shards; no alerts; nothing waits on you.

## Everyday commands

What you may type yourself:

```bash
dasteam status                         # where each daemon runs, and the dashboard's link
dasteam top                            # the dashboard in a terminal
queue list                             # jobs
queue show <id>                        # one job, with its errors
queue cancel <id>                      # cancel a runaway job
queue apply <id>                       # apply a kept result (a writer's writes) to the workspace
queue prio <id> high|medium|low        # move a job to another class (high needs --reason and an architect's approval)
dasteam alerts --resolve <id>          # dismiss an alert (or Clear on the dashboard)
dasteam load --tier medium             # one-line host load and concurrency advice
dasteam scratch report                 # the scratch trees, their sizes and verdicts
```

Agents learn their commands (`msg join`, `msg wait`, `msg send`, `queue run`, `queue submit`, ...) from the installed skills; `msg --help`, `queue --help` and `dasteam --help` (and `<command> --help`) list every command and flag. As work recurs, agents write a `queue.toml` in your repository that defines its builds and tests as recipes ([skills/queue/references/queue-toml.md](skills/queue/references/queue-toml.md)).

## Several teams

One state directory serves any number of teams: each team is a topic, all share the queue and the machine.

```bash
msg topic create solver --desc "Solver performance"
msg topic create frontend --desc "Rust frontend"
claude "You are Athens and the manager on the team on topic solver."
claude "You are Loki and the manager on the team on topic frontend."
```

Use distinct agent names across teams. Teams talk through their managers (`msg send --team frontend --kind question "..."`); nobody joins another team's topic. To you this means one rule: ask your own team's manager to pass things on. Pass `--team <topic>` to `queue run` and `queue submit` so the queue shares capacity fairly between teams. There is one dispatcher and one `config.toml`: let one manager restart it or change a limit, and tell the others. Details: [docs/team.md](docs/team.md#teams-and-the-team-channel).

## Pages

| Page | What it covers |
|---|---|
| [DESIGN.md](DESIGN.md) | Goals, the problems that drove them, the architecture and the decisions with their reasons |
| [docs/workspace.md](docs/workspace.md) | A self-contained workspace on one machine: the script, the layout, starting a team, removal |
| [docs/docker-workspace.md](docs/docker-workspace.md) | The same workspace inside a Docker container |
| [docs/team.md](docs/team.md) | The mailbox: roles, listeners and recovery per CLI, routing, tasks and briefs, owner questions, sub-agents, levels and free slots, takeover, the team channel |
| [docs/managed.md](docs/managed.md) | Managed teams: a tmux session per member, the commands, the terminal bridge, the terminal cards |
| [docs/monitor.md](docs/monitor.md) | Alerts, who gets them, escalation, liveness, GitHub pull request and workflow run watches, the `[monitor]` settings |
| [docs/dashboard.md](docs/dashboard.md) | The web page and `dasteam top`, cards and layout, `[web]` settings, remote access, mail and owner questions |
| [docs/queue.md](docs/queue.md) | Jobs, manifests and `queue.toml`, checks, priorities, `after`, `requires`, `pin`, results, logs, the queue settings |
| [docs/scheduling.md](docs/scheduling.md) | The scheduler, placement, builds per machine, archive transfer, admission control, the CPU budget, memory protection, containment, workers and checkouts, the git server |
| [docs/prediction.md](docs/prediction.md) | History, memory reservation, admission, the predictor, the model and its trainer, calibration, workload identity |
| [docs/store.md](docs/store.md) | The SQLite store, its tables, the store server, artifacts, queries and the top-level settings |
| [docs/deployment.md](docs/deployment.md) | Machine and host, deployment topologies, the store server, shared installs, `[machine]`, the git server |
| [docs/workers.md](docs/workers.md) | What a machine needs to run shards: setup, archive transfer, containment, starting, checking, draining |
| [docs/operations.md](docs/operations.md) | `dasteam up/down/restart/status`, `dasteam serve`, what a restart interrupts, deploying a change, reboots and drains |
| [docs/scratch.md](docs/scratch.md) | Scratch trees and `dasteam scratch`: the report, the cleanup plans, the Lake cache plan |
| [docs/branding.md](docs/branding.md) | Logo, visual identity rules and naming convention |
| [skills/team](skills/team/SKILL.md), [skills/queue](skills/queue/SKILL.md) | What agents are taught |
