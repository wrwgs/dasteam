<h1>
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/dasteam-wordmark-dark.svg">
    <source media="(prefers-color-scheme: light)" srcset="docs/assets/dasteam-wordmark-light.svg">
    <img alt="DasTeam" src="docs/assets/dasteam-wordmark-light.svg" height="36">
  </picture>
</h1>

**DasTeam** is a web-based multi-agent development environment. It supports:

- Coordinating multiple CLIs (currently supported: `claude`, `codex`, `agy`, `grok`) to work together on one project.
- Running the CLIs in persistent `tmux` sessions which can spread across different machines and are hosted on a unified DasTeam web page.
- Having a set of skills and hooks harnessing the CLIs for team work.
- Let the CLIs communicate via message passing and a task board backed by a `sqlite` data base.
- Let the CLIs submit jobs to a multi-machine managed job queue for heavy build and verification tests. 
- Optionally, use virtual Linux docker machines (OrbStack recommended on Mac) for cgroup controlled build and YOLO CLI operation.
- Control DasTeam operation across your devices (computers, tablets, phones) via tailscale.

**DasTeam** was developed by @wrwg as a side project at [Aptos Labs](https://aptoslabs.com), simply because he could not found any other solution satisfying the requirement for a heavy agent based and compute development.

DasTeam in action:

<picture>
  <source media="(prefers-color-scheme: dark)" srcset="docs/dasteam-web-dark.png">
  <img src="docs/dasteam-web.png" alt="DasTeam web dashboard" width="100%">
</picture>

[DESIGN.md](DESIGN.md) explains the design; the pages under [docs/](#pages) cover each part in depth.

## Install

Clone the repository and start your agent CLI in it (`claude`, `codex`, `agy` or `grok`):

```bash
git clone https://github.com/wrwgs/dasteam.git && cd dasteam
claude
```

Then paste a prompt. This one lets the agent look at your machine and propose what fits:

```text
Install DasTeam on this machine. Show me the options first.
```

If you know the configuration you want, paste its prompt from below, with your own values for the words in capitals. The agent follows [docs/install.md](docs/install.md): it probes the machine, asks before it changes anything, installs, checks that it works, and shows you the dashboard's link.

You need macOS or Linux, Python 3.11+, `git`, and one agent CLI, signed in; `tmux` too, except in Docker.

### A workspace in one directory

```mermaid
flowchart LR
  browser["Browser"] --> web
  subgraph machine["Your machine"]
    subgraph dir["Workspace directory"]
      web["Dashboard"] --> store[("Store")]
      clis["Agent CLIs in tmux"] --> store
      store --> dispatcher["Dispatcher"] --> worker["Worker"]
      worker --> repos["Your repositories"]
      clis --> repos
    end
  end
```

Choose it for a team on one or more repositories: everything is in one directory, and your home configuration does not change.

```text
Install DasTeam as a workspace in one directory, DIRECTORY, for the repositories OWNER/APP and OWNER/LIBRARY. Show me the plan before you change anything.
```

### A workspace in Docker

```mermaid
flowchart LR
  browser["Browser"] -->|localhost| web
  subgraph machine["Your machine"]
    subgraph container["Docker container"]
      web["Dashboard"] --> store[("Store")]
      clis["Agent CLIs in tmux"] --> store
      store --> dispatcher["Dispatcher"] --> worker["Worker"]
      worker --> repos["Copies of your repositories"]
      clis --> repos
    end
  end
```

Choose it when the agents and their jobs should not reach the rest of your computer. On a Mac there is a second reason: the container runs in a Linux virtual machine, and Linux can manage resources through cgroups, which macOS does not have. The kernel then enforces each job's memory limit, and gives the agents priority over the jobs when the CPU is busy. You need Docker Engine 28+, and you sign in to the CLIs again inside the container.

```text
Install DasTeam as a workspace in Docker, named NAME, for the repositories OWNER/APP and OWNER/LIBRARY. Show me the plan before you change anything.
```

### Your whole account

```mermaid
flowchart LR
  browser["Browser"] --> web
  subgraph machine["Your machine"]
    clis["Agent CLIs, in any directory"] --> hooks["Skills and hooks in your home"]
    hooks --> store[("Store")]
    web["Dashboard"] --> store
    store --> dispatcher["Dispatcher"] --> worker["Worker"]
  end
```

Choose it when every CLI session you start, in any directory, should be able to join a team. It adds skills and hooks to the configuration of your CLIs.

```text
Install DasTeam for my whole account, for these CLIs: CLIS. Show me the plan before you change anything.
```

### Several machines

```mermaid
flowchart LR
  phone["Phone, tablet"] -->|Tailscale| web
  subgraph main["Main machine"]
    web["Dashboard"] --> store[("Store and store server")]
    tmux["Agent CLIs in tmux"] --> store
    store --> dispatcher["Dispatcher"]
  end
  subgraph build["Build machine"]
    worker["Worker"]
  end
  subgraph remote["Agent machine"]
    cli["Agent CLI"]
  end
  worker -->|jobs, results| store
  tmux -->|ssh| cli
  cli -->|mail, tasks| store
```

Choose it when builds and tests need more than one computer, or some agents must run on another one. The machines need a private network, such as Tailscale, and `ssh` from the main machine to the others. One machine can both build and run agents.

```text
Install DasTeam on several machines: this one is the main machine, HOSTS run builds, and HOSTS run agents over ssh. I also want the dashboard on my phone through Tailscale. Show me the plan before you change anything.
```

## Start

This and the sections below are what you do once DasTeam is installed, whichever way you chose. In a workspace, first run `. ./env.sh` in its directory, and start the CLIs there; in Docker, open a [shell in the container](docs/docker-workspace.md#log-in-and-start-the-team), where the daemons already run.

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
| [docs/install.md](docs/install.md) | Installing: the guide an agent follows, from probing the machine to checking and removing the install |
| [docs/workspace.md](docs/workspace.md) | A self-contained workspace on one machine: the script, the layout, starting a team, removal |
| [docs/docker-workspace.md](docs/docker-workspace.md) | The same workspace inside a Docker container |
| [docs/team.md](docs/team.md) | The mailbox: roles, listeners and recovery per CLI, routing, tasks and briefs, owner questions, sub-agents, levels and free slots, takeover, the team channel |
| [docs/managed.md](docs/managed.md) | Managed teams: a tmux session per member, the commands, the terminal bridge, the terminal cards |
| [docs/accounts.md](docs/accounts.md) | Several provider accounts on one machine, in containers: their directories, signing in, moving a member to another account |
| [docs/monitor.md](docs/monitor.md) | Alerts, who gets them, escalation, liveness, GitHub pull request and workflow run watches, the `[monitor]` settings |
| [docs/dashboard.md](docs/dashboard.md) | The web page and `dasteam top`, cards and layout, `[web]` settings, remote access and owner questions |
| [docs/queue.md](docs/queue.md) | Jobs, manifests and `queue.toml`, checks, priorities, `after`, `requires`, `pin`, results, logs, the queue settings |
| [docs/scheduling.md](docs/scheduling.md) | The scheduler, placement, builds per machine, archive transfer, admission control, the CPU budget, memory protection, containment, workers and checkouts, the git server |
| [docs/prediction.md](docs/prediction.md) | History, memory reservation, admission, the predictor, the model and its trainer, calibration, workload identity |
| [docs/store.md](docs/store.md) | The SQLite store, its tables, the store server, artifacts, queries and the top-level settings |
| [docs/deployment.md](docs/deployment.md) | Machine and host, deployment topologies, the store server, shared installs, `[machine]`, the git server |
| [docs/workers.md](docs/workers.md) | What a machine needs to run shards: setup, archive transfer, containment, starting, checking, draining |
| [docs/operations.md](docs/operations.md) | `dasteam up/down/restart/status`, `dasteam serve`, what a restart interrupts, deploying a change, reboots and drains |
| [docs/fans.md](docs/fans.md) | Fan control on Linux: the optional root service, its config and profiles, the safety rules, installing it |
| [docs/scratch.md](docs/scratch.md) | Scratch trees and `dasteam scratch`: the report, the cleanup plans, the Lake cache plan |
| [docs/branding.md](docs/branding.md) | Logo, visual identity rules and naming convention |
| [skills/team](skills/team/SKILL.md), [skills/queue](skills/queue/SKILL.md) | What agents are taught |

## License

DasTeam is licensed under the [Apache License, Version 2.0](LICENSE). Copyright (c) 2026 Aptos Foundation. DasTeam was created at [Aptos Labs](https://aptoslabs.com). The libraries shipped under `src/dasteam/tui/static/` keep their own licenses; see [NOTICE](NOTICE).
