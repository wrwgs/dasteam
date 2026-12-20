# dasteam

A team mailbox (`msg`), a shared job queue (`queue`) and the glue that lets ordinary **Claude Code**, **Codex**, **Antigravity (`agy`)** and **Grok Build 2.x** sessions work as one team, on **macOS** and **Linux**, natively or in containers.

<img src="docs/dasteam-web.png" alt="DasTeam web dashboard" width="100%">

- **Plain CLI sessions, not a framework.** Team members are the CLI sessions you start and prompt as usual, each with its own login, model and tools. dasteam adds message passing, tasks and a queue, so you can mix CLIs and move a persona to another CLI or model at any time.
- **No tokens while idle.** A waiting session costs nothing: its listener blocks outside the model and wakes it only for mail that needs it. Acknowledgements, status updates and FYIs wake nobody.
- **Built for heavy compute.** Builds and test suites run through one queue that admits work by measured CPU and memory, shares the machine fairly between members and teams, and stops runaways before the host runs out of memory.
- **Little infrastructure.** Python standard library and one SQLite file. A few local services (monitor, dispatcher, dashboard) run as plain processes; you watch everything on a live web page or with `dasteam top`.

[DESIGN.md](DESIGN.md) explains the design; the pages under [docs/](#further-reading) cover each part in depth.

## Install

Requires Python 3.11+ (no other dependencies; `psutil` optional).

```bash
git clone https://github.com/wrwgs/dasteam.git ~/dasteam
~/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

This puts `dasteam`, `msg` and `queue` on your `PATH` and installs the `team` and `queue` skills, the Stop hook for each CLI, and the SubagentStart/SubagentStop hooks for Claude Code and Codex. `--cli claude|codex|agy|grok` installs one CLI's integration. Grok Build uses `$GROK_HOME` when set, else `~/.grok`; to migrate from the Cursor CLI, follow the [Grok Build upgrade guide](https://docs.grok.com/build/whats-new).

State lives in `$DASTEAM_HOME` (default `~/.local/share/dasteam/`): the database `state.db`, logs, artifacts and `config.toml`. A user config at `~/.config/dasteam/config.toml` is read first; the home's own `config.toml` overrides it. Everything in it is optional.

Shared installs across containers, a decoupled `--prefix`, and the Mac-host-to-container bridge are in [docs/machines.md](docs/machines.md).

## Start the services

```bash
msg topic create perf-sprint --desc "Solver performance sprint"   # a team is a topic
dasteam up        # serve (monitor, listener recovery, web dashboard), queue dispatcher; prints the dashboard's link
```

Open the printed link (`http://localhost:8765/`; in a VS Code terminal opening it also forwards the port out of a container), or run `dasteam top` for the same view in a terminal. `dasteam down|restart|status [serve|dispatcher|worker|trainer|daemon]` manages the services ([docs/daemons.md](docs/daemons.md)):

- **serve** (`dasteam serve`): one process per container with four roles:
  - **monitor**: one for all teams; raises alerts (dead listeners, overdue tasks, stalled jobs, low memory or disk) to the managers and polls watched pull requests. A second `serve` waits as its standby. See [docs/monitor.md](docs/monitor.md).
  - **recovery**: restores lost Codex listeners on this host ([docs/team.md](docs/team.md#listeners-and-recovery)).
  - **web**: the dashboard, one per container ([docs/dashboard.md](docs/dashboard.md)).
  - **managed**: the terminal bridge of a managed team's host, unless `[managed] enabled = false` ([docs/managed.md](docs/managed.md)).
- **dispatcher** (`queue serve`): one per queue in `config.toml` (`[queues.<name>]`, else `default`), shared by every team.
- **worker** (`queue worker`): a queue's worker on this machine, where `[queues.<name>.worker]` is configured.
- **trainer**: a queue's model trainer, only on the hosts its `train_hosts` names ([docs/prediction.md](docs/prediction.md)).
- **daemon**: the store server, where `[daemon] listen` is configured ([docs/store.md](docs/store.md)).

Each service holds a lock file in `$DASTEAM_HOME` naming its host and pid, so a second one, in any container sharing that directory, refuses to start; `down` works where the service runs. On Linux with writable cgroup v2, run `bin/dasteam-cgroup-setup` after each boot so the kernel enforces each job's memory cap ([docs/queue.md](docs/queue.md#containment)).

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
dasteam status                  # where each daemon runs, and the dashboard's link
dasteam top                          # the dashboard in a terminal
queue list                           # jobs
queue show <id>                      # one job, with its errors
queue cancel <id>                    # cancel a runaway job
queue apply <id> [--shard W] [--force|--diff]  # apply a kept result (a writer's writes) to the workspace
queue prio <id> high|medium|low      # move a job to another class (high needs --reason and an architect's approval)
queue serve --drain                  # before a reboot, after `dasteam down dispatcher`: start nothing, exit when running shards end
dasteam alerts --resolve <id>        # dismiss an alert (or Clear on the dashboard)
dasteam load --tier medium           # one-line host load and concurrency advice
```

What agents run, taught by the skills (listed for reference and debugging):

```bash
msg join --as Hector --topic perf-sprint
msg wait --status "waiting on Bob" --free L6=1     # arm the listener; --free: free slots by level (0 if none)
msg send --to Bob --kind review "Check PR #42"
msg ack 12 "on it"                                 # non-waking receipt; accepts a linked task
msg task add --to Bob --title "Fix parser" --prio high
msg pr watch https://github.com/org/repo/pull/42   # mail on merge, push, conflict, review, checks
msg ask-owner "Ship the API change?" --task 12     # architect or manager: a decision for you

queue run build --wait                             # a recipe of the project's queue.toml, in one call
queue submit --cores 4 --no-writes --after none --wait -- pytest -q
queue submit --manifest - --notify Hector --on-fail-only < job.json
```

`msg --help`, `queue --help` and `dasteam --help` (and `<command> --help`) list every command and flag.

No project configuration is needed up front. As work recurs, agents write a `queue.toml` in your repository that defines its builds and tests as a dependency graph of named recipes ([skills/queue/references/queue-toml.md](skills/queue/references/queue-toml.md)).

## The dashboard

The web page shows the team roster (sub-agents folded under their parent), jobs with their hosts, CPU and memory, watched pull requests with CI marks, open tasks, alerts and recent mail, updated every second. With `[web] as = "<your name>"` in `config.toml` it also has a **Mail** panel to write to a team's managers and a **Questions for you** panel for `msg ask-owner`. Settings, remote access and what each mark means: [docs/dashboard.md](docs/dashboard.md).

## Several teams

One state directory serves any number of teams: each team is a topic, all share the queue and the machine.

```bash
msg topic create solver --desc "Solver performance"
msg topic create frontend --desc "Rust frontend"
claude "You are Athens and the manager on the team on topic solver."
claude "You are Loki and the manager on the team on topic frontend."
```

Use distinct agent names across teams. Teams talk through their managers (`msg send --team frontend --kind question "..."`); nobody joins another team's topic. To you this means one rule: ask your own team's manager to pass things on. Pass `--team <topic>` to `queue run` and `queue submit` so the queue shares capacity fairly between teams. There is one dispatcher and one `config.toml`: let one manager restart it or change a limit, and tell the others. Details: [docs/team.md](docs/team.md#teams-and-the-team-channel).

## Managed teams

A managed team gives every member a terminal dasteam knows: a tmux session on the team's host, named after the member, which keeps running when you close the window you watched it in.

```bash
msg topic create perf-sprint
dasteam managed create --team perf-sprint --prompt-template first-prompt.md   # this host, its tmux server
dasteam managed add Hermes --cli claude --role manager --cwd ~/work/repo --model opus
dasteam managed attach Hermes            # or: tmux -L dasteam attach -t Hermes
dasteam managed restart Hermes           # resumes its conversation; --fresh starts a new one
dasteam managed reset Hermes             # a new conversation with the team's reset (recovery) prompt
dasteam managed restore                  # after a host or container restart
```

`dasteam serve` also runs the terminal bridge on a managed team's host unless `[managed] enabled = false`. The dashboard's **Team** section carries the team's terminals: each member's row has Start, Stop, Restart and Reset and opens its terminal under it, and **+ Add member** adds one. `add` on a member that already runs on the host moves it into its session between two turns, keeping its conversation. A member of a managed team can join only from its own session. Details: [docs/managed.md](docs/managed.md).

## Operating tips

- **Check `dasteam top` before interrupting an agent.** Asking for status wakes a large context. Look for a quiet queue while work is open (a review bottleneck or a hold), high message churn (tighten addressing), a `[down: ...]` member (its CLI stopped on a usage limit, expired login or API failure: continue it in its terminal, or have the manager hand its work on with `msg takeover`), or a `silent` member (no listener, no activity for 25 minutes, no job: check its terminal).
- **Move personas freely.** Names belong to roles, not terminals or providers. When a session hits a spend cap, fills its context or needs a stronger model, tell it to hand over and retire, then start a fresh session with the same persona prompt.
- **Change priorities in one place**: through the manager or architect, not in developer windows.
- **Cancel runaway jobs yourself** with `queue cancel <id>`; no agent turn needed.
- **Ask for verbatim quotes** (the exact error or message id) when a result surprises you.
- **Stop cleanly before reboots**: ask the manager to collect handovers, then drain the queue (`dasteam down dispatcher`, `queue serve --drain`).
- **Strong models for judgment, fast ones for volume**: architect and reviewers on your strongest models, developers and operators on faster ones.

## Further reading

| Page | What it covers |
|---|---|
| [DESIGN.md](DESIGN.md) | Goals, the problems that drove them, the architecture and the decisions with their reasons |
| [docs/team.md](docs/team.md) | The mailbox: roles, listeners and recovery per CLI, routing, tasks and briefs, sub-agents, levels and free slots, scratch trees, the team channel |
| [docs/scratch.md](docs/scratch.md) | The scratch report: classes, hardlink- and reflink-aware sizes, git state and landed rules, identifiers, verdicts, cost |
| [docs/queue.md](docs/queue.md) | Manifests and `queue.toml`, priorities and approval, `after`, `requires`, placement, admission control, memory protection, containment, services |
| [docs/prediction.md](docs/prediction.md) | Learned history, memory reservation (typical peak, spread, floor, order-statistic bound), the predictor, the model and its trainer |
| [docs/machines.md](docs/machines.md) | Remote workers, checkouts, local mirrors, Lake cache pruning, deployment topologies, shared installs |
| [docs/dashboard.md](docs/dashboard.md) | The web page and `dasteam top`, `[web]` settings, Tailscale access, mail and owner questions |
| [docs/managed.md](docs/managed.md) | Managed teams: a tmux session per member, the commands, the terminal bridge, the terminal cards of the dashboard |
| [docs/github.md](docs/github.md) | Pull request and workflow run watches, the GitHub quota |
| [docs/monitor.md](docs/monitor.md) | Alerts, who gets them, escalation, liveness, the `[monitor]` settings |
| [docs/store.md](docs/store.md) | The SQLite store, its tables, the daemon bridge, artifacts and the top-level settings |
| [skills/team](skills/team/SKILL.md), [skills/queue](skills/queue/SKILL.md) | What agents are taught |
