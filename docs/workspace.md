# A single-machine workspace

One script creates a directory that holds everything a team needs on one machine: your
repositories, dasteam, its state and the agent CLIs' project settings. Your home configuration is
not changed. To run the same setup inside Docker, see [docker-workspace.md](docker-workspace.md).

## Contents

- [Create it](#create-it)
- [What it contains](#what-it-contains)
- [Start the daemons and the team](#start-the-daemons-and-the-team)
- [Other CLIs](#other-clis)
- [What the sandbox covers](#what-the-sandbox-covers)
- [Change it later](#change-it-later)
- [Remove it](#remove-it)

## Create it

You need macOS or Linux, Python 3.11 or later (with `python3-venv` on Debian and Ubuntu), `git`,
`tmux`, and at least one agent CLI. Clone dasteam into the new directory, then run
[`scripts/create-workspace`](../scripts/create-workspace) with the directory and your repositories:

```bash
git clone https://github.com/aptos-labs/dasteam.git ~/my-team/dasteam
~/my-team/dasteam/scripts/create-workspace ~/my-team OWNER/app OWNER/library
```

Run from a dasteam checkout elsewhere, the script clones that checkout's current commit into the
workspace. Uncommitted changes are not included.

| Argument | Meaning |
|---|---|
| `DIR` | The workspace: a new or empty directory, one holding a `dasteam` clone, or an existing workspace |
| `REPO...` | One or more of `OWNER/REPO` on GitHub, a Git URL, or a local path starting with `/`, `./`, `../` or `~`. `NAME=REPO` chooses the directory's name. A clone of a local path gets that checkout's `origin` |
| `--env NAME=VALUE` | A variable your repositories need, for terminals and Claude Code; `{root}` in the value is the workspace: `--env 'APP_ROOT={root}/app'`. Repeatable. Not for secrets: it is stored in plain text |
| `--port PORT` | The dashboard's port, 8765 by default |

The script does not install your repositories' toolchains, start daemons or log in to a CLI.

## What it contains

| Path | Purpose |
|---|---|
| `<repo>/`, `dasteam/` | The clones |
| `worktrees/` | Room for additional Git worktrees, such as one per developer |
| `state/` | `$DASTEAM_HOME`: `config.toml`, the database and logs |
| `git/`, `work/` | The queue's git server and the worker's checkouts |
| `venv/` | The Python environment with the `dasteam`, `msg` and `queue` commands |
| `env.sh` | What a terminal needs; source it before anything else |
| `AGENTS.md`, `CLAUDE.md` | Instructions for the agents, which refer to each repository's own |
| `.claude/`, `.codex/`, `.agents/` | Project-level hooks, skills and settings. Skills your repositories ship are linked here too; when two have the same name, the first is used |

The queue uses up to 80% of the CPU. Memory limits are scaled down on machines with less than
32 GiB. Both are in `state/config.toml` ([queue.md](queue.md)).

## Start the daemons and the team

If your repositories need a toolchain on the search path, add it at the end of `env.sh` first: the
daemons, and the jobs they run, inherit the terminal's environment. Then:

```bash
cd ~/my-team && . ./env.sh
dasteam up
queue workers
msg topic create my-team --desc "What the team works on"
dasteam managed create --team my-team
dasteam managed add Hermes --cli claude --role manager --cwd ~/my-team
dasteam managed attach Hermes
```

Accept the CLI's question about trusting the directory, and check that Hermes joins. Detach with
`Ctrl-b d`, then add the other members the same way:

```bash
dasteam managed add Priam --cli claude --role architect --cwd ~/my-team
dasteam managed add Hector --cli claude --role developer --cwd ~/my-team
```

Always use the workspace itself as `--cwd`: the CLIs read project settings from the directory they
start in. A workspace can have several managed teams, each with its own tmux server
([managed.md](managed.md#concepts-and-invariants)). A second workspace on the same machine has its own
store and daemons, whose ports must differ from the first one's: the dashboard's (`--port`) and the
terminal bridge's (`[managed] listen`, 8767 by default). Give its teams other names too. The simpler way
to a second workspace with a managed team is [Docker](docker-workspace.md).

After a reboot:

```bash
cd ~/my-team && . ./env.sh
dasteam up
dasteam managed restore
```

## Other CLIs

- **Codex** reads `.codex/hooks.json` and `.agents/skills/`. Run `codex` once in the workspace, trust
  the directory and approve the hooks with `/hooks`; until then they do not run.
- **Antigravity (`agy`)** reads `.agents/hooks.json` and `.agents/skills/`. Run `agy` once in the
  workspace to log in, and check that it lists the `team` and `queue` skills.
- **Grok Build** is not set up by the script. `dasteam install --cli grok` adds dasteam to its
  configuration in your home.

## What the sandbox covers

- **Claude Code** runs its shell commands in its sandbox, which can write in the workspace except for
  `dasteam/`, `venv/`, `env.sh` and `state/config.toml`. The daemons run those outside the sandbox.
- **Codex and `agy`** use their own sandbox and approval settings. They must be able to write to
  `state/` and `git/`.
- **Queue jobs are not sandboxed.** The worker runs them with your account's permissions, and any
  agent can submit one. If the agents need real containment, use [Docker](docker-workspace.md).

## Change it later

Run the script again with the same directory to add repositories. It keeps every file and clone
that exists and adds what is missing. Edit `env.sh` and `.claude/settings.local.json` yourself to change
a variable.

To update dasteam, pull in `dasteam/`, then run `dasteam restart`; see
[operations.md](operations.md#deploying-a-change) for what a restart interrupts.

## Remove it

Stop the agents and daemons:

```bash
cd ~/my-team && . ./env.sh
dasteam managed destroy --force
dasteam down
```

Push or copy any work you want to keep from the clones and `worktrees/`, then delete the directory.
Everything in it goes, including mail, tasks and job history.
