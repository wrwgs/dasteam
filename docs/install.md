# Installing DasTeam: the guide an agent follows

A user cloned this repository, started you in it and asked you to install DasTeam. Work through the
sections in order: probe, show the options, ask, install, verify. If their prompt already names the
configuration, still probe, then go to its section, show the plan (what you will run, and what it
changes) and wait for their yes. Run the commands from the root of
the clone unless a step says otherwise. A person can follow the same steps by hand.

## Contents

- [Rules](#rules)
- [Probe the machine](#probe-the-machine)
- [The options](#the-options)
- [Install: a workspace in one directory](#install-a-workspace-in-one-directory)
- [Install: a workspace in Docker](#install-a-workspace-in-docker)
- [Install: the whole account](#install-the-whole-account)
- [Install: several machines](#install-several-machines)
- [Verify](#verify)
- [Remove](#remove)

## Rules

- **Ask first** before you change the user's home configuration (a CLI's settings or hook files, the
  shell profile, `PATH`), use `sudo`, install a package, or open a port beyond localhost.
- **Print no secrets.** No tokens, no account details, no values from configuration files that may
  hold them: names only.
- **Leave logins to the user.** Do not sign a CLI in, and never enter a password.
- **Leave hook trust to the user.** Codex runs a hook only after the user trusts it. Say so, and
  never work around it. `dasteam hook trust codex` tells which hooks it runs.
- **Keep what exists.** If the probe finds a DasTeam, say what you found and ask before you touch it.
- **If your own sandbox refuses a write** outside this clone, ask the user to allow it; do not look for
  another way.
- **Interactive commands are the user's**: `dasteam managed attach NAME`, `docker exec -it`, and starting
  `claude`, `codex`, `agy` or `grok`. Give them the exact line to run in their own terminal.

## Probe the machine

This block only reads. A missing command is an answer, not an error.

```bash
uname -sm
python3 --version
python3 -c 'import psutil' 2>/dev/null && echo "psutil: yes" || echo "psutil: no"
git --version
tmux -V
getconf _NPROCESSORS_ONLN
sysctl -n hw.memsize 2>/dev/null || grep MemTotal /proc/meminfo
df -h "$HOME"
docker version --format '{{.Server.Version}}'
docker info --format 'cgroup v{{.CgroupVersion}}, {{.OperatingSystem}}, {{.NCPU}} CPUs, {{.MemTotal}} bytes'
for c in claude codex agy grok; do command -v "$c" && "$c" --version; done
claude auth status >/dev/null 2>&1 && echo "claude: signed in" || echo "claude: not signed in"
codex login status >/dev/null 2>&1 && echo "codex: signed in" || echo "codex: not signed in"
echo "DASTEAM_HOME=${DASTEAM_HOME:-unset}"
ls -d "${DASTEAM_HOME:-$HOME/.local/share/dasteam}" "$HOME/.config/dasteam/config.toml"
for c in dasteam msg queue; do command -v "$c"; done
echo "$PATH" | tr ':' '\n' | grep -Fx "$HOME/.local/bin"
for p in 8765 8767 7742; do python3 -c 'import socket, sys
s = socket.socket(); s.settimeout(1); p = int(sys.argv[1])
print(p, "in use" if s.connect_ex(("127.0.0.1", p)) == 0 else "free")' "$p"; done
PYTHONPATH=src python3 -B -c 'from pathlib import Path; from dasteam.config import detect_fs_type
print("file system of the home:", detect_fs_type(Path.home()))'
command -v tailscale
```

| Answer | What it means |
|---|---|
| `uname` | `Darwin` (macOS) or `Linux`; anything else is not supported |
| Python | 3.11 or later is needed for every option. On Debian and Ubuntu a workspace also needs `python3-venv` |
| `psutil` | On macOS the queue's worker needs it. A workspace installs its own; the whole-account install does not |
| `git`, `tmux` | `git` is needed for every option; `tmux` for managed teams, in Docker it is in the image |
| Cores, memory, disk | With less than 32 GiB of memory the queue needs smaller reserves (the workspaces set them). The disk must hold the clones and a checkout or two of each with its build outputs |
| Docker | The Docker option needs Engine 28 or later and cgroup v2. An error here: Docker is missing or not running |
| Agent CLIs | At least one is needed, signed in. `agy` and `grok` have no check that is reliable without a session: ask the user |
| `DASTEAM_HOME`, its directory, `dasteam` on `PATH` | An existing DasTeam. Then run `dasteam status` to see its daemons. Do not run it otherwise: it creates the store |
| `msg`, `queue` on `PATH` without `dasteam` | Another program's commands, which the whole-account install would hide or replace |
| `~/.config/dasteam/config.toml` | Read before every other configuration. If it sets `url`, `create-workspace` refuses to run |
| `~/.local/bin` printed | It is on `PATH`; otherwise the whole-account install needs a line in the shell profile |
| Ports | 8765: the dashboard. 8767: the terminal bridge of a managed team. 7742: the store server, only for [several machines](#install-several-machines). If 8765 is in use, choose another port |
| File system | `None` on macOS. On Linux the store refuses virtiofs, NFS, SMB/CIFS, sshfs and 9p: put it on a local disk ([store.md](store.md#opening-the-store)) |
| `tailscale` | The dashboard can later be opened from a phone or tablet |

## The options

| | A workspace in one directory | A workspace in Docker | The whole account |
|---|---|---|---|
| Choose it when | The usual case: a team for one or more repositories | The agents and their jobs should be isolated from the computer, or it should have several such workspaces, each with a managed team. On a Mac also for resource management: the container is Linux, where cgroups enforce each job's memory limit and put the agents' CPU before the jobs' ([scheduling.md](scheduling.md#containment)); macOS has no cgroups | Every CLI session, in any directory, should have DasTeam |
| Changes on the machine | One new directory; the home configuration stays as it is | One image, one container, two volumes; one port on localhost | Links in `~/.local/bin`; skills and hooks in each CLI's home configuration; state in `~/.local/share/dasteam` |
| Needs | Python 3.11+, `git`, `tmux`, an agent CLI | Docker Engine 28+ with cgroup v2, `git`, Python 3.11+; logging in again inside the container | Python 3.11+, `git`, an agent CLI, `tmux` for managed teams; `psutil` on macOS for the queue |
| Limits | Grok Build is not set up; queue jobs are not sandboxed | The files are in a volume, not in a directory of the computer; Grok Build is not in the image | The queue is configured by hand; this clone must stay where it is |
| Details | [workspace.md](workspace.md) | [docker-workspace.md](docker-workspace.md) | [deployment.md](deployment.md) |

Leave out the options the probe rules out, and say why. Then ask **one** question, your recommendation
first. Recommend the directory unless the user wants isolation or has a reason for another. For example:

> This machine can run DasTeam in three ways. I recommend **a workspace in one directory**
> (`~/my-team`): it changes nothing else in your home. The others: **in Docker**, isolated from your
> files, but you log in to the CLIs again there; or **for your whole account**, which adds hooks and
> skills to the configuration of the CLIs you have. Which one, and for which repositories
> (`OWNER/REPO`, a Git URL or a local path)?

Both workspaces need at least one repository. [Several machines](#install-several-machines) build on the
directory or the whole account on the main machine: offer them only when the user speaks of another
machine.

## Install: a workspace in one directory

1. Create it. The script clones this checkout's current commit and the repositories into the
   directory, which must be new or empty. Add `--port PORT` if 8765 is in use.

   ```bash
   scripts/create-workspace ~/my-team OWNER/app OWNER/library
   ```

2. If the repositories need a toolchain on the search path, add it at the end of `~/my-team/env.sh`.
3. Start the daemons. Your shell may not keep its state between calls, so source `env.sh` in **every**
   call that runs `dasteam`, `msg` or `queue`:

   ```bash
   cd ~/my-team && . ./env.sh && dasteam up && queue workers
   ```

4. [Verify](#verify), then give the user the steps to
   [start the team](workspace.md#start-the-daemons-and-the-team), and what
   [their CLI needs once](workspace.md#other-clis): Codex its hooks approved, `agy` a login.

## Install: a workspace in Docker

1. Create it. The first build of the image takes several minutes, so allow for a long call. Give it
   `--port PORT` if 8765 is in use, and `--memory 24g` or `--cpus 8` to limit it.

   ```bash
   scripts/create-docker-workspace my-team OWNER/app OWNER/library
   ```

   If it stops halfway, it prints the two commands that clear what it made. They delete the container
   and its volumes: run them only for the name you just created.
2. The daemons start by themselves. Check them:

   ```bash
   docker exec -u node my-team bash -lc 'dasteam status'
   docker exec -u node my-team bash -lc 'queue workers'
   ```

   `queue workers` shows `cgroup` when the kernel enforces the jobs' memory limits. With `posix` it does
   not: tell the user ([docker-workspace.md](docker-workspace.md#what-is-isolated)).

3. [Verify](#verify), then give the user the steps to
   [log in and start the team](docker-workspace.md#log-in-and-start-the-team).

## Install: the whole account

The installed commands, skills and hooks link to this clone. If it is in a temporary place, ask the
user where it should stay (for example `~/dasteam`) and clone it there first.

1. **Show what will change.** This writes nothing. Give `--cli` once for each CLI to set up
   (`claude`, `codex`, `agy`, `grok`), or once as `--cli all`:

   ```bash
   bin/dasteam install --bin-dir ~/.local/bin --cli claude --dry-run
   ```

   Tell the user the files it names, and get their yes. Point out what it would replace: a command
   named `msg` or `queue` in `~/.local/bin`, or a skill of their own named `team` or `queue`.
2. **Check and back up the hook files** it names that exist. The installer keeps the other settings
   in them, but only if the file is valid JSON: one that is not (comments, a trailing comma) would be
   replaced. Stop if the check fails. For Claude Code:

   ```bash
   python3 -m json.tool ~/.claude/settings.json >/dev/null && cp -p ~/.claude/settings.json ~/.claude/settings.json.before-dasteam
   ```

   The others are `~/.codex/hooks.json`, `~/.gemini/config/hooks.json` and
   `~/.gemini/antigravity-cli/hooks.json` (`agy`), and `~/.grok/hooks/dasteam.json`.
3. **Install:** the command of step 1 without `--dry-run`.
4. **`PATH`:** if `~/.local/bin` is not on it, ask before you add it to the shell profile.
5. **Configure the queue.** Without this, teams and mail work, but no machine runs jobs. Create
   `~/.local/share/dasteam/config.toml`; if it exists, show the user what you would add instead:

   ```toml
   [machine]
   remote = "~/.local/share/dasteam-queue/git"
   checkouts = "~/.local/share/dasteam-queue/work"

   [queues.default]
   git_root = "~/.local/share/dasteam-queue/git"
   target_cpu = 0.8
   # With less than 32 GiB of memory, a quarter of it and an eighth of it; for 16 GiB:
   # mem_reserve_gib = 4.0
   # mem_kill_gib = 2.0

   [queues.default.worker]
   checkout_limit = 2
   ```

   ```bash
   mkdir -p ~/.local/share/dasteam-queue/git ~/.local/share/dasteam-queue/work
   ```

   On macOS the worker also needs `psutil` in the `python3` that is first on `PATH`: ask the user
   how they install Python packages. If 8765 is in use, add `[web]` with
   `listen = "127.0.0.1:PORT"`. All settings: [queue.md](queue.md#queue-settings).
6. **Start the daemons:**

   ```bash
   dasteam up
   queue workers
   ```

7. **Offer** to start them at login: on macOS `dasteam install --service` adds a LaunchAgent; on
   Linux it only prints what to add to a start script. On Linux, memory caps per job need the setup
   in [workers.md](workers.md#containment).
8. [Verify](#verify). CLI sessions that were already open, yours included, get the hooks and skills
   only when they are started again.

What the hooks do:

| CLI | Hooks |
|---|---|
| Claude Code, Codex, `agy`, Grok Build | The Stop hook: a session does not end its turn with unread mail or without a listener |
| Claude Code, Codex | SubagentStart and SubagentStop, which register sub-agents |
| `agy` | SessionStart and PostToolUse, for the same purpose |
| Claude Code, Codex, `agy` | PreToolUse, which refuses a sub-agent without a brief or registration ([team.md](team.md)) |
| Claude Code | PreToolUse, which refuses `rm` on a relative path after `cd` |
| Claude Code, Codex | PostToolUse, which records the Markdown files a session reads and writes |

Codex skips each of them until the user starts `codex` and
reviews them (or `/hooks`). Grok Build uses `$GROK_HOME` when set, else `~/.grok`; to migrate from
the Cursor CLI, follow the [Grok Build upgrade guide](https://docs.grok.com/build/whats-new).

State lives in `$DASTEAM_HOME` (default `~/.local/share/dasteam/`): the database `state.db`, logs,
artifacts and `config.toml`. A user config at `~/.config/dasteam/config.toml` is read first; the
home's own `config.toml` overrides it. Everything in it is optional.

A shared install for several hosts, a separate `--prefix`, or an install as a Python tool:
[deployment.md](deployment.md#shared-installs).

## Install: several machines

The **main machine** holds the store, the dispatcher and the dashboard. **Build machines** run a worker.
**Agent machines** run a member's CLI, over ssh from a terminal on the main machine. One machine can be
both. Before you start, ask for each machine's role and `ssh` name, and which private network they
share. Do each step on one machine, and check it, before the next.

**The main machine**

1. Install DasTeam there in one directory or for the whole account (above), and verify it. The Docker
   workspace does not fit: it publishes only the dashboard. Its configuration is
   `$DASTEAM_HOME/config.toml` (in a workspace `state/config.toml`).
2. Give the store server a token: without one, anyone who reaches the port can read and change
   everything. This writes it into the configuration and does not print it:

   ```bash
   python3 -c 'import os, pathlib, secrets, sys
   p = pathlib.Path(sys.argv[1]).expanduser(); old = p.read_text()
   assert "daemon_token" not in old, "it has a token already"
   p.write_text("daemon_token = \"" + secrets.token_hex(32) + "\"\n" + old); os.chmod(p, 0o600)' ~/.local/share/dasteam/config.toml
   ```

3. Ask, then open the store server on the machine's address in the private network, never on a public
   one: the traffic is plain HTTP. Add to the configuration, with that address:

   ```toml
   [daemon]
   listen = "100.64.0.1:7742"
   ```

4. Start it: `dasteam up daemon`.

**Each build or agent machine**

1. Probe it over `ssh`, as above, and clone this repository there, at the main machine's commit.
2. Install it [for the whole account](#install-the-whole-account), steps 1 to 4: with `--cli` for the
   CLIs that will run there, or `--cli none` on a machine that only builds. `ssh HOST dasteam --help`
   must work: a command over `ssh` often does not read the shell profile that sets `PATH`.
3. Write its own `~/.local/share/dasteam/config.toml`, readable by the user only. Copy the
   `daemon_token` line from the main machine without printing it:

   ```bash
   grep '^daemon_token' ~/.local/share/dasteam/config.toml | ssh HOST 'umask 077; mkdir -p ~/.local/share/dasteam; set -C; cat > ~/.local/share/dasteam/config.toml'
   ```

   It refuses to replace a file that exists. Then add below that line, on that machine:

   ```toml
   url = "http://100.64.0.1:7742"

   [machine]
   name = "build1"
   remote = "http://100.64.0.1:7742/git/default"
   checkouts = "~/.local/share/dasteam-queue/work"

   [web]
   enabled = false

   # Only on a build machine:
   [queues.default.worker]
   checkout_limit = 2
   ```

4. On a build machine, run `dasteam up` there; then `queue workers` on the main machine must list it.
   What its jobs need, memory caps on Linux, and faster transfer of build outputs:
   [workers.md](workers.md).
5. On an agent machine, `msg topic list` there must show the main machine's teams. The user signs the
   CLI in there. `ssh` to it must work without a password prompt.
6. Name the agent machines in the main machine's configuration, by their `ssh` names without a user
   (put user and key into `~/.ssh/config`):

   ```toml
   [managed]
   ssh_hosts = ["build1"]
   ```

   A member then starts there with
   `dasteam managed add Hector --cli claude --role developer --host build1 --cwd /home/me/app`; the
   directory is one on that machine ([managed.md](managed.md#commands)).

**Phone and tablet, through Tailscale.** This works for one machine too. Ask first: every device the
user's tailnet admits can then open the dashboard.

1. Add the tailnet's names to the main machine's configuration, then run `dasteam restart serve`:

   ```toml
   [web]
   allowed_hosts = ["*.ts.net"]
   ```

2. Run `tailscale serve --bg 8765` on it, or the dashboard's port if it is another. Never use
   `tailscale funnel`, which opens it to the internet. `tailscale serve status` shows the link
   ([dashboard.md](dashboard.md#remote-access-and-security)).

The configuration files above hold one table of each name: if one exists, add the keys to it.

## Verify

In a directory workspace, start each call with `cd ~/my-team && . ./env.sh &&`. In Docker, run each
`dasteam`, `msg` and `queue` line through `docker exec -u node my-team bash -lc '...'`, and `curl` on
the computer.

1. The daemons run, and the page answers `200` (use the link `dasteam status` prints):

   ```bash
   dasteam status
   curl -sS -o /dev/null -w '%{http_code}\n' http://localhost:8765/
   ```

   `serve`, `dispatcher` and `worker` must be running. If one is not, read its log: `dasteam up`
   prints where it is.
2. Two members join a throwaway team and one mail goes through. The last command must print the mail:

   ```bash
   msg topic create install-check --desc "Checks the install"
   msg join --as Sender --session install-check-1 --topic install-check --role developer --status "checking"
   msg join --as Receiver --session install-check-2 --topic install-check --role developer --status "checking"
   msg send --as Sender --session install-check-1 --topic install-check --to Receiver --kind note --subject "Install check" "It works."
   msg check --as Receiver --session install-check-2 --topic install-check
   ```

3. Clean up:

   ```bash
   msg leave --as Sender --session install-check-1 --topic install-check
   msg leave --as Receiver --session install-check-2 --topic install-check
   msg topic archive install-check
   ```

Then tell the user, briefly:

- the dashboard's link, and who can open it (without the Tailscale step, only this computer);
- how to start their team: the commands with their own directory and names filled in
  ([directory](workspace.md#start-the-daemons-and-the-team),
  [Docker](docker-workspace.md#log-in-and-start-the-team), whole account:
  [README.md](../README.md#run-a-team));
- what is left for them: logins, Codex's hook trust, CLI sessions to start again;
- what you changed, where, and [how to undo it](#remove);
- where the documentation is: [the list of pages](../README.md#pages).

## Remove

Removing deletes mail, tasks and job history. Ask first, and have the user push the work they want to keep.

- **A workspace in one directory:** [workspace.md](workspace.md#remove-it).
- **A workspace in Docker:** [docker-workspace.md](docker-workspace.md#remove-it).
- **Several machines:** `tailscale serve reset` if the dashboard was served (it clears everything served
  from that machine: check `tailscale serve status` first), then each machine as below, the main
  machine last.
- **The whole account.** There is no uninstall command:
  1. Stop everything: `dasteam managed destroy --force` for a managed team, `dasteam install
     --remove-service` if the login service was added (macOS), then `dasteam down`.
  2. In each hook file of [the install](#install-the-whole-account) and in `~/.claude/settings.json`,
     delete the entries whose command runs this clone's `bin/dasteam hook`. Do not restore the backup
     if the file changed since.
  3. Delete the links `team` and `queue` in `~/.claude/skills`, `~/.codex/skills`,
     `~/.gemini/config/skills` and `~/.grok/skills`, and `dasteam`, `msg`, `queue` and
     `dasteam-archive-send` in `~/.local/bin`: only those that point into this clone.
  4. Delete `~/.local/share/dasteam`, `~/.local/share/dasteam-queue` and the clone.
