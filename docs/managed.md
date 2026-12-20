# Managed teams: one tmux session per member

Status: implemented (`src/dasteam/managed/`, the terminal cards of the dashboard). Links in the terminal open URLs in a new tab and files in a read-only file card, Markdown rendered; editing a file is a later stage.

## Contents

- [Purpose](#purpose)
- [Concepts and invariants](#concepts-and-invariants)
- [Commands](#commands)
- [The tmux server](#the-tmux-server)
- [A member's session](#a-members-session)
- [State in the store](#state-in-the-store)
- [The terminal bridge](#the-terminal-bridge)
- [Terminals on the web page](#terminals-on-the-web-page)
- [Security](#security)
- [Failures](#failures)
- [Decisions](#decisions)
- [Out of scope](#out-of-scope)
- [Implementation](#implementation)
- [Deploying](#deploying)

## Purpose

Today a member is whatever CLI session someone started somewhere and joined to a topic. Its terminal is wherever it was started: a VS Code tab, an SSH window, a container shell. Nobody can look at it from elsewhere, and a closed window ends it.

A **managed team** gives every member a terminal that dasteam knows: a tmux session on one host, named after the member. The owner then can

- attach to any member by name from a terminal on that host (`dasteam managed attach Hermes`, or plain `tmux -L dasteam attach -t Hermes`);
- open the same session from the dashboard, as a terminal card that the member's row in the Team roster opens;
- close either view without ending the member: the session and its CLI keep running.

## Concepts and invariants

- **Managed team.** A team (topic) that is bound to one host and owns a tmux server there. A topic is managed or not; making it managed does not change its mail, tasks or roles.
- **Host.** The machine (or container) where the team's tmux server runs, named, as key and label alike, `$DASTEAM_HOST_NAME` when set there (a container's name, `dev2`), else its `socket.gethostname()`. Two containers with the same `$DASTEAM_HOST_NAME` are one host to dasteam, a configuration error: `create` in the second refuses (the host has a team). Two containers are two hosts: each has its own `/tmp` and process namespace, so its own tmux server. (`[queue] local_name` names the dispatcher's host for the queue; containers that share a config share it, so it does not tell them apart.)
- **Execution host.** Where one member's CLI runs: the team's host by default, or a configured SSH host for that member. The terminal is still local tmux; only the pane's command is remote. Every execution host is assumed to share the selected working directories at identical paths and already have the remote environment, `msg` and mailbox working.
- **Member session.** A tmux session in the team's server whose name is the member's display name (`Hermes`). It runs the member's CLI in its one window, directly or as `ssh -t` to its execution host.
- **Plain shell.** A session of the team's server that is no member: a login shell opened from the dashboard ([Plain shells](#plain-shells)).

Invariants, each enforced by the tool:

1. **One managed team per host.** The store keys managed teams by host; `dasteam managed create` refuses on a host that has one, naming it.
2. **One session per root member, named after it.** Member names (`[A-Za-z0-9][A-Za-z0-9_-]*` for root members) are valid tmux session names as they are. Sub-agents (`Parent.child`) have no session: they live inside their parent's CLI, and `.` is tmux's pane separator.
3. **A root member of a managed team runs in its session.** `msg join --as X --topic T` for a root member of a managed topic is refused outside the session `X` of `T`'s server (checked through `DASTEAM_MANAGED`, set by the session, and `$TMUX`). For a registration with a remote execution host only, the socket check is replaced by matching `DASTEAM_MANAGED` plus `DASTEAM_MANAGED_START` against the start token stored on the registration. Every start creates a fresh cryptographically random token, so a session from an earlier start, a manually started session, or one without a token is refused. The remote process is not in the local tmux server. A local registration still requires the socket, and an unregistered name is refused either way. Sub-agents join as today. This is what lets every member's terminal attach to something.
4. **dasteam's own restarts never end a session.** The tmux server is not a child of any dasteam service (see [The tmux server](#the-tmux-server)).

## Commands

All run on the team's host, except `list`, which runs anywhere.

| Command | What it does |
|---|---|
| `dasteam managed create --team T [--prompt-template FILE] [--resume-template FILE] [--reset-template FILE]` | Bind topic `T` to this host, store the team's prompt templates, start the team's tmux server; refuses when this host has a managed team or `T` is managed elsewhere |
| `dasteam managed template show [--resume\|--reset]\|set FILE [--resume\|--reset]` | Show or replace the team's prompt template selected by `--resume` or `--reset` (the first prompt by default) |
| `dasteam managed add [NAME] --cli claude\|codex\|agy\|grok --role R --cwd DIR [--host SSH_HOST] [--model M] [--prompt TEXT] [--proxy[=prod\|staging]] [-- ARGS...]` | Register a member and create its session, which starts its CLI with the first prompt: the team's template filled in, or `--prompt` for this member. `--host` selects a validated entry of the team's configured `ssh_hosts`; without it the CLI runs on this machine. `--proxy` runs the CLI through the LLM gateway ([The LLM gateway](#the-llm-gateway)). A local member already running outside a session is moved ([Moving a running member](#moving-a-running-member)). Without NAME the CLI's model names the member ([A member named by the model](#a-member-named-by-the-model)) |
| `dasteam managed start NAME [--fresh]` | Start the member's CLI in its session if it is not running; resumes the CLI's last conversation unless `--fresh` |
| `dasteam managed stop NAME` | Ask the CLI to exit (its own exit sequence, then `SIGTERM` after a grace period); the session stays, showing that it ended |
| `dasteam managed restart NAME [--fresh]` | `stop`, then `start` |
| `dasteam managed reset NAME` | `stop` (when the CLI runs), then start a new conversation with the team's reset prompt ([The reset prompt](#the-reset-prompt)) |
| `dasteam managed attach NAME` | `tmux -L dasteam attach -t NAME`; the name is matched case-insensitively |
| `dasteam managed restore` | After a host or container restart: recreate the server and every member's session, and resume each CLI; plain shells are not recreated ([Plain shells](#plain-shells)) |
| `dasteam managed remove NAME [--force]` | End the session and unregister the member; refuses while the member is not retired, unless `--force` |
| `dasteam managed list [--team T]` | The managed teams, their hosts, and per member: session present, CLI running or its exit status, last activity; then, apart from the members, the team's plain shells (`plain shells, not members: shell-1, shell-2`; `--json`: `shells`) |
| `dasteam managed destroy [--force]` | Unbind the topic and stop the server; refuses while sessions run (a plain shell's too), unless `--force` |
| `dasteam managed rehost --from HOST` | Key the team keyed by `HOST` by this host (see [Deploying](#deploying)); refused unless the team's tmux server runs here |

The topic must exist (`msg topic create`), as today: `create` never creates a topic.

## The tmux server

- **Socket.** `tmux -L dasteam`: one fixed socket name, since a host has at most one managed team. Attaching by hand needs no lookup.
- **Started outside dasteam's services.** Only the `dasteam managed` commands start the server, from the caller's shell. On Linux with a systemd user manager they start it in its own scope (`systemd-run --user --scope tmux -L dasteam ...`), so it is in no service's cgroup; otherwise tmux's own daemonizing (a new session, parented to init) is enough. The bridge and the dashboard never start the server: they only attach clients to it. A `dasteam restart` therefore detaches viewers at most and never ends a session.
- **Configuration.** The server reads a configuration file shipped with dasteam, which first sources the user's `~/.tmux.conf` and then sets what dasteam relies on:
  - `remain-on-exit on`: a CLI that exits leaves its pane, showing its exit status, so the member's row shows what happened and `start` can respawn it in place;
  - `window-size latest` and `aggressive-resize on`: with a browser and a terminal attached at the same time, the window takes the size of the one used last; the other shows the area outside it filled with dots until it is used again;
  - `history-limit 50000`;
  - `status off`: no status line, since the member's row names it and a terminal attaches to one session;
  - colours whatever shell started the server: `NO_COLOR` and `FORCE_COLOR` unset and `COLORTERM=truecolor` in the global environment the panes inherit (an agent's tool shell sets `NO_COLOR` and a dumb `TERM`), and 24-bit colour to the clients (`xterm-256color:RGB`);
  - links (`hyperlinks`) and clipboard (`set-clipboard external`: tmux's own copies reach the system clipboard, a program's OSC 52 does not). A terminal opens a web link in a new tab: a URL in the output (web-links add-on) or a hyperlink the CLI writes (OSC 8, passed through by tmux). Files open in the file card ([Terminals on the web page](#terminals-on-the-web-page)).

## A member's session

`add` creates the session with one window that runs `dasteam managed run NAME`. That wrapper:

1. reads the member's registration (CLI, working directory, model, extra arguments);
2. sets `DASTEAM_MANAGED=<topic>/<NAME>` and the dasteam environment of the host;
3. execs the CLI through its adapter. The adapter gains one method, `launch_argv(prompt, resume_id)`: the CLI's command line for a first prompt, or for resuming a conversation (`claude --resume <id>`, `codex resume <id>`, `agy --conversation <id>`, `grok --resume <id>`; for a CLI without resume, a fresh start with the first prompt).

For a member with an execution host, the local pane instead runs `ssh -t -o BatchMode=yes -o NumberOfPasswordPrompts=0 -o ServerAliveInterval=30 HOST COMMAND`, where `COMMAND` starts with `cd --` and the member's working directory quoted with `shlex.quote`, then `exec env DASTEAM_MANAGED=TEAM/NAME DASTEAM_MANAGED_START=TOKEN dasteam managed run NAME --team TEAM` with `--fresh` or `--reset` when selected, quoted with `shlex.join`. The host is a separate argv element, validated both by a host-name grammar and against the team's configured choices; no unquoted host free text or other user input is interpolated into a shell command. `DASTEAM_MANAGED` and this start's token are the only environment variables set inline. For a local member the token is passed in the pane environment instead, without changing the local join rule. The same wrapper preserves the usual first prompt, listener and resume behavior. An active conversation is never moved onto another execution host: end it first and add the member again.

The remote host must have plain `dasteam` on its `PATH` and its own working mailbox/store configuration (environment included). The SSH command deliberately carries neither the local checkout's launcher path nor local `--home` or `--url` overrides: in particular, it cannot direct the remote host to open a shared SQLite store over a network filesystem. Local members keep their explicit launcher, home and URL. There is no per-host launcher setting. The selected working directories remain shared at identical paths.

The test suite builds and checks this command without executing it. **No real SSH connection is verified by the suite**; the configured remote environment, shared paths, `msg` and mailbox remain deployment prerequisites.

The **resume id** is the CLI session id the Stop hook already records for the member. `start` and `restore` resume by default, so a member keeps its conversation across a crash, a `stop`, or a host restart; `--fresh` starts a new conversation with the first prompt, and `reset` a new one with the reset prompt (the pane runs `dasteam managed run NAME --team T` with `--fresh` or `--reset`).

When the CLI exits, the pane stays (`remain-on-exit`) and shows the exit status. `start` respawns the pane (`respawn-pane`) in the same session. `add`, every successful `start` (including those through `restart` and `reset`), and every member pane that `restore` creates or respawns store a fresh start token before launching it; checking a running pane or leaving it running during `restore` does not rotate the token. The token is never listed or returned in CLI, bridge, or dashboard member payloads.

### Plain shells

A **plain shell** is a terminal on the team's host that is no member (owner, 2026-12-18): for the owner's own commands beside the members' cards.

- **What runs.** The bridge creates a session of the team's server running what tmux runs in a new window by default: a login shell of tmux's `default-shell` (unless the user's `~/.tmux.conf` sets a `default-command`), started in the server's `$HOME` (its global environment's, else the bridge's), not in a member's directory. It has no registration, start token, `DASTEAM_MANAGED` or prompt, and no join guard applies to it, since it joins nothing. Unlike a member's window, its window goes when the shell exits (`remain-on-exit off`), and the session with it.
- **Names and record.** The session is named `_shell-<N>` and shown as `shell-<N>`. A root member's name starts with a letter or a digit, so no member's session can have such a name, and `_shell-<N>` is the shell's only record: no table holds shells. Each host's published state lists all sessions; `list` and the page take the `_shell-<N>` ones apart from the members (`shells`), so a plain shell is never a member in `list`, the roster or the monitor.
- **Numbers.** A new shell takes the lowest number no session of the server has: a closed shell's number is reused by the next one opened, and N open shells are `shell-1` to `shell-N` when none was closed in between. The bridge opens one at a time, so two opens never take one number.
- **Closing.** Closing ends the session. While a process other than the shell runs in it (a child of the shell, in the foreground or in the background), the bridge leaves it and answers with those processes' names, and the page asks once more; the second request ends the session with them (`kill-session`, which hangs up the shell and its jobs).
- **Restarts.** They survive what member sessions survive: a restart of the bridge, the dashboard or dasteam. A restart of the tmux server or the host ends them; `restore` recreates the members' sessions only, since a shell's state (its processes, its history) cannot be restored and a new one is a click away.
- **Bridge routes.** `POST /shells` opens one (answer: `name`, `number`, `cwd`), `GET /shells/<N>` (a WebSocket) attaches to it exactly as `/attach/<NAME>` does, and `POST /shells/<N>/close` with `{"force": false|true}` closes it (answer: `closed`, and `running`, the processes found). The same bridge token guards them.

### The first prompt

Each managed team stores one **first-prompt template** (`create --prompt-template`, `template set`). `add` fills in `{name}`, `{role}`, `{team}`, `{host}`, `{cwd}`, `{level}`, `{free}` and `{listener}` (below), so a team says once what every new member does first: which skills to load, which handover to read, how to join. `--prompt` replaces it for one member. Without a template, the default is: join `{team}` as `{name}` with role `{role}` and follow the team skill.

A resumed CLI keeps its conversation and gets the team's resume prompt as its first input. The default is “Your session was restarted: re-arm your listener ({listener}) and continue.”, with the listener command of the member's CLI as the team skill gives it (a background `msg wait` for Claude and agy, a Shell background task for Grok, a background `dasteam watch --cli codex` for Codex), declaring the free slots the member last recorded (`--free <your free slots>` when none is recorded, no `--free` for an architect, `--manager` for a manager). Configure it with `create --resume-template FILE` or `template set FILE --resume`. The resume template supports the same placeholders as the first-prompt template.

`{level}` and `{free}` are the member's level and free slots as its newest session of its CLI recorded them (`cli_session`, the session a resume continues): the level as the roster shows it (the level table's for its model and effort, else the level it declared with `msg join --level`, as `L6`), and the free slots as it last declared them (`L6=1,L5=2`, `0` for none). What that session did not record, or everything when there is none, reads `not recorded`: a prompt never states a guessed level.

### The reset prompt

`dasteam managed reset NAME`, and **Reset** on the member's terminal card, end the member's CLI as `stop` does (its exit signal, then `SIGTERM` after the grace period, so a hung CLI ends too) and start a new conversation, its context cleared, with the team's **reset prompt** as its first input. A member whose CLI does not run is only started so. The member recovers from what it recorded, not from its context. The default is “Your session was reset: a new conversation, your earlier context is gone. Rejoin {team} as {name} with role {role} (`msg join --as {name} --topic {team} --role {role}`), level {level}, free slots {free} as last recorded; then follow the team skill's restart reference to restore your work from your status, tasks, mail and scratch trees, and continue.” Configure it with `create --reset-template FILE` or `template set FILE --reset`; it supports the same placeholders.

A reset differs from `restart --fresh`, which starts a new conversation with the first prompt: the one a new member gets.

### The LLM gateway

`claude`, `codex` and `agy` are started by a launcher (dev-config's `agent-dispatch`) that runs the session through the LLM gateway when its first argument is `--proxy`, `--proxy=prod` or `--proxy=staging`, and strips it. A member's `proxy` (`add --proxy[=prod|staging]`, default `prod`; the **LLM gateway** select of the Add member popup) is stored with it, and its command line puts `--proxy=<gateway>` first, before the resume prefix and the member's extra arguments, so it holds for every start and resume. Grok Build is not started by that launcher: `add` refuses `--proxy` for it.

### Moving a running member

A team becomes managed while its members already run somewhere: a VS Code tab, an SSH window. `add NAME` on such a member moves it, and keeps its conversation:

1. `add` registers the member and creates its session, but does not start the CLI yet.
2. It waits until the member runs no turn, so no turn is cut off, and gives up after `--wait` (default 10 min), saying what the member is doing. A member runs no turn when its listener was armed before the last turn end its Stop hook let happen, or when its CLI stopped on a failure it does not recover from by itself, such as a usage limit: its newest exchange is that failure, read from its transcript as the monitor reads it (Claude Code and Codex). A listener armed after the last turn end belongs to the turn that armed it, or to a CLI that cannot end that turn; nothing recorded tells the two apart, so `add` waits.
3. It ends the running CLI, by the process the session records: the Stop hook records it at a turn end, and `msg join` and `msg wait` when they run in the CLI, so a member that cannot end a turn is known by its listener. The process is the first ancestor of the hook or the command that is not a shell, Python or one of the processes the CLI runs its hooks and tool commands in (Grok Build: its agent host, `node`). `add` sends that process the CLI's exit signal, and `SIGTERM` after a grace period.
4. It starts the CLI in the session with the member's recorded resume id. The member continues where it was, now inside its session.

**A Codex member is attached, not ended.** Codex runs every session of a host as a thread in one shared server (`codex app-server --managed-daemon`) that its terminal clients connect to, and runs the hooks and tool commands of all of them in it. That server is no session's CLI: it is never recorded as a session's `cli_pid` (a hook or `msg wait` whose first non-shell ancestor is a `codex` process with an `app-server` argument records none), and no `dasteam managed` command ever signals it, also when an older registration recorded it (`stop` signals the pane's own client instead). A move of a Codex member takes the thread instead of the process: `add` waits until its thread is idle (read through the server's control socket, within the same `--wait`; the refusal names the thread's status), then starts the pane, which resumes the same thread in the same server. Nothing is ended, so the old terminal client still shows the thread: close its old terminal. A managed Codex member started without `--proxy` connects to the shared server by default (the CLI's own default: `--no-daemon` is its opt-out), so the resumed thread is held by one server; `--proxy` members are not attached: the launcher starts a gateway session with `--no-daemon`, in its own server, which cannot see the thread (`add` refuses at once, signalling nothing, and says to leave and add again). When the control socket cannot be reached or refuses (for a thread that has not run a turn, which has no rollout, or no server), `add` signals nothing and says to leave (`msg retire`, then close the terminal) and `add` the member again. A managed Codex client is launched with `--remote unix://SOCKET` (the daemon's control socket, `~/.codex/app-server-control/app-server-control.sock`): without it a client given `--model` or an effort starts a server of its own, its thread is then not loaded on the shared server, and hooks, `dasteam watch` and recovery, which wake a session through that socket, cannot reach it. On a fresh start the model and effort the member was added with apply; on a resume the thread keeps the settings it has (the client's options do not change them). A gateway session (`--proxy`) is launched without it: its launcher runs it without the shared server. Because the shared server runs the tool commands, they do not inherit the client's environment, which carries the member's session: `dasteam managed run` passes it to them as the thread's setting, one `-c shell_environment_policy.set.NAME=VALUE` per variable of `MEMBER_ENV` that the client has (`DASTEAM_MANAGED`, `DASTEAM_MANAGED_START`, `TMUX`, `DASTEAM_HOME`, `DASTEAM_URL`), on a fresh start and on a resume, so the member's `msg join` passes the join rule as a local pane's process does. The start token goes only to a member with an execution host, whose join checks it: an option is on the client's command line, which every user of the host can read (as the token already is on the remote member's `ssh` line); a local member's join checks the socket. Another thread of the same server does not see these values. A member without a store URL gets an empty `DASTEAM_URL`, which `load_config` reads as unset, so a `DASTEAM_URL` of the server's own environment does not reach its tool commands.

A member that left (`msg leave`, which ends its session for a restart) or retired has no running session: `add` starts it fresh in the session with the first prompt.

This works when the running CLI is on the team's host, where its process and its conversation files are. A member running on another host is refused with what to do: end it there, then `add` starts it fresh in the session with the first prompt. A conversation does not move between hosts, since the CLIs keep their transcripts locally.

### A member named by the model

`add` without a name (the CLI's NAME omitted, the popup's name left blank, the bridge's `/add` with no, a null or an empty `name`) asks a model for one: the model of the CLI the member is added with, called once non-interactively through the same executable, gateway (`--proxy`) and `--model` as the member's launch (`claude -p`, `codex exec --skip-git-repo-check --ephemeral --sandbox read-only`, `agy --print`, `grok -p`; `CliAdapter.ask_argv`), without the member's extra arguments, in an empty temporary directory and acting as no agent. The prompt lists the team's names (its managed members, and every root member that had a session in the topic, retired ones included, without case duplicates) and asks for one new name in their theme, and nothing else. No theme and no list of names is in dasteam: the model reads the theme from the names.

- **Checked.** The answer must be a root member's name (`[A-Za-z0-9][A-Za-z0-9_-]*`, at most 32 characters) that is none of the team's names and no session of the team's server. The name is registered in the same store transaction that checks that no member of any team and no session row (any topic, retired ones included) has it, so two blank adds at once get different names, and a new member never takes over an old name's mail, tasks or conversation.
- **Asked again.** An answer that is not a name, or a name that is taken, is asked again with the rejected answers and their reasons in the prompt: three calls at most, then `add` fails listing them.
- **Fails, never guesses.** A team with no names yet, a CLI that cannot be started, exits with an error or does not answer within 120 s (it is ended with its process group) fails the add with what happened; nothing is registered and no default name is used. The add then needs a name.
- The chosen name is final before the member's session, `dasteam managed run NAME`, `DASTEAM_MANAGED` and `msg join` exist; the command prints it (`--json`: `name`, with `named: true`), and the bridge returns it, so the row and card appear under it.

## State in the store

Two tables, written only by the `dasteam managed` commands:

- `managed_teams(host PRIMARY KEY, topic UNIQUE, socket, prompt_template, resume_template, reset_template, bridge_token, bridge_url, created_at)`;
- `managed_members(topic, name, cli, role, cwd, model, args, prompt, created_at, proxy, host, start_token, PRIMARY KEY(topic, name))`; `host` is the member's validated execution host, NULL for local execution; `start_token` is the credential of its latest pane start, NULL on a registration from before schema version 45.

The live state, meaning sessions present, panes alive or dead with exit status, and last activity, is not stored as rows. The bridge publishes it as `managed:<host>:state` every 2 s, as queue workers publish theirs. A host's state older than 30 s means the host is offline. The tables go through `RemoteStore` like the rest, so a managed host other than the store's host works over `DASTEAM_URL`.

## The terminal bridge

The terminal bridge is a role of `dasteam serve` ([daemons.md](daemons.md)), which the host's
`dasteam up` starts. It runs whenever the configured store registers a managed team on this
host (a team created or rehosted later starts it within seconds); set `enabled = false` under
`[managed]` to leave it out. Each host's bridge has its own lock. `dasteam managed serve` runs
the bridge alone, by hand.

Configuration (`config.toml`):

```toml
[managed]
enabled = true                  # false: dasteam serve leaves the bridge out
listen = "100.64.0.1:8767"      # every host's bridge, unless its host has an entry
ssh_hosts = ["build1", "build2"] # hosts Add member may select, locally validated by grammar

[managed.hosts.box2]            # <host>: the host key, $DASTEAM_HOST_NAME, else the host name
listen = "100.64.0.2:8767"      # only the bridge of box2

[managed.teams.solver]          # <topic>: optional per-team replacement for ssh_hosts
ssh_hosts = ["solver-build"]
```

Containers that share a config each need their own address: give each its `[managed.hosts.<host>]`
entry. A bridge reads only its own host's entry; an entry it cannot parse, or one on all
interfaces, stops it with a configuration error, as `[managed] listen` does.

A member's **this machine** choice is always the local default and needs no configuration. A team's `[managed.teams.<topic>] ssh_hosts` replaces, rather than extends, the global list. With no configured choices, only local execution is available. Host choices are not shell command lines: `user@host`, SSH options, whitespace and shell punctuation are rejected.

The dashboard and the bridge read `[managed]` again when `config.toml` changes, within a refresh (the bridge every 2 s), so a host added to `ssh_hosts` is offered and accepted without a restart; a file that does not load keeps the configuration in use. A configured host is listed whether or not it answers: nothing probes it. Adding a member on a host that does not answer starts its pane, whose `ssh` fails; the card shows ssh's message in the terminal and the exit status ("exited (255)").

**After an update** of the checkout, restart `serve` on each team host (`dasteam restart serve`), which restarts the bridge and the dashboard: a running bridge serves the code it started with. It publishes with its host state whether that code is still its checkout's (each loaded source file unchanged); the Add member popup says when it is not, or when the bridge publishes no such state (code from before the check), since Browse and Add then answer as the old code does.

- **Listens** on its host's `[managed.hosts.<host>] listen`, else `[managed] listen`, else `127.0.0.1:8767` (on a tailnet, the host's tailnet address), and records the address as `bridge_url`. `--listen` overrides all three.
- **Controls.** `POST /control/<NAME>` with `start`, `stop` or `restart` (each with an optional `fresh`), and `POST /add` with the fields of `dasteam managed add`, run the same code as the `dasteam managed` commands of those names. The bridge only respawns panes in the existing server; it never starts the server (see [The tmux server](#the-tmux-server)).
- **Files.** `GET /file/<NAME>?path=...` returns a text file a member's terminal names, read-only: an absolute path, one from `~`, or one relative to the member's working directory. It returns at most the first MiB, refuses directories and binary files, and reads nothing the member's own shell could not, so no further root confines it.
- **Directories.** `GET /list/<NAME>?path=...` returns a directory's entries for the file explorer (directories first, a file's size, at most 5000), the member's working directory when `path` is empty; paths resolve as for files. `GET /dirs?path=...`, used before a member exists, returns only subdirectory names, the absolute directory and its parent, and the host it lists on, at most 200 names. Its path must be absolute (empty selects the host user's home), and it refuses files and symbolic links rather than following them. It lists on the bridge's host, also for a member that runs on an SSH host: the working directory is the same path on every host.
- **Images.** `GET /raw/<NAME>?path=...` returns an image a Markdown file shows (PNG, JPEG, GIF, WebP, SVG by extension, at most 10 MiB), with a content security policy that lets one opened by itself do nothing.
- **Attaches.** A connection to `/attach/<NAME>` runs `tmux -L dasteam attach -t <NAME>` in a new pseudo-terminal. It relays bytes both ways and applies resize messages to the pseudo-terminal (`TIOCSWINSZ`). Closing the connection ends only that tmux client.
- **Publishes** the host's state (above).
- **Restarts freely.** It holds only tmux clients, so restarting it detaches viewers and nothing else.

The protocol is WebSocket: binary frames carry terminal bytes, and text frames carry JSON control messages (`{"resize": [cols, rows]}`). The bridge and the dashboard implement the small subset of WebSocket they need with the standard library, as the dashboard implements Server-Sent Events today. No new dependency is added.

## Terminals on the web page

- **Where.** When the page has the dashboard's token, each root member of a managed team the team filter shows has a terminal card, which its row in the **Team** roster opens: the selected team's members when it is managed, and every managed team's members in the all-teams view. A card is a team's member, by team and member, since two teams may have members of the same name; in the all-teams view its header names its team. Changing the filter detaches the cards of the teams no longer shown and keeps those still shown. The cards are placed and sized like the page's other cards ([docs/layout.md](layout.md#terminal-cards)).
- **A member's row.** The roster's line (name, role, msg state, CLI and model, a remote execution host when configured, last seen, status), with the session state (running, exited with status, no session) and a terminal mark, filled while its terminal card is open. A click on it opens the card, or brings it into view and gives it the keys when it is open.
- **Members not on the roster.** A member of a managed team shown that is not on the roster, because it stopped or never joined, still has a row in its team, after the others, with its CLI and model and `not joined`. A roster entry in several managed teams shown leads to its member's card in the first of them; the others have such a row.
- **Asleep members.** A member whose CLI does not run (its session exited or stopped, or it has none) is asleep: its row is dimmed, has **Start** and **Remove**, and is folded with the team's other asleep members at the end of the team, under a toggle `▸ N asleep` like the sub-agents' fold. Whether a team's fold is open is kept per browser (`localStorage`). While its host is offline, a member is not known to be asleep.
- **Other entries.** Sub-agents stay folded under their parent, as on any roster, and have no terminal (they have no session). Entries that are not members of a managed team shown stay plain rows, and a click on them does nothing.
- **A terminal card.** Its header has the member's name, its team in the all-teams view, its remote execution host when configured, the session state, the last activity, **Files**, the lifecycle buttons (below) and **×**; the terminal fills the card, and its columns and rows follow the card's size. Opening it attaches; **×** detaches and removes it. The member keeps running, and other viewers (another browser, a terminal) stay attached. A session that exits leaves the card in place with the exit status, and **Start**. Several cards can be open at once. A closed card holds no connection.
- **Kept across refreshes.** A snapshot updates the cards' and the rows' texts in place, so an open terminal keeps its node, its connection and the keyboard focus while the page refreshes. The open cards are kept per browser by team and member: they reopen after a reload, and when their team is shown again. A member removed from the team takes its card with it.
- **Path.** The page connects to the dashboard server at `/term/<topic>/<NAME>`, and the dashboard server relays to the host's bridge (`bridge_url`). The page talks to one origin only, whichever host runs the team.
- **Terminal.** xterm.js with its fit and web-links add-ons, shipped inside the dasteam package under `tui/static/` and served by the dashboard. It loads only when the first terminal opens, so the page stays light for those who never open one. The page still uses no external (CDN) assets. A card fits only while the page is both visible and focused: `document.visibilityState === "visible"` and `document.hasFocus()`. A tab hidden in another window, or a visible browser window without focus, is inactive. While inactive, the terminal does not fit and emits no resize; its `{active: false}` state asks the bridge to mark that client with `refresh-client -f ignore-size`. When the page becomes active again, it fits once, sends the current size once through the same resize path, and sends `{active: true}`; the bridge clears the flag with `!ignore-size`. There is no recovery timer or second resize path. A terminal kept visible on another monitor stays at its last size until that browser window receives focus again. Active clients retain ordinary `window-size latest` behavior, and an inactive client no longer counts toward their window's size even if it retains an old size record.
- **Files.** A file path in the output (absolute, from `~`, `./` or `../`, or relative with a directory part or a file extension, optionally with `:line[:col]`) and a `file://` hyperlink the CLI writes are links. Clicking one opens the file in the file card, read-only, at that line: the page asks the dashboard server (`/term/<topic>/<NAME>/file`, with the page's token), which asks the bridge. A relative path is taken from the member's working directory. The file card opens next to the terminal card it was opened from and is sized like the other cards ([docs/layout.md](layout.md#terminal-cards)), and the terminal keeps the keys, so the CLI stays usable while the file is shown. Esc closes it while it has the focus, and closing it gives the keys back to the terminal. On a narrow screen it is a bottom sheet.
- **File explorer.** A terminal card's **Files** button opens the file card on the member's working directory, and the file card's **Files** button on the directory of the file shown. The path is a breadcrumb; a directory opens in place, a file in the card, and **Back** walks both (`/term/<topic>/<NAME>/list`).
- **Markdown.** A `.md` file shows rendered (GitHub's flavour: tables, task lists, fenced code), with a **Source** button for the line view. A line number lands on the block that holds it. Its links open in the card, relative to the document, with **Back**; `#anchor` links scroll to the heading, and web links open a new tab. Its images come from the team's host (`/term/<topic>/<NAME>/raw`, the page's token as `?token=`, since an image cannot send a header). Fenced code is highlighted (highlight.js's common languages, and Lean and Move grammars of the page's own), and so is the line view of any file whose extension or name (`Makefile`) names such a language, up to 512 KiB. HTML in a document is sanitized (DOMPurify), since the page holds the dashboard's token. markdown-it, DOMPurify and highlight.js load with the first Markdown file shown.
- **A live link.** Both legs of a terminal's link, the page's to the dashboard and the dashboard's to the bridge, are pinged every 10 s, and each side ends a link it has heard nothing from (a pong, a message) for 30 s: a half-open link after a sleep or a network change is not kept. The page cannot see pings, so the dashboard also sends it a heartbeat (a text message, `{"alive":true}`; terminal bytes are binary), and the page ends a link it has not heard from for 30 s. A card whose link closed or fell silent says `detached` and attaches again by itself, after 1 s, then twice as long after each try until one carries a message (at most 30 s); a card the user closed never does. Attaching again is a new tmux client, which redraws the screen.
- **Keys.** Keys go only to the focused terminal. On a Mac, the card follows the usual editing keys; other clients keep their existing key handling.

  | Key | Effect |
  |---|---|
  | Cmd-Return, Shift-Return | Newline |
  | Cmd-Left / Cmd-Right | Start / end of the line |
  | Cmd-Backspace | Delete to the start of the line |
  | Option-Left / Option-Right | Previous / next word |
  | Option-Backspace / Option-Delete | Delete the previous / next word |
  | Cmd-K | Ctrl-L redraw |

  Browser-owned shortcuts (Cmd-W, T, N, R, L and Q) cannot be taken by the card; the terminal says once that the browser keeps a few shortcuts.
- **Copy.** Cmd-C on a Mac, Ctrl-Shift-C elsewhere (Ctrl-C is the CLI's), copies a terminal's selection, whatever has the focus: the focused terminal's, else the one selected last; while a field has the focus or the page has a text selection of its own, the browser copies that. The page writes the clipboard through the Clipboard API where it has it (a secure context: localhost, https), else through a hidden text field within the key's event (plain http to a LAN host). An OSC 52 copy from the CLI or tmux also reaches the system clipboard, up to 1 MiB of decoded UTF-8; malformed and oversized payloads are ignored, and clipboard queries are ignored without an answer. If the browser blocks the write, the card holds the text, retries it on the next key or mouse gesture, and briefly says `copy blocked by the browser: press Cmd/Ctrl-C`.
- **Adding a member.** The Team card's **+ Add member** button, shown with the team's host (`on <host>`) while the selected team is managed, opens a popup for that team, since adding is seldom done: name (blank: the model picks one in the team's theme, [A member named by the model](#a-member-named-by-the-model)), CLI, role, **Run on** (this machine or a configured SSH host), working directory, model, the LLM gateway (none, `prod` or `staging`; only for a CLI its launcher starts), an optional first prompt (prefilled with the template the host fills in: the team's, else the built-in one, and the field says which, or that it was edited), and extra CLI arguments. After a successful add, this browser remembers that team's execution host, working directory and edited first prompt in `localStorage` and prefills them after closing or reloading the page; another team's values are separate, and the initial host choice is this machine. **Reset to the team's template** (or **to the built-in template**, when the team has none) clears the remembered prompt override. **Browse** starts at the directory in the field (the remembered one), else at the host user's home, and at the home when that directory cannot be listed; it lists only directories, on the team's host (it says which, and that a member on an SSH host runs in the same path there), and has **Up**, descend and **Select** controls; the page asks `/term/<topic>/dirs` and the dashboard relays it to the bridge's guarded `/dirs` route. Submitting runs `dasteam managed add` on the team's host through the bridge, with the same checks and outcomes as the command, including moving a local member that already runs on that host. Its new row and card appear once the bridge publishes the session. The popup closes on success; errors (name taken, invalid name, directory missing on the host, member running on another host) show in it. An asleep member is removed separately through its confirmed row/card button ([Lifecycle buttons](#lifecycle-buttons)). The all-teams view has neither the button nor the host, since adding needs one team and host: select the team first.
- **Plain shells.** Each managed team shown has, after its members in the Team roster, a line with its plain shells ([Plain shells](#plain-shells)), one entry per shell, and **+ Terminal**, which opens a new one on the team's host: so one per host, in the all-teams view too. A plain shell has a card while it runs, in every browser, whose header has its name (`shell-<N>`), its team in the all-teams view, the **Mic** and **×**; an entry's click brings it into view and gives it the keys. Copy, paste and the Mic work as in a member's card; it has no **Files**, no file links and no lifecycle buttons, since it is no member and has no working directory. Its card is placed, sized and kept like a member's ([docs/layout.md](layout.md#terminal-cards)), by team and shell; a reload re-attaches it, as the host's published state lists it. **×** ends the shell; while a program runs in it, the **×** turns into **end?** for 5 s and the card names the program, and a click on **end?** ends it with the shell. A shell that ends by itself (`exit`) or elsewhere takes its card, and what the browser kept of it, with the next snapshot. While its host is offline its card is not shown, but the browser keeps its place. The page opens one at `/term/<topic>/shells`, attaches at `/term/<topic>/shells/<N>` and closes at `/term/<topic>/shells/<N>/close`, with the same token and origin checks as a member's terminal, and the dashboard relays to the bridge's routes.
- **Lifecycle buttons.** Every member's terminal card has **Start**, **Stop**, **Restart** and **Reset**, and an asleep member's row has **Start**. Start and Restart resume the conversation by default; a **fresh** checkbox in the card starts a new one with the first prompt. Reset starts a new one with the reset prompt ([The reset prompt](#the-reset-prompt)), whatever **fresh** says. Stop, Restart and Reset ask for confirmation in the card, and only one of them runs at a time per member; their notes show in the card and under the row. An asleep member's row or exited card also has **Remove**: the first click's confirmation names the member, and the second uses the same `dasteam managed remove` code, without `--force`. The active-session refusal and its explanation are shown in both places. Removal and unregistration happen on the member's configured execution host through the same bridge relay as Start; both the roster row and its terminal card disappear with the next snapshot. The page sends lifecycle actions to the dashboard server (`/term/<topic>/<NAME>/control`, with the page's token and origin checks), and the dashboard server relays them to the bridge.

## Security

The page is assumed protected: it is served only on localhost or the owner's tailnet. A terminal is still a shell, so two cheap checks remain:

- **WebSocket origin.** Browsers do not apply CORS to WebSockets. The dashboard therefore accepts `/term/` (terminals, plain shells, the lifecycle buttons and file reads) only with the page's token and an `Origin` it accepts, the same checks its writes use today. This stops another web page in the same browser from opening a terminal or restarting a member.
- **Bridge token.** The bridge accepts connections only with a token that `create` stores (`managed_teams`), and the dashboard sends it. The bridge listens on localhost or the tailnet address, never on all interfaces, and nothing exposes it publicly (no Tailscale Funnel).

## Failures

| Event | Effect | Recovery |
|---|---|---|
| Browser closed | That client detaches | Open the terminal again |
| Network lost, computer asleep | The link falls silent: the dashboard ends it within 30 s (the tmux client detaches), and so does the page | The card attaches again by itself |
| `dasteam restart serve` (web and bridge) | Viewers detach | The cards attach again by themselves; sessions are untouched |
| A member's CLI crashes or exits | Pane shows exit status; its row and card show "exited (status)" | **Start** on the row or the card, or `dasteam managed start NAME`; all resume it |
| tmux server killed | All sessions and CLIs end | `dasteam managed restore` |
| Host or container restart | All sessions and CLIs end. The host's usual `dasteam up` starts the bridge. | `dasteam managed restore` (or from the host's start script) |
| Bridge down | The Team card shows the host offline after 30 s; tmux attach by hand still works | `dasteam up serve` |
| Bridge older than its checkout (not restarted after an update) | It answers as the old code: a route it lacks is "not found", an add is checked by the old rules. The Add member popup says so | `dasteam restart serve` on the team's host |

The monitor gains one alert: `managed_session_exited`, sent to the team's managers when a member's pane has exited while the member is not retired.

## Decisions

1. **One fixed socket, one team per host.** "Attach by member name" then needs no team or socket argument, and the store's host key makes the rule checkable. The cost: two managed teams need two hosts or containers.
2. **Session name = member display name.** It is what the owner types. Matching in `dasteam managed attach` ignores case, as `msg` does; plain `tmux attach -t` is case-sensitive.
3. **Joins enforced inside the session.** Without invariant 3, a member could run outside its session, and its terminal would attach to an empty or stale terminal.
4. **The server starts outside dasteam services.** Services are restarted routinely, and a session must outlive every restart (owner requirement).
5. **The dashboard relays; the browser never talks to hosts.** That means one origin, one TLS endpoint behind `tailscale serve`, and one place for the origin and token checks. The cost is one hop through the dashboard process, which is negligible for terminal traffic.
6. **Resume by default.** The Stop hook already records each member's CLI session id, so restarting a member keeps its context. A fresh start is the exception and has to be asked for.
7. **Lifecycle buttons on the page from the start** (owner, 2026-12-16). Restarting an exited member should not need a terminal: its row has **Start**.
8. **Running members are moved, not refused** (owner, 2026-12-16). Making a team managed must not cost the members their context.
9. **A first-prompt template per team** (owner, 2026-12-16). Teams differ in what a new member reads first; the template says it once.
10. **Members can be added from the page** (owner, 2026-12-16). Adding runs the command's own code on the team's host. Removing a member stays on the command line, so it cannot happen by a stray click.
11. **A terminal card per member; the roster a navigator** (owner, 2026-12-17). The user sizes and places each terminal like any card, several at once; the roster shows each member once, and a managed member that is not on the roster still has a row to open and start it from.
12. **A blank name is the model's, from the team's names** (owner, 2026-12-18). The model recognises the theme of the existing names; dasteam keeps no name pool and reads no theme from the topic. The name is chosen before launch, so nothing that keys on it is ever renamed.
13. **A remote CLI keeps its local terminal** (owner, 2026-12-18). Only the pane command crosses SSH. Cards, attach, layout and the single bridge are unchanged; there is no remote tmux, helper process, second bridge or lease. The remote-only registration exception to the join socket rule authenticates the registration's latest start token, not a hostname or DNS result.
14. **Plain shells are sessions, not members** (owner, 2026-12-18). The session name under a prefix no member can take is the shell's only record: it survives every restart the session does, a reload re-lists it from the host's state, and nothing in the store must be kept in step with it. A closed number is reused (the lowest free), so the names stay `shell-1` to `shell-N`.

## Out of scope

- The editor for a file a terminal names: the next stage.
- Sessions for sub-agents.
- Managing a team's sessions from another host, other than `list` and the web page.
- Authentication beyond the dashboard's existing checks.

## Implementation

| Part | Where |
|---|---|
| Store tables and methods (`create_managed_team`, `add_managed_member`, `update_managed_member_start_token`, `cli_session`, `end_turn`, ...), schema versions 37, 38, 39, 41, 42, 43, 44 and 45 | `store/db.py` |
| The commands, moving a running member, the first prompt, join enforcement (`join_refusal`, called by `msg join`) | `managed/team.py`, `managed/cli.py` |
| The tmux server and its configuration | `managed/tmux.py`, `managed/tmux.conf` |
| The CLIs' command lines (`launch_argv`, `resume_id`, `exit_signal`, the gateway `PROXIES`) | `adapters/launch.py` |
| The Stop hook's process id and turn end | `adapters/stop_hook.py`, `platform/process.py` |
| The bridge and its WebSocket subset | `managed/bridge.py`, `managed/websocket.py`; daemon `managed` in `daemon/roles.py` |
| `managed_session_exited` | `daemon/monitor.py` |
| The relay, the terminal cards, xterm.js 5.5.0 with its fit and web-links (0.11.0) add-ons (MIT, `LICENSE-xterm.txt`), markdown-it 14.3.4 (MIT), DOMPurify 3.5.1 (Apache-2.0) and highlight.js 11.13.0 (BSD-3-Clause), each with its `LICENSE-*.txt` | `tui/web.py`, `tui/web_page.html`, `tui/static/` |

Details the design left open, as built:

- **CLIs.** A managed team runs Claude Code, Codex, agy and Grok Build, each through an adapter whose launch and resume command lines were verified by a real launch (`adapters/launch.py`, `MANAGED_CLIS`); a CLI without one is refused by `add` and the bridge's `/add`. A CLI started for the first time in a directory, or agy for the first time through the gateway, asks in its terminal to trust the directory or accept its terms; whoever opens the terminal answers once.

- **Host and socket.** A team's host is `$DASTEAM_HOST_NAME` there, else `socket.gethostname()` (`managed_host`, `Managed.host`); a CLI's session row records `socket.gethostname()`, which `add` compares to decide whether a running member is on this host. The socket is `$TMUX_TMPDIR/tmux-<uid>/dasteam`, so a test with its own `TMUX_TMPDIR` has its own server.
- **Scope.** `systemd-run --user --scope` is used where the user manager's private socket (`$XDG_RUNTIME_DIR/systemd/private`) exists; elsewhere (a container without systemd, macOS) tmux daemonizes itself.
- **Exact targets.** tmux matches a target by prefix (`-t Her` finds `Hermes`), so every command names a session as `=NAME` after matching its name without case.
- **The pane's command.** `dasteam managed run NAME --team T` with the store's `--home` (and `--url`); it names its team, so it does not depend on the host name of whoever runs it. For a remote member, one remote command changes to the member's `shlex.quote`d working directory and runs `exec env DASTEAM_MANAGED=TEAM/NAME DASTEAM_MANAGED_START=TOKEN` followed by that `shlex.join`-quoted argv, through the fixed SSH options above. The local pane's process is `ssh` in that case. A local pane receives the token through tmux's `-e` option. The wrapper strips every other agent's identity from the environment, sets `DASTEAM_MANAGED`, `DASTEAM_HOME` and `DASTEAM_URL`, preserves `DASTEAM_MANAGED_START`, and execs the CLI, so a local pane's process is the CLI's.
- **Resume.** The resume id is that of the newest top-level session of the member on its CLI (`cli_session`): for Codex its thread id, else its session id (agy: `ANTIGRAVITY_CONVERSATION_ID`; Grok Build: `GROK_SESSION_ID`); a session `msg` made up (`local-...`) or recorded on another host is not resumed. Resume command lines: `claude --resume ID ... PROMPT`, `codex resume ... ID PROMPT`, `agy --conversation ID ... --prompt-interactive PROMPT` and `grok --resume ID ... PROMPT`. Fresh starts pass the first prompt as the last argument (agy: as `--prompt-interactive PROMPT`, its option for a first prompt that keeps the session). The model flag is `--model` for all four. With a gateway, `--proxy=<gateway>` comes first.
- **The first prompt.** Only the eight placeholders are filled (a regular expression, not `str.format`), so a template may contain other braces. The Add member popup sends a prompt only when it was edited away from the template.
- **Exit.** Every CLI's exit signal is `SIGHUP` (its terminal hanging up), then `SIGTERM` after 10 s; a CLI still running 10 s later is reported, not killed. Each exits on it in about a second at most, keeping its conversation for resume (Claude Code with status 129, agy and Grok Build with 0). The signal goes to the CLI's process: `stop` sends it to the process the Stop hook recorded when that runs in the member's pane, else to the pane's process. A launcher that runs the CLI as its child, as `agent-dispatch` runs agy, is the pane's process; hung up itself, it would end before the CLI and skip its own step after it (agy's state backup).
- **Between turns.** The Stop hook records the CLI's process (the first ancestor of the hook that is not a shell or Python) at each turn end, and the time of each turn end it lets happen (`turn_end_at`; not when it continues the turn). A member is between turns when it has a live listener that started no later than that time: a listener armed after it belongs to a turn in progress. A member whose recorded CLI process, on this host, no longer exists is between turns too, whatever ended it (by hand, a crash): no turn runs, so none can be cut off, and `add` skips ending the process and resumes the conversation (no `msg leave` needed first). `add` polls this once a second; when it gives up, it unregisters the member and removes the session it made, so nothing starts the conversation twice.
- **Retired.** `remove` refuses while the member has an active session in `msg` in the team's topic (`get_session`); a member that never joined counts as retired.
- **State.** The bridge publishes through `report_service` (`service_status`, fresh for 30 s). `managed list` reads tmux itself on the team's host and the published state elsewhere; the dashboard always reads the published state. The monitor resolves `managed_session_exited` when the pane runs again or the member retires; while the host is offline, an open alert stays.
- **Bridge.** It refuses to listen on all interfaces; it records `bridge_url` when it starts and rereads its team every publication, so a team created after it started is served. The tmux client runs in a new pseudo-terminal that is its controlling terminal (so a resize reaches it as `SIGWINCH`); closing the connection sends it `SIGHUP`, which detaches it. A WebSocket carries the initial size as `?cols=&rows=`.
- **Dashboard.** The page sends its token as `?token=` on the WebSocket (browsers cannot set headers there) and as `X-Dasteam-Token` on the controls and file reads; an `Origin` is required on the WebSocket. The terminal cards are cards of the layout ([docs/layout.md](layout.md)); a member's msg state is its roster state, or `not joined`.

## Deploying

Restart the store daemon (`dasteam daemon`, where one serves the store over `DASTEAM_URL`) right after the checkout updates. Until it runs the new code, its clients' new calls reach a daemon that does not have them: `msg join` fails for every client that uses it (`RemoteStore`), because its join check reads `managed_team`, and the Stop hook fails open (it lets every turn end, holds none for unread mail or a missing listener, and records no turn), because `touch_turn` takes the new `cli_pid` argument. The dashboard keeps working against such a daemon and shows no terminals. Clients that open the store directly (`LocalStore`) migrate it to the new schema themselves.

Teams created before a host was named this way are keyed by `[queue] local_name`. Move such a team once, on the host where its tmux server runs, with its bridge stopped before the checkout updates (the bridge's lock is named by the key):

```bash
dasteam down serve                           # before the update, under the old key
# update the checkout; restart a store daemon only where one serves a client of the new call
dasteam managed rehost --from <old key>           # e.g. --from allegro, with $DASTEAM_HOST_NAME set
dasteam up serve
```
