# The dashboard

The team, the queue and the machine on one live page, without waking an agent. `dasteam_ctrl up` runs the web page; `dasteam top` shows the same snapshot in a terminal.

## Contents

- [The web page](#the-web-page)
  - [The machine card](#the-machine-card)
- [Settings (`[web]`)](#settings-web)
- [Speech input in a terminal card](#speech-input-in-a-terminal-card)
- [Remote access and security](#remote-access-and-security)
- [Mail from the page](#mail-from-the-page)
- [Owner questions](#owner-questions)
- [The job menu](#the-job-menu)
- [What the marks mean](#what-the-marks-mean)
- [`dasteam top`](#dasteam-top)

## The web page

`dasteam_ctrl up` starts it on `[web] listen` (default `127.0.0.1:8765`) and prints its link; `dasteam_ctrl status web` prints it again. By hand: `dasteam top --http 127.0.0.1:8765`. Each container may run one, since the page is reachable only from where it listens.

One thread gathers a snapshot of the store and the host every interval (1 s) and pushes it to each open page over Server-Sent Events; after the first, an event carries only the sections that changed (the machines' last-hour series change once per 30 s). The page is a single inline HTML file with no external assets, titled `dasteam`. Its header is one row that wraps only when the width runs out: the title, the live mark, CPU, **Queue**, the model's chip, Memory, Disk, Swap out, **Mail** and **Questions**, one native team selector (all teams, or one team, which every card then shows alone; its selection persists across reloads), the clock (`22:15 PST`), **Appearance**, **reset layout** and **+ Column**. On a phone the team selector, clock and **Appearance** are in the **Filter** sheet. Snapshots leave a focused team selector and its pending value unchanged; when it loses focus it shows the current selection again. It shows:

- **Team**: the roster with each member's role, CLI, model and level, a remote execution host when its managed registration has one, state (listening, silent, down), status and free slots. Sub-agents are folded under their parent (`▸ 3 sub-agents`); a click opens them, and the page remembers which members are open. In a managed team, the selected one or each in the all-teams view, a click on a member opens its terminal card ([managed.md](managed.md#terminals-on-the-web-page)); the card also names a remote execution host. After its members, a managed team has its plain shells and **+ Terminal**, which opens a login shell in `$HOME` on the team's host in a card of its own, beside the member cards; its **×** ends the shell ([managed.md](managed.md#plain-shells)).
- **Queue**: jobs in a stable order (running first, then by effective priority, age and id), each expandable to its shards, with its host, measured CPU in cores (`8.6c`, split by host when it runs on several) and memory; a chip per host with running shards, CPU against its budget, memory and backpressure (a click or tap opens its [machine card](#the-machine-card)); CPU and swap sparklines; a memory bar split into shards, services, local servers and the rest; the model's status chip, which opens the Model card ([prediction.md](prediction.md#the-models-status)).
- **PRs**: watched pull requests with CI marks, linking to GitHub (or Graphite) ([github.md](github.md)).
- **Tasks**, **Alerts** (with **Clear**), **Messages** (expandable to full bodies and artifacts), each its full list, filtered by the selected team.

Each of these is a card in the user's columns: a column's right edge sizes it, a card's bottom edge sizes the card, a card's header (a long press on a touch screen) moves it, **+ Column** immediately after **reset layout** adds a column, and the browser keeps the arrangement. When the cards do not fit, the page scrolls; a card's content scrolls inside it. On a phone the Team card and the terminal cards are in the page's flow and the others are popups. The details are in [layout.md](layout.md).

For each managed team, the browser remembers the **Run on** choice, working directory and edited first prompt of the last member added and prefills them next time; the initial choice is this machine, and the other choices come from the team's `ssh_hosts` as configured now (a change of `config.toml` shows with the next refresh). The first prompt shows the template the host fills in, the team's or else the built-in one, and says which, or that it was edited; **Reset to the team's template** (or **to the built-in template**) restores it without changing the remembered host. **Browse** chooses a directory through the guarded dashboard-to-bridge route described in [managed.md](managed.md#terminals-on-the-web-page), starting at the directory in the field, else the home directory, on the team's host; paths must exist at the same absolute path on the selected execution host, whose environment is assumed already configured. When the team's bridge is offline, or runs older code than its checkout (not restarted after an update), the popup says so with the command that restarts it. Tests of the SSH command builder and form never make a real SSH connection.

### The machine card

A click (or a tap on a phone) on a host's chip in the queue header opens its card; a second click or a click elsewhere closes it. It shows what the snapshot has on that machine, and leaves a row out when its value is unknown:

- local host (the dispatcher's) or remote worker and its host name; online, or offline with the age of its last heartbeat (a host is offline when its last heartbeat, the dispatcher's tick for the local host, is older than 30 s);
- containment, the kinds of shards a worker accepts, its capabilities in words (`probing` while it probes) and those it lacks with the reason;
- CPU budget, CPU limit (its cores), the queue's CPU now (measured, and as counted for scheduling), throttled CPU;
- memory available and the room the queue may still use, swap out, backpressure in words, held by or draining for an exclusive shard;
- the jobs running on it: id, label, shards there, cores and memory there;
- its memory by part: for the local host the parts of the header's memory bar (queue shards, services, local servers, rest, slab, free, which sum to its total), with the line “Rest: memory in use in the VM outside the queue shards, services and local servers: the agent CLIs (on Mac 1 the dev3 container, per the owner), other containers, kernel memory and VM overhead.”; for a remote worker only what its heartbeat reports (its shards' memory and free);
- its queue CPU and memory available over the last hour, as two sparklines.

A worker whose heartbeats stopped keeps its chip, marked offline, for an hour; its card then shows only what does not change between heartbeats. The last-hour series come from a ring buffer in the web process (one point per 30 s, the mean of that step's snapshots, at most 120 per machine); it starts empty when the page's server restarts, and the card then says since when it holds (`since the web started 12m ago`).

## Settings (`[web]`)

All optional, in `config.toml`; `listen` and `enabled` need `dasteam_ctrl restart web`, the rest apply live. A bad value keeps its default and is reported once.

```toml
[web]
# enabled = false           # `dasteam_ctrl up` then leaves the page out
# listen = "127.0.0.1:8765"
# interval = 1              # seconds between pushes (at least 0.25)
# team = "perf-sprint"      # the team a browser starts with (until it picks one)
# theme = "system"          # the Appearance Mode until a browser picks one: light | dark | system
# palette = "default"       # default | solarized | nord | contrast | rose-pine | dracula | gruvbox | everforest | catppuccin | tokyo-night (until a browser picks one)
# terminal_night = 0        # percent from the palette background toward terminal_night_tint at night
# terminal_day = 0          # percent from the palette background toward terminal_day_tint by day
# terminal_night_tint = "#0e0803"  # terminal tint at night: #rgb or #rrggbb
# terminal_day_tint = "#fff3e0"    # terminal tint by day: #rgb or #rrggbb
# pr_links = "graphite"     # where PR links open: github (default) | graphite, or per repository:
# pr_links = { myrepo = "graphite" }
# as = "Ada"                # your name for mail from the page (one no agent uses); unset: no Mail panel
# layout = { left = ["team", "prs", "tasks"], right = ["queue", "alerts", "messages"] }  # also `top`: the cards shown;
#                           # omit one to hide it (its place is the user's: layout.md)
# speech_lang = "en-US"     # the language of a terminal's microphone button (BCP 47); unset: the browser's
# allowed_hosts = ["*.ts.net"]  # extra Host/Origin names the page answers (exact names or *.suffix)
```

`[queue] local_name` sets what the page calls the dispatcher's host (default: its short host name).

**Appearance** groups the choices in one popup. **Mode** is **System**, **Light** or **Dark**, always shown as the selected radio choice. A light pair and a dark pair each hold an independent **Page palette** and **Terminal palette**, chosen from `default`, `solarized`, `nord`, `contrast`, `rose-pine`, `dracula`, `gruvbox`, `everforest`, `catppuccin` or `tokyo-night`; the active pair is marked. System chooses the pair that follows the OS preference, while Light and Dark force their pair. Both pairs and the mode stay in `localStorage` as `dasteam-appearance`. On the first load, `dasteam-theme` and `dasteam-palette` migrate into that record and are removed, preserving the old choices.

The initial mode comes from `[web] theme`; `[web] palette` initially fills both members of both pairs. Once the browser changes Appearance, later config values do not replace its choices. Terminals read the active pair's terminal palette and the resolved light/dark phase, and changes apply to open terminals immediately. A terminal's background (`--term`) is the selected terminal palette's own background by default. `[web] terminal_night` and `[web] terminal_day` optionally blend it toward `[web] terminal_night_tint` or `[web] terminal_day_tint`, as percentages from 0 (the palette background, the default) to 100 (the tint). Each tint is a `#rgb` or `#rrggbb` colour; when enabled, the defaults are a dark warm brown at night and a warm white by day.

### Palette sources and licenses

The adopted page and terminal palettes use only the published colours in these sources; the light/dark pairs and dashboard semantic-role mappings are adaptations, not new colour variants. Every palette's ordinary page and default terminal text has at least 4.5:1 WCAG contrast in both modes. Selected-text contrast is not part of that floor: Catppuccin Latte's official selection is 2.34:1 and Tokyo Night Day's is 3.28:1. Those official selection foregrounds and backgrounds are retained unchanged.

- **Rosé Pine (Dawn/Main):** [Alacritty colour source](https://github.com/rose-pine/alacritty) and [MIT license](https://github.com/rose-pine/alacritty/blob/main/LICENSE), copyright Rosé Pine. Retain the copyright and permission notice.
- **Dracula (Alucard Classic/Classic):** [official syntax highlighting specification](https://draculatheme.com/spec), [terminal MIT notice](https://github.com/dracula/alacritty/blob/master/LICENSE), copyright 2018 Dracula Theme, and [specification MIT notice](https://github.com/dracula/spec/blob/master/LICENSE), copyright 2020 Dracula Theme. The official site repository's README declares MIT; its linked LICENSE file was not retrievable when this section was written on 2026-12-19, so both available notices are cited here.
- **Gruvbox (light/dark, medium):** [canonical theme source](https://github.com/morhetz/gruvbox/blob/master/colors/gruvbox.vim), attribution to morhetz, with the [MIT/X11 declaration](https://github.com/morhetz/gruvbox/blob/master/README.md#license). Retain that attribution and license designation.
- **Everforest (light/dark, medium):** [published palette](https://github.com/sainnhe/everforest/blob/master/palette.md), [terminal mapping](https://github.com/sainnhe/everforest/blob/master/colors/everforest.vim), and [MIT license](https://github.com/sainnhe/everforest/blob/master/LICENSE), copyright 2019 sainnhe. Retain the copyright and permission notice.
- **Catppuccin (Latte/Mocha):** [Alacritty colour source](https://github.com/catppuccin/alacritty) and [MIT license](https://github.com/catppuccin/alacritty/blob/main/LICENSE), copyright 2021 Catppuccin. Retain the copyright and permission notice.
- **Tokyo Night (Day/Night):** [official Kitty sources](https://github.com/folke/tokyonight.nvim/tree/main/extras/kitty), attribution to Folke Lemaitre, and the root [Apache-2.0 license](https://github.com/folke/tokyonight.nvim/blob/main/LICENSE). The generated Kitty files also carry an MIT header; both notices are retained here. The dashboard palette mapping is a modification of those published files, with no colour value changed; Apache notice and modification-attribution requirements apply.

## Speech input in a terminal card

Each terminal card has a microphone button, a toggle: a click (or Space or Enter on the focused button) turns it on, and it stays on, a solid red button with a gentle pulse, until the next click turns it off; releasing the pointer, moving the focus or leaving the page does not stop it. While it listens the card shows the words as they are heard in a line above the terminal, and nothing goes to the terminal. Turned off, the final text is pasted into that card's terminal (as a bracketed paste when the program asks for one) without a newline: you read it and press Enter. The browser's recogniser ends by itself now and then (after a silence, or at its time limit); while the button is on, the page starts a new one and keeps the text heard so far, so the paste holds everything said since the button was turned on, in order. If recognisers end at once (within 1 s, with nothing heard) 3 times in a row, the browser is refusing, and the button turns off and says so; a recogniser that cannot start turns it off as well. Only one card listens at a time; turning on another turns the first off, which pastes its text, and a card that closes drops what it heard. A failure (the microphone refused, no network, no microphone, the service or the language not allowed) turns the button off, is said in that line, and what was heard until then is pasted; silence is not a failure.

The page uses the browser's own `SpeechRecognition`; dasteam stores and sends no audio. Chrome sends the audio to Google's speech service and Safari to Apple's. The browser needs a secure context: `https` (a `tailscale serve` HTTPS name) or `localhost`; over plain `http` to another name the button is disabled and its title says so. Firefox has no speech recognition, so there the button is disabled and says so. `[web] speech_lang` sets the language as a BCP 47 tag (`"de-DE"`); unset, the browser's language is used. A bad value keeps the default and is reported.

## Remote access and security

The page listens on localhost unless given a host. It answers only requests whose `Host` names a local host, the host it listens on, or a name in `allowed_hosts`, so a web page elsewhere cannot read the mailbox through a browser (DNS rebinding). Writing from the page (mail, clearing alerts, answering questions) needs the server's token, which only the page itself can read, and an `Origin` the page accepts (CSRF).

To open the page from your phone or another machine over Tailscale, put a tailnet proxy in front of the local port (for example `tailscale serve`) and add the tailnet's names: `allowed_hosts = ["*.ts.net"]`. In a VS Code terminal, opening the printed link forwards the port out of a container.

## Mail from the page

With `[web] as` set, the **Mail** panel writes to a team's managers and shows their replies (mail to that name); a reply goes to whoever wrote the message. Choose a name no agent uses. The mail badge counts unread mail to that name; the messages of owner questions are counted by the Questions badge instead.

## Owner questions

An architect or manager asks the owner (`[web] as`) for a decision only the owner can make:

```bash
msg ask-owner "Ship the API change this week?" --options yes,no,later --task 12
```

The question is a message of kind `owner_question` in the asker's team; its state (`owner_questions`: waiting on the owner or on the agent, answered, withdrawn, or sent for discussion) moves in the same transaction as each message of its exchange.

- The page shows the open questions in a **Questions for you** panel above the cards, with a badge counting those waiting on you and a popup when one is new or replied to.
- **Answer** with one of its options (default yes and no) and optional text: the asker gets a `decision` mail (a sub-agent that is gone: its parent) and the question closes.
- **Ask back** with text alone: the asker gets a `question` mail and the question waits on the agent, which answers with `msg ask-owner --reply <id> "..."`; then it waits on you again.
- **Discuss** closes the dashboard question and sends its original asker an actionable message to present the question and options in its CLI's interactive discussion. If that session is unavailable, the message remains in its mailbox until it returns.
- The asker (or its parent) may withdraw it (`msg ask-owner --withdraw <id> "answered in chat"`). `msg ask-owner --list` shows the open ones.
- The question text is at most `inline_body_limit` (4 KB) and never cut: details go in a file it names.

## The job menu

Right-click a job in the Queue section (on a phone or tablet: hold a finger on it for half a second) for a menu on that job:

- **Priority**: `high`, `medium`, `low`, the classes of `queue prio`, with the current one marked. One click moves the job; the row changes with the next snapshot.
- **Cancel job…**: a confirmation names the job and its label (**Cancel job** or **Keep**), then cancels it as `queue cancel` does.

The menu is offered only for a queued or running job, and only with `[web] as` set. Esc, a click outside, scrolling or resizing closes it; an error shows in the menu. A plain click on the row still opens the job's details.

The person at the page acts as the owner: they may change any job's class, and their raise to `high` needs no architect's approval. The change is recorded under the `[web] as` name like a CLI change ([queue.md](queue.md#priorities-approval-and-exclusive-shards)), with the reason "the owner's decision on the dashboard". These rights come only from the page, behind its token and `Origin` check ([Remote access and security](#remote-access-and-security)). `queue prio <job> high --who <owner>` on the CLI does not grant them: that name gets ordinary rights (its own jobs only, and a raise to `high` waits for an architect).

The page sends `POST /api/jobs/prio` `{"id", "prio"}` and `POST /api/jobs/cancel` `{"id"}`. Responses:

| Code | When |
|---|---|
| 200 | done |
| 400 | a malformed request, an unknown class, no `[web] as`, or a change the queue refuses (for example, raising a job with exclusive shards) |
| 403 | no or stale token, or a foreign `Origin` |
| 404 | no such job |
| 409 | the job has ended, or already has that class |

## What the marks mean

| Mark | Where | Meaning |
|---|---|---|
| `★ ◆ · ◇ ▫` | roster | architect, manager, developer, reviewer, operator (none for a plain member) |
| `[free L7=1,L6=2]`, `[free 0]`, `[standby]` | roster | free slots by level ([team.md](team.md#levels-and-free-slots)) |
| `[>= NNm]` | roster | the status is stale |
| `[down: usage limit, resets 17:00 PST]` | roster | the CLI stopped on a failure ([team.md](team.md#members-down-and-takeover)) |
| `◔ ▤ ✎ ⊘ ⇠ ⇡ ◆ ≡ ⋯ ? ↯ ⚙` | jobs | what a job's ready shards wait for ([queue.md](queue.md#the-scheduler)); hover for words |
| `◔` `▤` | host chips | backpressure: CPU throttled, memory reclaim |
| `offline` | host chips | no heartbeat for 30 s (the chip stays an hour) |
| `◆` / `◇` | jobs, hosts | exclusive job (outlined: approval pending or denied); host held by / draining for an exclusive shard |
| `high?`, `excl?`, `excl✗` | `queue list` | approval pending; denied |
| bold / grey `ᵈ`, `✓ ✗ …`, `↓` | PRs | ready / draft; required checks passed, failed, pending; stacked on another PR |

## `dasteam top`

```bash
dasteam top                     # live, every 5 s
dasteam top --topic solver      # one team's members, messages and alerts beside the whole queue
dasteam top --once --plain      # one snapshot without colour or glyphs
```

It shows the same sections in a terminal: the QUEUE line splits used memory into shards, services, local servers and the rest, and the workers line marks a host without heartbeats `offline`; PR numbers are terminal hyperlinks. `dasteam alerts [--topic T] [--resolve ID]` lists or dismisses alerts.
