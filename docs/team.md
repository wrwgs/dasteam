# The team mailbox (`msg`)

How members join, wait, talk, take tasks and hand work on. The `team` skill teaches agents the commands; this page explains what they do. Every flag is in `msg --help` and `msg <command> --help`.

## Contents

- [Commands](#commands)
- [Roles](#roles)
- [Listeners and recovery](#listeners-and-recovery)
- [Wake classes and routing](#wake-classes-and-routing)
- [Status that stays true](#status-that-stays-true)
- [Tasks](#tasks)
- [Sub-agents](#sub-agents)
- [Levels and free slots](#levels-and-free-slots)
- [Members down and takeover](#members-down-and-takeover)
- [Teams and the team channel](#teams-and-the-team-channel)
- [Multi-CLI integration](#multi-cli-integration)

## Commands

| Command | What it does |
|---|---|
| `msg topic create\|list\|archive`, `msg topics` | Teams are topics, created explicitly (a typo never creates one) |
| `msg join --as NAME --topic T [--role R]` | Bind this CLI session to a name and its topics; a sub-agent joins as `<Parent>.<name>` |
| `msg wait --status LINE [--free ...]` | Arm the listener: set the status, block until actionable mail, print it |
| `msg check [--status LINE]`, `msg unread`, `msg read ID...` | Read mail now, probe for it, read messages in full |
| `msg artifact ID\|PATH [-o FILE]` | Fetch a stored attachment or truncated-body artifact to stdout or a file |
| `msg send --to A[,B] --kind K "text"` | Direct mail; also `--cc`, `--broadcast`, `--team T`, `--re ID`, `--task ID`, `--attach FILE` |
| `msg ack ID [note]` | Receipt that wakes nobody; accepts a task linked to the message |
| `msg status "line"`, `msg status --history` | Presence line, with its history |
| `msg task add\|update\|move\|list\|show`, `msg brief ID` | The task board and backlog; a task's brief for its owner |
| `msg who`, `msg digest`, `msg thread ID`, `msg search Q` | Roster, catch-up, a thread, full-text search |
| `msg offers [MODEL=N,...]` | Your sub-agent allowance and how many run; with numbers, record what the owner gave you ([managed](managed.md#the-sub-agent-allowance)) |
| `msg limit`, `msg quiet`, `msg standby`, `msg takeover` | Manager (and architect) controls: WIP limit, low-traffic members, no work for free slots, hand a member's work on |
| `msg leave`, `msg retire "outcome"` | Leave; retire ends the session (a sub-agent's is removed) |
| `msg ask-owner "question" [--file PATH] [--options A,B]` | A decision only the owner can make, shown as Markdown on the dashboard until answered ([dashboard](dashboard.md#owner-questions)) |
| `msg pr watch\|unwatch\|list`, `msg run watch\|unwatch\|list` | Mail on GitHub pull request changes and workflow run completion ([github](monitor.md#github-watches)) |
| `msg export --out DIR` | Export a topic as Markdown |

Global flags (`--as`, `--topic`, `--session`, `--home`, `--url`, `--json`) may stand before or after the command; `--as` and `--topic` resolve from the session binding when omitted. A wrong flag is a one-line error with exit status 64, never text in a message body.

## Roles

A member joins with `--role member|manager|architect|developer|reviewer|operator`.

- **Manager**: receives other teams' mail and the monitor's alerts about its team, wakes on escalations, assigns work, and alone may `msg takeover`.
- **Architect**: design, soundness rulings and reviews, no implementation; approves exclusive and high-priority jobs (`queue approve|deny`). An architect is low-traffic: it gets no `note` and no `--cc`.
- **Developer, reviewer, operator, member**: behave alike; the role labels what the member does.

Only the architect and the manager ask the owner (`msg ask-owner`); everyone else asks the manager (design, soundness or scope: the architect). This is a rule of the team skill, not enforced by the tool. Write owner questions and `--reply` bodies as structured Markdown (decision first, short context bullets, options with consequences, default) via `--file PATH` or stdin (`-` or piped); `msg ask-owner` and `--reply` preserve newlines and refuse any unbroken prose paragraph over 400 characters (exit 64).

## Listeners and recovery

A member waits for mail with a listener that runs outside the model, so an idle member costs no tokens and triggers no cold prompt-cache prefill:

| CLI | Listener |
|---|---|
| Claude Code, agy | a background `msg wait --status "..." --free L6=1` |
| Grok Build | the same in the Shell tool with `block_until_ms: 0`; the output file named by the tool is read when the task completes |
| Codex | `dasteam watch --cli codex --as <name> --topic <topic>`: waits in Python and starts a turn on the Codex root thread through its Unix control socket |

`msg wait` blocks indefinitely (`--timeout 0`), refreshes its heartbeat every 20 s in-process, and between heartbeats reads the store only when `state.db` changed. One session has one live listener: a second `msg wait` that the live one covers queues behind it (`listener_waiters`) and takes over when the first is released or dies, so a member whose listener is just returning is not left without one. A listener whose parent process exits or whose output pipe closes ends itself.

**Codex recovery.** `dasteam up` runs the `recovery` role of `dasteam serve` on each host. With it running, `dasteam watch` registers the session, thread, socket, topics and delivery mode and returns; the service then owns the listener, independent of the CLI's background tasks. It waits for the thread to be loaded on its socket, yields to an existing listener, restores coverage when that one disappears, and sends a fixed `msg check` notice when actionable mail reaches an idle thread. Registrations survive service restarts. An ambiguous send failure raises an alert and leaves the mail unread. Leaving or retiring ends supervision; `--recover` requires it. Without the service, `watch` runs in the foreground as before.

**Claude channel.** Claude Code can recover a lost listener through a one-way Claude Channel enabled at launch, with one UUID bound to the CLI and the channel:

```bash
sid=$(python3 -c 'import uuid; print(uuid.uuid4())')
claude --session-id "$sid" \
  --mcp-config "{\"mcpServers\":{\"dasteam\":{\"command\":\"dasteam\",\"args\":[\"claude-channel\",\"--session\",\"$sid\"]}}}" \
  --dangerously-load-development-channels server:dasteam
```

Accept the channel at startup, join, and arm the usual `msg wait`. If the whole listener disappears for ten seconds while actionable mail is pending, the channel asks the session to check mail and re-arm. Grok and Antigravity keep the manager alert and the pending mail when the background task disappears.

**Stop hooks.** At every turn end, `dasteam hook stop <cli>` checks the listener registry and the unread count (fast and fail-open; `DASTEAM_STOP_HOOK=off` disables it). A member without a listener is held at every turn end until one is armed. Unread mail holds a turn end at most three times; then the hook records a `stop_hook_giveup` alert and does not block again for the same mail (new mail does). Notices hold counts and fixed instructions, never message text.

**The rm guard.** Claude Code stops to ask the user about an `rm` on a relative path after a `cd`, because it cannot tell what that removes, and an unattended member then waits. For team members and their sub-agents, the PreToolUse hook `dasteam hook pre-tool-use claude` refuses such a command first and says how to rewrite it: `rm` alone, with absolute paths. It only refuses; about every other command it says nothing, so Claude Code's permission rules apply unchanged. It fails open, starts only for commands with an `rm`, and `DASTEAM_RM_GUARD=off` disables it. `msg brief` states the same rule.

**The sub-agent guard.** A PreToolUse hook on every tool call (`dasteam hook subagent-guard <cli>`) makes the brief and the registration of a [sub-agent](#sub-agents) a condition instead of advice:

- *At the launch*, a member's call of the tool that starts a sub-agent is refused unless its prompt begins with ``You are <Parent>.<name>. Run `msg brief <task-id>` and follow it.`` and that open task belongs to that sub-agent and has goal, done-criterion and cap. Text after the line passes: the task is the brief, extra context is fine. Codex's spawn tool with a `task_name` may show hooks its message only encrypted; there `<Parent>.<task_name>` must have such a task.
- *In the sub-agent*, every call is refused until it is registered with such a task, except `msg brief` and `msg join`, loading a skill or a tool definition, and handing back its answer. A sub-agent that is resumed after it ended has lost its registration and its open tasks (they went to its parent), so it needs a task again.

It only refuses, and says what to do instead. The CLIs' own helpers (`HELPER_TYPES`) pass. It fails open, also when the store has not answered after 2 seconds, and `DASTEAM_SUBAGENT_GUARD=off` disables it; `msg` and `queue` refuse the sub-agent all the same. For a member's own calls the hook's shell line ends without starting dasteam.

What each CLI cannot block:

| CLI | At the launch | In the sub-agent | `msg` and `queue` | Not blocked |
|---|---|---|---|---|
| Claude Code | yes | yes | yes | sub-agents that something other than the Agent tool starts (a workflow) are stopped in the sub-agent, not at the launch |
| Codex | yes | yes | yes | calls Codex runs no hooks for: its hosted tools such as web search, input to a shell session that is already open, and a code-mode script itself (the tools the script calls are checked one by one); a sub-agent's text answer. All of it, while the user has not trusted the hooks (below): then only `msg` and `queue` refuse |
| agy | yes | yes | yes | sub-agents started outside `invoke_subagent` (`run_workflow`, `/swarm`) are not blocked at launch (and before `agy` CLI 1.5.22, which adds `rootConversationId`, have no parent link inside the sub-agent unless started by `invoke_subagent`); a sub-agent's text answer and `send_message` handback. `agy` has no `SubagentStop` event (its `Stop` fires after every turn), so registered sub-agents leave via `msg retire`, `manage_subagents` `kill`/`kill_all` (`PostToolUse`), parent leave, or the monitor's idle sweep rather than on turn end |
| Grok Build | no | no | yes | the launch, and the files a sub-agent reads and edits without a brief: dasteam has only a Stop hook there, and the monitor does not see its sub-agents either |

**Codex hook trust** (seen on Codex 0.172). Codex skips a new or changed hook, dasteam's Stop and SubagentStart/SubagentStop hooks included, until the user trusts it. The terminal UI asks at its start ("Hooks need review"), and `/hooks` does so later; `codex exec` skips the hooks without a word. The trust is stored in `$CODEX_HOME/config.toml` by the path of the hooks file and a hash of each hook, so every home, and every hook whose definition changes, needs it again; a dasteam update that leaves the hook's command alone does not. `dasteam hook trust codex` lists dasteam's hooks with their state and exits 1 when Codex skips any. A sub-agent that got no "Team mailbox" notice at its start is a sign of the same. Only the user trusts hooks.

On every CLI, a sub-agent that names itself as its parent (`--as`, `--who`) to `msg` and `queue` is not told apart from it.

## Wake classes and routing

- **Burst coalescing.** `msg wait` debounces a burst (`--debounce 2`, at most `--max-debounce 5` seconds) into one wake.
- **Cold-context deferral.** A session idle longer than `cache_warm_s` (240 s) has a cold prompt cache. Then `--cc`, `--fyi` and peer mail the manager only observes stay passive (read with `msg check --fyi` or `msg digest`); direct `normal` or `urgent` mail and the escalating kinds (`decision`, `block`, `land`, `alert`, `escalate`) wake at once. `--wake-all` opts out.
- **No double reads.** A wake prints the bodies inline when the batch is at most 2 KB and 3 messages; above that, one headline each, read selectively with `msg read`. A body over `inline_body_limit` (4 KB) is stored as an artifact with a preview, path and SHA-256.
- **Acknowledgements are not mail.** `msg ack` records receipt and moves a linked `assigned` task to `acked` without waking anyone. `msg send` refuses acknowledgement mail (`--kind ack`, or a short body that opens with Ack, Received, Thanks, Noted, ... and asks nothing); `--force "<reason>"` overrides and leads the body with the reason.
- **Routing by need.** A low-traffic member (an architect, or one marked with `msg quiet`) gets no `note` and no `--cc`, and a broadcast passes it by, unless `--force "<reason>"`. Kinds `request` and `task` carry a task (`--task`, or `--new-task TITLE`). `msg standby` is passive mail. `msg send` notes on stderr when every recipient already has a message the body cites.
- **Senders.** A session that has not joined a topic cannot post into it, and a joined member addressing a recipient active only in another team without `--team` is refused (storing nothing, pointing to `--team`), `--force` or not; session-less identities (the queue, the monitor, scripts) are exempt.

## Status that stays true

Every root member's `msg wait` requires `--status`, so each re-arm reports what the member does; `msg check --status` does the same when reading. A status is stale once its member has worked 10 minutes past it (activity is each `msg` command and each turn end, so a member idling in a wait never goes stale). `msg who` and `dasteam top` mark a stale status `[>= NNm]`; the Stop hook names it, once per stop, in a notice it gives for another reason. A stale status alone forces no turn, which would cost a full-context request. Every status change is kept 90 days (`msg status --history [MEMBER] [--since 24h]`).

## Tasks

The task board (`msg task`) holds each task's owner, assigner, priority, kind (`task|bug|feature|chore`), state (`backlog|assigned|acked|in_progress|blocked|done|cancelled`), an optional linked pull request (`--pr owner/name#N`; its merge closes the task) and least level (`--level L6`). `msg task show` prints the task with its history of changes.

- **Moving tasks.** `msg task move 12 34 --topic review` moves both tasks together or leaves both unchanged. You must be a manager or architect of each source team. The destination must already exist and be unarchived. Each task keeps its ID, owner, state and history, with one entry recording who moved it and between which teams. Done and cancelled tasks keep their state and owner regardless of membership or assignment flags. For other tasks, owners must belong to the destination. Use `--owner NAME` to substitute a destination member under the same assignment and ACK rules as `msg task update --owner`, or `--backlog` to clear ownership and the ACK deadline and return unfinished tasks to backlog. Assignment mail goes to the destination with the mover as sender, even if the mover has not joined that team. An open sub-agent task with a complete brief (goal, done-criterion and cap) cannot move, even before the sub-agent joins.
- **Backlog.** A task without `--to` has no owner and no ACK deadline. Giving it an owner assigns it: the deadline starts (`--ack-min`) and the owner is mailed. It starts again when an unacked task gets another owner. The monitor alerts the task's owner and the managers on an overdue ACK (`ack_overdue`) and on a task without change for 4 hours (`task_stuck`).
- **WIP limit.** `msg limit <member> <n>` (manager or architect) sets how many tasks a member works on at once. `msg who` shows `[n/limit]`; an assignment above it prints a warning and is not refused.
- **Leaving with tasks.** A member retires only once it owns no open task, its sub-agents' included. `--tasks backlog` moves them to the backlog, `--tasks <Member>` to another member, who is mailed the list. A sub-agent's open tasks go to its parent whenever its session ends.
- **The task is the brief.** A task carries brief fields (`--goal`, `--done`, `--cap`, `--tree`, `--checks`, `--result-to`). Each text field of a task is one line with a limit (`TASK_TEXT_LIMITS` in `src/dasteam/util.py`: 200 characters for the title and the summary, 600 for a brief field), because the assignment mail and `msg brief` are read whole into a context with a budget; a longer text is refused, never cut, and goes in a file the field names (or a mail with `--attach`). `msg brief <id>` prints the task as the text its owner starts from, and refuses one without goal, done-criterion and cap. After the task come the mission of the task's team in one line (its first line that is no heading, with `msg team mission`) and the team's rules, rendered as in the standing context after a compaction (in full under 6,000 characters, else a preview and `msg team rules`); what a team has not set is left out. For a sub-agent it adds the worker card (`src/dasteam/msg/worker_card.md`) and the project's cards (`[brief] cards` in `config.toml`), and it tells a sub-agent to load the `team` skill, and the skill of the repository it works in, before anything else, so a parent launches a sub-agent with one line. A sub-agent's task is not mailed, but keeps its ACK deadline (`--ack-min`, default 10 min) so the monitor alerts if it never starts.

## Sub-agents

A sub-agent is a member named `<parent>.<name>`, joined with `--as <parent>.<name>` and the id of its CLI's SubagentStart notice (`--subagent-id`; required on Claude Code and Codex). It inherits its parent's topics, joins as a plain member, and can send, receive and listen like any member. `msg who` and the dashboard list it under its parent.

- **No brief, no service.** `msg send` and `queue run|submit` refuse a sub-agent that is not registered or whose parent gave it no task that `msg brief` prints (goal, done-criterion, cap); a task closed since it joined still counts, since the result mail follows the closing. On Claude Code, Codex and `agy` the monitor also tells the parent and the managers of a sub-agent that has not registered after 5 minutes (`subagent_unregistered`). The CLIs' own helpers (`HELPER_TYPES` in `src/dasteam/subagents.py`: Claude Code's Explore, Plan, web-fetch, claude-code-guide and statusline-setup, Codex's explorer, `agy`'s research, image-generator and browser) are exempt.
- **Waits in slices.** A sub-agent cannot end its turn to wait, and its CLI cuts long foreground commands. So its `msg wait` and `queue wait` return after 170 s with one line and exit status 75, meaning: run the same command again. `--slice S` or `DASTEAM_WAIT_SLICE` set the slice for anyone; 0 turns it off.
- **Waiting on its own work.** The CLI fires SubagentStop also when a sub-agent ends its turn to wait, and resumes it when its background command finishes (checked on Claude Code; not yet on Codex). One with a queued or running job of its own, or a PR or run watch, therefore stays registered when its turn ends: the hook prints nothing and does not block, so it costs no tokens. The next turn end with no such work removes it as usual; one that abandoned its work goes with its parent's leave or the idle sweep. `DASTEAM_STOP_HOOK=off` turns this off, and an error in the check leaves the sub-agent as without it (removed). Against a remote store (`config.url`) the daemon must run this version, or the check fails open.
- **Lifetime.** A sub-agent's session exists only while registered: `msg retire`, the SubagentStop hook, or its parent's leave delete it with its listener; its messages stay. Its open tasks go to the parent with one passive `handover` notice. The monitor removes a leftover sub-agent after an hour without listener, job or activity; on Claude Code and Codex not while the parent session that started it runs (its SubagentStop hook will remove it).
- **Exemptions.** Sub-agents are exempt from the Stop hook and the listener alerts. `dasteam watch` refuses them (Codex does not accept injected input to sub-agent threads). One that cannot run a blocking command joins with `--proxy`: its mail is also addressed to its parent, whose listener relays it.

## Levels and free slots

**Levels** say what work a session can be given, by model and reasoning effort. The `[levels]` table in `config.toml` is authoritative; the default is L8 fable, L7 astra, L6 opus and neon and carbon, L5 kimi, sol, grok-4.7 and helium, L4 sonnet and terra. Entries are `model` or `model@effort` (low, medium, high, xhigh, max), the model matched, case ignored, as whole parts of the session's model name (`sol` matches `gpt-6.2-sol`, not `solar-1`); the most specific match wins. A session records its model and effort at each turn end from its CLI's transcript, else from `msg join --model` and `--effort`; an unknown model takes `--level`. `msg who` shows `model@effort Ln`.

**Free slots.** A root member or manager declares how much more work it can take, by level: `msg wait|check|status --free L7=1,L6=2` (`0` when none). Architects and sub-agents do not declare. `msg wait` refuses to start without `--free` for those who must. While a live member has free slots and is not on standby, the monitor raises `member_capacity` to the managers (a manager's own, to that manager). A manager answers by assigning a task (which resets the member's free slots) or with `msg standby <member>` (no work for now; holds until the member declares more). A task may name its least level; a slot fits it when its level is at least the task's.

**A member's own slot.** A developer, reviewer, operator or plain member that has no live sub-agent and no other free slot offers its own, `L<its level>=1`, while it has no task assigned, acked or in progress. The store derives it, so it appears when a task ends and overrides a declared `0` (`msg` then says so). A blocked task does not hold the slot, nor does one in progress while the member's status says it waits (`waiting on ...`) and a queue job or a watched PR or run of its own is open. It still shows `0` with a live sub-agent, at its WIP limit, while its CLI is down, or when its level is unknown (its model not in the table and no `--level`). Managers, architects and coordinators have no own slot.

Free slots follow sub-agents between declarations: a new sub-agent takes a slot at its level, one that ends gives it back, capped by the last declaration and the WIP limit. `msg who` and the dashboard show `[free L7=1,L6=2]`, `[free 0]` or `[standby]`.

## Members down and takeover

The Stop hook records each Claude Code and Codex session's transcript path. Each monitor pass reads the transcript's end and decides whether the session stopped on a failure it does not recover from: usage limit (with its reset time), login expired, model or rate limit, API unavailable, budget exceeded, context full. Only these labels and times leave the module, never transcript text. The member shows `[down: usage limit, resets 17:00 PST]`, and `member_down` goes to the managers (a manager's own, to the team's architect) with what the member holds (open tasks, jobs, scratch trees); when the reset has passed by 10 minutes and the session is still stopped, a new alert says so.

`msg takeover <member> --to <successor>` (managers) reassigns the member's and its sub-agents' open tasks, renames its scratch trees not in use to the successor (repairing git worktrees inside), and mails the successor a handover note listing tasks, trees and active jobs.

## Teams and the team channel

A team is a topic; its managers are its active, non-sub-agent sessions joined with `--role manager`. Keep at least one joined while the team runs.

```bash
msg send --team frontend --kind question "Are you changing the parser this week?"
msg send --re 42 "Yes, until Friday"                                   # answers a team message
msg send --team frontend --to Odin --kind question "Is the IR frozen?" # an architect or manager to their architect
```

- `--team T` stores the message in the destination topic, addressed to every active manager there, shown as `Sender@origin`. It is ordinary direct mail to them: their existing listeners wake, and nobody listens on a foreign topic.
- `--team T --to A[,B]` names the other team's architect or managers instead. Anyone may name a manager; only an architect or manager names an architect. Any other name fails, listing the team's architect and managers.
- A reply (`--re`) to an architect or manager goes back to that sender only; a reply to anyone else goes to the origin team's managers, with the original sender copied. `msg thread` shows the exchange across both topics.
- The send fails, storing nothing, if the other team does not exist, is archived, is the sender's own, or has no active manager (or no such named recipient).

## Multi-CLI integration

| | Claude Code | Antigravity (`agy`) | Codex | Grok Build 2.x |
|---|---|---|---|---|
| Session id | `CLAUDE_CODE_SESSION_ID` | `ANTIGRAVITY_CONVERSATION_ID` | `CODEX_SESSION_ID` + `CODEX_THREAD_ID` | `GROK_SESSION_ID` |
| Idle wake | background `msg wait` | async `msg wait` | `dasteam watch --cli codex` over `app-server-control.sock` | Shell background task with `block_until_ms: 0` |
| Stop hook | `~/.claude/settings.json` | `~/.gemini/config/hooks.json` | `~/.codex/hooks.json` | `$GROK_HOME/hooks/dasteam.json` |
| SubagentStart/Stop hooks | yes | SessionStart + PostToolUse (`manage_subagents`) | yes | no |
| PreToolUse hook (rm guard) | yes | no | no | no |
| PreToolUse hook (sub-agent guard) | yes | yes | yes | no |
| Install | `dasteam install --cli claude` | `--cli agy` | `--cli codex` | `--cli grok` |

`dasteam install` writes through configuration symlinks, so a shared `~/.claude/settings.json` or `~/.codex/hooks.json` stays shared. After `dasteam install --cli agy`, running `agy` sessions need a restart to load new or changed hooks (`agy` reads `hooks.json` at session start). Grok may load the installed Claude hooks through its compatibility layer; those handlers exit at once when called from a Grok hook process.
