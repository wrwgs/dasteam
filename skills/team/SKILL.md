---
name: team
description: Coordinate multi-agent sessions through the dasteam mailbox (`msg`). Use when joining, managing, architecting, or handing off work on a team topic, and in every turn while you are a team member.
---

# Team Mailbox (`msg`)

## Every turn
1. **Listener:** arm `msg wait` once per session and re-arm **only** when a `msg wait` command itself returns with mail (never defensively on other wakes, never while one is already running — the Stop hook tells you if it is ever missing).
2. **Mail:** handle what arrived. Accept a request with `msg ack <msg-id> "plan"`: it records your plan and wakes no one. Never mail an acknowledgement (`msg send` refuses one). Mail only when a reader must act or a result is due.
3. **Status:** `msg status "doing X"` / `"waiting on Y"` whenever your work changes: start or finish a task, job or sub-agent, before every wait (job, review, reply), and before ending a turn. Your chat reply is not read by the team; your status is. A status goes stale once you have worked 10 minutes past it (`msg who` and `dasteam top` mark it `[>= NNm]`; your own `msg` commands and the Stop hook remind you). A true "waiting on X" does not go stale while you wait: never refresh it with a timer, a loop or `schedule`.
4. **Task board:** do assigned work under a task id. Move its state as it changes (`msg task update <id> --state in_progress|blocked|done`), link its PR (`--pr <PR URL>`), and turn a request you receive by mail into a task (`msg task add`). File bugs you will not fix now in the backlog: `msg task add --kind bug --title "..."` (no `--to`).
5. **Spare capacity (root members that take assigned work; not managers, architects or sub-agents):** your status and your `msg wait` always carry how much more work you could take now, such as sub-agent slots your project allows you and you do not use: `msg status --free <n> "..."`, `msg wait --free <n>` (`0` when full). `msg wait` refuses to start without it, and the Stop hook asks for it when your status changed since you last declared it. Free capacity alerts the manager until it assigns you work or answers `msg standby`; then stand by.

## Alerts (every member)
- The monitor sends an alert (`dasteam alerts`, `monitor:*` mails) to the member it concerns. Each member reacts to its own alerts and resolves them: find the cause in the evidence (log tails, shard counts, the task's real state), fix it or restate the task, answer with `msg ack <alert-id> "addressed: <what was done>"`, and clear the alert with `dasteam alerts --resolve <id>` once the cause is gone. A sub-agent's alerts are its parent's until the sub-agent finishes.
- An alert not resolved in due time is escalated to the manager. The manager does not sweep alerts proactively; it acts on what is escalated to it, and on the liveness alerts listed under "Liveness" in [roles](references/roles.md).

## Join & listen
1. **Join once per session** with your role (`--from-now` if joining late):
   ```bash
   msg join --as <Name> --topic <topic> --role architect|manager|developer|reviewer|operator [--from-now]
   ```
   Returning sessions follow [restart](references/restart.md). When handing work to another agent, rename kept scratch trees for the successor and record the new paths in the handover. Defer the move while a job uses the old path.
2. **One long-lived listener, no timeout:**
   - **Claude Code / agy:** `msg wait --free <n>` in the background (managers: `--manager` instead of `--free`; never `--all`). Re-arm it each time it returns.
   - **Codex (root sessions):** start once in the background: `dasteam watch --cli codex --as <Name> --topic <topic> [--manager]`. With the per-container recovery service running, this registers the independent watcher and returns. On a wake, run `msg check` once.
   - **Grok Build:** run `msg wait --free <n>` as a Shell background task with `block_until_ms` set to `0` (managers: `--manager` instead of `--free`). When it completes, read the output file named by the Shell tool to get the mail, then re-arm the listener.
3. **On arrival:** short batches print inline (do not re-read); large bursts print headlines — pull only needed items with `msg read <id...>`.

## Wait without polling
- **Mail:** the listener above; a sub-agent waits with one foreground `msg wait --as <Parent>.<name>`, which returns every few minutes to be run again (exit 75). With a listener or watcher armed, `msg check` is for a wake only: after "no new mail" do not check again.
- **Queue jobs:** results are mailed to the submitter (`--who`, your name). Otherwise wait with one `queue wait <id>` (Claude Code: in the background, one notification). Never loop `queue show/list/status`, never a timed `msg wait --timeout`, `sleep` or until-loop, and never a polling Monitor.
- **GitHub Actions:** `msg run watch <run URL>` mails the final result of a specific workflow run, including a manual gate on a branch. Keep your usual mailbox listener armed.
- **GitHub:** `msg pr watch <PR URL>` mails you on merge/close, ready/draft, push, conflict, review, a failed check (required or optional) and all required checks passed; `msg pr unwatch` / `msg pr list`. Never loop on `gh pr checks` or `gh pr view`. If the watch is refused (exit 69: no monitor with a GitHub login), check the PR yourself at your natural steps, never in a loop.

## Communicate without noise
- **Addressing:** `--to A,B` for those who must act; `--cc C` for passive FYI (held while cold); `--broadcast` only for rules, main-tip, or ownership changes everyone must know.
- **Progress lives in status, results in mail:** one result mail when done, not progress ticks.
- **Other teams:** `msg send --team <their-topic> ...` reaches that team's managers; answer a team message with `msg send --re <id> ...`. Never post into another team's topic.
- **Large payloads:** `--attach <file>` for patches, logs and reports (bodies >4 KB auto-offload). Include repo, base commit and the action needed.
- **Look things up yourself:** `msg who`, `msg task list`, `msg search`, `msg thread <id>`, `msg digest`.

## Sub-agents
Any sub-agent whose task takes more than a moment is a team member named `<Parent>.<name>`. On Claude Code and Codex its start notice gives it a `--subagent-id`, which its join must carry (without it the join is refused); write no other join command into a brief. Put this in every brief:
```
You are <Parent>.<name>. Join: msg join --as <Parent>.<name> --status "<task>", adding --subagent-id <id> from your "Team mailbox" start notice when you have one.
Pass --as <Parent>.<name> on every msg command. Keep msg status current at each step and before every wait.
Wait with one foreground `msg wait --as <Parent>.<name>` or `queue wait <id>`. When it returns "run again" (exit 75, after about 3 minutes), run the same command again and nothing else: no `queue show`, `sleep`, loop or output-file read.
Name every scratch tree you create starting with <Parent>.<name> (e.g. scratch/<Parent>.<name>-<purpose>).
When done: one result mail to <Parent> (cc only those who must act), remove the scratch trees you created
that nothing needs any more (stop any server you started in them first), then `msg retire [--keep <tree>,...] "<outcome>"` at once (trees by directory name or path; a refusal prints the command that keeps what is left);
also on failure or a time cap.
Do not wait for anyone's confirmation to retire.
```
- It never runs `dasteam watch`. A sub-agent that cannot run a blocking shell command at all joins with `--proxy`, so its mail also reaches the parent.
- Its scratch trees (worktrees, build or scratch directories) are named after it: the directory name starts with `<Parent>.<name>` (a member's with its own name), e.g. `scratch/Hector.parser-fix`, so each tree's owner is known. Before it ends, it removes the ones it no longer needs (what to keep: [restart](references/restart.md)). Ending with trees left is held once with the list; a finished sub-agent's trees fall to its parent, who removes them or renames the kept ones to its own name.
- It goes away when done: the Claude Code stop hook removes it; elsewhere it retires itself. `dasteam monitor` removes a sub-agent with no listener, no running job and no activity for an hour and tells its parent. A parent's `msg leave`/`retire` removes its sub-agents.

## Roles
- **Architect / Manager:** follow [roles](references/roles.md).
- **Developer:** implement, diagnose, and submit builds/tests via the [queue skill](../queue/SKILL.md). Deliver verified patches to the manager or reviewer.
- **Reviewer:** review what you are assigned; answer with findings or a clear pass.
- **Operator:** run assigned checks via `queue`, report failures and causes to the requester, and retire.
- **Validation trains** (several members' changes tested together on one tree; who decides what boards): [trains](references/trains.md).
