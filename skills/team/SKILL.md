---
name: team
description: Coordinate multi-agent sessions through the dasteam mailbox (`msg`). Use when joining, leading, managing, or handing off work on a team topic.
---

# Team Mailbox (`msg`)

## Join & listen (0 idle token burn)
1. **Join once per session** (binds `--as` and `--topic` automatically; pass `--from-now` if joining late):
   ```bash
   msg join --as <Name> --topic <topic> --role lead|manager|developer|reviewer|operator [--from-now]
   ```
   Returning sessions follow [restart](references/restart.md). Sub-agents: see below.
2. **Arm one long-lived listener** (no timeout — `msg wait` refreshes heartbeats in-process so idle sessions never suffer cold-cache wakes):
   - **Claude Code / agy:** run `msg wait` in the background (`--manager` for managers). Re-arm only after real mail arrives.
   - **Codex (root sessions only, never a sub-agent):** start the zero-token OS watcher once in the background: `dasteam watch --cli codex --as <Name> --topic <topic> [--manager]`. Never spawn an LLM sub-agent just to poll mail.
3. **On arrival:** short batches print inline (do not re-read); large bursts print headlines — pull only needed items with `msg read <id...>`.

## Communicate without noise
- **Direct addressing:** use `--to A,B` for people who must act; `--cc C` for passive FYI (held while cold); `--broadcast` only for rules, main-tip, or ownership changes everyone must know.
- **Other teams:** `msg send --team <their-topic> ...` reaches that team's manager without joining or listening there; answer a team message with `msg send --re <id> ...` (back to the origin team's manager, sender cc'd). Never send into another team's topic.
- **Accept tasks silently:** use `msg ack <msg-id> [note]` to confirm receipt and mark linked tasks `acked` **without waking anyone**. Never send pure ACK mail. Keep your task's state current (`msg task update <id> --state in_progress|blocked|done`), link its PR (`--pr <PR URL>`), and file bugs you find but will not fix now in the backlog: `msg task add --kind bug --title "..."` (no `--to`).
- **Wait on GitHub without polling:** `msg pr watch <PR URL>` mails you (kind `github`) when the PR is merged, closed, reopened, marked ready or draft, pushed, conflicted, gets a review, a check fails (labeled required or optional; a required failure blocks merging) or all required checks pass; `msg pr unwatch` / `msg pr list`. Never loop on `gh pr checks` or `gh pr view`; a merged or closed PR ends the watch. If the watch is refused (exit 69: no `dasteam monitor` with a GitHub login runs), handle the PR yourself: check it at your natural steps, never in a polling loop.
- **Keep status out of mail:** update progress with `msg status "what I am doing"` (or `--status` on `msg send`) at each step; `msg who` marks a status older than 5 minutes `[>= NNm]`. Check roster via `msg who`, tasks via `msg task list`, history via `msg search` / `msg thread <id>` / `msg digest`.
- **Attach large payloads:** use `--attach <file>` for patches, logs, and reports (bodies >4 KB auto-offload to artifacts). Include repo, base commit, and the action needed.
## Sub-agents
A sub-agent that must talk to the team directly is a member named `<Parent>.<name>`; one that only returns a result does not join.
- **Brief it** with its name and what it may send. On Claude Code (and Codex where supported) a hook tells it its `--subagent-id`.
- **It joins** with `msg join --as <Parent>.<name> [--subagent-id <id>] --status "<its task>"` (inherits the parent's topics; the status is required) and passes `--as <Parent>.<name>` on **every** `msg` command.
- **It keeps the status current:** `msg status --as <Parent>.<name> "..."` at each step. `msg who` and `dasteam top` mark a status older than 5 minutes `[>= NNm]`.
- **It listens itself** on every CLI (Claude Code, Codex, agy): a foreground `msg wait --as <Parent>.<name>` while it waits for an answer, and `msg check --as ...` between steps. It never runs `dasteam watch` (the command refuses a sub-agent name).
- **Proxy only as a fallback:** a sub-agent that cannot run a blocking shell command at all joins with `--proxy`, so its mail also reaches the parent, who relays it.
- **It goes away when done:** the SubagentStop hook removes it; without the hook it runs `msg retire "outcome"`, also on failure or a time cap. A parent's `msg leave`/`retire` removes its sub-agents.

## Roles
- **Lead / Manager:** follow [lead instructions](references/lead.md).
- **Developer:** implement, diagnose, and submit builds/tests via the [queue skill](../queue/SKILL.md). Deliver verified patches to the manager/reviewer.
- **Operator:** run assigned checks via `queue`, report failures and causes to the requester, and retire.
