---
name: team
description: Coordinate multi-agent sessions through the dasteam mailbox (`msg`). Use when joining, leading, managing, or handing off work on a team topic.
---

# Team Mailbox (`msg`)

## Join & listen (0 idle token burn)
1. **Join once per session** (binds `--as` and `--topic` automatically; pass `--from-now` if joining late):
   ```bash
   msg join --as <Name> --topic <topic> [--role manager] [--from-now]
   ```
   **Sub-agents register only while they need to send or receive directly:** join as `Parent.task --subagent` (not Stop-hook gated) and deregister with `msg retire` as soon as that is done. Otherwise they do not join and return their result to the agent that launched them. Returning sessions follow [restart](references/restart.md).
   **Codex sub-agents never use `msg`** (no join, wait, watch or send): a listener cannot wake them, because Codex refuses input to sub-agent threads. They return their result to the agent that launched them, which relays it. A Codex agent says so in every sub-agent brief.
2. **Arm one long-lived listener** (no timeout — `msg wait` refreshes heartbeats in-process so idle sessions never suffer cold-cache wakes):
   - **Claude Code / agy:** run `msg wait` in the background (`--manager` for managers). Re-arm only after real mail arrives.
   - **Codex:** start the zero-token OS watcher once in the background: `dasteam watch --cli codex --as <Name> --topic <topic> [--manager]`. Never spawn an LLM sub-agent just to poll mail.
3. **On arrival:** short batches print inline (do not re-read); large bursts print headlines — pull only needed items with `msg read <id...>`.

## Communicate without noise
- **Direct addressing:** use `--to A,B` for people who must act; `--cc C` for passive FYI (held while cold); `--broadcast` only for rules, main-tip, or ownership changes everyone must know.
- **Other teams:** `msg send --team <their-topic> ...` reaches that team's manager without joining or listening there; answer a team message with `msg send --re <id> ...` (back to the origin team's manager, sender cc'd). Never send into another team's topic.
- **Accept tasks silently:** use `msg ack <msg-id> [note]` to confirm receipt and mark linked tasks `acked` **without waking anyone**. Never send pure ACK mail.
- **Keep status out of mail:** update progress with `msg status "what I am doing"` (or `--status` on `msg send`). Check roster via `msg who`, tasks via `msg task list`, history via `msg search` / `msg thread <id>` / `msg digest`.
- **Attach large payloads:** use `--attach <file>` for patches, logs, and reports (bodies >4 KB auto-offload to artifacts). Include repo, base commit, and the action needed.
- **Retire cleanly:** sub-agents that use `msg` must not forget to deregister: finish with `msg retire "outcome"` and stop their listener, also when stopping early on a failure or time cap. The launching agent checks `msg who` and has a left-over registration retired.

## Roles
- **Lead / Manager:** follow [lead instructions](references/lead.md).
- **Developer:** implement, diagnose, and submit builds/tests via the [queue skill](../queue/SKILL.md). Deliver verified patches to the manager/reviewer.
- **Operator:** run assigned checks via `queue`, report failures and causes to the requester, and retire.
