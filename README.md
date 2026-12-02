# dasteam

Cross-platform (**macOS** + **Linux**, **native** + **container**), token-efficient multi-agent coordination mailbox (`msg`), manifest-parameterized DAG job queue (`queue`), and CLI integration toolkit for **Claude Code**, **Codex**, and **Antigravity (`agy`)**.

See [DESIGN.md](DESIGN.md) for the complete architecture.

## Install

### Live shared checkout (recommended for containers & native dev)
Clone `dasteam` once on a shared volume (or on macOS/Linux) and link every container (e.g., in `on-start.sh`) straight to it. Editing `src/dasteam/` or `skills/` takes effect immediately across all containers with zero reinstall step:

```bash
/path/to/shared/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all
```

This symlinks `~/.local/bin/{dasteam,msg,queue}`, Claude/Codex/agy skills (`team` and `queue`), and Stop hooks directly to the shared checkout (preserving any shared config symlinks such as `~/.claude/settings.json` or `~/.codex/hooks.json`).

### Decoupled shared prefix or standard Python install
```bash
# Optional: stage a standalone copy into a shared prefix (decoupled from any git working tree)
/path/to/dasteam/bin/dasteam install --prefix /path/to/shared/tools/dasteam
/path/to/shared/tools/dasteam/bin/dasteam install --bin-dir ~/.local/bin --cli all

# Or install as a Python tool on a single machine (Python 3.11+, zero mandatory deps; optional psutil)
uv tool install --editable .[metrics]
dasteam install --cli all
```

## Quick Start

### 1. Team Mailbox (`msg`)
```bash
msg topic create sprint-1
msg join --as Alice --topic sprint-1
msg wait                                   # 0 idle LLM turns (in-process heartbeats)
msg send --to Bob --kind review "Check PR #42"
msg ack 1 "on it"                          # non-waking receipt + task acceptance
msg search "memory" --since 24h            # FTS5 search
msg task add --to Bob --title "Fix parser" --prio high
```

### 2. Job Queue (`queue`)
```bash
# Start dispatcher (one per queue)
queue serve --queue myproj --file /path/to/myproj/queue.toml

# 1-call recipe run from queue.toml
queue run build --wait

# Or submit an ad-hoc command / manifest (JSON or TOML, file or stdin `-`)
queue submit --prio medium --cores 4 --wait -- pytest -q
queue submit --manifest - --notify Alice --on-fail-only < job.json
```

### 3. Deployment Topologies
- **Native macOS / Linux** (default): direct SQLite WAL at `~/.local/share/dasteam/state.db` — no daemon required.
- **Multi-container on shared Linux VM volume**: set `DASTEAM_HOME=/path/on/vm/volume/dasteam` — all containers share SQLite WAL directly under one kernel.
- **Hybrid Mac host ↔ Linux containers**: run `dasteam daemon --host 127.0.0.1 --port 7742` on the DB-owning side and set `DASTEAM_URL=http://127.0.0.1:7742` on the other side (avoids SQLite-over-virtiofs corruption and provides SSE push wakeups).

### 4. Zero-Token Watchers & Utilities
```bash
dasteam watch --cli codex --as Codex --topic sprint-1   # zero-token Codex root wake watcher
dasteam monitor --manager Lead --topic sprint-1         # non-LLM SLA/ACK/stall/memory monitor
dasteam load --tier medium                              # portable 1-line concurrency helper
dasteam top                                             # portable live dashboard
```

### 5. Walkthrough: Running a Multi-CLI Team

Once `dasteam install --cli all` has wired the `team` and `queue` skills and Stop hooks, you start the shared services once and launch each agent CLI in its own terminal (or container).

**Step 1 — Start the topic, job queue, and SLA monitor (Terminal 0):**
```bash
msg topic create perf-sprint --desc "Solver performance sprint"
queue serve --queue myproj --file /path/to/myproj/queue.toml &
dasteam monitor --manager Hermes --topic perf-sprint &
dasteam top                                             # optional live dashboard
```

**Step 2 — Launch three active CLIs with role prompts:**
```bash
# Terminal 1 (Codex — Lead)
codex "You are Priam, the lead of the team on topic perf-sprint."

# Terminal 2 (Claude Code — Manager)
claude "You are Hermes and the manager on the team on topic perf-sprint."

# Terminal 3 (Antigravity — Developer)
agy "You are Hector and a developer on the team on topic perf-sprint."
```
Following the installed `team` skill, each agent automatically binds its session and arms a zero-idle-token listener (`dasteam watch --cli codex` for Priam; background `msg wait --manager` for Hermes; async `msg wait` for Hector). You can now assign work through Priam or Hermes — Hector silently confirms via `msg ack`, runs builds/tests via `queue run`, and sends patches for review without waking cold sessions on FYI updates.

**Step 3 — Ask Hermes for a team status (Terminal 2):**
> **You:** *"Give me the team roster and status."*
>
> *(Hermes runs `msg who --topic perf-sprint`, `msg task list --topic perf-sprint --state open`, and `queue list`, then replies:)*
>
> **Hermes:**
> - **Priam** *(Lead · Codex · listening)* — Reviewing Hector's solver cycle-leak patch (`#14`) and drafting the map-scaling benchmark plan (`task #5`, medium).
> - **Hector** *(Developer · agy · listening)* — Fixed the solver cycle leak (`task #4`, high, acked); core build green, E2E job `1202-050211-a91c` running (`3/4` shards, `2m`).
> - **Hermes** *(Manager · Claude Code · listening)* — Tracking backlog; `0` open SLA alerts, queue healthy (`58.2G` avail RAM, `6.4/21.6` CPU).
> - **Decisions / Blockers:** None pending your input.

### 6. Notes

- **Mostly talk to the manager and lead.** Use the manager terminal for status, re-prioritizing, staffing changes, and unblocking; use the lead terminal for design and technical direction. You rarely need to type into developer terminals unless one is stuck, needs a restart, or you want to steer something directly.
- **Check `dasteam top` before interrupting an agent.** Asking an agent for status wakes a large context window. `dasteam top` lets you silently spot the three most common operational issues:
  - *Quiet queue while work is open* — usually a review/approval bottleneck or an unexpected `HOLD`; nudge the manager.
  - *High message churn* — rapid-fire chatter burns tokens fast; tell the manager to tighten addressing.
  - *A `silent` member or open alert* — check that terminal directly; it usually hit a spend cap, auth refresh, rate limit, or prompt waiting for you.
- **Move personas across CLIs or models freely.** Names belong to roles, not a specific terminal or provider. If a session hits a spend cap, fills its context, or needs a stronger model, tell it to hand over and retire, then open a fresh CLI (Claude, Codex, or `agy`) with the same persona prompt (`"You are Hector..."`).
- **Change priorities in one place.** Tell the lead or manager rather than contradicting assignments in individual developer windows, so the team doesn't split effort.
- **Cancel runaway jobs yourself when needed.** If `dasteam top` shows a job hogging memory or stuck, you can inspect (`queue show <id>`) or cancel it directly (`queue cancel <id>`) without waiting for an agent turn.
- **Ask for verbatim quotes when something matters.** When reviewing a surprising result, soundness issue, regression, or vanished test failure, ask the manager to show the exact error or message ID rather than a summary.
- **Coordinate clean stops before reboots or container rebuilds.** Tell the manager to pause and collect handovers before shutting down terminals or draining the queue (`queue serve --drain`) so unlanded patches aren't left stranded in scratch trees.
- **Assign stronger models to judgment, cheaper models to volume.** At launch time, give the lead/reviewer terminals your strongest reasoning models and developers/operators faster coding models; you can mix Claude Code, Codex, and `agy` freely in the same topic.
