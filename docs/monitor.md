# The monitor: alerts, escalation, liveness

`dasteam monitor` is a plain Python loop that watches the teams, the queue and the host, and wakes a manager only when something actually needs one. It replaces manager polling loops, watchdog timers and memory watchdogs that cost a full-context LLM turn each time. One monitor serves every team; `dasteam_ctrl up` runs it.

## Contents

- [Alerts](#alerts)
- [Who gets an alert](#who-gets-an-alert)
- [Dismissal, resolution and escalation](#dismissal-resolution-and-escalation)
- [Liveness](#liveness)
- [Settings](#settings)

## Alerts

Each pass (every 30 s) checks the conditions below. An alert is deduplicated: while its condition holds it is raised once, and it resolves when the condition clears.

| Kind | Raised when | Goes to |
|---|---|---|
| `ack_overdue` | an assigned task is not acked by its deadline (`--ack-min`) | the task's assignee and the team's managers |
| `task_stuck` | a task stays in progress, blocked or acked without change for 4 h | the task's owner and the team's managers, with what the owner should do |
| `listener_dead` | a member's listener is gone past the grace (120 s) | its managers (a manager's own: the owner, `[web] as`, and the team's other managers) |
| `member_idle` | a member has had no activity, status change, job or sub-agent for 30 min and is not on standby; a status starting "waiting", "blocked on" or "standing by" holds while it waits on something the monitor can see | its managers |
| `member_unresponsive` | a member got 3 `msg wait` deliveries without a turn end, reply, ack, check or status change (a session stuck in a loop) | its managers |
| `member_capacity` | a member declared free slots and no manager assigned work or answered `msg standby` | its managers (a manager's own: that manager) |
| `member_down` | a member's CLI stopped on a failure it does not recover from (usage limit, login, API) | its managers, with what the member holds (a manager's own: its team's architect) |
| `managed_session_exited` | a managed team member's CLI exited (its pane shows the status) while the member has not retired | its team's managers |
| `stop_hook_giveup` | the Stop hook held a turn end three times for the same unread mail | the member's managers |
| `scratch_orphans` | trees of an ended owner are left for 30 min | who answers for them |
| `shard_stalled` | a running shard used no CPU for 5 min after its ramp | the job's submitter first, then the job team's managers on escalation |
| `dispatcher_dead` | a queue has active jobs and its dispatcher's lease is missing or older than 60 s | machine-wide |
| `mem_kill` | a shard was killed for memory | machine-wide |
| `queue_memory` | a queue-wide OOM or a memory-pressure eviction or preemption | configured operator and reviewer, else machine-wide |
| `swap_thrash`, `host_low_mem` | the host swaps actively; headroom stays under `--mem-alert-gib` (6) for two passes | machine-wide |
| `host_low_disk` | the filesystem of `$DASTEAM_HOME` has less than `disk_alert_gib` free | machine-wide |
| `queue_hold` | the queue was held (`queue hold`) | machine-wide |
| `service_restarted`, `local_server_stopped` | a managed service was restarted; a local server was stopped at its cap or idle | machine-wide; the server's owner |
| `codex_wake_failed` | a Codex wake could not be delivered | the team's managers |
| `lake_cache_over_cap` | a Lake cache stays over its cap with only linked entries left | machine-wide |
| `github_unavailable`, `github_quota_low` | GitHub requests fail; the token's quota runs low | machine-wide |
| `est_slow` | a tick's model rolls took more than 1 s | machine-wide |

The monitor also removes a leftover sub-agent after an hour without listener, job or activity (its open tasks go to the parent) and polls GitHub watches ([github.md](github.md)).

## Who gets an alert

- The table above is the one statement of who gets which alert. An alert about a team's members, tasks or jobs goes to that team's managers, as they are when it fires: those who are there, else those still joined. One about a member goes to the managers of every team the member is in.
- An alert about something a member answers for (a stalled shard's job, scratch trees it inherits) goes to that member first, or to its stand-in when it is away.
- A machine-wide alert (memory, disk, dispatcher, GitHub) goes to the managers of every active team.
- Routine alerts are not routed to an architect as such: only `member_down` of a manager is. An architect still gets what names him: a task or job he owns, or an owner configured in `[web] as` or `queue_memory_to`. A manager cannot act on its own `listener_dead`: that alert goes, as kind `block`, to the owner (`[web] as`), and to the team's other managers; with neither, to the manager itself.
- The monitor's own `manager` (in `[monitor] topic`) gets what would reach nobody. A finished team's leftover tasks alert nobody.

## Dismissal, resolution and escalation

- **Clear** on the dashboard, or `dasteam alerts --resolve ID`, dismisses an alert. A dismissed alert stays hidden while its condition persists and is not raised again; it resolves when the condition clears, and a later recurrence alerts again.
- An alert about a set of things (the orphaned trees of one member) covers only those: when the set grows, a new alert replaces it and is mailed again even if the old one was dismissed; when it shrinks, the open one stays.
- Event alerts (`swap_thrash`, `host_low_mem`, `local_server_stopped`, `codex_wake_failed` after 5 min; `mem_kill`, `service_restarted` after 30) resolve once that old; `[monitor] alert_ttl_minutes` overrides or adds kinds (0 keeps one until resolved by hand). An alert without a dedup key resolves at once.
- An open, undismissed alert is mailed to the team's managers again after `escalate_minutes` (30), then after twice as long each time; event alerts are not escalated. Monitors claim each escalation atomically, so two monitors do not repeat each other.

## Liveness

The monitor reads what the CLIs and the mailbox already record; no agent spends a turn on it.

- **Listeners**: every `msg wait` and `dasteam watch` refreshes its heartbeat every 20 s; a listener whose heartbeat is older than `listener_stale_s` (90 s) is gone.
- **Members**: `msg who` and the dashboard show `listening`, `alive` (active within `who_stale_s`, 25 min, or with a queued or running job), or `silent`.
- **Down**: a member whose transcript ends on an unrecoverable failure is marked `[down: ...]` ([team.md](team.md#members-down-and-takeover)).
- **Dispatcher**: the dispatcher renews a lease every tick and deletes it on a clean exit.
- **Stalled shards**: a running shard whose CPU stays below 0.02 cores after its ramp is stalled; a hung shared service (a deadlocked build cache keeps its clients idle) shows up this way. Restarting stays with a person.

## Settings

`config.toml`:

```toml
[monitor]
# manager = "Hermes"          # gets alerts that would reach nobody who is there
# topic = "ops"               # its team
# disk_alert_gib = 150        # minimum free GiB on the filesystem of DASTEAM_HOME; 0 disables
# alert_ttl_minutes = { swap_thrash = 5, mem_kill = 30 }
# escalate_minutes = 30       # 0 disables
# lake_caches = ["/path/to/lake-cache"]   # pruned under a cap (docs/machines.md)
# lake_cache_cap_gib = 200
# github_call_log = "/path/to/dir"        # GitHub request log (docs/github.md)
# github_interval_s = 60      # seconds between polls of a watched PR; --github-interval wins
```

`dasteam monitor` flags (all with defaults): `--manager`, `--topic`, `--interval` (30 s), `--mem-alert-gib` (6), `--listener-grace` (120 s), `--dispatcher-grace` (60 s), `--stall-minutes` (5), `--subagent-idle-minutes` (60), `--member-idle-minutes` (30), `--task-stuck-hours` (4), `--github-interval` (`[monitor] github_interval_s`, else 60 s), `--github-quota-floor` (500), `--no-github`, `--once`. `--stall-minutes`, `--subagent-idle-minutes`, `--member-idle-minutes` and `--task-stuck-hours` at 0 turn their check off.

### Queue memory incidents

The dispatcher records queue-wide OOMs and memory-pressure evictions or preemptions for the monitor. A per-shard cap kill is not a queue-wide OOM. The monitor raises `monitor:queue_memory` with the queue, job, shard, worker, reserved bound and available memory measurements; a measurement not present in the event is shown as unknown. Incidents are retained for delivery if the monitor is stopped. Configure the operator and a reviewer explicitly to receive urgent actionable mail (including quiet members):

```toml
[monitor]
queue_memory_topic = "operations"
queue_memory_to = ["QueueOperator", "Reviewer"]
```

When no recipients are configured, the alert follows the normal machine-wide manager route. The alert is not an automatic configuration rollback.
