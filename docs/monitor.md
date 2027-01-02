# The monitor: alerts, escalation, liveness

`dasteam monitor` is a plain Python loop that watches the teams, the queue and the host, and wakes a manager only when something actually needs one. It replaces manager polling loops, watchdog timers and memory watchdogs that cost a full-context LLM turn each time. One monitor serves every team; `dasteam up` runs it.

## Contents

- [Alerts](#alerts)
- [Who gets an alert](#who-gets-an-alert)
- [Dismissal, resolution and escalation](#dismissal-resolution-and-escalation)
- [Starts without their builds](#starts-without-their-builds)
- [Liveness](#liveness)
- [GitHub watches](#github-watches)
- [Settings](#settings)

## Alerts

Each pass (every 30 s) checks the conditions below. An alert is deduplicated: while its condition holds it is raised once, and it resolves when the condition clears.

| Kind | Raised when | Goes to |
|---|---|---|
| `ack_overdue` | an assigned task is not acked by its deadline (`--ack-min`, counted from its assignment to its present owner) | the task's assignee and the team's managers |
| `task_stuck` | a task stays in progress, blocked or acked without change for 4 h | the task's owner and the team's managers, with what the owner should do |
| `listener_dead` | a member's listener is gone past the grace (120 s) | its managers (a manager's own: the owner, `[web] as`, and the team's other managers) |
| `member_idle` | a member has had no activity, status change, job or sub-agent for 30 min and is not on standby; a status starting "waiting", "blocked on" or "standing by" holds while it waits on something the monitor can see | its managers |
| `member_unresponsive` | a member got 3 `msg wait` deliveries without a turn end, reply, ack, check or status change (a session stuck in a loop) | its managers |
| `member_capacity` | a member declared free slots and no manager assigned work or answered `msg standby` | its managers (a manager's own: that manager) |
| `member_down` | a member's CLI stopped on a failure it does not recover from (usage limit, login, API) | its managers, with what the member holds (a manager's own: its team's architect) |
| `subagent_unregistered` | a member's CLI started a sub-agent that has not registered after 5 min (Claude Code and Codex via SubagentStart, `agy` via SessionStart; not the CLI's own helpers) | the member and its team's managers |
| `managed_session_exited` | a managed team member's CLI exited (its pane shows the status) while the member has not retired | its team's managers |
| `managed_pane_permission` | a live managed pane stays at a permission or trust prompt for 2 consecutive bridge looks (120 s each) | its team's managers, plus an optionless owner question on the dashboard (withdrawn when cleared) |
| `managed_pane_limit`, `managed_pane_login` | a live managed pane stays at a usage-limit or signed-out screen for 2 consecutive bridge looks | its team's managers, plus an optionless owner question (with reset time when shown; withdrawn when cleared) |
| `managed_pane_unresponsive` | a live managed pane's unrecognised screen stays unchanged across 3 consecutive bridge looks (6 min) with no live listener | its team's managers |
| `session_memory` | a managed member's session (or a host's shared Codex server, which has twice the limit) holds more than 60% of its memory limit (`[managed] session_mem_high_gib`) for 2 min; or its largest process was ended at the limit, or the CLI or its own children hold it there. It names the process by command name, working directory and GiB ([managed.md](managed.md#a-sessions-cgroup)) | the member, then its team's managers on escalation; both at once when it is the CLI |
| `account_limit` | a CLI account that managed members use has 90% or more of a window used ([managed.md](managed.md#account-limits)); one per account and window, without reminders, resolved below 90%; for a [provider account](accounts.md) with the members on it and the accounts that have room or after the reset | the managers of the teams with such a member |
| `stop_hook_giveup` | the Stop hook held a turn end three times for the same unread mail | the member's managers |
| `scratch_orphans` | trees of an ended owner that hold at least 64 MiB each are left for 30 min ([scratch.md](scratch.md#scratch-trees)) | who answers for them |
| `shard_stalled` | a running shard used no CPU for 5 min after its ramp | the job's submitter first, then the job team's managers on escalation |
| `dispatcher_dead` | a queue has active jobs and its dispatcher's lease is missing or older than 60 s | machine-wide |
| `start_without_build` | a shard, a build included, started on a machine where a build it needs was not done ([below](#starts-without-their-builds)); at most one alert a day and queue, with the count and the first 10 starts | the managers of `[monitor] start_check_topic`, else of the monitor's own topic, else machine-wide |
| `mem_kill` | a shard was killed for memory | machine-wide |
| `checkout_broken` | a shard's writes did not come back because its worker checkout is broken (git cannot open it or read its status); the worker removed it and the shard runs again ([scheduling.md](scheduling.md#placement)) | machine-wide |
| `machine_speed_changed` | a machine's single-thread time, the minimum of its measurements of 7 days, moved by more than 15%: a faster measurement, the old minimum's expiry or other hardware (its timeout factor moves; [queue.md](queue.md#timeouts-per-machine)) | machine-wide |
| `queue_memory` | a queue-wide OOM or a memory-pressure eviction or preemption | configured operator and reviewer, else machine-wide |
| `swap_thrash`, `host_low_mem` | the host swaps actively; headroom stays under `--mem-alert-gib` (6) for two passes | machine-wide |
| `host_low_disk` | the filesystem of `$DASTEAM_HOME` has less than `disk_alert_gib` free | machine-wide |
| `fan_safety` | a [safety rule](fans.md#safety-rules) of a machine's fan service is in effect: too hot, no temperature, a stalled fan, or a duty that cannot be set | machine-wide |
| `fan_service_down` | a machine has the fan service's config, and the service has not run for 60 s | machine-wide |
| `store_ports` | a host's connections to a remote store server pass half its ephemeral ports; checked every 15 s by `dasteam serve` on that host, not by the monitor, and told late when the store cannot be reached meanwhile. On macOS it sees the sockets of its own user only | machine-wide |
| `store_unreachable` | the store is unreachable for over `store_grace_s` (120 s): checked by `dasteam serve` on remote-store hosts, by `dasteam monitor` against a remote store or local `[daemon] listen`, and surfaced on open dashboards over SSE; clears automatically when the store answers again | owner (`[web] as` + local OS notification + dashboard banner) and managers |
| `queue_hold` | the queue was held (`queue hold`) | machine-wide |
| `service_restarted`, `local_server_stopped` | a managed service was restarted; a local server was stopped at its cap or idle | machine-wide; the server's owner |
| `bridge_name_collision` | two live hosts share a host name (`DASTEAM_HOST_NAME` or hostname) and collide on `bridge:<host>` (the second is refused so the active bridge is not overwritten; resolves once collisions stop) | machine-wide |
| `codex_wake_failed` | a Codex wake could not be delivered | the team's managers |
| `lake_cache_over_cap` | a Lake cache stays over its cap with only linked entries left | machine-wide |
| `github_unavailable` | GitHub watch requests fail | the managers of each team whose watches failed |
| `github_quota_low` | the token's GitHub REST quota runs low | the managers of each team with active watches |
| `est_slow` | a tick's model rolls took more than 1 s | machine-wide |

The monitor also removes a leftover sub-agent after an hour without listener, job or activity (its open tasks go to the parent) and polls GitHub watches ([GitHub watches](#github-watches)).

## Who gets an alert

- The table above is the one statement of who gets which alert. An alert about a team's members, tasks or jobs goes to that team's managers, as they are when it fires: those who are there, else those still joined. One about a member goes to the managers of every team the member is in.
- An alert about something a member answers for (a stalled shard's job, scratch trees it inherits) goes to that member first, or to its stand-in when it is away.
- A machine-wide alert (memory, disk, dispatcher) goes to the managers of every active team.
- Routine alerts are not routed to an architect as such: only `member_down` of a manager is. An architect still gets what names him: a task or job he owns, or an owner configured in `[web] as` or `queue_memory_to`. A manager cannot act on its own `listener_dead`: that alert goes, as kind `block`, to the owner (`[web] as`), and to the team's other managers; with neither, to the manager itself.
- The monitor's own `manager` (in `[monitor] topic`) gets what would reach nobody. A finished team's leftover tasks alert nobody.

## Dismissal, resolution and escalation

- **Clear** on the dashboard, or `dasteam alerts --resolve ID`, dismisses an alert. A dismissed alert stays hidden while its condition persists and is not raised again; it resolves when the condition clears, and a later recurrence alerts again.
- An alert about a set of things (the orphaned trees of one member) covers only those: when the set grows, a new alert replaces it and is mailed again even if the old one was dismissed; when it shrinks, the open one stays.
- Event alerts (`swap_thrash`, `host_low_mem`, `local_server_stopped`, `codex_wake_failed` after 5 min; `mem_kill`, `checkout_broken`, `service_restarted`, `machine_speed_changed` after 30) resolve once that old; `[monitor] alert_ttl_minutes` overrides or adds kinds (0 keeps one until resolved by hand). An alert without a dedup key resolves at once.
- An open, undismissed alert is mailed to the team's managers again after `escalate_minutes` (30), then after twice as long each time; event alerts are not escalated. Monitors claim each escalation atomically, so two monitors do not repeat each other.

## Starts without their builds

The dispatcher starts no shard on a machine that lacks outputs of a build it needs ([scheduling.md](scheduling.md#build-outputs-per-machine)). The monitor checks from outside that this holds: each pass reads what the queue's event log gained and judges every start in it once. An alert means that a start passed the refusal, or that the rows the refusal reads were wrong; the results of the shards it lists may come from other sources, so run them again.

- **Needed** are the builds the shard comes after, directly or through others, but those that had ended without outputs. A build that only orders shards counts too: the dispatcher waits for it all the same.
- **There** is a build whose row on that machine is done since before the start, however it came there (built, fetched, shared by key), or that the log shows arriving there before the start and not lost since.
- **When**: the alert is raised 10 minutes after the first such start, so that it holds the rest of a burst and the results. What is found within a day of the last alert is in the next one. The alert stays open until `dasteam alerts --resolve ID`.
- **The mark** (how far the log is read) is in the store, so a restart judges nothing twice and leaves nothing out. After a restart the first pass reads the log's two files again up to the mark, for the builds that had arrived: a machine whose rows went between a start and its check (its worker restarted too) raises no alert. The first pass sets it at the log's end. After an outage long enough for the log to rotate twice, the starts in the files between are not judged; the monitor's log says so, as it does when the log or a job cannot be read.

The check runs only in a monitor on the store's host, where the event log is.

## Liveness

The monitor reads what the CLIs and the mailbox already record; no agent spends a turn on it.

- **Listeners**: every `msg wait` and `dasteam watch` refreshes its heartbeat every 20 s; a listener whose heartbeat is older than `listener_stale_s` (90 s) is gone.
- **Members**: `msg who` and the dashboard show `listening`, `alive` (active within `who_stale_s`, 25 min, or with a queued or running job), or `silent`.
- **Down**: a member whose transcript ends on an unrecoverable failure is marked `[down: ...]` ([team.md](team.md#members-down-and-takeover)).
- **Dispatcher**: the dispatcher renews a lease every tick and deletes it on a clean exit.
- **Stalled shards**: a running shard whose CPU stays below 0.02 cores after its ramp is stalled; a hung shared service (a deadlocked build cache keeps its clients idle) shows up this way. Restarting stays with a person.

## GitHub watches

Agents wait on a pull request or a workflow run without polling it: the monitor polls GitHub once for everyone and mails the watching member when something happens.

### Setup

Run the monitor (`dasteam up`, or `dasteam monitor`) where `gh` is logged in (`gh auth login`) or `GH_TOKEN`/`GITHUB_TOKEN` is set. The monitor reads its token once at start and warns on stderr without one; log in and restart it. One monitor serves every team on the state directory. `dasteam monitor --no-github` turns the polling off.

Each polling monitor reports in the store that it runs and whether it has a token. Without such a report `msg pr watch` is refused (exit 69) with the reason, and the member checks its PR itself at its natural steps.

### Pull request watches

```bash
msg pr watch https://github.com/org/repo/pull/42     # or org/repo#42; --notify NAME watches for another member
msg pr list [--all]                                  # watches and when each was last polled
msg pr unwatch org/repo#42 [--everyone]
```

The member is mailed (kind `github`, from `dasteam.github`, one message per poll with the PR's link) when:

- the state changes: merged, closed, reopened, marked ready for review, converted to draft;
- the head changes (a push);
- a merge conflict appears;
- a review is submitted (bots such as Cursor Bugbot included);
- a check fails, marked required (it blocks merging) or optional;
- all required checks pass, once per head commit (again after a required failure).

Checks are the head commit's check runs and commit statuses, the latest per name. The required checks are the base branch's, from branch protection and rulesets; a source the token cannot read requires none. Without required checks every check counts as required, and "all passed" must hold in two polls in a row, since checks of later workflows can appear after the first ones finish.

The first poll records the current state without mailing (earlier events are not replayed). A poll mails before it records the new snapshot, so a monitor killed in between repeats the event after its restart rather than losing it. A sub-agent that has gone away is represented by its parent. A merged, closed, missing or invisible pull request ends its watches; a merge also marks the open tasks linked to the PR (`msg task add|update --pr`) done.

### Workflow run watches

```bash
msg run watch https://github.com/org/repo/actions/runs/123456   # or org/repo#123456
msg run list
msg run unwatch <run URL>
```

The monitor mails the run's conclusion, branch, commit and link when the run completes, even if it finished before the first poll, and the watch ends. This works for manually dispatched runs on a branch. The token needs read access to Actions.

### Polling and the quota

- Each watch is polled every `--github-interval`, else `[monitor] github_interval_s`: the configured interval, 60 s by default. A pull request or run is read once per poll however many members watch it: its watches are claimed together, in one write transaction, so several monitors never poll it twice per interval, and each watch gets the events since its own last snapshot.
- Every request is conditional (`If-None-Match`): an unchanged answer is a `304`, which GitHub does not count against the rate limit, and the stored snapshot stands in for it. A list is read page by page, each page with its own ETag.
- Every response carries the token's REST quota, which the token's other users share. Below `--github-quota-floor` (500) calls left, the interval grows in proportion until the reset; at none, nothing is polled until then. While the quota is low, one `github_quota_low` alert per team with active watches names the calls left and the reset time.
- Failed requests (network, rate limit) raise one `github_unavailable` alert per team whose watches failed, listing only that team's watches and resolved by its next working poll (or once it has no watches left).

The dashboard lists the watched PRs with their state and CI marks ([dashboard.md](dashboard.md#what-the-marks-mean)).

### Who spends the quota

With a call log directory (`[monitor] github_call_log = "<dir>"`, or `GITHUB_CALL_LOG_DIR`), the monitor appends one line per request to `daemon-<host>.jsonl` there: path, status, the quota's remaining, used and reset, and the PR or run it served with its watches. A `gh` wrapper of your own may write `<host>.jsonl` files beside it.

`dasteam github-usage [--since 24h] [--dir DIR]` reads them: `gh` calls per hour by caller (the member whose session ran it), the top `gh` commands, the monitor's counted requests per hour by pull request, and per quota window how much the monitor spent against what the account spent in total (the rest went to other clients: `gh`, MCP servers, apps acting as the user).

## Settings

`config.toml`:

```toml
[monitor]
# manager = "Hermes"          # gets alerts that would reach nobody who is there
# topic = "ops"               # its team
# disk_alert_gib = 150        # minimum free GiB on the filesystem of DASTEAM_HOME; 0 disables
# alert_ttl_minutes = { swap_thrash = 5, mem_kill = 30 }
# escalate_minutes = 30       # 0 disables
# start_check_topic = "ops"   # the team told of starts without their builds (above)
# lake_caches = ["/path/to/lake-cache"]   # pruned under a cap (docs/workers.md)
# lake_cache_cap_gib = 200
# github_call_log = "/path/to/dir"        # GitHub request log (below)
# github_interval_s = 60      # seconds between polls of a watched PR; --github-interval wins
# store_grace_s = 120         # seconds the store may be unreachable before alerting the owner; 0 disables
```

`dasteam monitor` flags (all with defaults): `--manager`, `--topic`, `--interval` (30 s), `--mem-alert-gib` (6), `--listener-grace` (120 s), `--dispatcher-grace` (60 s), `--store-grace` (`[monitor] store_grace_s`, else 120 s), `--stall-minutes` (5), `--subagent-idle-minutes` (60), `--member-idle-minutes` (30), `--task-stuck-hours` (4), `--github-interval` (`[monitor] github_interval_s`, else 60 s), `--github-quota-floor` (500), `--no-github`, `--once`. `--stall-minutes`, `--subagent-idle-minutes`, `--member-idle-minutes`, `--task-stuck-hours` and `--store-grace` at 0 turn their check off.

### Queue memory incidents

The dispatcher records queue-wide OOMs and memory-pressure evictions or preemptions for the monitor. A per-shard cap kill is not a queue-wide OOM. The monitor raises `monitor:queue_memory` with the queue, job, shard, worker, reserved bound and available memory measurements; a measurement not present in the event is shown as unknown. Incidents are retained for delivery if the monitor is stopped. Configure the operator and a reviewer explicitly to receive urgent actionable mail (including quiet members):

```toml
[monitor]
queue_memory_topic = "operations"
queue_memory_to = ["QueueOperator", "Reviewer"]
```

When no recipients are configured, the alert follows the normal machine-wide manager route. The alert is not an automatic configuration rollback.
