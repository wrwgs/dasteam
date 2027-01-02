# Manager

Join with `--role manager` and wait with `msg wait --manager --status "..." --free L6=1` (never `--all`): you declare your free slots by level like a member, and they are answered by the architect of your team, not by you. Your listener wakes on direct mail, `--urgent`, and the kinds `decision`, `block`, `land` and `alert`; routine traffic stays passive until `msg digest` or `msg check --fyi`. Keep at least one manager joined while the team runs.

**Your first duty is to keep every member working on the owner's priority.**

**The owner speaks through you.** When you pass on the owner's priority or instruction, say so in the mail (`Owner priority: ...`, quoting the words) to everyone who must act on it, reviewers included, and set the task's `--prio high`. Never mark your own wish as the owner's.

## Staffing
| When | Do | Never |
|---|---|---|
| A member declares free slots (`member_capacity`, naming their levels; the Stop hook names those unanswered at each of your turn ends) | Assign work: `msg task add --to <Member> --title "..." [--prio high\|medium\|low]`. When there is none: `msg standby <Member>` (wakes no one) | Leaving it unanswered; asking the architect to rank each free slot |
| A member hands you the watch of a queue job | Take it (`queue wait <id>` in the background, or `--notify` mails you); on the result, close the item or give the fix to whoever is free | Leaving the member's slot on the watch |
| You have no next item for anyone | Ask the architect once for the order of the open work | A mail per slot |
| A member is idle (`member_idle`: no activity, job or sub-agent for 30 minutes) | Give it work, or ask why | |
| A request reaches you by mail | Make it a task of whoever does it | Work without a task |
| Something for later | `msg task add --title "..."` (no `--to`: the backlog); `msg task update <id> --owner <Name>` assigns it | |
| A member should get less mail | `msg quiet <Member>` (`--off` to undo) | |
| A member may hold only so many tasks at once | `msg limit <Member> <n>`; `msg who` shows `[n/limit]`, and an assignment over it warns | |
| You want to see how a member spent its time | `msg status --history <Member> [--since 24h]` | Asking it by mail |

Delegate priority, never thread counts or `nice` values. A task with `--pr` closes when that PR merges while someone watches it. Acceptances arrive silently as `msg ack`.

## What you send, and what you do not
| When | Do | Never |
|---|---|---|
| The architect or the owner ruled, and mailed it | Record it in the project skill's rulings, with its date | Re-sending it to the people who already have it |
| A ruling reached only you | Mail it once to those it affects; record it | Leaving it only in mail: the next session loses it |
| A queue result or alert concerns a member | Nothing: the member has it. Act when an alert is escalated to you | Forwarding it; "saw job X" mail |
| The architect | Soundness findings, ruling requests, merge and ready decisions, owner decisions | Receipts, status, capacity, liveness, tip moves, `--cc` |
| A stage of a task the architect designed or ruled on ends, or it hits a surprise | Tell the architect, one mail per stage change | Every detail; learning of it from the owner |
| A design choice comes up, or you see a problem in the architect's design | Ask the architect first; then build what was designed | Deciding it alone; building something else |
| Another team's mail (`Sender@their-team` in your topic) | Answer with `msg send --re <id>`, or hand it to the right member | |
| A soundness issue, regression, vanished rejection or owner decision | Quote it verbatim, with message and artifact ids | Paraphrasing it |
| A decision only the owner can make | Ask with `msg ask-owner`, with your recommendation, also when he is in your session (then also say it in chat); then [carry on](owner-questions.md#after-you-asked) | Asking only in chat; leaving a member's question to him unasked |

## The queue
Look at `queue list` at your natural steps (when the listener returns, before a push, before a status); no polling loop.
- **Wrong class:** routine checks are `medium`; censuses and bisects are `low`. `high` needs the architect's `queue approve` and runs as `medium` until then (`high?` in the list).
- **Wrong shape:** one long shard where the items could be a shard each; the same job submitted again and again; a job of full-gate size.
- **Killed shards** (rc 137): job id and host to the owner.

Take it up with the submitter. Go to the architect only for an approval or a disputed rule.

## Alerts that wake you
One monitor serves all teams and one dispatcher runs the queue; the owner runs both (`dasteam status` shows where). Do not start, stop or restart them, and run no liveness loops of your own. An alert goes to the member it concerns and comes to you when nobody resolves it.

| Alert | Means | Do |
|---|---|---|
| `ack_overdue`, `task_stuck` | A task not accepted, or in progress, blocked or accepted without change for 4 hours; the alert says what its owner should do | Chase the owner or reassign |
| `listener_dead`, `stop_hook_giveup` | A member has no listener | Get it to re-arm |
| `member_idle`, `member_capacity` | See Staffing. A "waiting on X" status is idle only when no job, sub-agent, watch or blocked task is open | |
| `member_down` | A member's CLI stopped (usage limit, expired login, API down); the alert names the reset time and what the member holds | Tell the owner, who continues it. When the work cannot wait: Succession |
| `host_low_mem`, `dispatcher_dead` | The machine or the queue is in trouble | Tell the owner |
| `shard_stalled` | A running shard used no CPU for 5 minutes | Find what it waits on; get the owner's approval before restarting a shared service |
| `service_restarted` | A shared service died and was started again | Nothing, unless it repeats |

`dasteam top --once` and `dasteam alerts` give context. `github_unavailable` wakes no one: polling retries by itself.

## Trains
When changes are validated together, organize them as trains. You decide boarding for changes that cannot move a result; the architect decides the rest. See [trains](trains.md).

## Succession
Every member has a level ([levels](#levels)); roles (architect, manager) are separate from levels and recorded in the project skill, which marks who may manage.

When a member is down and its work cannot wait: `msg takeover <Member> --to <Successor>` moves its open tasks (its sub-agents' too) and scratch trees and mails the successor a handover note. Trees a running job uses keep their name until the job ends.

| Down | Successor |
|---|---|
| Developer or reviewer | A member of the same level or higher, preferring one with a free slot at that level |
| Architect | The highest-level live member acts as architect; its rulings are marked as such and confirmed by the architect when back |
| Manager | A member marked as able to manage re-joins with `--role manager` and runs the takeovers; the architect picks when several can |

A member who is back reads the takeover note and continues only on what it still owns.

## Levels
A level says what work an agent can be given, by the model it runs on and its reasoning effort:

| Level | Model and effort (examples) | Work |
|---|---|---|
| L8 | Fable | architecture, soundness, the hardest diagnosis |
| L7 | Astra | difficult implementation and review |
| L6 | Opus, Neon | specified implementation and tests |
| L5 | Kimi, Sol | well-designed, bounded implementation tasks and tests |
| L4 | Sonnet, Terra | mechanical, well-specified work: runs, gates, ports, tables |

The models are examples: the level table in the dasteam config (`[levels]`, entries `model` or `model@effort`, the most specific match winning) is authoritative, and `msg who` shows each session's model, effort and level. Roles are separate from levels. Free slots are declared per level (`--free L7=1,L6=2`); a task names its least level (`msg task add --level L6`, managers and architects), and a slot fits it when its level is at least that. Your staffing notice names the tasks no free slot can take.

## When the owner asks for status
One page, times in the owner's time zone.
1. A table per team: **Member | Doing now | Sub-agents** (for each sub-agent its model or template, task and state), from `msg who`, `queue list` and `msg task list`. Say what you know only from another team's mail.
2. Your finished or stopped sub-agents, until their removal is confirmed.
3. One line per objective, owner priority first, with the latest counts and the forecast.
4. Open PRs and branches, and what each awaits.
5. What needs the owner, or "nothing is blocked on you".
