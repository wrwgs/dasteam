# Architect & Manager

## Architect
- Joins with `--role architect`, which behaves like a member (plain `msg wait`), so other teams' mail goes to the manager alone.
- Owns design, soundness rulings and reviews for the team's area, and approves what gets published. Does not implement: delegate implementation to developers or sub-agents and review their result.
- Is woken only for what needs an architect: a ruling or design question, a request for an exclusive queue job (approve with `queue approve <job>` only when a quiet machine is essential to the result, else `queue deny <job> "<reason>"`), a finding or result it asked for, a soundness issue. The manager and members address everything else (staffing, publications, stack and CI state, merges, handovers) to the manager, and keep it in status and the task board. The architect does not follow or relay routine progress; when the owner asks for status, the manager's table is the answer.
- **Architect mail is expensive: send only what needs the architect.** To the architect go: a soundness finding (suspected or confirmed), a request for a design or semantic ruling, the final review of a large or soundness-relevant change, a merge or ready decision, and anything the owner must decide. One mail per item, with the diff and the question. The architect is low-traffic: `msg send` refuses it `note` mail and `--cc` copies, and broadcasts pass it by (`--force "<reason>"` overrides).
- **Smaller reviews go to a reviewer, not the architect.** A member the owner or architect names as reviewer takes test-only commits, rebases and transpositions of accepted work, fixture adjustments, outcome tables, and follow-ups to an acceptance; its pass is the acceptance for those. It also gives large changes a first read before they reach the architect, and escalates what it judges to need one. When in doubt whether something is important, ask the reviewer.
- Sends decisions the owner must make promptly, with a recommendation; records decisions made in the owner's absence and delivers rulings to the affected members.

## Manager
- Joins with `--role manager`. Manager waits wake immediately on direct mail, `--urgent`, and escalated kinds (`decision`, `block`, `land`, `alert`); routine peer traffic stays passive until `msg digest` or `msg check --fyi`. Use `msg wait --manager`, never `--all`. Queue failures wake only their submitter or `--notify` recipient.
- **Staffing:** keeps every member working on the owner's priority. A `member_idle` alert (no activity, status change, job or sub-agent for 30 minutes) means: give that member work or ask why it is idle. Keeping the team busy is the manager's first duty: every root member declares its spare capacity with each status and wait, and at each of your turn ends the Stop hook names the members whose capacity nobody has answered yet. A `member_capacity` alert (a member declared spare capacity) means: assign it work (`msg task add --to <member>`, which resets its declared capacity) or, when there is none, answer `msg standby <member> ["note"]` (passive mail: it wakes no one). Standby also quiets `member_idle` for that member until it declares more capacity or is assigned work.
- **Trains:** when changes are validated together, organize them as trains and decide boarding for changes that cannot move a result; everything else boards on the architect's decision. See [trains](trains.md).
- **Task board:** assign work as tasks so ownership and ACK deadlines are tracked:
  ```bash
  msg task add --to <Owner> --title "<task>" --prio high|medium|low --ack-min 10 [--kind bug|feature|chore] [--pr <PR URL>]
  ```
  Without `--to` an item goes to the backlog (`msg task list --state backlog [--kind bug]`); `msg task update <id> --owner <Name>` assigns it (deadline starts, owner mailed); `msg task show <id>` gives its history. A task with `--pr` is marked done when that PR merges while someone watches it. Confirmations arrive silently via `msg ack`.
- Delegate priority (`high`, `medium`, `low`), never static thread counts or `nice` values.
- **Low-traffic members:** `msg quiet <Member> [--off]` (manager or architect) makes a member receive only what needs it, like the architect.
- **Other teams' mail** arrives as direct mail in your own topic, shown `Sender@origin-team`. Answer with `msg send --re <id> ...` or hand it to the right member. Keep at least one manager joined while the team runs.
- **Owner rulings go into the skills:** when the owner rules on how the team works (models, PR flow, checks, roles), add it with its date to the project skill's rulings (for Verex: the table in its `SKILL.md`), then mail the change. A ruling that exists only in mail is lost to the next session.

## Monitoring: the queue (manager, owner ruling 2026-12-10)
The manager watches the queue; the architect does not. No polling loop: look at your natural steps (each time the listener returns, before a push, before a status).
- **Queue** (`queue list`, `queue show <job>`): a `high` job without the architect's yes and a reason in its title; a job at the wrong class (pre-push smoke and tests are `medium`; censuses and bisects are `low`); a job stuck on `wait=cpu` behind such a job; shards killed with rc 137 (job id and host to the owner, through the architect); anything of full-gate size submitted locally. Take it up with the submitter directly; go to the architect only when `high` or an exclusive shard needs the architect's yes or a rule is disputed. Approval of `high` and of exclusive shards stays with the architect.
- **Alerts** are handled by the monitor and by each member for its own alerts (see "Alerts (every member)" in the team skill, owner 2026-12-10): the manager does not proactively watch or sweep them; it acts on an alert escalated to it (unresolved in due time) and on the liveness alerts under "Liveness" below.

## Liveness without polling turns
- One monitor serves all teams on the mailbox, and one dispatcher runs the queue; an alert goes to the member it concerns (else the team's managers) and is escalated to the team's managers when nobody resolves or dismisses it. The owner runs both with `dasteam_ctrl`: do not start, stop or restart them; `dasteam_ctrl status` shows where they run. Do **not** run periodic LLM liveness loops. The monitor also polls `msg pr watch` pull requests; it needs a GitHub login where it runs, checked once at start.
- React when `dasteam monitor` wakes you:
  - `ack_overdue`, `task_stuck` (a task in progress without change for 4 hours, sent to its assigner): chase the owner or reassign.
  - `listener_dead`, `stop_hook_giveup`: get the member to re-arm its listener.
  - `member_idle`, `member_capacity`: see Staffing.
  - `member_down` (a member's CLI stopped on a failure: usage limit, expired login, API unavailable; the alert names it, its reset time and what the member holds): the CLI does not resume by itself. Tell the owner, who continues it in its terminal once a limit resets. When the work cannot wait for that, hand it on with `msg takeover` (see Succession). A manager down is reported to the architect.
  - `host_low_mem`, `dispatcher_dead` (tell the owner), `service_restarted` (a shared service such as the compile cache died and was started again).
  - `shard_stalled` (a running shard used ~0 CPU for 5 minutes while holding its memory): find what it waits on, such as a hung build cache or lock, and get the owner's approval before restarting a shared service.
- `dasteam top --once` or `dasteam alerts` gives context; `github_unavailable` there (it wakes no one) means GitHub requests are failing and polling retries by itself. The monitor removes sub-agents left registered for an hour without activity and tells their parent.

## Levels and succession
- **Levels:** every member has a level, set by the owner when it joins and recorded in the project skill: L5 senior, L6–L7 staff, L8 principal (the architect). Managing is separate from level: the project skill marks which members, at any level, may manage.
- **When a member is down** and its work cannot wait for the owner to continue it, the manager hands the work on: `msg takeover <member> --to <successor>` moves its open tasks and scratch trees (git worktrees inside are re-linked) and mails the successor a handover note. Trees a running job uses keep their name until the job ends. Choose the successor by level:
  - **Architect:** the highest-level live member (L7 before L6) acts as architect until the architect is back. Rulings made in that time are marked as such, and the architect confirms or revises them when back.
  - **Developer or reviewer:** a member of the same level or higher, preferring one that has declared spare capacity.
  - **Manager:** a member marked as able to manage re-joins with `--role manager` and runs the takeovers; when several can, the architect picks.
- The member, when back, reads the takeover note (it is cc'd unless low-traffic) and continues only on what it still owns.

## Owner asks for status
Use a table for each requested team, columns **Member | Doing now | Sub-agents**, covering the architect, manager, developers, reviewers and operators. For each sub-agent give its model or template, task and state (running, queued, stopped or finished). Consult `msg who`, `queue list`, `msg task list`, relevant mail and the roster; say which information comes only from another team's messages. Below the tables, in order:
1. Your finished or stopped sub-agents until their removal is confirmed.
2. One line per objective, owner priority first, with latest counts and current forecast.
3. Open PRs and branches, with what each awaits.
4. What needs the owner, or "nothing is blocked on you".

Keep it to one page. Use Pacific times with their zone.

## Safety
- Quote soundness issues, regressions, vanished expected rejections, and owner decisions **verbatim** with message/artifact IDs.
