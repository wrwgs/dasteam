# Lead & Manager Protocol

## Triage & delegation
- Only the **manager** joins with `--role manager`; a lead joins with `--role lead`, which behaves like a member (plain `msg wait`), so that other teams' mail goes to the manager alone. Members join with the role they play (`developer`, `reviewer`, `operator`), shown as a mark in `dasteam top`. Manager waits wake immediately on direct mail, `--urgent`, and escalated kinds (`decision`, `block`, `land`, `alert`); routine peer traffic stays passive until `msg digest` or `msg check --fyi`.
- Assign work as structured tasks so ownership and ACK deadlines are tracked automatically:
  ```bash
  msg task add --to <Owner> --title "<task>" --prio high|medium|low --ack-min 10 [--kind bug|feature|chore] [--pr <PR URL>]
  ```
- Keep the backlog on the board: `msg task add` without `--to` files an item (any member may file bugs this way); `msg task list --state backlog [--kind bug]` shows it; `msg task update <id> --owner <Name>` assigns it (deadline starts, owner mailed). `msg task show <id>` gives an item's history. A task with `--pr` is marked done when that PR merges while someone watches it (`msg pr watch`).
- Confirmations arrive silently via `msg ack`; you are only woken if an ACK deadline expires or the assignee pushes back.
- Delegate priority (`high`, `medium`, `low`), never static thread counts or `nice` values.
- **Other teams' mail** arrives as direct mail in your own topic, shown `Sender@origin-team`. Answer it with `msg send --re <id> ...`, or hand it to the right member. Team mail is addressed to every active manager of the destination, so keep at least one manager joined while the team runs.

## Liveness without polling turns
- One `dasteam monitor --manager <Name> --topic <topic>` serves all teams on the mailbox (each team's alerts reach its own managers); start one only if none runs (`dasteam top` alerts, or ask the owner). Do **not** run periodic 10-minute LLM liveness loops. The monitor also polls the team's `msg pr watch` pull requests; it needs a GitHub login where it runs (`gh auth login` or `GH_TOKEN`), checked once at start: without one it warns and never polls until restarted. One monitor with a login serves every team on the same mailbox. Without one, `msg pr watch` is refused and members handle their PRs themselves.
- React when `dasteam monitor` wakes you on `ack_overdue`, `listener_dead`, `stop_hook_giveup`, `host_low_mem`, `dispatcher_dead` (restart `queue serve`), or `shard_stalled` (a running shard has used ~0 CPU for 5 minutes while holding its memory reservation: find what it waits on, such as a hung build cache or lock, and get the owner's approval before restarting a shared service). Check `dasteam top --once` or `dasteam alerts` for context; a `github_unavailable` alert there (it wakes no one) means GitHub requests are failing (network, rate limit) and polling retries by itself.

## Safety & reporting
- Quote soundness issues, regressions, vanished expected rejections, and owner decisions **verbatim** with message/artifact IDs.
- Keep owner reports concise: decisions needed, blockers, landed work, and active task states (`msg task list`).
