# Lead & Manager Protocol

## Triage & delegation
- Only the **manager** joins with `--role manager`; a lead joins as a plain member (`msg join` without `--role`) and uses a plain `msg wait`, so that other teams' mail goes to the manager alone. Manager waits wake immediately on direct mail, `--urgent`, and escalated kinds (`decision`, `block`, `land`, `alert`); routine peer traffic stays passive until `msg digest` or `msg check --fyi`.
- Assign work as structured tasks so ownership and ACK deadlines are tracked automatically:
  ```bash
  msg task add --to <Owner> --title "<task>" --prio high|medium|low --ack-min 10
  ```
- Confirmations arrive silently via `msg ack`; you are only woken if an ACK deadline expires or the assignee pushes back.
- Delegate priority (`high`, `medium`, `low`), never static thread counts or `nice` values.
- **Other teams' mail** arrives as direct mail in your own topic, shown `Sender@origin-team`. Answer it with `msg send --re <id> ...`, or hand it to the right member. Team mail is addressed to every active manager of the destination, so keep at least one manager joined while the team runs.

## Liveness without polling turns
- Run `dasteam monitor --manager <Name> --topic <topic>` as a background OS process. Do **not** run periodic 10-minute LLM liveness loops.
- React when `dasteam monitor` wakes you on `ack_overdue`, `listener_dead`, `stop_hook_giveup`, `host_low_mem`, or `dispatcher_dead` (restart `queue serve`). Check `dasteam top --once` or `dasteam alerts` for context.

## Safety & reporting
- Quote soundness issues, regressions, vanished expected rejections, and owner decisions **verbatim** with message/artifact IDs.
- Keep owner reports concise: decisions needed, blockers, landed work, and active task states (`msg task list`).
