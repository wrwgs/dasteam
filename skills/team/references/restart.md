# Session Restart & Handover

## Before restarting, retiring or terminating (sub-agents too)
1. Update open tasks (`msg task update <id> --state in_progress|blocked|done --summary "..."`).
2. Send one concise handover note (`msg send --to <Manager> --kind handover --status "restarting"`) listing unlanded commits/patches and next steps.
3. Stop the background servers you started (language servers and the like); a server can keep memory and a tree in use.
4. Remove the scratch trees (worktrees, build or scratch directories) you created and no longer need. Every scratch tree's directory name starts with its owner's name (a sub-agent's `<Parent>.<name>`), so you find yours by name. Keep a tree with uncommitted or unlanded work and one a running queue job uses, and name each kept tree in the handover note (when retiring, also `msg retire --keep <tree>,...`: retiring refuses while you own trees you neither removed nor kept). Never remove another agent's tree; a finished sub-agent's trees are its parent's.
5. Run `msg leave` (or `msg retire "outcome"` if permanently done).

## Resuming in a fresh session
1. Re-read the team skill and your project skill: rules change, and the skills hold the current ones. Then re-join with your existing name and role (`--from-now` if caught up):
   ```bash
   msg join --as <Name> --topic <topic> --role <role>
   ```
2. Pull context in 1–2 compact queries instead of scanning old files:
   ```bash
   msg task list --owner <Name>
   msg digest --since 4h
   ```
3. Arm your listener (`msg wait` or `dasteam watch --cli codex`) and check unread mail (`msg check`) before taking new work.
