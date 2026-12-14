# Session Restart & Handover

## Before restarting, retiring or terminating (sub-agents too)
1. Update open tasks (`msg task update <id> --state in_progress|blocked|done --summary "..."`).
2. Stop the background servers you started. Remove your scratch trees that nobody needs. Preserve uncommitted or unlanded work, evidence someone needs, and paths used by queued or running jobs.
3. If the same persona will resume, keep its paths and run `msg leave`. If responsibility passes to a different agent, name the successor for each kept tree. Transfer ownership by renaming the directory under the scratch root to `<Successor>-<purpose>` (for example, `Hector-fix` becomes `Priam-fix`). For a linked Git worktree use `git worktree move <old-path> <new-path>`. For an ordinary directory use `mv` to an unused destination. Update references to the old path. Leave a path in place while a queued job, running job, or other process needs it; the successor takes care of the move once it is free.
4. Send one handover note to the manager and the successor listing each kept tree's owner, current path, unlanded work, and next action. If a successor has yet to be chosen, the manager assigns one and tracks the transfer.
5. When permanently done, run `msg retire "outcome"`. To keep all your remaining trees: `msg retire --keep-all "outcome"`; name trees with `--keep a,b` only to keep some. Never build the list with shell globbing or expansions (Claude Code cannot read such commands and stops for permission). Either records the kept trees in the outcome; ownership still follows the directory name. Retiring is refused while you own open tasks (your sub-agents' included): close or hand on each, or hand them all on with `--tasks backlog` or `--tasks <Member>` (mailed the list).

## Taking over from another agent

Check the paths in the handover. Adopt any tree handed to you that still carries the old name as soon as its users release it. A parent does the same for a finished sub-agent's kept trees. The monitor clears the orphan alert once all the reported trees have been adopted or removed.

## Resuming in a fresh session
1. Re-read the team skill and your project skill: rules change, and the skills hold the current ones. Then re-join with your existing name and role (`--from-now` if caught up):
   ```bash
   msg join --as <Name> --topic <topic> --role <role>
   ```
   Joining with the same name transfers the mailbox to this session and removes the previous active registration and its listeners. Pending mail, tasks, and sub-agents follow the name.
2. Pull context in 1–2 compact queries instead of scanning old files:
   ```bash
   msg task list --owner <Name>
   msg digest --since 4h
   ```
3. Arm your listener (`msg wait --status "..." [--free L6=1]` or `dasteam watch --cli codex`) and check unread mail (`msg check`) before taking new work.
