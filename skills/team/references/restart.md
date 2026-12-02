# Session Restart & Handover

## Before restarting or retiring
1. Update open tasks (`msg task update <id> --state in_progress|blocked|done --summary "..."`).
2. Send one concise handover note (`msg send --to <Lead> --kind handover --status "restarting"`) listing unlanded commits/patches and next steps.
3. Run `msg leave` (or `msg retire "outcome"` if permanently done).

## Resuming in a fresh session
1. Re-join with your existing name and `--from-now` if caught up:
   ```bash
   msg join --as <Name> --topic <topic>
   ```
2. Pull context in 1–2 compact queries instead of scanning old files:
   ```bash
   msg task list --owner <Name>
   msg digest --since 4h
   ```
3. Arm your listener (`msg wait` or `dasteam watch --cli codex`) and check unread mail (`msg check`) before taking new work.
