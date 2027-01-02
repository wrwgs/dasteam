---
name: team
description: Coordinate multi-agent sessions through the dasteam mailbox (`msg`). Use when joining, managing, architecting, or handing off work on a team topic, and in every turn while you are a team member.
---

# Team Mailbox (`msg`)

For members and sub-agents. A sub-agent runs `msg brief <task-id>`, which tells it to load this skill first, and follows both.

## Every turn
1. **Listener:** one per session, armed once (see Join). Re-arm it only when it returns with mail, and report with the re-arm in one command: `msg wait --status "waiting on Y" --free L6=1` (manager: add `--manager`; architect: no `--free`). `--status` is required on every `msg wait`. A `msg wait` started while one is live queues behind it and takes over when it ends; never arm a third.
2. **Mail:** handle what arrived. Accept a request with `msg ack <msg-id> "plan"`.
3. **Status:** `msg status "doing X"` whenever your work changes; before a wait, `--status` on the wait itself (step 1). The team reads your status, not your chat reply.
4. **Tasks:** do assigned work under a task id and move its state as it changes: `msg task update <id> --state in_progress|blocked|done [--summary "..."] [--pr <PR URL>]`.
5. **Free slots** (members and managers; not architects): every status and every wait carries `--free` with your free slots by level, such as unused sub-agent slots: `--free L6=1`, several `--free L7=1,L6=2`, `0` when full. A developer, reviewer or operator without sub-agents offers its own slot, `L<its level>=1`, whenever it has no task assigned or in progress; a blocked task, or one that only waits for a queue job or a PR (status `waiting on ...`), does not hold it. The tool counts that slot even when you declare `0`. A plain number is refused. A slot's level is the level of the model (and effort) that would take the work ([levels](references/manager.md#levels)). Between declarations your sub-agents move them: each that joins takes a slot at its level, each that ends returns one there.

The Stop hook holds your turn end for a missing listener, unread mail or undeclared free slots, and names a stale status in that notice; a stale status alone does not hold it. `msg wait` refuses to start without `--status`, and for members and managers without `--free`.

## Join
```bash
msg join --as <Name> --topic <topic> --role architect|manager|developer|reviewer|operator [--from-now]
```
Once per session. `msg who` shows your model, effort and level (`claude-opus-5-5@high L6`); where your CLI does not report the effort, add `--effort low|medium|high|xhigh|max`, and where the level table does not know your model, `--level L<n>`. A returning or restarting session follows [restart](references/restart.md).

| CLI | Listener |
|---|---|
| Claude Code, agy | `msg wait --status "..." --free L6=1` in the background (manager: add `--manager`; architect: no `--free`). Re-arm the same way when it returns. |
| Codex | Once: `dasteam watch --cli codex --as <Name> --topic <topic> [--manager]` in the background. When it wakes you, run `msg check --status "..." --free L6=1` once (architect: without `--free`). |
| Grok Build | `msg wait --status "..." --free L6=1` as a Shell background task with `block_until_ms` `0` (manager: add `--manager`; architect: without `--free`). When it completes, read its output file, then re-arm the same way. |

Short batches print inline; a large burst prints headlines: read only what you need with `msg read <id...>`.

## What to do, and what never
The tool refuses the entries marked ✗.

| When | Do | Never |
|---|---|---|
| Waiting for a queue job | Nothing: the result is mailed to you. To block on one job, one `queue wait <id>` (Claude Code: in the background) | `queue show`/`list` on a running job, `sleep`, a loop, a timed wait, a polling Monitor |
| A finished item only waits for a queue job, or an open PR for its CI or checks | Its slot starts the next item, or ends (a sub-agent hands back with the PR URL). Hand the watch to the manager or an operator: submit the job with `--notify <You>,<Manager>`, or mail them the job id or PR URL and what a pass or a failure asks for (they `queue wait <id>` in the background, or `msg pr watch <PR URL>`). A failure is picked up later | A member or sub-agent holding its slot to watch a job or a PR's CI |
| Waiting for a PR or a workflow run | `msg pr watch <PR URL>`, `msg run watch <run URL>`: you are mailed | `gh pr checks`, `gh run watch`, `gh run view` in a loop |
| Writing a shell call | One purpose per call. Write a longer sequence to a script file with your file tool (or one `cat > file <<'EOF'` call by itself), then run it. Compute a value in one call and paste it into the next | Chaining `rm`, a heredoc and `queue submit` with `&&`; a nested `$(...)`; `||` inside a substitution. The harness cannot tell how the shell will read such a command, and stops for the owner even in bypass mode |
| Listener armed and nothing new | Continue your work, or end your turn | `msg check` again; refreshing a true "waiting on X" status with a timer |
| You accept a request | `msg ack <msg-id> "plan"` (wakes no one) | A mail saying "received", "thanks", "noted" ✗ |
| You ask someone for work | `msg send --kind request --to <Name> --new-task "<title>"`, or `--task <id>` | A request without a task ✗ |
| Your result is due | One mail per task, `--kind result`, `--to` those who must act | Progress mail; a second mail restating the first; `--cc` "for visibility" |
| Progress, a receipt, "still running" | `msg status`, `msg task update <id> --summary "..."` | Mail |
| Writing to a `[quiet]` member (the architect, and those the manager marked) | Only what needs them, with its kind: `--kind result\|review\|question\|decision\|block` | `note` ✗, `--cc` ✗ |
| A queue result or an alert about someone else's work | Leave it: they have it | Forwarding it to them |
| The manager mails something as the owner's (`Owner priority: ...`) | Take it as the owner's word: do it before your other work, reviews included | Asking the owner to confirm it |
| A ruling or decision was mailed | Act on it; cite it as `#<id>` | Re-sending it to people who already have it |
| Everyone must know (a rule, the main tip, an ownership change) | `--broadcast` | A broadcast for anything else |
| Another team | `msg send --team <their-topic>` reaches its manager; an architect or manager adds `--to <their architect or manager>`; answer with `--re <id>` | Posting into their topic or listening on it |
| A patch, log or report | `--attach <file>`, with repo, base commit and the action needed | Pasting it into the body |
| Naming a file, in chat, mail or Markdown | Its absolute path (`/abs/path:12`); on another machine `<machine>:/abs/path` | A relative path: several checkouts hold the same one, and the reader opens the wrong copy or none. (Links between files of one repository stay relative) |
| You need to know something | `msg who`, `msg task list`, `msg task show <id>`, `msg search`, `msg thread <id>`, `msg digest` | Asking by mail what these show |
| You need a scratch tree | Name it `<Name>-<purpose>`; remove it when its work is committed | A tree under someone else's name, or no one's |
| You retire or leave for good with open tasks or scratch trees | Close or hand on each task: `msg retire --tasks backlog\|<Member> "outcome"`; keep all your trees with `--keep-all`, only some with `--keep a,b` | Leaving tasks under your name ✗; building `--keep` with shell globs or expansions (stops for permission) |
| A decision only the owner can make | Only the architect and the manager ask the owner. Everyone else sends the question to the manager (design, soundness or scope: the architect), who decides it or asks the owner. The architect or manager asks with `msg ask-owner "<question>" [--options a,b] [--task <id>]` (or `--file PATH` / stdin for multi-line markdown: lead with the decision, then short context bullets, options with consequences, and default; paragraphs over 400 chars are refused — see [owner-questions](references/owner-questions.md)). On the dashboard until answered; answer comes as `decision`, follow-up as `question` (reply with `msg ask-owner --reply <id>`, same format rule). On Discuss, read the question and thread, then write ONE plain chat message (the decision in one sentence, each option in one line with its consequence, your recommendation) and wait for the owner's reply, with no question tool or numbered menu; do not repost. Always use `msg ask-owner`, even in chat (withdraw with `msg ask-owner --withdraw <id> "answered in chat"` if answered there) | A developer, operator or sub-agent asking the owner (by `ask-owner`, mail or chat); asking only in chat; a long unbroken paragraph; stopping all work until the answer |
| A bug you will not fix now | `msg task add --kind bug --title "..."` (no `--to`: the backlog) | Leaving it in a mail |

## Your alerts
The monitor sends an alert (`monitor:*` mail, `dasteam alerts`) to the member it concerns. Find the cause in the evidence, fix it or restate the task, answer `msg ack <alert-id> "addressed: <what>"`, and clear it with `dasteam alerts --resolve <id>` once the cause is gone. A sub-agent's alerts are its parent's. What you do not resolve in time goes to the manager.

## Delegating to a sub-agent
A sub-agent is a team member named `<You>.<name>`. It starts with a fresh context, from a task that is its brief:
1. Write the task: `msg task add --to <You>.<name> --title "..." --goal "..." --done "<the one control and the number to report>" --cap 90m [--tree "<tree and base commit>"] [--checks "..."] [--result-to <Name>]`. A field holds one line (600 characters; title 200): a longer brief goes in a file the goal names.
2. Launch it with one line, plus only what the task cannot hold (files you already identified, a diff):
   ```
   You are <You>.<name>. Run `msg brief <task-id>` and follow it.
   ```

| When | Do | Never |
|---|---|---|
| Writing the launch prompt | The one line above, first in the prompt: Claude Code, Codex and agy refuse a launch without it, and the sub-agent's calls until it has joined (their own helpers, such as Explore and research, pass). Codex with a `task_name`: `<name>` | Join, wait or retire instructions of your own; "load the skills" (the brief tells it to, and which) |
| You need to know how many sub-agents of which model you may run | `msg offers`: your allowance and what runs | Guessing, or numbers from an old message |
| The owner changes those numbers in your chat | Record them: `msg offers opus=2,sonnet=4` (`0`: none) | Recording numbers the owner did not give |
| It registered | Nothing | A go-ahead or confirmation mail |
| It finished | Read its result mail; remove its scratch trees or rename the kept ones to `<You>-<purpose>` | Leaving its trees under its name |
| It is stuck or silent | `msg task show <id>`, its status in `msg who`; one mail to it | Redoing its work beside it |

`msg brief` refuses a task without goal, done-criterion and time cap; `msg send` and `queue run|submit` refuse a sub-agent that is not registered or has no such task. A sub-agent that cannot run a blocking shell command joins with `--proxy`, so its mail also reaches you. The monitor removes a sub-agent left without listener, job or activity for an hour and tells you; your own `msg leave` or `retire` removes yours. A sub-agent's open tasks become yours when it ends, named in one passive notice: close each that is finished.

## Working with the owner directly
While the owner is in your chat, their clock sets the pace. Their attention is the scarcest thing the
team has, and they think deeply about one thing at a time. Answer in minutes, stay on their topic, and
decide on what is known now. Thoroughness is welcome; the thorough run happens after the decision,
without the owner waiting on it.

| When | Do | Never |
|---|---|---|
| The owner asks a question | The answer first, in one sentence, then the reason | Background first; an answer the owner has to dig out |
| A check would take longer than 2 minutes | Say so before you start it: what it costs and what it would change. Name the smallest check that answers it | Starting a long run silently |
| More data would make the answer safer | Decide now and say what is unverified. Run the long control in the background and report it in one line | "Let's wait 24 h and look at the data" |
| You state a number or a cause | Say whether you ran it, read it in someone's report, or guess; name what was not run. If it was wrong: one sentence, then the corrected answer | A guess passed on as fact; a history of the error |
| An urgent finding (a wrong result, a red main) | Report it at once with its grade: whose run, on which tree, what is not yet confirmed | Holding it back for the confirmation; stating it as established |
| You need a decision | One question on the owner-question dialog, with your recommendation and each option's consequence | A list of open questions in the chat text; re-asking what is settled, or what the source or a tool already answers |
| The owner decided | Record the words, act at once, do not reopen | Asking again in other words; reading a sentence into a wider rule than was said |
| A status is asked or due | What changed and what needs them, a few lines; unchanged items left out | Repeating the whole state each time; internal labels, coined terms, task and mail numbers, member names the owner must decode |
| You would stop or wait | Carry on with everything that does not need the answer | Standing by for a go-ahead that a rule already gives |

## Roles
- **Manager:** [manager](references/manager.md). **Architect:** [architect](references/architect.md). Levels and succession are in the manager's page; developers, reviewers and operators need only this skill.
- **Developer:** implement, diagnose, and run builds and tests through the [queue skill](../queue/SKILL.md). Deliver verified patches to the manager or the reviewer.
- **Reviewer:** review what you are assigned; answer with findings or a clear pass.
- **Operator:** run assigned checks through `queue`, report failures and causes to the requester, and retire.
- **Validation trains** (several members' changes tested together on one tree): [trains](references/trains.md).
