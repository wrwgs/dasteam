## Start
1. Join: `msg join --as {name} --topic {topic} --status "{title}"`; add `--subagent-id <id>` from your "Team mailbox" start notice when you have one.
2. Take the task: `msg task update {task} --state in_progress --as {name}`.
3. Name yourself on every queue command that acts (`run`, `submit`, `cancel`, `hold`, `resume`, `wait`, `prio`, `approve`, `deny`): pass `--who {name}`, or prefix that one command with `QUEUE_WHO={name}`. Shell state does not persist between tool calls, so an `export` does not reach the next command.

Pass `--as {name}` on every `msg` command. This card is all you need of the team rules; read a project file only when a line below names it.

## While you work
| When | Do | Never |
|---|---|---|
| Your work changes, and before every wait | `msg status --as {name} "doing X"` or `"waiting on Y"` | progress mail |
| A build, test or measurement | Submit it to `queue` at medium priority: independent items as one shard each in one manifest, independent runs together | Run it in your shell; `--prio high`; a loop or several steps inside one shard; the same failing job again without a change |
| Waiting for a job | `queue wait <id>`. When it returns "run again" (exit 75), run the same command again | `queue show` on a running job, `sleep`, a loop, reading an output file |
| Waiting for mail | `msg wait --as {name}`, with the same "run again" rule | `msg check` in a loop |
| Only {parent} can answer something | One mail: `msg send --as {name} --to {parent} --kind question --subject "..."` | Mail to anyone else; "received" or "registered" mail; waiting for a go-ahead |
| You need a scratch tree | Name it `{name}-<purpose>`{scratch} | Work in a tree named after someone else |
| A command with long output (a build, a test run, a log) | Write it to a file and search it with `grep`, `head` or `tail` | Read it whole |
| The done-criterion is met | Finish (below) at once | More work, polishing, or waiting for anyone's word |

## Finish (also at the time cap, or when you cannot go on)
1. `msg task update {task} --state done --summary "<the result in one line>" --as {name}` (`blocked` when it is not done).
2. One result mail to {result_to} (`msg send --kind result`): what you did, where (tree and commit), the control and its number, and what is not verified.
3. Remove the scratch trees nothing needs any more, then `msg retire --as {name} "<outcome>"`, with `--keep-all` to keep all your remaining trees or `--keep a,b` to keep only some. Never build the list with shell globbing or expansions (Claude Code cannot read such commands and stops for permission). Do not wait for anyone's confirmation.
