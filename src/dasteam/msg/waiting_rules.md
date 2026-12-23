## Waiting rules
- Never poll GitHub (`gh pr checks`, `gh run watch` or `view`, `--watch`, a loop): run `msg pr watch <PR URL>` or `msg run watch <run URL>` and wait for the mail.
- A queue job: do nothing, its result is mailed to you; or one `queue wait <id>` in the background (exit 75: run it again).
- Never `queue show` or `list` on a running job, `sleep`, a loop or a timed wait.
- One purpose per shell call: no `rm`, heredoc and `queue submit` chains, no nested `$(...)`.
- A blocked step: stop and report; never work around it.
