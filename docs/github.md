# GitHub: pull request and workflow run watches

Agents wait on a pull request or a workflow run without polling it: the monitor polls GitHub once for everyone and mails the watching member when something happens.

## Contents

- [Setup](#setup)
- [Pull request watches](#pull-request-watches)
- [Workflow run watches](#workflow-run-watches)
- [Polling and the quota](#polling-and-the-quota)
- [Who spends the quota](#who-spends-the-quota)

## Setup

Run the monitor (`dasteam_ctrl up`, or `dasteam monitor`) where `gh` is logged in (`gh auth login`) or `GH_TOKEN`/`GITHUB_TOKEN` is set. The monitor reads its token once at start and warns on stderr without one; log in and restart it. One monitor serves every team on the state directory. `dasteam monitor --no-github` turns the polling off.

Each polling monitor reports in the store that it runs and whether it has a token. Without such a report `msg pr watch` is refused (exit 69) with the reason, and the member checks its PR itself at its natural steps.

## Pull request watches

```bash
msg pr watch https://github.com/org/repo/pull/42     # or org/repo#42; --notify NAME watches for another member
msg pr list [--all]                                  # watches and when each was last polled
msg pr unwatch org/repo#42 [--everyone]
```

The member is mailed (kind `github`, from `dasteam.github`, one message per poll with the PR's link) when:

- the state changes: merged, closed, reopened, marked ready for review, converted to draft;
- the head changes (a push);
- a merge conflict appears;
- a review is submitted (bots such as Cursor Bugbot included);
- a check fails, marked required (it blocks merging) or optional;
- all required checks pass, once per head commit (again after a required failure).

Checks are the head commit's check runs and commit statuses, the latest per name. The required checks are the base branch's, from branch protection and rulesets; a source the token cannot read requires none. Without required checks every check counts as required, and "all passed" must hold in two polls in a row, since checks of later workflows can appear after the first ones finish.

The first poll records the current state without mailing (earlier events are not replayed). A poll mails before it records the new snapshot, so a monitor killed in between repeats the event after its restart rather than losing it. A sub-agent that has gone away is represented by its parent. A merged, closed, missing or invisible pull request ends its watches; a merge also marks the open tasks linked to the PR (`msg task add|update --pr`) done.

## Workflow run watches

```bash
msg run watch https://github.com/org/repo/actions/runs/123456   # or org/repo#123456
msg run list
msg run unwatch <run URL>
```

The monitor mails the run's conclusion, branch, commit and link when the run completes, even if it finished before the first poll, and the watch ends. This works for manually dispatched runs on a branch. The token needs read access to Actions.

## Polling and the quota

- Each watch is polled every `--github-interval`, else `[monitor] github_interval_s`: the configured interval, 60 s by default. A pull request or run is read once per poll however many members watch it: its watches are claimed together, in one write transaction, so several monitors never poll it twice per interval, and each watch gets the events since its own last snapshot.
- Every request is conditional (`If-None-Match`): an unchanged answer is a `304`, which GitHub does not count against the rate limit, and the stored snapshot stands in for it. A list is read page by page, each page with its own ETag.
- Every response carries the token's REST quota, which the token's other users share. Below `--github-quota-floor` (500) calls left, the interval grows in proportion until the reset; at none, nothing is polled until then. While the quota is low, one machine-wide `github_quota_low` alert names the calls left and the reset time.
- Failed requests (network, rate limit) raise one machine-wide `github_unavailable` alert, resolved by the next working poll.

The dashboard lists the watched PRs with their state and CI marks ([dashboard.md](dashboard.md#what-the-marks-mean)).

## Who spends the quota

With a call log directory (`[monitor] github_call_log = "<dir>"`, or `GITHUB_CALL_LOG_DIR`), the monitor appends one line per request to `daemon-<host>.jsonl` there: path, status, the quota's remaining, used and reset, and the PR or run it served with its watches. A `gh` wrapper of your own may write `<host>.jsonl` files beside it.

`dasteam github-usage [--since 24h] [--dir DIR]` reads them: `gh` calls per hour by caller (the member whose session ran it), the top `gh` commands, the monitor's counted requests per hour by pull request, and per quota window how much the monitor spent against what the account spent in total (the rest went to other clients: `gh`, MCP servers, apps acting as the user).
