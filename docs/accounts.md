# Provider accounts

Several logins of one CLI on a machine, and a managed member that moves between them without losing its conversation. For Claude Code and Codex, in containers only: on a native host the CLIs keep the user's own login.

An account is `<provider>/<label>`, such as `claude/work`. The label is the user's choice. DasTeam's store holds that name on the member and nothing else of the account: no email, id or token.

## Setting up

```toml
[accounts]
root = "/home/me/work/accounts"
```

`root` is a directory on a disk that all containers of the machine share, at the same path in each. It holds the logins, so it must not be in a repository, a backup or a folder other people read. Without it there are no accounts and nothing below applies.

```bash
dasteam accounts create claude/private   # makes the directory and prints the sign-in command
dasteam accounts list
dasteam managed restart NAME --account private
```

Signing in is the user's: `create` prints the CLI's own login command with the variable that points it at the account, and DasTeam never runs it.

**Codex hooks.** Codex trusts a hook by the path of its `hooks.json`, and an account's directory has a path of its own. So the user starts Codex once with the account's `CODEX_HOME` (the command is in the refusal) and approves the hooks with `/hooks`. Until then `restart --account` refuses, since a member without its Stop hook gets no mail.

## Commands

| Command | Effect |
|---|---|
| `dasteam accounts list` | Each account of the machine, whether it has a login, and which is this container's default |
| `dasteam accounts create ACCOUNT` | Make or repair its directory; print how to sign it in |
| `dasteam accounts adopt ACCOUNT [--force]` | Make the login of this container's home that account's ([Adopting a login](#adopting-a-login)) |
| `dasteam accounts check ACCOUNT [--cwd DIR]` | Whether a session can run on it here; `restart` and `add` ask this, over ssh for a member on an execution host |
| `dasteam managed add ... --account LABEL` | Start a member on an account |
| `dasteam managed restart NAME --account LABEL` | Move a member to an account of its host and resume its conversation; `none` is the host's own login. With `--host` too, both change |

`restart --account` is refused, with nothing stopped, unless the account is ready where the member runs. A later `start`, `restart`, `reset` or `restore` stays on the account. A member behind the LLM gateway (`--proxy`) has none. Sub-agents run in their parent's CLI and so on its account.

## The directories

The login is the account's own. Everything else the CLI keeps in its home (settings, skills, hooks, agents, transcripts) is a link to the one copy in the user's home, so accounts cannot drift apart and a conversation started on one is found by a session on another.

| | Claude Code | Codex |
|---|---|---|
| The CLI is pointed at | `<root>/claude/<label>` (`CLAUDE_CONFIG_DIR`) | `~/.dasteam-accounts/codex/<label>` (`CODEX_HOME`) |
| The login | `.credentials.json` there | `<root>/codex/<label>/auth.json`, linked from there |
| Also its own | `.claude.json`: the account's identity and the CLI's caches | the files of its shared server, the model list |

The difference comes from how each CLI renews a login. Claude Code writes a new `.credentials.json` in place of a link, which would leave the shared file with a spent token, so its login has to be a real file in the directory. Codex writes through the link. Its directory also holds the socket of its server, which belongs to one container.

- **A new Claude account** takes over the theme, the MCP servers and, for a member's working directory, the trust given in the home's `.claude.json`, so that its first session does not stop at a question.
- **Codex's `state_5.sqlite`** is linked, because Codex resumes a thread only through that database. SQLite follows the link and keeps the `-wal` and `-shm` files beside the real file. The database names the account that made each thread (ids, no token); it stays on the machine.
- **The path of a Codex thread** is recorded as the account directory it started in. `dasteam managed run` makes that directory again where it is missing; do not delete the directory of an account that has started threads.
- **A file where a link belongs** is left alone, since a session may have it open. `create` names it, and each start says in one line which files the account has of its own. A start is refused only when it is a transcript directory or the thread database.
- **A link to another place** is refused, not replaced: another container made it, whose home has another path. All containers that share a root need the same home path.

## Codex servers

Codex runs all sessions of one `CODEX_HOME` in one shared server, which holds the login. Each account has its own server in each container; `dasteam managed run` starts it.

A server keeps a thread open for 60 s after the last terminal on it is gone, then ends the thread's background commands and releases it. Until then another server shows the conversation read-only. A restart on another account therefore waits, and says so in the member's terminal: about a minute. After 3 minutes (a turn still in progress) it gives up; `dasteam managed start NAME` tries again.

## Adopting a login

`dasteam accounts adopt` turns the login a container already has into an account.

- **Codex:** the file moves and a link stays, so the home and its server go on as before.
- **Claude Code:** the login moves, since a link would be replaced and two files with one login sign each other out. The account becomes the default of this container: members without an account run on it. A `claude` started by hand needs the `CLAUDE_CONFIG_DIR` of the account. Claude sessions that are running lose their login when they next renew it, so the command refuses while there are any, unless `--force`. Restart `dasteam serve` and those members afterwards.
- **The same account in a second container:** adopting it there under the same label moves nothing and makes it that container's default. Under another label it is refused: one account has one label.

Signing the account in again with `create` needs none of this: it is a login of its own, and the home's stays.

## Limits and the Accounts card

Each container's bridge publishes which accounts the container has and reads the [limits](managed.md#account-limits) of every one that is signed in, every 5 minutes, also of those no member uses. An account has one reading for all machines: a bridge skips it while another's is under 5 minutes old. Two logins are the same account when a hash of the provider's own ids is the same; the store holds that hash, and no email, id or token. A login that does not tell its ids has a reading per container.

The dashboard's **Accounts** card is there while a container has an account, with a row for each:

| Column | Content |
|---|---|
| account | Its name. In red, the hosts where the same label is another account; in yellow, the other labels of the same account |
| limits | As on a member's card; all windows are the tooltip |
| logged in on | The containers that have it, which of them has it as the default, and what is wrong there: `signed out`, or why the limits could not be read |
| used by | The members on it, by team, with those that run on it by their container's default |

A member on an account shows the account's name in its terminal card's header, which opens the card, in place of the limits. The `account_limit` alert names the account, the members on it, and the accounts of that provider that have room.

- **Not shown:** that a login has expired. The CLIs do not say so without a request of their own; the limits then are not readable. While another machine reads the account, this one does not ask, and shows nothing wrong.
- **An execution host without a bridge** publishes no accounts. A member's account there is read over ssh, for that host, and the other accounts it has are not listed.
