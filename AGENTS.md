# AGENTS.md

Guidance for coding agents working in `dasteam`. See [DESIGN.md](DESIGN.md) for the full architecture and [README.md](README.md) for user-facing usage.

## Installing DasTeam for a user
When the user asks to install or set up DasTeam, follow [docs/install.md](docs/install.md), in its order: probe the
machine (read-only), show the options that fit it, ask which one, install, verify, and show the dashboard's link.
- Ask before you change the user's home configuration, use `sudo`, install a package or open a port beyond localhost.
- Never print secrets, sign a CLI in, enter a password, or work around Codex's hook trust: those are the user's.

## Operating a live installation
For agents that run an installation teams are using.
- **Deploy checkout:** do not edit, commit, switch or fetch in the checkout the installation runs from. Do your own work in a worktree. Never test against the live database.
- **Secrets:** print variable names only. Never print or store tokens, account emails or ids.
- **Sessions:** no managed-session tests on a host with a live team, no test input into a live session, and a member is never restarted from its own session.
- **Deploys:** before a deploy that refreshes the dashboard or drops CLIs to a terminal, ask the owner (`msg ask-owner`) and wait for the answer: unsent edits are lost. Relaxed while the owner says they are away.
- **Claims:** a claim of a result comes with what was not verified.

The rest of this file is for developing DasTeam itself.

## Live-Linked Caution
This is about a checkout that running teams use; a fresh clone is not one until it is installed from.
Active containers symlink `~/.local/bin/{dasteam,msg,queue}`, CLI skills, and Stop hooks **directly to this checkout**. Edits to `src/dasteam/`, `bin/`, or `skills/` take effect immediately across running sessions. Never test against the live `$DASTEAM_HOME` database — always use a temporary directory (`--home` or `tempfile.TemporaryDirectory()`).

## Repository Map
- `bin/` — portable live-checkout launchers (`dasteam`, `msg`, `queue`, and
  `dasteam-archive-send`), the retired `dasteam_ctrl` command's migration notice, and the
  privileged Linux helper `dasteam-cgroup-setup`.
- `src/dasteam/store/` — SQLite WAL + FTS5 `LocalStore` (`db.py`), HTTP/UDS `RemoteStore` (`client.py`), `ArtifactStore` (`artifacts.py`).
- `src/dasteam/platform/` — macOS + Linux + container-aware `metrics.py`, cgroup v2 / POSIX `containment.py`, and `statfs`-based `fstype.py`.
- `src/dasteam/msg/` — mailbox service (`wait_for_mail` in-process heartbeats, burst coalescing, cold-context deferral) & CLI.
- `src/dasteam/queue/` — `queue.toml` (`graph.py`), Job Manifest (`manifest.py`), pure 4-stage `scheduler.py`, two-phase `runner.py`, `dispatcher.py`, the run-spec rewrite into a checkout (`rewrite.py`), & CLI.
- `src/dasteam/daemon/` — optional HTTP+SSE bridge (`server.py`), non-LLM SLA/memory `monitor.py`, zero-token Codex `watch.py`.
- `src/dasteam/adapters/` — Claude Code, Codex (RFC 6455 WS over Unix socket), and `agy` session detection, Stop hook (`stop_hook.py`), and `install.py`.
- `src/dasteam/tui/` — `dasteam top`: `snapshot.py` gathers the data once; `top.py` renders it for the terminal, `web.py` + `web_page.html` serve it as a live page (`--http`).
- `src/dasteam/fans/` — the optional Linux fan service: `fand.py` (one stdlib-only file with no dasteam import; root runs an installed copy), `install.py`, `client.py` (the socket client and the worker's link), and the `dasteam fans` CLI. Tests use a fake hwmon tree, never the real one.
- `src/dasteam/accounts.py` — provider accounts of a machine's containers (`docs/accounts.md`): their directories, and the `dasteam accounts` CLI.
- `src/dasteam/managed/` — managed tmux sessions, the bridge, and team orchestration.
- `src/dasteam/scratch/` — scratch storage, usage accounting, and cleanup.
- `src/dasteam/train/` — optional PyTorch predictor training and evaluation.
- `src/dasteam/workspace/` — self-contained workspaces on one machine (`create.py`) and in a container (`docker.py`, with the image in `docker/`); launched by `scripts/create-workspace` and `scripts/create-docker-workspace`; `restart.py` is `scripts/restart-store-container`.
- `scripts/` and `tests/` — the workspace launchers, development tools and the sharded unittest suite.
- `skills/{team,queue}/` — lean generic agent skills (`SKILL.md` + on-demand `references/`).

## Design Invariants (Do Not Break)
1. **Zero mandatory third-party deps:** Python 3.11+ stdlib only (`sqlite3` with FTS5, `tomllib`, `http.server`, `ctypes`, etc.). `psutil` is strictly optional with stdlib/OS fallbacks.
2. **Cross-platform & container-independent:** Support macOS and Linux, native and containerized. Never introduce GNU-only shell tools or unguarded `/proc` calls; isolate OS logic in `src/dasteam/platform/`. Remember `ru_maxrss` is bytes on macOS vs. KiB on Linux, and macOS SIP restricts reading other processes' `environ()`.
3. **Project-agnostic core & docs:** Never hardcode project-specific repo paths, tool names, or queue names into `src/dasteam/`, `skills/`, `README.md`, or `DESIGN.md`. Project workflows belong in each project's `queue.toml`.
4. **Store & RPC contract:** Keep `assert_sqlite_safe_fs` guarding SQLite WAL off virtiofs/NFS. Every public `LocalStore` method must accept and return plain JSON-serializable values (and match `ALLOWED_RPC_METHODS` in `daemon/server.py` when exposed) so `RemoteStore` remains a drop-in proxy. Preserve dual O(1) cursors (`last_seq`, `last_fyi_seq`) and FTS5 sync triggers.
5. **Token & cold-cache efficiency:** Never reintroduce periodic idle LLM wake timeouts or LLM polling loops. Keep CLI outputs compact by default, strict 1-line usage errors (`EX_USAGE = 64`), non-waking `msg ack`, auto-resolving monitor alerts, and lean `SKILL.md` files (put authoring specs in `references/`).
6. **Stop-hook & CLI adapter safety:** `dasteam hook stop <cli>` must stay fast (<500 ms), strictly fail-open (exit 0 on any error), honor `DASTEAM_STOP_HOOK=off`, never inject untrusted message bodies into hook reasons, and preserve CLI schemas (`decision: "block"` for Claude/Codex, `decision: "continue"` + `{"mailbox-stop": {"Stop": [...]}}` for `agy`). `install.py` must write through config symlinks (`_write_json_preserving_symlink`) so shared configs stay shared.

## Verification
Run the full test suite with strict warnings before committing:
```bash
PYTHONPATH=src python3 -W error::ResourceWarning -W error::RuntimeWarning -m unittest discover -s tests -t . -v
```
The tests that run Node (the dashboard JavaScript), PyTorch, or the opt-in headless browser skip on a host without them. Submit the whole suite through the repository's sharded recipe; the rule is no unexplained skip—`scripts/suite-shards --run` groups skips by undefined `[capabilities]` (`node`, `torch`, `browser`) or other platform and exits non-zero on any unexplained skip (on our cluster the expected total today is 17 skipped, all `browser: not defined`):
```bash
queue run dasteam-suite --who <name>
```
The generator discovers every `tests/test_*.py` module exactly once, derives `node`, `torch`, and `browser` from the tests' actual skip conditions (retaining only capabilities defined in `QUEUE_CAPABILITIES` when invoked by `queue`), and first-fit-decreasing packs their measured durations into one-core groups targeting 60 seconds (30–90 seconds where module sizes allow). `tests/suite-durations.json` records each module's measured seconds and test count; regenerate it with a queue-submitted `PYTHONPATH=src scripts/suite-shards --measure --output tests/suite-durations.json` run under the strict warning flags and both capabilities. For `m` modules and `g` groups, generation costs O(`s + m log m + mg`) time, where `s` is the total test-source size, and O(`m`) memory.

Run this from the checkout to test: static recipes have no `tree` parameter, so the directory containing its `queue.toml` is the job workspace. A shard that runs only some test modules requires `node`, `torch`, or `browser` when one of them uses it and the dispatcher defines that capability.
For CLI changes, also smoke-test `bin/dasteam`, `bin/msg`, and `bin/queue` with `PYTHONPATH` unset.
Every tracked first-party source file must carry the 2-line Apache-2.0 license header (`Copyright (c) 2026 Aptos Foundation`, then the SPDX line) (enforced by `tests/test_license_headers.py`).
