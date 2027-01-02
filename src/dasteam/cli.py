# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam` meta-CLI: the daemons (up, down, restart, status, serve), daemon bridge, zero-token watch, monitor, Stop hook, load helper, top, managed teams, fans, sql, install."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path

from . import accounts
from .adapters.base import SUPPORTED_CLIS, detect_cli_session
from .adapters.codex import hook_trust, wake_codex_thread
from .adapters.compaction_hook import COMPACTION_HOOK_CLIS, run_compaction_hook_cli
from .adapters.install import install_cli_integrations
from .adapters.limits import reply_line
from .adapters.md_files_hook import MD_HOOK_CLIS, run_md_files_hook_cli
from .adapters.queue_guard import QUEUE_GUARD_CLIS, run_queue_guard_cli
from .adapters.rm_guard import run_rm_guard_cli
from .adapters.stop_hook import run_stop_hook_cli
from .adapters.subagent_guard import LAUNCH_TOOLS, run_guard_cli
from .adapters.subagent_hook import run_subagent_hook_cli
from .config import load_config
from .daemon import recovery, roles
from .daemon.serve import serve
from .fans import cli as fans_cli
from .fans.install import install_fans
from .scratch import cli as scratch_cli
from . import github_usage, rename_machine
from .daemon.github import QUOTA_FLOOR
from .daemon.monitor import configured_monitor
from .platform import singleton
from .platform.service import install_service, remove_service
from .daemon.server import serve_daemon
from .daemon.watch import run_codex_watcher
from .managed.cli import add_parser as add_managed_parser
from .managed.cli import run_managed
from .managed.cli import split_cli_args as split_managed_cli_args
from .platform.metrics import HostSampler, recommend_concurrency
from .store.client import open_store
from .tui.top import run_top
from .tui.web import lock_name as web_lock_name
from .tui.web import serve_dashboard
from .cli_common import StrictParser, run
from .util import UsageError, fmt_ts, now_ts, parse_duration


class StrictMetaParser(StrictParser):
    name = "dasteam"


def build_parser() -> StrictMetaParser:
    p = StrictMetaParser(prog="dasteam", description="dasteam daemon, adapters, monitor, and utilities")
    p.add_argument("--home", help="override DASTEAM_HOME")
    p.add_argument("--url", help="override DASTEAM_URL")
    p.add_argument("--json", action="store_true")

    sub = p.add_subparsers(dest="cmd", required=True)

    # up, down, restart, status: the daemons on this host
    for action in roles.ACTIONS:
        names = [r for r in roles.ROLES if action == "status" or roles.ROLES[r].body is None]
        pr = sub.add_parser(action, help=f"{action} the daemons on this host (default: those wanted here)")
        pr.add_argument("roles", nargs="*", metavar="|".join(names),
                        help="default: all daemons (serve, with web unless [web] enabled = false and managed on a team's "
                             "host unless [managed] enabled = false; a queue's trainer only on its train_hosts; "
                             "a queue's worker only with its [queues.<q>.worker] table; "
                             "daemon only with [daemon] listen)")
        pr.add_argument("--queue", help="one dispatcher's queue (default: every queue in config.toml, else `default`)")
    sub.add_parser("serve", help="run the monitor, listener recovery, web dashboard and managed bridge in one process "
                                 "(as `dasteam up` starts it)")

    # daemon
    pd = sub.add_parser("daemon", help="run optional HTTP+SSE bridge daemon (for Mac <-> container / remote)")
    pd.add_argument("--host", default="127.0.0.1")
    pd.add_argument("--port", type=int, default=7742)
    pd.add_argument("--unix", help="listen on Unix domain socket instead of TCP")
    pd.add_argument("--token", help="optional shared bearer token (or set DASTEAM_TOKEN / daemon_token)")

    # watch (zero-token OS watcher, e.g. Codex)
    pw = sub.add_parser("watch", help="zero-token OS background watcher (e.g. Codex root wake)")
    pw.add_argument("--cli", choices=("codex",), default="codex")
    pw.add_argument("--as", dest="agent", required=True)
    pw.add_argument("--topic", "-t", action="append", required=True)
    pw.add_argument("--session", help="CLI session ID (defaults to CODEX_SESSION_ID)")
    pw.add_argument("--thread", help="Codex thread ID (defaults to CODEX_THREAD_ID)")
    pw.add_argument("--socket", help="override Codex app-server-control.sock")
    pw.add_argument("--manager", action="store_true")
    pw.add_argument("--wake-all", action="store_true")
    pw.add_argument("--debounce", type=float, default=2.0)
    pw.add_argument("--dry-run", action="store_true")
    pw.add_argument("--once", action="store_true")

    pw.add_argument("--recover", action="store_true", help="require the independent recovery service")
    sub.add_parser("recovery", help="supervise registered Codex watchers on this host")
    pc = sub.add_parser("claude-channel", help="serve a session-bound Claude mailbox recovery channel over stdio")
    pc.add_argument("--session", required=True, help="same UUID as claude --session-id")

    # wake-codex (direct diagnostic / manual wake)
    pwc = sub.add_parser("wake-codex", help="send one wake turn to a Codex thread via Unix socket")
    pwc.add_argument("--thread", required=True)
    pwc.add_argument("--socket")
    pwc.add_argument("--check", action="store_true")
    pwc.add_argument("prompt", nargs="*")

    # monitor
    pm = sub.add_parser("monitor", help="non-LLM SLA & host-health monitor")
    pm.add_argument("--manager", help="manager for alerts no team manager receives (default: [monitor] manager in config.toml)")
    pm.add_argument("--topic", help="topic of --manager (default: [monitor] topic in config.toml)")
    pm.add_argument("--mem-alert-gib", type=float, default=6.0)
    pm.add_argument("--listener-grace", type=float, default=120.0)
    pm.add_argument("--dispatcher-grace", type=float, default=60.0)
    pm.add_argument("--store-grace", type=float, default=None,
                    help="seconds a store may be unreachable before alerting the owner (default: [monitor] store_grace_s, else 120; 0: off)")
    pm.add_argument("--interval", type=float, default=30.0)
    pm.add_argument("--stall-minutes", type=float, default=5.0, help="alert on a running shard idle (~0 CPU) this long; 0: off")
    pm.add_argument("--subagent-idle-minutes", type=float, default=60.0, help="remove a sub-agent with no activity this long; 0: off")
    pm.add_argument("--member-idle-minutes", type=float, default=30.0, help="alert a team on a member idle this long; 0: off")
    pm.add_argument("--task-stuck-hours", type=float, default=4.0, help="alert the assigner on a task in progress without change this long; 0: off")
    pm.add_argument("--github-interval", type=float, default=None, help="seconds between polls of a watched PR (default: [monitor] github_interval_s, else 60)")
    pm.add_argument("--github-quota-floor", type=int, default=QUOTA_FLOOR,
                    help="REST calls left below which watches are polled less often until the quota resets")
    pm.add_argument("--no-github", action="store_true", help="disable GitHub pull request and workflow run watches")
    pm.add_argument("--once", action="store_true")

    # hook
    ph = sub.add_parser("hook", help="CLI hook handlers")
    ph_sub = ph.add_subparsers(dest="hook_cmd", required=True)
    phs = ph_sub.add_parser("stop", help="Stop hook handler")
    phs.add_argument("cli", choices=SUPPORTED_CLIS)
    for ev in ("subagent-start", "subagent-stop"):
        phx = ph_sub.add_parser(ev, help=f"{ev} hook handler (sub-agent registration)")
        phx.add_argument("cli", choices=("claude", "codex", "agy"))
    phr = ph_sub.add_parser("pre-tool-use", help="PreToolUse hook handler (refuses rm on a relative path after cd)")
    phr.add_argument("cli", choices=("claude",))
    phg = ph_sub.add_parser("subagent-guard", help="PreToolUse hook handler (a sub-agent has a brief and registers first)")
    phg.add_argument("cli", choices=tuple(LAUNCH_TOOLS))
    phq = ph_sub.add_parser("queue-guard", help="PreToolUse hook handler (refuses queue-only commands outside a queue shard)")
    phq.add_argument("cli", choices=QUEUE_GUARD_CLIS)
    phm = ph_sub.add_parser("md-files", help="PostToolUse hook handler (record .md files written or read)")
    phm.add_argument("cli", choices=MD_HOOK_CLIS)
    phc = ph_sub.add_parser("compact", help="SessionStart(compact) hook handler (restore member state)")
    phc.add_argument("cli", choices=COMPACTION_HOOK_CLIS)
    php = ph_sub.add_parser("precompact", help="PreCompact hook handler (summary instructions)")
    php.add_argument("cli", choices=("claude",))
    pho = ph_sub.add_parser("postcompact", help="PostCompact hook handler (record compaction event)")
    pho.add_argument("cli", choices=COMPACTION_HOOK_CLIS)

    pht = ph_sub.add_parser("trust", help="tell which dasteam hooks Codex runs: it skips a hook the user has not trusted")
    pht.add_argument("cli", choices=("codex",))

    # load (portable 1-line non-queue sizing helper)
    pl = sub.add_parser("load", help="portable 1-line host load & non-queue concurrency recommendation")
    pl.add_argument("--tier", choices=("high", "medium", "low"), default="medium")
    pl.add_argument("--mem-per-job", type=float, default=2.0)
    pl.add_argument("--sample", type=float, default=0.5)

    # top
    pt = sub.add_parser("top", help="portable live dashboard (system + queue + team + stream)")
    pt.add_argument("--interval", type=float, help="seconds between refreshes (default: 5; with --http [web] interval, or 1)")
    pt.add_argument("--once", action="store_true")
    pt.add_argument("--http", metavar="[HOST:]PORT", help="serve the dashboard as a live web page instead (default host 127.0.0.1)")
    pt.add_argument("--queue")
    pt.add_argument("--topic", action="append")
    pt.add_argument("--all", action="store_true")
    pt.add_argument("--plain", action="store_true", help="ASCII text: no Unicode glyphs or colour")

    # sql (read-only escape hatch)
    psq = sub.add_parser("sql", help="run a read-only SQL query against state.db")
    psq.add_argument("query")
    psq.add_argument("--limit", type=int, default=100)

    # github-usage
    pgu = sub.add_parser("github-usage", help="who spends the GitHub quota: gh wrapper and monitor call logs by caller")
    pgu.add_argument("--since", default="1h", help="how far back: 30m, 1h, 2d (default: %(default)s)")
    pgu.add_argument("--dir", help=f"call log directory (default: ${github_usage.LOG_DIR_ENV}, else [monitor] github_call_log)")

    # alerts
    pal = sub.add_parser("alerts", help="list or dismiss open alerts")
    pal.add_argument("--all", action="store_true")
    pal.add_argument("--topic", action="append", help="only this team's alerts and machine-wide ones (repeatable)")
    pal.add_argument("--resolve", type=int, help="dismiss alert ID (hidden until its condition clears)")

    # compactions
    pcp = sub.add_parser("compactions", help="list recorded context compaction events")
    pcp.add_argument("--member", help="filter by member name")
    pcp.add_argument("--cli", help="filter by CLI (claude, codex, agy, ...)")
    pcp.add_argument("--since", help="only events within this duration (e.g. 24h, 7d)")
    pcp.add_argument("--limit", type=int, default=50, help="maximum rows to show (default: %(default)s)")

    # scratch trees and Lake caches; `tree gc` is its alias for one release
    scratch_cli.add_parser(sub, caller_flag=True)
    ptr = sub.add_parser("tree", help="alias of `dasteam scratch gc` (for one release)")
    ptr_sub = ptr.add_subparsers(dest="tree_cmd", required=True)
    scratch_cli.add_gc_options(ptr_sub.add_parser("gc", help="alias of `dasteam scratch gc`"))

    # managed teams
    add_managed_parser(sub)
    accounts.add_parser(sub)

    # this machine's fans (docs/fans.md)
    fans_cli.add_parser(sub)

    # machine names (docs/operations.md, "Renaming a machine")
    prm = sub.add_parser("rename-machine", help="rename machine OLD to NEW in the store, the weights and the trainer's "
                                                "status (queue drained, daemons stopped; on the store's host)")
    prm.add_argument("old")
    prm.add_argument("new")
    pfm = sub.add_parser("forget-machine", help="delete a stopped worker's keys from the store (no live job may name it)")
    pfm.add_argument("name")

    # install
    pin = sub.add_parser("install", help="install tools, skills, Stop hooks & login service (supports shared --prefix)")
    pin.add_argument("what", nargs="?", choices=("fans",),
                     help="fans: instead, install the fan service (docs/fans.md); needs sudo, prints the steps without it")
    pin.add_argument("--replaces", action="append", default=[], metavar="UNIT",
                     help="with fans: a systemd unit that sets the fans now; it is stopped and disabled")
    pin.add_argument("--prefix", help="shared installation point (<prefix>/{bin,lib,skills}; or $DASTEAM_PREFIX)")
    pin.add_argument("--bin-dir", help="directory to symlink dasteam/msg/queue into (e.g. ~/.local/bin)")
    pin.add_argument("--editable", action="store_true", help="symlink <prefix> to this repo checkout instead of copying")
    pin.add_argument("--cli", action="append", choices=(*SUPPORTED_CLIS, "all", "none"), default=[])
    pin.add_argument("--service", action="store_true",
                     help="install login startup service (macOS LaunchAgent; Linux prints start-script guidance)")
    pin.add_argument("--remove-service", action="store_true",
                     help="unload and remove the macOS LaunchAgent service")
    pin.add_argument("--force", action="store_true",
                     help="replace a skill named team or queue that is not DasTeam's (it is deleted)")
    pin.add_argument("--dry-run", action="store_true")

    return p


def run_cli(argv: list[str] | None = None) -> int:
    parser = build_parser()
    argv, cli_args = split_managed_cli_args(list(sys.argv[1:] if argv is None else argv))
    args = parser.parse_args(argv)
    if args.cmd == "managed" and args.managed_cmd == "add":
        args.cli_args = cli_args or []
    if args.cmd == "hook" and args.hook_cmd != "trust":
        # Grok can import Claude's hook files. Let Grok's own dasteam hook handle its turns.
        if args.cli != "grok" and os.environ.get("GROK_HOOK_EVENT"):
            return 0
        if args.hook_cmd == "queue-guard":
            return run_queue_guard_cli(args.cli)
        try:
            config = load_config(home=args.home, url=args.url)
        except Exception:
            return 0  # hooks also fail open when configuration cannot be loaded
        if args.hook_cmd == "stop":
            return run_stop_hook_cli(args.cli, config)
        if args.hook_cmd == "pre-tool-use":
            return run_rm_guard_cli(config)
        if args.hook_cmd == "subagent-guard":
            return run_guard_cli(args.cli, config)
        if args.hook_cmd == "md-files":
            return run_md_files_hook_cli(args.cli, config)
        if args.hook_cmd in ("compact", "precompact", "postcompact"):
            return run_compaction_hook_cli(args.hook_cmd, args.cli, config)
        return run_subagent_hook_cli(args.hook_cmd, args.cli, config)
    if args.cmd == "tree":  # needs no configuration: it runs wherever a cache is
        scratch_cli.note_alias("dasteam tree gc")
        return scratch_cli.run_gc(args)
    if args.cmd == "scratch" and args.scratch_cmd == "gc":
        return scratch_cli.run_gc(args)

    return run("dasteam", lambda: _run(args))


def _hook_trust(args: argparse.Namespace) -> int:
    """`dasteam hook trust codex`: one line per dasteam hook; exit 1 unless Codex runs them all."""
    hooks = hook_trust(Path.cwd())
    skipped = [h for h in hooks if h["state"] not in ("trusted", "managed")]
    if args.json:
        print(json.dumps(hooks, indent=2))
    else:
        for h in hooks:
            print(f"{h['event']}: {h['state']} ({h['source']})")
        if not hooks:
            print("Codex has no dasteam hooks here: `dasteam install --cli codex`")
        elif skipped:
            print(f"Codex skips {len(skipped)} of {len(hooks)}: the user reviews and trusts them with /hooks in Codex")
    return 1 if skipped or not hooks else 0


def _run(args: argparse.Namespace) -> int:
    if args.cmd == "hook":
        return _hook_trust(args)
    if args.cmd == "load":
        m = HostSampler().sample(args.sample)
        rec = recommend_concurrency(args.tier, m, mem_per_job_gib=args.mem_per_job)
        if args.json:
            print(json.dumps(rec, indent=2))
        elif rec["status"] == "ok":
            print(
                f"ok tier={rec['tier']} max_jobs={rec['max_jobs']} nice={rec['nice']} "
                f"idle={m.cpu_idle_pct:.0f}% headroom={m.mem_headroom_gib:.1f}G pressure={m.pressure_level}"
            )
        else:
            print(
                f"backoff tier={rec['tier']} max_jobs=0 nice={rec['nice']} "
                f"reason={'; '.join(rec['reasons'])}"
            )
        return 0

    if args.cmd == "fans" and args.host is None and args.fans_cmd != "clear":  # the service has its own config and socket; no store
        return fans_cli.run(args)
    if args.cmd == "install" and args.what == "fans":  # run by root, whose home has no dasteam config
        if (args.prefix or args.bin_dir or args.editable or args.cli or args.service or args.remove_service
                or args.force):
            raise UsageError("install fans takes only --replaces and --dry-run")
        try:
            print("\n".join(install_fans(replaces=args.replaces, dry_run=args.dry_run)))
        except (OSError, RuntimeError) as e:
            print(f"dasteam install fans: {e}", file=sys.stderr)
            return 1
        return 0

    config = load_config(home=args.home, url=args.url)

    if args.cmd == "serve" or args.cmd == "managed" and args.managed_cmd in ("limits", "serve"):
        # The login of sessions without an account here (`Accounts.default`), for what asks the CLI.
        os.environ.update(accounts.Accounts(config).default_env())

    if args.cmd in roles.ACTIONS:
        return roles.run(config, args.cmd, args.roles, args.queue)

    if args.cmd == "daemon":
        try:  # one store server per store
            lock = singleton.acquire(roles.Control(config, "default").lock_path("daemon"))  # held until exit
        except singleton.AlreadyRunning as e:
            print(f"dasteam daemon: {e}", file=sys.stderr)
            return 1
        try:
            return serve_daemon(config, host=args.host, port=args.port, unix_socket=args.unix, token=args.token)
        finally:
            singleton.release(lock)

    if args.cmd == "wake-codex":
        res = wake_codex_thread(
            thread_id=args.thread,
            prompt=" ".join(args.prompt),
            socket_path=Path(args.socket) if args.socket else None,
            check_only=args.check,
        )
        print(json.dumps(res) if args.json else f"ok thread={res['thread_id']}")
        return 0

    if args.cmd == "install":
        if args.replaces:
            raise UsageError("--replaces goes with `dasteam install fans`")
        if args.service and args.remove_service:
            raise UsageError("pass either --service or --remove-service, not both")
        actions: list[str] = []
        service_only = (args.service or args.remove_service) and not (
            args.cli or args.prefix or args.bin_dir or args.editable
        )
        if not service_only:
            if "none" in args.cli:
                targets: list[str] = []
            elif args.cli:
                targets = args.cli
            elif args.prefix and not args.bin_dir:
                # Staging a shared prefix alone defaults to staging only unless --cli is passed
                targets = []
            else:
                targets = ["all"]
            actions.extend(install_cli_integrations(
                targets,
                prefix=args.prefix,
                bin_dir=args.bin_dir,
                editable=args.editable,
                dry_run=args.dry_run,
                force=args.force,
            ))
        try:
            if args.service:
                actions.extend(install_service(config, dry_run=args.dry_run))
            elif args.remove_service:
                actions.extend(remove_service(dry_run=args.dry_run))
        except (OSError, RuntimeError) as e:
            for a in actions:
                print(a)
            print(f"dasteam install: {e}", file=sys.stderr)
            return 1
        for a in actions:
            print(a)
        return 0

    if args.cmd in ("rename-machine", "forget-machine"):  # open the store themselves, locally
        res = (rename_machine.rename_machine(config, args.old, args.new) if args.cmd == "rename-machine"
               else rename_machine.forget_machine(config, args.name))
        print(json.dumps(res, indent=2) if args.json else "\n".join(rename_machine.report_lines(res)))
        return 0

    if args.cmd == "serve":  # each role opens its own store
        try:  # one per container
            lock = singleton.acquire(roles.Control(config, "default").lock_path("serve"))  # held until exit
        except singleton.AlreadyRunning as e:
            print(f"dasteam serve: {e}", file=sys.stderr)
            return 1
        try:
            return serve(config)
        finally:
            singleton.release(lock)

    if args.cmd == "accounts":  # this machine's directories: no store
        return accounts.run(args, config)

    if args.cmd == "managed" and args.managed_cmd == "limits":  # no store: another host's bridge asks over ssh
        env = None
        if args.account:
            try:
                env = accounts.Accounts(config).reading_env(accounts.account_for(args.cli, args.account))
            except (UsageError, OSError) as e:
                print(json.dumps({"limits": None, "error": str(e)}))
                return 0
        print(reply_line(args.cli, config.home, env=env))
        return 0

    store = open_store(config)
    if args.cmd == "fans":  # another machine's, through its worker; `clear` here: this machine's setting
        if args.host is None:
            args.host = config.machine.name
        return fans_cli.run_host(args, store)
    if args.cmd == "recovery":
        try:
            lock = singleton.acquire(recovery.lock_path(config))
        except singleton.AlreadyRunning as e:
            raise UsageError(str(e)) from e
        try:
            recovery.Recovery(store, config).run()
        finally:
            singleton.release(lock)
        return 0
    if args.cmd == "claude-channel":
        from .adapters.claude_channel import run_channel
        return run_channel(store, config, args.session)
    if args.cmd == "watch":
        ctx = detect_cli_session()
        sid = args.session or ctx.session_id
        tid = args.thread or ctx.thread_id or sid
        if not sid or not tid:
            raise UsageError("--session and --thread required (or run inside Codex session)")
        if args.recover and (args.once or args.dry_run):
            raise UsageError("--recover is for a persistent watcher")
        if not (args.once or args.dry_run) and (args.recover or singleton.holder(recovery.lock_path(config))):
            recovery.register(store, config, args.agent, args.topic, sid, tid,
                              Path(args.socket) if args.socket else None, args.manager, args.wake_all, args.debounce)
            print("watch registered with this host's recovery service")
            return 0
        return run_codex_watcher(
            store,
            config,
            agent=args.agent,
            topics=args.topic,
            session_id=sid,
            thread_id=tid,
            mode="manager" if args.manager else "direct",
            wake_all=args.wake_all,
            socket_path=Path(args.socket) if args.socket else None,
            debounce_s=args.debounce,
            dry_run=args.dry_run,
            once=args.once,
        )

    if args.cmd == "monitor":
        if not args.once:
            try:  # one monitor serves every team
                lock = singleton.acquire(config.home / "monitor.lock")  # held until exit
            except singleton.AlreadyRunning as e:
                print(f"dasteam monitor: {e}", file=sys.stderr)
                return 1
        mon = configured_monitor(
            store,
            config,
            manager=args.manager,
            topic=args.topic,
            github=not args.no_github,
            github_interval=args.github_interval,
            github_quota_floor=args.github_quota_floor,
            mem_alert_gib=args.mem_alert_gib,
            listener_grace_s=args.listener_grace,
            dispatcher_grace_s=args.dispatcher_grace,
            store_grace_s=args.store_grace,
            stall_s=max(0.0, args.stall_minutes) * 60.0,
            subagent_idle_s=max(0.0, args.subagent_idle_minutes) * 60.0,
            member_idle_s=max(0.0, args.member_idle_minutes) * 60.0,
            task_stuck_s=max(0.0, args.task_stuck_hours) * 3600.0,
        )
        return mon.run(interval_s=args.interval, once=args.once)

    if args.cmd == "top" and args.http:
        if args.once or args.topic or args.all or args.plain:
            raise UsageError("--http takes only --interval and --queue (the page filters by team itself)")
        try:  # one dashboard per container
            lock = singleton.acquire(config.home / web_lock_name())  # held until exit
        except singleton.AlreadyRunning as e:
            print(f"dasteam top --http: {e}", file=sys.stderr)
            return 1
        return serve_dashboard(store, config, args.http, queue_name=args.queue, interval_s=args.interval)

    if args.cmd == "top":
        return run_top(
            store,
            config,
            interval_s=args.interval if args.interval is not None else 5.0,
            once=args.once,
            queue_name=args.queue,
            topics=args.topic,
            include_all=args.all,
            plain=args.plain,
        )

    if args.cmd == "managed":
        return run_managed(args, store, config)

    if args.cmd == "scratch":
        return scratch_cli.run(store, config, args)

    if args.cmd == "sql":
        rows = store.query_sql(sql=args.query, limit=args.limit)
        print(json.dumps(rows, indent=2, default=str))
        return 0

    if args.cmd == "github-usage":
        directory = github_usage.log_dir(args.dir, config.monitor)
        since = time.time() - github_usage.parse_since(args.since)
        gh, daemon = github_usage.read_logs(directory, since)
        sessions = store.query_sql(sql="SELECT session_id, thread_id, agent_disp FROM sessions", limit=1_000_000)
        rep = github_usage.report(gh, daemon, github_usage.Callers(sessions, config.scratch_root))
        print(json.dumps(rep, indent=2) if args.json else github_usage.render(rep, directory=directory, since=since))
        return 0

    if args.cmd == "alerts":
        if args.resolve is not None:
            res = store.dismiss_alert(alert_id=args.resolve)
            print(json.dumps(res) if args.json else f"dismissed alert #{args.resolve}")
            return 0
        rows = store.list_alerts(open_only=not args.all, topics=args.topic, include_dismissed=args.all)
        if args.json:
            print(json.dumps(rows, indent=2))
        else:
            for a in rows:
                st = "open" if a["resolved_at"] is None else "resolved"
                st = f"{st}, dismissed" if a.get("dismissed_at") is not None else st
                print(f"#{a['id']} [{st} {a['kind']}] {a['detail']}")
        return 0
    if args.cmd == "compactions":
        since = (now_ts() - parse_duration(args.since)) if args.since else None
        rows = store.list_compactions(
            member=args.member,
            cli=args.cli,
            since=since,
            limit=args.limit,
        )
        if args.json:
            print(json.dumps(rows, indent=2))
        elif not rows:
            print("(no compactions recorded)")
        else:
            for r in rows:
                ts = fmt_ts(r["created_at"], config.timezone)
                s_sz = "-" if r.get("summary_size") is None else str(r["summary_size"])
                r_sz = "-" if r.get("restore_size") is None else str(r["restore_size"])
                tb = "-" if r.get("tokens_before") is None else str(r["tokens_before"])
                ta = "-" if r.get("tokens_after") is None else str(r["tokens_after"])
                print(
                    f"{ts} {r['member_disp']} [{r['cli']}/{r['trigger']}] "
                    f"sum={s_sz} res={r_sz} tok={tb}->{ta}"
                )
        return 0
    return 0


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
