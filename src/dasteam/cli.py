"""`dasteam` meta-CLI: daemon bridge, zero-token watch, monitor, Stop hook, load helper, top, managed teams, sql, mirror, install."""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
from pathlib import Path
from typing import NoReturn

from .adapters.base import SUPPORTED_CLIS, detect_cli_session
from .adapters.codex import wake_codex_thread
from .adapters.install import install_cli_integrations
from .adapters.stop_hook import run_stop_hook_cli
from .adapters.subagent_hook import run_subagent_hook_cli
from .config import load_config
from .daemon import recovery
from . import github_usage
from .daemon.github import QUOTA_FLOOR, GitHubWatcher, configured_interval
from .daemon.monitor import TeamMonitor
from .platform import singleton
from .daemon.server import serve_daemon
from .daemon.watch import run_codex_watcher
from .managed.cli import add_parser as add_managed_parser
from .managed.cli import run_managed
from .managed.cli import split_cli_args as split_managed_cli_args
from .platform.metrics import HostSampler, recommend_concurrency
from .queue import cache_prune, mirror
from .store.client import open_store
from .tui.top import run_top
from .tui.web import lock_name as web_lock_name
from .tui.web import serve_dashboard
from .util import EX_USAGE, UsageError


class StrictMetaParser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        print(f"dasteam: {message}", file=sys.stderr)
        raise SystemExit(EX_USAGE)


def build_parser() -> StrictMetaParser:
    p = StrictMetaParser(prog="dasteam", description="dasteam daemon, adapters, monitor, and utilities")
    p.add_argument("--home", help="override DASTEAM_HOME")
    p.add_argument("--url", help="override DASTEAM_URL")
    p.add_argument("--json", action="store_true")

    sub = p.add_subparsers(dest="cmd", required=True)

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
        phx.add_argument("cli", choices=("claude", "codex"))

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

    # mirror (local mirrors of network directories in path-list variables)
    pmr = sub.add_parser(
        "mirror",
        help="run a command with the network directories of path-list variables replaced by local mirrors",
        description=(
            "Replace each entry of the path lists --env VAR that is a directory on a network filesystem "
            f"by a local read-only mirror under ${mirror.ROOT_ENV}, then exec the command. "
            f"Without a mirror root nothing changes. In a queue job (${mirror.JOB_ENV}) a mirror is "
            "validated once per job and host."
        ),
    )
    pmr.add_argument("--env", action="append", default=[], metavar="VAR", help="path-list variable to mirror (repeatable)")
    pmr.add_argument("--root", help=f"mirror store (default: ${mirror.ROOT_ENV}; unset or empty: no mirroring)")
    pmr.add_argument("--gc", action="store_true", help="remove unused trees and objects now, then exit")
    pmr.add_argument("--max-idle-hours", type=float, default=mirror.DEFAULT_MAX_IDLE_HOURS,
                     help="with --gc: remove trees unused this long (default: %(default)s)")
    pmr.add_argument("command", nargs=argparse.REMAINDER, help="-- <cmd> [args]")

    # tree (writable per-job trees from the mirror store, and the collection of an artifact cache)
    ptr = sub.add_parser("tree", help="writable trees of a workspace from the mirror store; Lake cache pruning")
    ptr_sub = ptr.add_subparsers(dest="tree_cmd", required=True)
    pts = ptr_sub.add_parser(
        "sync",
        help="materialize a writable tree of a workspace (hard-linked read-only sources) at a destination",
        description=(
            "Snapshot the workspace's content (without "
            f"{', '.join(sorted(mirror.TREE_EXCLUDE))}) into the mirror store and materialize it at DEST: "
            "read-only hard links of the sources in writable directories. A DEST already synced from "
            "the same workspace is reused as it is."
        ),
    )
    pts.add_argument("workspace")
    pts.add_argument("dest")
    pts.add_argument("--root", help=f"mirror store (default: ${mirror.ROOT_ENV}); DEST must be on its filesystem")
    pts.add_argument("--job", help="job id recorded with the tree")
    ptg = ptr_sub.add_parser(
        "gc",
        help="prune Lake caches under a cap now: least recently used artifacts no tree links (link count 1) first",
    )
    ptg.add_argument("--cache", action="append", default=[], metavar="DIR", help="Lake cache directory (repeatable)")
    ptg.add_argument("--cap", type=float, default=cache_prune.DEFAULT_CAP_GIB, metavar="GIB",
                     help="size cap of each cache's artifacts in GiB (default: %(default)s)")

    # managed teams
    add_managed_parser(sub)

    # install
    pin = sub.add_parser("install", help="install tools, skills & Stop hooks (supports shared --prefix)")
    pin.add_argument("--prefix", help="shared installation point (<prefix>/{bin,lib,skills}; or $DASTEAM_PREFIX)")
    pin.add_argument("--bin-dir", help="directory to symlink dasteam/msg/queue into (e.g. ~/.local/bin)")
    pin.add_argument("--editable", action="store_true", help="symlink <prefix> to this repo checkout instead of copying")
    pin.add_argument("--cli", action="append", choices=(*SUPPORTED_CLIS, "all", "none"), default=[])
    pin.add_argument("--dry-run", action="store_true")

    return p


def run_cli(argv: list[str] | None = None) -> int:
    parser = build_parser()
    argv, cli_args = split_managed_cli_args(list(sys.argv[1:] if argv is None else argv))
    args = parser.parse_args(argv)
    if args.cmd == "managed" and args.managed_cmd == "add":
        args.cli_args = cli_args or []
    if args.cmd == "hook":
        # Grok can import Claude's hook files. Let Grok's own dasteam hook handle its turns.
        if args.cli != "grok" and os.environ.get("GROK_HOOK_EVENT"):
            return 0
        try:
            config = load_config(home=args.home, url=args.url)
        except Exception:
            return 0  # hooks also fail open when configuration cannot be loaded
        if args.hook_cmd == "stop":
            return run_stop_hook_cli(args.cli, config)
        return run_subagent_hook_cli(args.hook_cmd, args.cli, config)
    if args.cmd == "mirror":  # needs no configuration: it must run wherever a shard runs
        return _run_mirror_cli(args)
    if args.cmd == "tree":  # likewise
        return _run_tree_cli(args)

    config = load_config(home=args.home, url=args.url)

    try:
        if args.cmd == "daemon":
            return serve_daemon(config, host=args.host, port=args.port, unix_socket=args.unix, token=args.token)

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
            if "none" in args.cli:
                targets: list[str] = []
            elif args.cli:
                targets = args.cli
            elif args.prefix and not args.bin_dir:
                # Staging a shared prefix alone defaults to staging only unless --cli is passed
                targets = []
            else:
                targets = ["all"]
            actions = install_cli_integrations(
                targets,
                prefix=args.prefix,
                bin_dir=args.bin_dir,
                editable=args.editable,
                dry_run=args.dry_run,
            )
            for a in actions:
                print(a)
            return 0

        store = open_store(config)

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
            manager = args.manager or config.monitor.get("manager")
            fallback_topic = args.topic or config.monitor.get("topic")
            if bool(manager) != bool(fallback_topic):
                raise UsageError("the monitor's fallback manager takes both a manager and its topic ([monitor] manager, topic)")
            mon = TeamMonitor(
                store,
                config,
                manager=manager,
                topic=fallback_topic,
                mem_alert_gib=args.mem_alert_gib,
                listener_grace_s=args.listener_grace,
                dispatcher_grace_s=args.dispatcher_grace,
                github=None if args.no_github else GitHubWatcher(
                    store, interval_s=configured_interval(config.monitor, args.github_interval), quota_floor=args.github_quota_floor,
                    call_log=os.environ.get(github_usage.LOG_DIR_ENV) or config.monitor.get("github_call_log")),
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

    except UsageError as e:
        print(f"dasteam: {e}", file=sys.stderr)
        return EX_USAGE
    return 0


def _run_mirror_cli(args: argparse.Namespace) -> int:
    command = args.command[1:] if args.command[:1] == ["--"] else args.command
    root = args.root if args.root is not None else os.environ.get(mirror.ROOT_ENV, "")
    if args.gc:
        if command or args.env:
            print("dasteam: mirror --gc takes no --env and no command", file=sys.stderr)
            return EX_USAGE
        if not root:
            print(f"dasteam: mirror --gc needs --root or ${mirror.ROOT_ENV}", file=sys.stderr)
            return EX_USAGE
        res = mirror.MirrorStore(root).collect(args.max_idle_hours)
        if args.json:
            print(json.dumps(res))
        else:
            print(" ".join(f"{k}={v}" for k, v in (res or {}).items()))
        return 0
    if not command or not args.env:
        print("dasteam: mirror needs --env VAR and -- <cmd> [args]", file=sys.stderr)
        return EX_USAGE
    return mirror.run_mirror(args.env, command, root=root)


def _run_tree_cli(args: argparse.Namespace) -> int:
    if args.tree_cmd == "sync":
        root = args.root if args.root is not None else os.environ.get(mirror.ROOT_ENV, "")
        if not root:
            print(f"dasteam: tree sync needs --root or ${mirror.ROOT_ENV}", file=sys.stderr)
            return EX_USAGE
        t0 = time.monotonic()
        try:
            rec = mirror.ensure_tree(root, args.workspace, args.dest, job=args.job)
        except (OSError, mirror.MirrorError) as e:
            print(f"dasteam: tree sync: {e}", file=sys.stderr)
            return 1
        rec["sync_s"] = round(time.monotonic() - t0, 3)
        if args.json:
            print(json.dumps(rec))
        else:
            how = "reused" if rec["reused"] else "synced"
            print(f"{os.path.abspath(args.dest)}: snapshot {rec['snapshot']} {how} in {rec['sync_s']:.2f}s")
        return 0
    if not args.cache:
        print("dasteam: tree gc needs --cache DIR", file=sys.stderr)
        return EX_USAGE
    if not 0 <= args.cap < float("inf"):
        print("dasteam: tree gc --cap must be a nonnegative number of GiB", file=sys.stderr)
        return EX_USAGE
    results = [cache_prune.prune(d, int(args.cap * cache_prune.GIB)) for d in args.cache]
    if args.json:
        print(json.dumps({r.cache: {"size": r.size, "cap": r.cap, "removed": r.removed, "freed": r.freed,
                                    "over": r.over, "error": r.error} for r in results}))
    else:
        for r in results:
            print(r.summary())
    return 1 if any(r.error or r.over for r in results) else 0


def main() -> None:
    raise SystemExit(run_cli())


if __name__ == "__main__":
    main()
