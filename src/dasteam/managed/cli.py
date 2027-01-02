# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""`dasteam managed ...`: the commands of a managed team (docs/managed.md)."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path
from typing import Any

from ..accounts import NO_ACCOUNT
from ..adapters.base import SUPPORTED_CLIS
from ..adapters.launch import MANAGED_CLIS, PROXIES
from ..adapters.limits import LIMIT_CLIS
from ..config import DasteamConfig
from ..file_links import machine_name
from ..offers import format_offers, parse_offers
from ..util import EX_USAGE, Conflict, NotFound, UsageError, fmt_age, now_ts, validate_topic
from ..platform import singleton
from .bridge import DEFAULT_LISTEN, configured_listen, list_directories, read_for_bridge, serve_bridge, serve_chat
from .bridge import lock_name as bridge_lock_name
from .models import live_models
from .team import DEFAULT_RESET_TEMPLATE, DEFAULT_RESUME_TEMPLATE, MOVE_WAIT_S, Managed
from .tmux import TmuxError


def _team_option(*parsers: Any) -> None:
    for p in parsers:
        p.add_argument("--team", help="which managed team of the host (default: the one whose session this "
                                      "runs in, else the only one)")


def add_parser(sub: Any) -> None:
    """The `managed` subcommand of `dasteam`."""
    pm = sub.add_parser("managed", help="managed teams: one tmux session per member on the team's host")
    ms = pm.add_subparsers(dest="managed_cmd", required=True)
    pc = ms.add_parser("create", help="bind a topic to this host and start its tmux server")
    pc.add_argument("--team", required=True, help="the topic (it must exist: `msg topic create`)")
    pc.add_argument("--prompt-template", metavar="FILE", help="the team's first prompt for new members")
    pc.add_argument("--resume-template", metavar="FILE", help="the team's first prompt on resume")
    pc.add_argument("--reset-template", metavar="FILE", help="the team's first prompt on reset")
    pt = ms.add_parser("template", help="show or replace the team's prompt templates")
    pt_sub = pt.add_subparsers(dest="template_cmd", required=True)
    show = pt_sub.add_parser("show")
    pts = pt_sub.add_parser("set")
    pts.add_argument("file")
    _team_option(show, pts)
    for p, verb in ((show, "show"), (pts, "replace")):
        which = p.add_mutually_exclusive_group()
        which.add_argument("--resume", action="store_true", help=f"{verb} the resume prompt template")
        which.add_argument("--reset", action="store_true", help=f"{verb} the reset prompt template")
    pa = ms.add_parser("add", help="register a member and start its CLI in its session",
                       usage="%(prog)s [NAME] --cli CLI --role ROLE --cwd DIR [options] [-- ARGS...]",
                       epilog="ARGS: extra arguments of the CLI, after -- (taken apart before parsing, see split_cli_args)")
    pa.add_argument("name", nargs="?", default=None,
                    help="omitted: the CLI's model names the member in the theme of the team's names")
    _team_option(pa)
    pa.add_argument("--cli", required=True, choices=SUPPORTED_CLIS)
    pa.add_argument("--role", required=True,
                    help="member role (coordinator/coord offers sub-agents and implements nothing itself)")
    pa.add_argument("--cwd", required=True, help="where its CLI runs (absolute, on every selected host)")
    pa.add_argument("--host", metavar="SSH_HOST", help="run its CLI on this configured SSH host (default: this machine)")
    pa.add_argument("--model")
    pa.add_argument("--offers", metavar="MODEL=N,...",
                    help="sub-agent allowance: how many of each model it may run, e.g. opus=2,sonnet=3 (0/none: no sub-agents)")
    pa.add_argument("--prompt", help="this member's first prompt instead of the team's template")
    pa.add_argument("--proxy", nargs="?", const="prod", choices=PROXIES,
                    help="run its CLI through the LLM gateway (default: prod), as its launcher's first argument "
                         "`--proxy=GATEWAY` (claude, codex, agy)")
    pa.add_argument("--account", metavar="LABEL", help="run its CLI on this provider account of its host (claude, codex; "
                                                       "`dasteam accounts list`)")
    pa.add_argument("--move", action="store_true",
                    help="move a member from another managed team of this host (or resume its retired/stopped "
                         "local conversation here) without starting fresh")
    pa.add_argument("--wait", type=float, default=MOVE_WAIT_S / 60.0, metavar="MINUTES",
                    help="moving a running member: how long to wait for it to be between turns (default: %(default)g)")
    for cmd, what in (("start", "start a member's CLI in its session (resuming its conversation)"),
                      ("stop", "ask a member's CLI to exit; its session stays"),
                      ("restart", "stop, then start a member's CLI (resuming its conversation)"),
                      ("reset", "stop a member's CLI, then start a new conversation with the reset prompt")):
        px = ms.add_parser(cmd, help=what)
        px.add_argument("name")
        _team_option(px)
        if cmd in ("start", "restart"):
            px.add_argument("--fresh", action="store_true", help="a new conversation with the first prompt")
        if cmd == "restart":
            px.add_argument("--host", metavar="HOST",
                            help="run it on this configured SSH host, or back on the team's own host (its name in "
                                 "`managed list`), from now on, resuming its conversation; refused, "
                                 "with nothing stopped, when its transcript is not readable there")
            px.add_argument("--account", metavar="LABEL",
                            help="run it on this provider account of its host from now on, resuming its conversation "
                                 f"(`dasteam accounts list`; {NO_ACCOUNT}: the host's own login); refused, with nothing "
                                 "stopped, when the account is not ready there")
    prs = ms.add_parser("restore", help="after a host restart: recreate the server and every session, resume each CLI")
    _team_option(which := prs.add_mutually_exclusive_group())
    which.add_argument("--all", dest="all_teams", action="store_true", help="every managed team of the host")
    pdr = ms.add_parser("dirs", help="the subdirectories of PATH on this host (what the add-member picker lists)")
    pdr.add_argument("path", nargs="?", default="", help="an absolute directory; default: the home directory")
    pdr.add_argument("--json", dest="dirs_json", action="store_true", help="accepted: the listing is always JSON")
    pli = ms.add_parser("limits", help="the limits of the account a CLI is signed in to on this host, as JSON "
                                       "(what another host's bridge asks)")
    pli.add_argument("--cli", required=True, choices=LIMIT_CLIS)
    pli.add_argument("--account", metavar="LABEL", help="of this provider account of the host (docs/accounts.md)")
    pmo = ms.add_parser("models", help="the models a CLI or an LLM gateway offers on this host, as a JSON list "
                                       "(what the add-member form suggests live)")
    pmo.add_argument("--cli", required=True, choices=MANAGED_CLIS)
    pmo.add_argument("--proxy", choices=PROXIES, help="the LLM gateway's list ([managed.gateways.<name>] models_command)")
    prd = ms.add_parser("read", help="a file or directory of this host, as JSON (what another host's dashboard shows)")
    prd.add_argument("kind", choices=("file", "list", "raw"))
    prd.add_argument("--cwd", required=True, help="the directory PATH is relative to")
    for opt, text in (("cli", "the CLI of the member whose text PATH is in"), ("session", "its session id"),
                      ("transcript", "its transcript"), ("as-of", "the time of that text, `now` or `none`")):
        prd.add_argument(f"--{opt}", default="", help=text)
    prd.add_argument("path")
    pch = ms.add_parser("chat", help="a member's chat view as JSON lines, from the transcript on this host, until the "
                                     "caller closes it (what another host's bridge relays)")
    pch.add_argument("name")
    pch.add_argument("--team", required=True)
    prb = ms.add_parser("resumable", help="whether a member's recorded conversation can resume on this host, as JSON "
                                          "(what `restart --host` asks the new host)")
    prb.add_argument("name")
    prb.add_argument("--team", required=True)
    pat = ms.add_parser("attach", help="attach this terminal to a member's session")
    pat.add_argument("name")
    _team_option(pat)
    pr = ms.add_parser("remove", help="end a member's session and unregister it")
    pr.add_argument("name")
    _team_option(pr)
    pr.add_argument("--force", action="store_true", help="also while the member has not retired")
    po = ms.add_parser("offers", help="set or update a member's sub-agent allowance (mails the change once)")
    po.add_argument("name")
    po.add_argument("spec", help="model=count pairs (e.g. opus=2,sonnet=4), or 0/none for no sub-agents")
    _team_option(po)
    pl = ms.add_parser("list", help="the managed teams and their members' sessions")
    pl.add_argument("--team")
    prh = ms.add_parser("rehost", help="key the team whose tmux server runs here by this host (after an upgrade)")
    prh.add_argument("--from", dest="old", required=True, metavar="HOST", help="the host key the team has now")
    _team_option(prh)
    pd = ms.add_parser("destroy", help="unbind a team of this host and stop its tmux server")
    _team_option(pd)
    pd.add_argument("--force", action="store_true", help="also while sessions run")
    psv = ms.add_parser("serve", help="the terminal bridge of this host's team (a role of dasteam serve)")
    psv.add_argument("--listen", metavar="[HOST:]PORT", help=f"default: [managed.hosts.<host>] listen, then [managed] listen, else {DEFAULT_LISTEN}")
    prun = ms.add_parser("run", help="(in a member's session) start its CLI")
    prun.add_argument("name")
    prun.add_argument("--team", required=True)
    how = prun.add_mutually_exclusive_group()
    how.add_argument("--fresh", action="store_true")
    how.add_argument("--reset", action="store_true")


# `dasteam`'s options before its command that take a value.
_VALUE_OPTIONS = ("--home", "--url")


def split_cli_args(argv: list[str]) -> tuple[list[str], list[str] | None]:
    """`dasteam ... managed add ... -- ARGS`: the command line before the first `--`, and ARGS, the
    CLI's own arguments, which argparse never sees (how it treats `--` before a trailing positional
    differs between Python versions). For any other command: the command line as it is, and None."""
    if "--" not in argv:
        return argv, None
    head, tail = argv[:argv.index("--")], argv[argv.index("--") + 1:]
    i = 0
    while i < len(head) and head[i].startswith("-"):  # `dasteam`'s own options precede its command
        i += 2 if head[i] in _VALUE_OPTIONS else 1
    if head[i:i + 2] == ["managed", "add"]:
        return head, tail
    return argv, None


def _session_text(s: dict[str, Any] | None, known: bool) -> str:
    if not known:
        return "unknown (host offline)"
    if s is None:
        return "no session"
    if s.get("running"):
        return "running"
    return f"exited ({s.get('exit_status')})"


def _restore_all(mg: Managed) -> tuple[list[dict[str, Any]], int]:
    """Restore each managed team of the host; one that fails is reported and leaves the others."""
    done, rc = [], 0
    for team in mg.teams_here():
        mg.topic = team["topic"]
        try:
            done.append(mg.restore())
        except (UsageError, NotFound, Conflict, TmuxError, OSError) as e:
            print(f"dasteam managed: {team['topic']}: {e}", file=sys.stderr)
            rc = 1
    return done, rc


def run_managed(args: argparse.Namespace, store: Any, config: DasteamConfig) -> int:
    mg = Managed(store, config)
    cmd = args.managed_cmd
    try:
        if cmd == "run":
            return mg.run(args.team, args.name, fresh=args.fresh, reset=args.reset)
        if cmd == "dirs":  # a local listing: no store, no team (an execution host answers it over ssh)
            try:
                print(json.dumps(list_directories(args.path, mg.host)))
            except (UsageError, NotFound) as e:
                print(f"dasteam managed: {e}", file=sys.stderr)
                return 1
            return 0
        if cmd == "models":  # asked here: no store, no team (an execution host answers it over ssh)
            try:
                print(json.dumps(live_models(config.managed, args.cli, args.proxy)))
            except UsageError as e:
                print(f"dasteam managed: {e}", file=sys.stderr)
                return EX_USAGE
            return 0
        if cmd == "chat":
            return serve_chat(store, config, validate_topic(args.team)[0], args.name)
        if cmd == "resumable":
            print(json.dumps({"resume": mg.resumable(validate_topic(args.team)[0], args.name)}))
            return 0
        if cmd == "read":
            try:
                author = {k: getattr(args, k) for k in ("cli", "session", "transcript", "as_of")} if args.as_of else None
                print(json.dumps(read_for_bridge(args.kind, args.cwd, args.path, author, (mg.host, machine_name(config)))))
            except (UsageError, NotFound) as e:
                print(json.dumps({"error": str(e), "not_found": isinstance(e, NotFound)}))
            return 0
        if cmd == "serve":
            listen = args.listen or configured_listen(config.managed, mg.host)
            try:  # one bridge per host
                lock = singleton.acquire(config.home / bridge_lock_name(mg.host))  # held until exit
            except singleton.AlreadyRunning as e:
                print(f"dasteam managed serve: {e}", file=sys.stderr)
                return 1
            try:
                return serve_bridge(store, config, listen)
            finally:
                singleton.release(lock)
        if cmd not in ("create", "list") and args.team is not None:  # else `Managed.team` tells which
            mg.topic = validate_topic(args.team)[0]
        rc = 0
        if cmd == "create":
            template = Path(args.prompt_template).read_text(encoding="utf-8") if args.prompt_template else None
            resume_template = Path(args.resume_template).read_text(encoding="utf-8") if args.resume_template else None
            reset_template = Path(args.reset_template).read_text(encoding="utf-8") if args.reset_template else None
            team = mg.create(args.team, template, resume_template=resume_template, reset_template=reset_template)
            out: Any = team
            text = (f"{team['topic']} is managed on {team['host']}: tmux -L {team['socket']} "
                    f"({'started' if team['server_started'] else 'already running'})")
        elif cmd == "template":
            if args.template_cmd == "show":
                team = mg.team()
                template = ((team.get("resume_template") or DEFAULT_RESUME_TEMPLATE) if args.resume
                            else (team.get("reset_template") or DEFAULT_RESET_TEMPLATE) if args.reset
                            else (team.get("prompt_template") or ""))
                print(template, end="" if template.endswith("\n") else "\n")
                return 0
            team = mg.set_template(Path(args.file).read_text(encoding="utf-8"), resume=args.resume, reset=args.reset)
            out, text = team, f"template of {team['topic']} replaced"
        elif cmd == "add":
            offers = parse_offers(args.offers) if args.offers is not None else None
            m = mg.add(args.name, cli=args.cli, role=args.role, cwd=args.cwd, model=args.model, prompt=args.prompt,
                       args=args.cli_args, proxy=args.proxy, host=args.host, account=args.account, wait_s=max(0.0, args.wait) * 60.0,
                       move=args.move, offers=offers, say=lambda line: print(line, file=sys.stderr, flush=True))
            how = (f"moved from {m['from_team']}" if m.get("from_team")
                   else "moved" if m["moved"]
                   else "added (named by the model)" if m["named"]
                   else "added")
            out, text = m, f"{how} {m['name']} ({m['cli']}) in {m['cwd']}: `dasteam managed attach {m['name']} --team {m['topic']}`"
        elif cmd == "offers":
            actor = os.environ.get("DASTEAM_AS", "").strip() or None
            res = mg.set_offers(args.name, parse_offers(args.spec), actor=actor)
            offers_str = format_offers(res.get("offers"))
            out = res
            text = f"{res['name']}: sub-agent allowance set to {offers_str} (mailed #{res['notified_message_id']})"
        elif cmd in ("start", "restart"):
            on = {k: v for k in ("host", "account") if cmd == "restart" and (v := getattr(args, k)) is not None}
            res = getattr(mg, cmd)(args.name, fresh=args.fresh, **on)
            out, text = res, (f"{res['name']}: started ({'fresh' if args.fresh else 'resuming'})"
                              + (f" on {res['host']}" if "host" in on else "")
                              + (f" with account {res['account'] or NO_ACCOUNT}" if "account" in on else "")
                              + (f"\nnot verified that its old CLI ended on {res['old_cli_unchecked']}"
                                 if res.get("old_cli_unchecked") else ""))
        elif cmd == "reset":
            res = mg.reset(args.name)
            out, text = res, f"{res['name']}: started (reset: a new conversation with the reset prompt)"
        elif cmd == "stop":
            res = mg.stop(args.name)
            out, text = res, f"{res['name']}: {'stopped' if res['stopped'] else res.get('why')}"
        elif cmd == "restore":
            if args.all_teams and mg.teams_here():
                teams, rc = _restore_all(mg)
                out = teams
            else:
                teams = [mg.restore()]
                out = teams[0]
            text = "\n".join(line for res in teams for line in
                             [f"{res['topic']}: server {'started' if res['server_started'] else 'running'}"]
                             + [f"  {m['name']}: {m['action']}" for m in res["members"]])
        elif cmd == "attach":
            argv, env = mg.attach_argv(args.name)
            os.execvpe(argv[0], argv, env)
        elif cmd == "remove":
            m = mg.remove(args.name, force=args.force)
            out, text = m, f"removed {m['name']}"
        elif cmd == "rehost":
            team = mg.rehost(args.old)
            out = team
            text = (f"{team['topic']} is managed on {team['host']} (was {args.old}): "
                    f"its bridge starts there within seconds where `dasteam serve` runs (`dasteam up serve`)")
        elif cmd == "destroy":
            res = mg.destroy(force=args.force)
            out = res
            text = f"{res['topic']} is no longer managed" + (f"; ended {', '.join(res['ended'])}" if res["ended"] else "")
        elif cmd == "list":
            teams = mg.list(args.team)
            if args.json:
                print(json.dumps(teams, indent=2, default=str))
                return 0
            for t in teams:
                state = "online" if t["online"] else "offline"
                print(f"{t['topic']} on {t['host']} ({state})")
                for m in t["members"]:
                    s = m.get("session")
                    act = f", active {fmt_age(now_ts() - s['activity'])} ago" if s and s.get("activity") else ""
                    model = (f" {m['model']}" if m.get("model") else "") + (f" via {m['proxy']}" if m.get("proxy") else "")
                    model += f" as {m['account']}" if m.get("account") else ""
                    execution = f" on {m['host']}" if m.get("host") else ""
                    print(f"  {m['name']} ({m['cli']}{model}, {m['role']}{execution}): "
                          f"{_session_text(s, m['state_known'])}{act}"
                          + (f", {m['cgroup']['mem_gib']:.1f} GiB" if m.get("cgroup") else ""))
                counted = [m for m in t["members"] if m.get("in_cgroup") is not None]
                outside = [m["name"] for m in counted if not m["in_cgroup"]]
                if outside:
                    print(f"  outside a session cgroup until restarted: {len(outside)} of {len(counted)} running "
                          f"({', '.join(outside)})")
                if t.get("shells"):  # sessions of the server that are no members (the dashboard's Terminal)
                    shells = [x["name"] + (f" on {x['host']}" if x.get("host") else "") for x in t["shells"]]
                    print(f"  plain shells, not members: {', '.join(shells)}")
            return 0
        else:
            raise UsageError(f"unknown managed command {cmd!r}")
    except (UsageError, NotFound, Conflict, TmuxError, OSError) as e:
        print(f"dasteam managed: {e}", file=sys.stderr)
        return EX_USAGE if isinstance(e, UsageError) else 1
    print(json.dumps(out, indent=2, default=str) if args.json else text)
    return rc
