# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""`dasteam scratch report|plan|apply|gc`: scratch trees, sized reports and guarded cleanup, and
the pruning of Lake caches. `msg scratch` and `dasteam tree gc` are its aliases for one release:
each runs the same code and names this command."""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

from .. import scratch
from ..config import DasteamConfig
from ..queue import cache_prune
from ..util import EX_TEMPFAIL, EX_USAGE, UsageError, emit_json as _emit_json, now_ts, parse_duration, split_csv as _split_csv
from . import cache as scratch_cache
from . import clean as scratch_clean
from . import report as scratch_report


def add_parser(sub: Any, *, caller_flag: bool = False) -> argparse.ArgumentParser:
    """The `scratch` command under `sub`; `caller_flag`: plan and apply take `--as NAME` (msg has
    its own global `--as`)."""
    psc = sub.add_parser("scratch", help="scratch trees: sized reports and guarded cleanup")
    psc_sub = psc.add_subparsers(dest="scratch_cmd", required=True)
    pscr = psc_sub.add_parser("report", help="one row per scratch tree: sizes, git state, verdict (from the snapshot)")
    pscr.add_argument("--owner", help="only the trees of this agent (and its sub-agents)")
    pscr.add_argument("--fresh", nargs="?", const="*", metavar="TREE,...",
                      help="walk first: every tree (no value) or the trees named, then report")
    pscp = psc_sub.add_parser("plan", help="write a dry-run plan for tree cleanup or a read-only Lake cache census")
    pscp.add_argument("--tier", type=int, choices=[1, 2], default=1)
    pscp.add_argument("--cache", metavar="DIR", help="only plan cache-only Lake artifacts under DIR; never apply")
    pscp.add_argument("--limit", type=int, help="with --cache: cap planned files, oldest first (default: 1000)")
    pscp.add_argument("--owner", help="only consider trees of this agent (and its sub-agents)")
    pscp.add_argument("--out", help="plan JSON to write (default: $DASTEAM_HOME/scratch-tierN-plan.json)")
    pscp.add_argument("--min-age", default="24h", metavar="DURATION",
                      help="newest age-counted mtime (tier 2: hardlinks and git packs excluded; cache: mtime+ctime) must be this old")
    psca = psc_sub.add_parser("apply", help="revalidate and apply a caller-written tier-1 or tier-2 plan")
    psca.add_argument("plan_file", help="the plan JSON written by this same --as caller")
    ptg = psc_sub.add_parser(
        "gc",
        help="prune Lake caches under a cap now: least recently used artifacts no tree links (link count 1) first",
    )
    add_gc_options(ptg)
    if caller_flag:
        for p in (pscp, psca):
            p.add_argument("--as", dest="agent", metavar="NAME", help="who writes or applies the plan")
    return psc


def add_gc_options(p: argparse.ArgumentParser) -> None:
    p.add_argument("--cache", action="append", default=[], metavar="DIR", help="Lake cache directory (repeatable)")
    p.add_argument("--cap", type=float, default=cache_prune.DEFAULT_CAP_GIB, metavar="GIB",
                   help="size cap of each cache's artifacts in GiB (default: %(default)s)")


def note_alias(old: str) -> None:
    """The one line an alias prints: the command it stands for."""
    print(f"{old} is now `dasteam scratch`; the alias goes in the next release", file=sys.stderr)


def run(store: Any, config: DasteamConfig, args: argparse.Namespace) -> int:
    """`dasteam scratch report|plan|apply|gc`."""
    if args.scratch_cmd == "gc":
        return run_gc(args)
    return _scratch_report(store, config, args)


def _scratch_plan(store: Any, config: DasteamConfig, args: argparse.Namespace) -> int:
    caller = getattr(args, "agent", None)
    if not caller:
        raise UsageError("--as NAME is required for `dasteam scratch plan`")
    if args.cache:
        if args.owner or args.tier != 1:
            raise UsageError("--owner and --tier cannot be combined with --cache")
        try:
            age = parse_duration(args.min_age)
            plan = scratch_cache.make_plan(
                args.cache, min_age_s=age,
                limit=scratch_cache.DEFAULT_LIMIT if args.limit is None else args.limit)
            plan = scratch_cache.with_caller(plan, caller)
        except (OSError, ValueError) as e:
            raise UsageError(str(e)) from None
        out = Path(args.out) if args.out else config.home / "lake-cache-plan.json"
        scratch_clean.write_plan(plan, out)
        if args.json:
            _emit_json({"out": str(out), "plan": plan})
        else:
            print(f"Plan written by {caller}: {out}")
            print(scratch_cache.render_plan(plan))
        return 0
    if args.limit is not None:
        raise UsageError("--limit applies only with --cache")
    if config.scratch_root is None:
        raise UsageError("dasteam scratch needs `[scratch] root` in config.toml")
    snap = scratch_report.load_snapshot(config)
    if snap is None:
        raise UsageError(f"no snapshot of {config.scratch_root} yet: `dasteam scratch report --fresh` walks it")
    try:
        age = parse_duration(args.min_age)
        rows = scratch_report.rows(snap, config, store.agent_states(), scratch_report.in_use_now(store, config.scratch_root),
                                   owner=args.owner)
        plan = scratch_clean.make_plan(config, rows, caller, tier=args.tier, min_age_s=age)
    except (ValueError, PermissionError) as e:
        raise UsageError(str(e)) from None
    out = Path(args.out) if args.out else config.home / f"scratch-tier{args.tier}-plan.json"
    scratch_clean.write_plan(plan, out)
    if args.json:
        _emit_json({"out": str(out), "plan": plan})
    else:
        print(f"Plan written by {caller}: {out}")
        print(scratch_clean.render_plan(plan))
    return 0


def _scratch_apply(store: Any, config: DasteamConfig, args: argparse.Namespace) -> int:
    caller = getattr(args, "agent", None)
    if not caller:
        raise UsageError("--as NAME is required for `dasteam scratch apply`")
    try:
        plan = json.loads(Path(args.plan_file).read_text(encoding="utf-8"))
        results = scratch_clean.apply_plan(config, plan, caller, store.agent_states(), store)
    except (OSError, ValueError, PermissionError) as e:
        raise UsageError(str(e)) from None
    if args.json:
        _emit_json(results)
    return 0


def _scratch_report(store: Any, config: DasteamConfig, args: argparse.Namespace) -> int:
    if args.scratch_cmd == "plan":
        return _scratch_plan(store, config, args)
    if args.scratch_cmd == "apply":
        return _scratch_apply(store, config, args)
    """`dasteam scratch report`: the rows of the snapshot, verdicts decided now (owners, in use)."""
    root = config.scratch_root
    if root is None:
        raise UsageError("dasteam scratch needs `[scratch] root` in config.toml")
    if args.fresh is not None:
        names = None if args.fresh == "*" else _split_csv([args.fresh])
        if names is not None and (missing := [n for n in names if n not in set(scratch.entries(root))]):
            raise UsageError(f"--fresh {','.join(missing)}: not a scratch tree under {root}")
        try:
            scratch_report.refresh(config, names)
        except scratch_report.WalkBusy:
            print(f"dasteam scratch: another walk of {root} is running; run again when it ends", file=sys.stderr)
            return EX_TEMPFAIL
    snap = scratch_report.load_snapshot(config)
    if snap is None:
        raise UsageError(f"no snapshot of {root} yet: `dasteam scratch report --fresh` walks it")
    try:
        used = scratch_report.in_use_now(store, root)
    except scratch_report.ProcessesUnseen as e:
        raise UsageError(str(e)) from None
    rows = scratch_report.rows(snap, config, store.agent_states(), used, owner=args.owner)
    if args.json:
        _emit_json({"root": str(root), "walked_at": snap.get("walked_at"), "host": snap.get("host"),
                    "cap_sys_admin": snap.get("cap_sys_admin"), "answerer": config.scratch_answerer,
                    "notes": snap.get("notes") or [], "trees": rows})
    else:
        print(scratch_report.render(snap, rows, config, now_ts()))
    return 0


def run_gc(args: argparse.Namespace) -> int:
    """`dasteam scratch gc` (needs no configuration: it runs wherever a cache is)."""
    if not args.cache:
        print("dasteam scratch gc: needs --cache DIR", file=sys.stderr)
        return EX_USAGE
    if not 0 <= args.cap < float("inf"):
        print("dasteam scratch gc: --cap must be a nonnegative number of GiB", file=sys.stderr)
        return EX_USAGE
    results = [cache_prune.prune(d, int(args.cap * cache_prune.GIB)) for d in args.cache]
    if args.json:
        print(json.dumps({r.cache: {"size": r.size, "cap": r.cap, "removed": r.removed, "freed": r.freed,
                                    "over": r.over, "error": r.error} for r in results}))
    else:
        for r in results:
            print(r.summary())
    return 1 if any(r.error or r.over for r in results) else 0

