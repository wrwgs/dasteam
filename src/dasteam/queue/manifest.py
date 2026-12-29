# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Job Manifest schema, DAG validation, write-set & build-root detection."""

from __future__ import annotations

import difflib
import functools
import hashlib
import json
import math
import os
import re
import shlex
import stat
import sys
import tempfile
import tomllib
from collections import deque
from collections.abc import Callable, Collection
from pathlib import Path
from typing import Any

from ..config import QueueConfig
from ..util import SHARD_ID_RE, UsageError, flatten_one_line


class KeptManifest(dict[str, Any]):
    """A stored job's manifest that the store parses once and hands out again while its text stays
    the same (`QueueMixin._manifest`), so nobody may change one. `derived` keeps what follows from
    it alone (`derive`). A copy of it is a plain dict."""
    __slots__ = ("derived",)

    def __init__(self, *args: Any, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.derived: dict[Any, Any] = {}

    def __reduce__(self) -> tuple[Any, ...]:
        return dict, (dict(self),)


def derive(manifest: dict[str, Any], key: Any, make: Callable[[], Any]) -> Any:
    """`make()`, which follows from `manifest` and `key` alone: once per kept manifest
    (`KeptManifest`), each time for any other. The caller must not change it."""
    if not isinstance(manifest, KeptManifest):
        return make()
    kept = manifest.derived
    if key not in kept:
        kept[key] = make()
    return kept[key]


BUILD_MARKERS = (
    "lakefile.toml",
    "lakefile.lean",
    "Cargo.toml",
    "go.mod",
    "package.json",
    "pyproject.toml",
    "CMakeLists.txt",
    "Makefile",
)

TRANSPARENT_WRAPPERS = frozenset({"env", "exec", "nice", "ionice", "time", "stdbuf", "timeout"})
SHELL_WRAPPERS = frozenset({"sh", "bash", "zsh", "dash"})
SHELL_BOILERPLATE = frozenset({
    "set", "shopt", "export", "unset", "local", "declare", "readonly",
    "cd", "pushd", "popd", "pwd", "echo", "printf", "mkdir", "rm", "rmdir",
    "touch", "cp", "mv", "ln", "true", "false", ":", "test", "[",
    "ulimit", "umask", "trap", "source", ".", "env", "printenv",
})
PYTHON_TOOLS = frozenset({"python", "python3", "pypy3"})
SUBCMD_TOOLS = frozenset({
    "python", "python3", "pypy3", "node", "deno", "bun", "ruby", "perl",
    "cargo", "lake", "go", "make", "cmake", "ninja", "npm", "pnpm", "yarn",
    "uv", "pip", "git", "dotnet", "mvn", "gradle", "bazel", "buck2",
})
# Flags that take a following argument token when locating a subcommand/script name.
_FLAG_WITH_ARG = frozenset({
    "-C", "-f", "-d", "-p", "-I", "-L", "-W",
    "--dir", "--file", "--manifest-path", "--package", "--config",
})
# Python's own options that take an argument (`-I`, `-B`, ... take none); `-c`/`-m` are handled apart.
_PYTHON_FLAG_WITH_ARG = frozenset({"-W", "-X", "--check-hash-based-pycs"})
# Shell options taking a following argument (`bash -o pipefail script.sh`).
_SHELL_FLAG_WITH_ARG = frozenset({"-o", "+o", "-O", "+O", "--rcfile", "--init-file"})
# A script's positional parameters spliced in whole (`exec "$@"`; shlex has removed the quotes).
_ALL_ARGS_TOKENS = frozenset({"$@", "${@}", "$*", "${*}"})
# Wrapper-specific flags that consume a following argument token.
_WRAPPER_FLAG_WITH_ARG: dict[str, frozenset[str]] = {
    "nice": frozenset({"-n", "--adjustment"}),
    "ionice": frozenset({"-c", "-n", "-p", "--class", "--classdata"}),
    "timeout": frozenset({"-k", "-s", "--kill-after", "--signal"}),
    "env": frozenset({"-u", "-C", "--unset", "--chdir"}),
    "stdbuf": frozenset({"-i", "-o", "-e", "--input", "--output", "--error"}),
}
# An argv this long made almost entirely of one-character words is a string split into characters.
MANGLED_MIN_ARGS = 8
MANGLED_SINGLE_FRACTION = 0.8
_HEX_RE = re.compile(r"\b[0-9a-fA-F]{7,}\b")
_NUM_RE = re.compile(r"\b\d+\b")
# A comma-separated list of normalized numbers or hashes, whatever its length.
_LIST_RE = re.compile(r"<(?:N|hex)>(?:,<(?:N|hex)>)+")


def mangled_argv(cmd: list[str] | str) -> bool:
    """True for an argv of more than MANGLED_MIN_ARGS words nearly all one character long: a
    command string passed where a list of words was expected."""
    if isinstance(cmd, str) or len(cmd) <= MANGLED_MIN_ARGS:
        return False
    return sum(1 for w in cmd if len(w) == 1) >= MANGLED_SINGLE_FRACTION * len(cmd)


def load_manifest_data(path_or_dash: str) -> tuple[dict[str, Any], Path]:
    """Load JSON or TOML manifest from file path or '-' (stdin). Returns (data, base_dir)."""
    if path_or_dash == "-":
        raw_text = __import__("sys").stdin.read()
        base = Path.cwd()
        return _parse_json_or_toml(raw_text, "<stdin>"), base
    p = Path(path_or_dash).expanduser().resolve()
    if not p.is_file():
        raise UsageError(f"manifest file not found: {p}")
    raw_text = p.read_text(encoding="utf-8")
    return _parse_json_or_toml(raw_text, str(p)), p.parent


def _parse_json_or_toml(text: str, src: str) -> dict[str, Any]:
    s = text.lstrip()
    if not s:
        raise UsageError(f"empty manifest: {src}")
    if s.startswith("{"):
        try:
            obj = json.loads(s)
        except json.JSONDecodeError as e:
            raise UsageError(f"invalid JSON manifest ({src}): {e}") from e
    else:
        try:
            obj = tomllib.loads(text)
        except tomllib.TOMLDecodeError as e:
            raise UsageError(f"invalid TOML manifest ({src}): {e}") from e
    if not isinstance(obj, dict):
        raise UsageError(f"manifest root must be an object/table ({src})")
    return obj


def detect_build_root(cwd: Path) -> Path:
    """Walk up from cwd to locate nearest language/build package root (Lake, Cargo, Go, etc.)."""
    cur = cwd.resolve()
    for candidate in (cur, *cur.parents):
        for marker in BUILD_MARKERS:
            if (candidate / marker).exists():
                return candidate
        if (candidate / ".git").exists():
            break
    return cur


def _norm_path(raw: str, base: Path) -> str:
    p = Path(raw).expanduser()
    if not p.is_absolute():
        p = base / p
    return os.path.normpath(str(p))


def _real_path(raw: str, base: Path) -> str:
    p = Path(raw).expanduser()
    if not p.is_absolute():
        p = base / p
    return os.path.realpath(str(p))


# A plan compares the same few hundred declared paths with each other many times in a tick.
_normpath = functools.lru_cache(maxsize=1 << 14)(os.path.normpath)


def paths_overlap(a: str, b: str) -> bool:
    na = _normpath(a)
    nb = _normpath(b)
    if na == nb:
        return True
    sep = os.sep
    return na.startswith(nb.rstrip(sep) + sep) or nb.startswith(na.rstrip(sep) + sep)


def paths_inside(path: str, root: str) -> bool:
    """Whether `path` is `root` or lies below it."""
    np_, nr = os.path.normpath(path), os.path.normpath(root)
    return np_ == nr or np_.startswith(nr.rstrip(os.sep) + os.sep)


@functools.lru_cache(maxsize=1 << 12)
def _write_set(paths: tuple[str, ...]) -> tuple[frozenset[str], frozenset[str]]:
    """The normalized `paths`, and they with every directory above them."""
    named = frozenset(map(_normpath, paths))
    above: set[str] = set()
    for p in named:
        while p and p not in above:
            above.add(p)
            p = p[:p.rfind(os.sep)] if os.sep in p else ""
    if any(p.startswith(os.sep) for p in named):
        above.update((os.sep, os.sep * 2))  # `normpath` keeps two leading slashes
    return named, frozenset(above)


def write_sets_overlap(ws_a: Collection[str], ws_b: Collection[str]) -> bool:
    """Whether a path of one set is, or lies below, a path of the other (`paths_overlap` for some
    pair). A plan asks this for the waiting shards against the running ones, tens of thousands of
    times a tick: O(|a| + |b|), not a comparison of each pair."""
    if not ws_a or not ws_b:
        return False
    (a, above_a), (b, above_b) = _write_set(tuple(ws_a)), _write_set(tuple(ws_b))
    return not (a.isdisjoint(above_b) and b.isdisjoint(above_a))


def _strip_wrappers(tokens: list[str]) -> list[str]:
    """Strip leading VAR=val assignments and transparent wrappers (`env`, `exec`, `nice`, `timeout`, ...)."""
    idx = 0
    while idx < len(tokens):
        t = tokens[idx]
        if "=" in t and not t.startswith("-"):
            idx += 1
            continue
        base = os.path.basename(t)
        if base in TRANSPARENT_WRAPPERS:
            idx += 1
            flag_args = _WRAPPER_FLAG_WITH_ARG.get(base, frozenset())
            while idx < len(tokens) and tokens[idx].startswith("-"):
                ft = tokens[idx]
                idx += 1
                if ft == "--":
                    break
                if ft in flag_args and idx < len(tokens):
                    idx += 1
            # `timeout` takes a duration argument before the wrapped command
            if base == "timeout" and idx < len(tokens):
                idx += 1
            continue
        break
    return tokens[idx:] or tokens


def _split_shell_statements(script: str) -> list[str]:
    """Split a shell script into top-level statements on newlines, `;`, `&&`, `||` outside quotes,
    ignoring `#` comments outside quotes."""
    stmts: list[str] = []
    buf: list[str] = []
    in_sq = False
    in_dq = False
    esc = False
    i = 0
    n = len(script)
    while i < n:
        ch = script[i]
        if esc:
            buf.append(ch)
            esc = False
            i += 1
            continue
        if ch == "\\" and not in_sq:
            esc = True
            buf.append(ch)
            i += 1
            continue
        if ch == "'" and not in_dq:
            in_sq = not in_sq
            buf.append(ch)
            i += 1
            continue
        if ch == '"' and not in_sq:
            in_dq = not in_dq
            buf.append(ch)
            i += 1
            continue
        if not in_sq and not in_dq:
            # Skip `#` comments to end of line when `#` begins a word
            if ch == "#" and (not buf or buf[-1].isspace()):
                while i < n and script[i] != "\n":
                    i += 1
                continue
            if ch in ("\n", ";"):
                stmts.append("".join(buf).strip())
                buf.clear()
                i += 1
                continue
            if ch in ("&", "|") and i + 1 < n and script[i + 1] == ch:
                stmts.append("".join(buf).strip())
                buf.clear()
                i += 2
                continue
        buf.append(ch)
        i += 1
    if buf:
        stmts.append("".join(buf).strip())
    return [s for s in stmts if s and not s.startswith("#")]


def _first_pipe_stage(stmt: str) -> str:
    """Return the part of `stmt` before an unquoted `|`."""
    in_sq = False
    in_dq = False
    esc = False
    for idx, ch in enumerate(stmt):
        if esc:
            esc = False
            continue
        if ch == "\\" and not in_sq:
            esc = True
            continue
        if ch == "'" and not in_dq:
            in_sq = not in_sq
            continue
        if ch == '"' and not in_sq:
            in_dq = not in_dq
            continue
        if not in_sq and not in_dq and ch == "|":
            return stmt[:idx].strip()
    return stmt.strip()


def _unwrap_shell_script(script: str, args: list[str]) -> list[str] | None:
    """Extract the primary substantive command from a shell script, skipping setup boilerplate.

    `args` are the script's positional parameters (`$1 ...`, less any `shift`ed before the
    command): a command that splices them in (`exec "$@"`, how a wrapper script runs the command
    it was given) names them."""
    substantive: list[tuple[list[str], list[str]]] = []
    for stmt in _split_shell_statements(script):
        head = _first_pipe_stage(stmt)
        if not head:
            continue
        try:
            toks = shlex.split(head)
        except ValueError:
            toks = head.split()
        if not toks:
            continue
        core = _strip_wrappers(toks)
        if not core:
            continue
        first = core[0]
        if first == "shift" and len(core) <= 2:
            count = core[1] if len(core) == 2 else "1"
            args = args[int(count):] if count.isdigit() else args
            continue
        if "=" in first and not first.startswith("-"):
            continue
        if os.path.basename(first) in SHELL_BOILERPLATE:
            continue
        substantive.append((core, args))
    if not substantive:
        return None
    core, args = substantive[-1]
    if not any(t in _ALL_ARGS_TOKENS for t in core):
        return core
    spliced: list[str] = []
    for t in core:
        if t in _ALL_ARGS_TOKENS:
            spliced.extend(args)
        else:
            spliced.append(t)
    return _unwrap_command(spliced) if spliced else None


def _unwrap_command(cmd: list[str] | str) -> list[str]:
    """Unwrap shell `-c` wrappers (and shell strings) to the underlying command tokens."""
    if isinstance(cmd, str):
        # A string command is executed via `bash -c` by runner.py
        unwrapped = _unwrap_shell_script(cmd, [])
        if unwrapped:
            return unwrapped
        try:
            tokens = shlex.split(cmd)
        except ValueError:
            tokens = cmd.split()
        return _strip_wrappers(tokens)

    core = _strip_wrappers(list(cmd))
    if core and os.path.basename(core[0]) in SHELL_WRAPPERS:
        i = 1
        while i < len(core):
            tok = core[i]
            if tok == "--":
                break
            if tok in _SHELL_FLAG_WITH_ARG:  # e.g. `bash -o pipefail`
                i += 2
                continue
            if not tok.startswith(("-", "+")):  # positional script path (e.g. `bash script.sh -c arg`)
                break
            if tok.startswith("-") and not tok.startswith("--") and "c" in tok[1:]:
                if i + 1 < len(core):
                    # `sh -c <script> [<$0> <$1> ...]`: the script's "$@" is what follows its `$0`
                    unwrapped = _unwrap_shell_script(core[i + 1], core[i + 3:])
                    if unwrapped:
                        return unwrapped
                break
            i += 1
    return core


def _extract_subcommand(tool: str, toks: list[str]) -> str | None:
    """For generic interpreters/build drivers, return the script basename or subcommand; for a
    shell, the script it runs."""
    shell = tool in SHELL_WRAPPERS
    python = tool in PYTHON_TOOLS
    if not (shell or tool in SUBCMD_TOOLS) or len(toks) < 2:
        return None
    with_arg = _SHELL_FLAG_WITH_ARG if shell else _PYTHON_FLAG_WITH_ARG if python else _FLAG_WITH_ARG
    i = 1
    while i < len(toks):
        t = toks[i]
        # inline code, not a reusable subcommand name (a shell's `-e` is errexit)
        inline = (t.startswith("-") and not t.startswith("--") and "c" in t[1:]) if shell else t in ("-c", "-e")
        if inline:
            return None
        if python and t == "-m" and i + 1 < len(toks):
            return toks[i + 1]
        if t in with_arg:
            i += 2
            continue
        if t.startswith("-") or (shell and t.startswith("+")):
            i += 1
            continue
        sub = os.path.basename(t)
        # For `lake env <binary> ...`, surface the binary name rather than generic `env`
        if tool == "lake" and sub == "env" and i + 1 < len(toks):
            nxt = os.path.basename(toks[i + 1])
            if nxt and not nxt.startswith("-"):
                return nxt
        return sub if sub else None
    return None


def _norm_path_token(tok: str, tmp_re: re.Pattern[str]) -> str:
    """Normalize a single token: temp paths, workspace prefixes (including `--flag=/abs/path`), hex,
    numbers, and lists of them (`3,17,42` is `<list>` whatever its length)."""
    if tmp_re.fullmatch(tok):
        t = "<tmp>"
    elif tok.startswith("/"):
        t = os.path.basename(tok.rstrip("/")) or tok
    elif tok.startswith("-") and "=" in tok:
        flag, val = tok.split("=", 1)
        if tmp_re.fullmatch(val):
            t = f"{flag}=<tmp>"
        elif val.startswith("/"):
            t = f"{flag}={os.path.basename(val.rstrip('/')) or val}"
        else:
            t = tmp_re.sub("<tmp>", tok)
    else:
        t = tmp_re.sub("<tmp>", tok)
    t = _HEX_RE.sub("<hex>", t)
    t = _NUM_RE.sub("<N>", t)
    return _LIST_RE.sub("<list>", t)


def _cmd_project(cwd: str) -> str:
    """The project part of a command's keys: the cwd's basename with numbers and hashes normalized."""
    return _NUM_RE.sub("<N>", _HEX_RE.sub("<hex>", os.path.basename(os.path.normpath(cwd)))) or "root"


def normalize_cmd_tokens(cmd: list[str] | str) -> list[str]:
    """The full normalized tokens of a command: unwrapped from `sh`/`bash -c` boilerplate (and a
    wrapper script's `exec "$@"`), with absolute path prefixes, temp paths, hex hashes, numbers
    and number lists normalized. `key_exact` holds the first eight of them."""
    core = _unwrap_command(cmd)
    tmp_root = re.escape(tempfile.gettempdir())
    tmp_re = re.compile(rf"({tmp_root}|/private/tmp|/tmp|/var/folders/[^/\s]+/[^/\s]+/T)/[^/\s'\"]+")
    return [_norm_path_token(tok, tmp_re) for tok in core]


def _workload_name(value: object) -> bool:
    return (isinstance(value, str) and 0 < len(value) <= 256 and value.isprintable()
            and value == value.strip() and len(value.encode("utf-8")) <= 256)


def _validate_workload(raw: Any, profile: str | None, sid: str, *, kind: str) -> dict[str, Any]:
    prefix = f"shard {sid}: 'workload'"
    if not _workload_name(profile):
        raise UsageError(f"{prefix} requires a printable profile of at most 256 UTF-8 bytes")
    if not isinstance(raw, dict) or raw.keys() - {"version", "items", "categories", "quantities"}:
        raise UsageError(f"{prefix} must contain only version, items, categories and quantities")
    if type(raw.get("version")) is not int or raw["version"] != 1:
        raise UsageError(f"{prefix}.version must be the integer 1")
    items = raw.get("items")
    if not isinstance(items, list) or not 1 <= len(items) <= 128 or not all(map(_workload_name, items)):
        raise UsageError(f"{prefix}.items must be an ordered list of 1 to 128 valid names")

    workload: dict[str, Any] = {"version": 1, "items": list(items)}
    for field in ("categories", "quantities"):
        if field not in raw:
            continue
        features = raw[field]
        if not isinstance(features, dict) or len(features) > 32 or not all(map(_workload_name, features)):
            raise UsageError(f"{prefix}.{field} must be an object with at most 32 valid feature names")
        if field == "categories" and not all(map(_workload_name, features.values())):
            raise UsageError(f"{prefix}.categories values must be valid names")
        if field == "quantities" and not all(
            type(value) in (int, float) and 0 <= value <= sys.float_info.max
            for value in features.values()
        ):
            raise UsageError(f"{prefix}.quantities values must be finite nonnegative numbers")
        workload[field] = dict(features)
    if kind == "build":
        categories = workload.get("categories", {})
        for name, allowed in (
            ("build_tree", ("fresh", "reused", "unknown")),
            ("artifact_cache", ("enabled", "disabled", "unknown")),
        ):
            if name in categories and categories[name] not in allowed:
                raise UsageError(f"{prefix}.categories.{name} must be one of {', '.join(allowed)}")
    return workload


def _workload_key(profile: str, items: list[str]) -> str:
    encoded = json.dumps([profile, items], ensure_ascii=False, separators=(",", ":")).encode("utf-8")
    return "workload:v1:" + hashlib.sha256(encoded).hexdigest()


def normalize_cmd_keys(
    cmd: list[str] | str, cwd: str, *, profile: str | None = None
) -> tuple[str, str]:
    """Compute (key_exact, key_family) for History resource learning (portable macOS + Linux).

    Unwraps `sh`/`bash -c` boilerplate (and a wrapper script's `exec "$@"`) and normalizes absolute
    path prefixes, temp paths, hex hashes, numbers and number lists so equivalent commands share
    history across workspaces; the project part is the cwd's basename, normalized the same way.
    When `profile` is given, both `key_family` (`profile:<name>`) and `key_exact` are scoped
    to that profile so identical commands under distinct profiles never collide.
    """
    norm_toks = normalize_cmd_tokens(cmd)

    tool = os.path.basename(norm_toks[0]) if norm_toks else "cmd"
    if profile:
        exact = f"profile:{profile}|{' '.join(norm_toks[:8])}"
        family = f"profile:{profile}"
    else:
        pkg = _cmd_project(cwd)
        exact = f"{pkg}|{' '.join(norm_toks[:8])}"
        sub = _extract_subcommand(tool, norm_toks)
        family = f"{pkg}|{tool}:{sub}" if sub else f"{pkg}|{tool}"
    return exact, family


# The one line for a submit that names `remote`, `per_host`, `host_tree` or `--local-only` (and for
# `queue unpin`)
REMOTE_IGNORED = "remote/per_host/host_tree/--local-only are ignored: placement is the queue's"
# The manifest fields of placement that the queue accepts and ignores
PLACEMENT_FIELDS = ("remote", "per_host", "host_tree")
# Shard keys a live project writes and the queue does not read: accepted and dropped, never a refusal
# (`peak_gib`: a smoke manifest generator; memory is `mem_gib`, or what the queue learns)
IGNORED_SHARD_KEYS = ("peak_gib",)
# Derived keys written into normalized manifests by `validate_manifest` / `size_inputs` /
# `graph.carry_project_env`, so printed manifests round-trip cleanly.
NORMALIZED_SHARD_KEYS = frozenset({
    "key_exact",
    "key_family",
    "key_workload",
    "outputs_defaulted",
    "inputs_size",
    "unset_env",
})
# Shard keys accepted by `validate_manifest` (on a shard or in top-level `defaults`).
# `writes` is a synonym for `outputs`; `mem_cap` is a synonym for `mem_cap_gib`.
SHARD_KEYS = frozenset({
    "id",
    "cmd",
    "cwd",
    "after",
    "requires",
    "outputs",
    "writes",
    "kind",
    "inputs",
    "cores",
    "expected_s",
    "long",
    "bound_outputs",
    "timeout_s",
    "mem_cap_gib",
    "mem_cap",
    "mem_gib",
    "pools",
    "profile",
    "workload",
    "env",
    "idempotent",
    "always",
    "label",
    *PLACEMENT_FIELDS,
    *IGNORED_SHARD_KEYS,
    *NORMALIZED_SHARD_KEYS,
})
# The one line for a manifest that names `persistent_tree`: accepted and ignored, as a key that
# lost its meaning is never a refusal (a `queue.toml` is versioned with its project, and the queue
# runs old commits of it)
PERSISTENT_TREE_IGNORED = ("persistent_tree is ignored: on a worker every job runs in a checkout of its commit, "
                           "reused from job to job with its build outputs")


def after_missing(sid: str, label: str) -> str:
    """The refusal of a non-build shard that states no `after`: it names the shard and its job."""
    job = f"job {label!r}" if label else "its job (no label)"
    return (f"shard {sid!r} of {job} states no 'after': name the build shards it needs, "
            "or after = [] if it needs none")


def unknown_capabilities(sid: str, unknown: list[str], defined: Collection[str]) -> str:
    """The refusal of a shard requiring a name the dispatcher's `[capabilities]` does not define."""
    names = ", ".join(unknown)
    known = ", ".join(sorted(defined)) if defined else "none"
    return (f"shard {sid!r} requires {names}: not a capability the dispatcher defines "
            f"(defined: {known})")


# What a pin is for, in the refusals of one (docs/queue.md "pin"): the reason says which.
PIN_PURPOSE = "a pin is for a trial, a diagnosis or a manager's stopgap, never to get a faster machine"


def unknown_pin_host(host: str, known: Collection[str]) -> str:
    """The refusal of a pin to a host that is neither the dispatcher's nor a registered worker."""
    names = ", ".join(sorted(known)) if known else "none"
    return f"pin {host!r}: not a host of this queue (hosts: {names})"


def pin_refused_team(team: str) -> str:
    """The refusal of a pin from a job whose team is not in the queue's `pin_teams`."""
    return f"pin refused: team {team!r} is not in this queue's pin_teams ({PIN_PURPOSE})"


def job_pin(raw: dict[str, Any], hosts: Collection[str] | None, *, team: str | None = None,
            pin_teams: Collection[str] = ()) -> dict[str, str] | None:
    """The job's `pin` and `pin_reason` (top level) as stored: `{"host", "reason"}` (the reason on
    one line), None without a pin. A pin without a reason, a reason without a pin, (with `team`,
    the job's team) a team not in `pin_teams`, or (with `hosts`, the queue's hosts by name) a
    host not among them is refused."""
    host, reason = raw.get("pin"), raw.get("pin_reason")
    if host is None and reason is None:
        return None
    if not isinstance(host, str) or not host.strip():
        raise UsageError("manifest 'pin_reason' without 'pin': name the host" if host is None
                         else "manifest 'pin' must be a host name")
    host = host.strip()
    reason = flatten_one_line(reason) if isinstance(reason, str) else ""
    if not reason:
        raise UsageError(f"pin {host!r} needs a reason (--pin-reason, or 'pin_reason' in the manifest): {PIN_PURPOSE}")
    if team is not None and team not in pin_teams:
        raise UsageError(pin_refused_team(team))
    if hosts is not None and host not in hosts:
        raise UsageError(unknown_pin_host(host, hosts))
    return {"host": host, "reason": reason}


def job_unpinned(raw: dict[str, Any]) -> dict[str, Any] | None:
    """The job's `unpinned` (names of second repositories that need not be at their pin) and
    `unpinned_reason` (top level) as `{"repositories", "reason"}`, None without either; one without
    the other is refused."""
    names, reason = raw.get("unpinned"), raw.get("unpinned_reason")
    if names is None and reason is None:
        return None
    if not isinstance(names, list) or not names or not all(isinstance(n, str) and n.strip() for n in names):
        raise UsageError("manifest 'unpinned_reason' without 'unpinned': name the repositories" if names is None
                         else "manifest 'unpinned' must be a list of queue.toml [repositories] names")
    names = sorted({n.strip() for n in names})
    reason = flatten_one_line(reason) if isinstance(reason, str) else ""
    if not reason:
        raise UsageError(f"unpinned {', '.join(names)} needs a reason (--unpinned-reason, or 'unpinned_reason' in "
                         "the manifest)")
    return {"repositories": names, "reason": reason}


def no_build_job(shards: list[dict[str, Any]]) -> bool:
    """Whether a job names no build shard (it has no build outputs to transfer)."""
    return not any(s.get("kind") == "build" for s in shards)


def single_shard_manifest(
    *,
    cmd: list[str] | str,
    cwd: str | Path,
    cores: int = 4,
    expected_s: float = 60.0,
    writes: list[str] | None = None,
    no_writes: bool = False,
    idempotent: bool = False,
    long_reason: str | None = None,
    timeout_s: float | None = None,
    mem_cap_gib: float | None = None,
    mem_gib: float | None = None,
    profile: str | None = None,
    pools: dict[str, int] | None = None,
    env: dict[str, str] | None = None,
    label: str = "",
    after: list[str] | None = None,
    requires: list[str] | None = None,
) -> dict[str, Any]:
    cwd_p = Path(cwd).expanduser().resolve()
    if no_writes:
        kind = "task"
        outputs: list[str] | None = []
    elif writes:
        kind = "build"
        outputs = [_real_path(str(w), cwd_p) for w in writes]
    else:
        kind = "build"
        outputs = [str(detect_build_root(cwd_p))]

    shard: dict[str, Any] = {
        "id": "main",
        "kind": kind,
        "cmd": cmd,
        "cwd": str(cwd_p),
        "outputs": outputs,
        "cores": int(cores),
        "expected_s": float(expected_s),
        "idempotent": bool(idempotent),
    }
    if long_reason:
        shard["long"] = long_reason
    if timeout_s is not None:
        shard["timeout_s"] = float(timeout_s)
    if mem_cap_gib is not None:
        shard["mem_cap_gib"] = float(mem_cap_gib)
    if mem_gib is not None:
        shard["mem_gib"] = float(mem_gib)
    if profile:
        shard["profile"] = str(profile)
    if pools:
        shard["pools"] = dict(pools)
    if env:
        shard["env"] = dict(env)
    if after is not None:
        shard["after"] = list(after)
    if requires:
        shard["requires"] = list(requires)

    return {
        "version": 1,
        "label": label or (cmd if isinstance(cmd, str) else " ".join(cmd[:4])),
        "workspace": str(cwd_p),
        "shards": [shard],
    }


def inputs_size(inputs: list[str]) -> dict[str, int] | None:
    """The size of a shard's named inputs: `files` (how many it names), `bytes` (the total size of
    those that are regular files now) and `unknown` (those that are not: written later by an
    ancestor shard, a directory, or not `stat`-able); None when it names none.

    Work: one `stat` per named input, no read of any file; never raises."""
    if not inputs:
        return None
    total = unknown = 0
    for path in inputs:
        try:
            st = os.stat(path)
        except (OSError, ValueError):
            unknown += 1
            continue
        if stat.S_ISREG(st.st_mode):
            total += st.st_size
        else:
            unknown += 1
    return {"files": len(inputs), "bytes": total, "unknown": unknown}


def size_inputs(manifest: dict[str, Any]) -> None:
    """Take the size of each shard's named inputs (`inputs_size`) once, at submit, into the
    shard as it is stored; the dispatcher writes it into the run's series line and run record
    without touching the files. A shard naming no inputs gets none."""
    for sh in manifest["shards"]:
        size = inputs_size(sh.get("inputs") or [])
        if size is not None:
            sh["inputs_size"] = size


def _check_durations(shards: Collection[dict[str, Any]], qcfg: QueueConfig, history_lookup: Any) -> None:
    """Refuse a shard whose duration, declared or learned from its runs (`history_lookup`, asked for
    all shards at once where it can be), is over `long_step_s` without `long`, or over the ceiling
    `max_shard_s`, which holds whatever the shard declares: only the queue's configuration lifts it."""
    load = getattr(history_lookup, "load", None)
    if load is not None:
        load([(sh["key_exact"], sh["key_family"]) for sh in shards])
    for sh in shards:
        expected = sh["expected_s"]
        if history_lookup is not None:
            expected = max(expected, history_lookup.expected_s(sh["key_exact"], sh["key_family"], expected))
        if expected > qcfg.long_step_s and not sh["long"]:
            raise UsageError(
                f"shard {sh['id']}: expected duration {expected:.0f}s exceeds {qcfg.long_step_s:.0f}s; "
                "split into shorter shards (30-90s) or declare 'long': '<reason>'"
            )
        if expected > qcfg.max_shard_s:
            raise UsageError(
                f"shard {sh['id']}: expected duration {expected:.0f}s exceeds the queue's ceiling of "
                f"{qcfg.max_shard_s:.0f}s per shard; split it into shorter shards ('long' does not lift it)"
            )


def validate_manifest(
    raw: dict[str, Any],
    *,
    base_dir: Path | None = None,
    queue_cfg: QueueConfig | None = None,
    cores_budget: int | None = None,
    check_paths: bool = True,
    history_lookup: Any = None,
    label: str | None = None,
    capabilities: Collection[str] | None = None,
    hosts: Collection[str] | None = None,
    team: str | None = None,
) -> tuple[dict[str, Any], list[str]]:
    """Validate & normalize a Job Manifest into canonical JSON.

    Every non-build shard states `after` (its own or the defaults'): the build shards of its job
    it needs, or [] when it needs none; a shard without the key is refused (`after_missing`,
    naming the shard and the job: `label`, else the manifest's). The normalized form gives every
    shard its `after` list, so planning reads a missing key on a build shard as []. Cost: one key
    lookup per shard.

    A shard may state `requires`: the names of the installed software it needs (capabilities,
    `queue/capabilities.py`); its job is placed only on a host that has every name its shards
    require. With `capabilities` (the names the dispatcher's config defines) a name not among
    them is refused, naming the defined ones. The normalized shard keeps `requires` (sorted,
    each name once) only when it names one, so a shard without it is stored as before.

    A job may state `pin` (a host's name) with `pin_reason` (top level; `job_pin`): its shards are
    placed only on that host. With `team` (the job's team) a pin is refused unless the team is in
    the queue's `pin_teams`; with `hosts` (the queue's hosts by name) a host not among them is
    refused; the normalized manifest keeps `pin` (`{"host", "reason"}`) only when it names one.

    A job may state `unpinned` with `unpinned_reason` (top level; `job_unpinned`): the second
    repositories that need not be at the commit the workspace pins. The normalized manifest has
    `unpinned` (`{"repositories", "reason"}`), which submit turns into the repositories' records.

    Returns (normalized_manifest, warnings). Raises UsageError on invalid schema/DAG/rules.
    """
    qcfg = queue_cfg or QueueConfig()
    warnings: list[str] = []

    ver = raw.get("version", 1)
    if ver not in (1, 2):
        raise UsageError(f"unsupported manifest version {ver!r} (expected 1 or 2)")

    pin = job_pin(raw, hosts, team=team, pin_teams=qcfg.pin_teams)
    unpinned = job_unpinned(raw)
    if "persistent_tree" in raw:
        warnings.append(PERSISTENT_TREE_IGNORED)  # accepted, not copied

    base = (base_dir or Path.cwd()).resolve()
    ws_raw = raw.get("workspace")
    workspace = Path(_norm_path(str(ws_raw), base)) if ws_raw else base
    if check_paths and not workspace.is_dir():
        raise UsageError(f"manifest workspace does not exist: {workspace}")

    top_env = dict(raw.get("env") or {})
    if not isinstance(top_env, dict):
        raise UsageError("manifest 'env' must be a mapping")
    top_defaults = dict(raw.get("defaults") or {})
    if not isinstance(top_defaults, dict):
        raise UsageError("manifest 'defaults' must be a mapping")

    packages = [_norm_path(str(p), workspace) for p in (raw.get("packages") or [])]

    raw_shards = raw.get("shards")
    if not isinstance(raw_shards, list) or not raw_shards:
        raise UsageError("manifest 'shards' must be a non-empty list")
    if any(k in d for d in (top_defaults, *raw_shards) if isinstance(d, dict) for k in PLACEMENT_FIELDS):
        warnings.append(REMOTE_IGNORED)  # accepted, not copied: placement is the scheduler's alone

    max_cores = cores_budget if cores_budget is not None else max(
        1, int(math.floor(qcfg.target_cpu * (os.cpu_count() or 1)))
    )
    if qcfg.cpu_limit_cores is not None and qcfg.cpu_limit_cores > 0:
        max_cores = min(max_cores, max(1, int(math.floor(qcfg.cpu_limit_cores))))
    max_cores = max(1, max_cores)

    shards_by_id: dict[str, dict[str, Any]] = {}
    ordered_ids: list[str] = []

    for idx, rsh in enumerate(raw_shards):
        if not isinstance(rsh, dict):
            raise UsageError(f"shard[{idx}] must be an object")
        merged = {**top_defaults, **rsh}

        sid = str(merged.get("id", "")).strip()
        if not sid or not SHARD_ID_RE.match(sid):
            raise UsageError(f"invalid shard id {sid!r}")
        if sid in shards_by_id:
            raise UsageError(f"duplicate shard id {sid!r}")

        unknown_keys = sorted(set(merged) - SHARD_KEYS)
        if unknown_keys:
            names = ", ".join(repr(k) for k in unknown_keys)
            word = "key" if len(unknown_keys) == 1 else "keys"
            hint = ""
            if len(unknown_keys) == 1:
                close = difflib.get_close_matches(unknown_keys[0], SHARD_KEYS, n=1, cutoff=0.6)
                if close:
                    hint = f"; did you mean {close[0]!r}?"
            else:
                parts = []
                for k in unknown_keys:
                    close = difflib.get_close_matches(k, SHARD_KEYS, n=1, cutoff=0.6)
                    if close:
                        parts.append(f"{close[0]!r} for {k!r}")
                if parts:
                    hint = f"; did you mean {', '.join(parts)}?"
            raise UsageError(f"shard {sid}: unknown {word} {names}{hint}")

        cmd = merged.get("cmd")
        if isinstance(cmd, list):
            if not cmd or not all(isinstance(x, str) and x != "" for x in cmd):
                raise UsageError(f"shard {sid}: 'cmd' list must contain non-empty strings")
            if mangled_argv(cmd):
                raise UsageError(
                    f"shard {sid}: 'cmd' looks like a string split into characters ({' '.join(cmd[:8])} ...); "
                    "give the command as one string or as a list of its words"
                )
        elif isinstance(cmd, str):
            if not cmd.strip():
                raise UsageError(f"shard {sid}: 'cmd' string must be non-empty")
        else:
            raise UsageError(f"shard {sid}: 'cmd' must be a non-empty string or list[str]")

        cwd_rel = str(merged.get("cwd", "."))
        cwd_abs = _norm_path(cwd_rel, workspace)
        if check_paths and not Path(cwd_abs).is_dir():
            raise UsageError(f"shard {sid}: cwd does not exist: {cwd_abs}")

        after = list(merged.get("after") or [])
        if not all(isinstance(a, str) for a in after):
            raise UsageError(f"shard {sid}: 'after' must be list[str]")
        requires_raw = merged.get("requires") or []
        if not isinstance(requires_raw, list) or not all(isinstance(n, str) and n.strip() for n in requires_raw):
            raise UsageError(f"shard {sid}: 'requires' must be a list of capability names")
        requires = sorted({n.strip() for n in requires_raw})
        if capabilities is not None:
            unknown = sorted(n for n in requires if n not in capabilities)
            if unknown:
                raise UsageError(unknown_capabilities(sid, unknown, capabilities))

        has_outputs_key = "outputs" in merged
        has_writes_key = "writes" in merged
        if has_outputs_key and has_writes_key:
            raise UsageError(f"shard {sid}: specify either 'outputs' or 'writes', not both")
        out_key = "writes" if has_writes_key else "outputs"
        raw_outputs = merged.get(out_key)
        kind = merged.get("kind")
        if kind is None:
            kind = "build" if raw_outputs else "task"
        if kind not in ("build", "task"):
            raise UsageError(f"shard {sid}: invalid kind {kind!r} (expected build|task)")
        if kind != "build" and merged.get("after") is None:
            raise UsageError(after_missing(sid, label or str(raw.get("label") or "")))

        norm_write = _real_path if check_paths else _norm_path
        if raw_outputs is None:
            if kind == "build":
                writes = ([norm_write(str(p), workspace) for p in packages] if packages
                          else [norm_write(str(workspace), workspace)])
            else:
                writes = []
        elif isinstance(raw_outputs, list):
            if kind == "build" and len(raw_outputs) == 0 and (has_outputs_key or has_writes_key):
                raise UsageError(f"shard {sid}: kind='build' forbids empty {out_key}=[] (use kind='task')")
            writes = [norm_write(str(o), workspace) for o in raw_outputs]
        else:
            raise UsageError(f"shard {sid}: {out_key!r} must be list[str] or null")

        raw_inputs = merged.get("inputs") or []
        if not isinstance(raw_inputs, list) or not all(isinstance(i, str) and i for i in raw_inputs):
            raise UsageError(f"shard {sid}: 'inputs' must be list[str]")
        inputs = [_norm_path(str(i), workspace) for i in raw_inputs]

        cores = int(merged.get("cores", 1))
        if cores < 1:
            raise UsageError(f"shard {sid}: cores must be >= 1")
        if cores > max_cores:
            warnings.append(f"shard {sid}: cores={cores} clamped to queue budget {max_cores}")
            cores = max_cores

        expected_s = float(merged.get("expected_s", 60.0))
        if not math.isfinite(expected_s) or expected_s <= 0:
            raise UsageError(f"shard {sid}: expected_s must be positive finite")

        long_reason = merged.get("long")
        if long_reason is not None:
            if not isinstance(long_reason, str) or not long_reason.strip():
                raise UsageError(f"shard {sid}: 'long' must be a non-empty string")
            long_reason = long_reason.strip()

        # Outputs bound to the path they were built at (a binary that reads its build tree at run
        # time): they reach a machine only by building there (docs/scheduling.md, "Archive transfer").
        bound_outputs = merged.get("bound_outputs", False)
        if not isinstance(bound_outputs, bool):
            raise UsageError(f"shard {sid}: 'bound_outputs' must be true or false")
        if bound_outputs and kind != "build":
            raise UsageError(f"shard {sid}: 'bound_outputs' is a property of a build's outputs; "
                             f"shard {sid} is a {kind}")

        timeout_s = merged.get("timeout_s")
        if timeout_s is not None:
            timeout_s = float(timeout_s)
            if not math.isfinite(timeout_s) or timeout_s <= 0:
                raise UsageError(f"shard {sid}: timeout_s must be positive")

        mem_cap = merged.get("mem_cap_gib", merged.get("mem_cap"))
        if mem_cap is not None:
            mem_cap = float(mem_cap)
            if not math.isfinite(mem_cap) or mem_cap <= 0:
                raise UsageError(f"shard {sid}: mem_cap_gib must be positive")
            if mem_cap > qcfg.max_shard_mem_cap_gib:
                raise UsageError(
                    f"shard {sid}: mem_cap_gib={mem_cap:g} exceeds queue ceiling "
                    f"{qcfg.max_shard_mem_cap_gib:g} GiB"
                )

        mem_decl = merged.get("mem_gib")
        if mem_decl is not None:
            mem_decl = float(mem_decl)
            if not math.isfinite(mem_decl) or mem_decl <= 0:
                raise UsageError(f"shard {sid}: mem_gib must be positive")
            if mem_decl > qcfg.max_shard_mem_cap_gib:
                raise UsageError(
                    f"shard {sid}: mem_gib={mem_decl:g} exceeds queue ceiling "
                    f"{qcfg.max_shard_mem_cap_gib:g} GiB"
                )

        pools_raw = merged.get("pools") or {}
        if not isinstance(pools_raw, dict):
            raise UsageError(f"shard {sid}: 'pools' must be a mapping of pool_name -> count")
        pools: dict[str, int] = {}
        for pk, pv in pools_raw.items():
            cnt = int(pv)
            if cnt < 1:
                raise UsageError(f"shard {sid}: pool {pk!r} count must be >= 1")
            if qcfg.pools and pk in qcfg.pools and cnt > qcfg.pools[pk]:
                raise UsageError(f"shard {sid}: pool {pk!r}={cnt} exceeds queue capacity {qcfg.pools[pk]}")
            pools[str(pk)] = cnt

        profile = merged.get("profile")
        if profile is not None:
            if not isinstance(profile, str) or not profile.strip():
                raise UsageError(f"shard {sid}: 'profile' must be a non-empty string")
            profile = profile.strip()
        workload_fields: dict[str, Any] = {}
        if "workload" in merged:
            workload = _validate_workload(merged["workload"], profile, sid, kind=kind)
            assert profile is not None  # required by workload validation
            workload_fields = {"workload": workload, "key_workload": _workload_key(profile, workload["items"])}

        shard_env = {str(k): str(v) for k, v in top_env.items()}
        for k, v in (rsh.get("env") or {}).items():
            shard_env[str(k)] = str(v)

        key_exact, key_family = normalize_cmd_keys(cmd, cwd_abs, profile=profile)

        if timeout_s is not None and timeout_s > qcfg.max_shard_s:
            warnings.append(f"shard {sid}: timeout_s={timeout_s:g} clamped to the ceiling {qcfg.max_shard_s:g}s")

        if expected_s < 30.0:
            warnings.append(f"shard {sid}: expected_s={expected_s:g}s (<30s)")
        elif expected_s > 90.0 and not long_reason:
            warnings.append(f"shard {sid}: expected_s={expected_s:g}s (>90s)")

        shards_by_id[sid] = {
            "id": sid,
            "kind": kind,
            "cmd": cmd,
            "cwd": cwd_abs,
            "after": after,
            "writes": writes,
            "inputs": inputs,
            "cores": cores,
            "expected_s": expected_s,
            "idempotent": bool(merged.get("idempotent", False)),
            "always": bool(merged.get("always", False)),
            "long": long_reason,
            "timeout_s": timeout_s,
            "mem_cap_gib": mem_cap,
            "mem_gib": mem_decl,
            "profile": profile,
            "pools": pools,
            "env": shard_env,
            "label": str(merged.get("label") or sid),
            "key_exact": key_exact,
            "key_family": key_family,
            **workload_fields,
        }
        if bound_outputs:  # absent when false: other builds' manifests are as before
            shards_by_id[sid]["bound_outputs"] = True
        if kind == "build" and raw_outputs is None:
            # `writes` is the default (the workspace or its packages), not what the build produces:
            # it locks writers as before, and the outputs do not travel (`scheduler.outputs_travel`).
            shards_by_id[sid]["outputs_defaulted"] = True
        if requires:
            shards_by_id[sid]["requires"] = requires
        ordered_ids.append(sid)

    _check_durations(shards_by_id.values(), qcfg, history_lookup)

    # DAG check via Kahn's topological sort
    for sid, sh in shards_by_id.items():
        for dep in sh["after"]:
            if dep not in shards_by_id:
                raise UsageError(f"shard {sid}: unknown dependency {dep!r}")
            if dep == sid:
                raise UsageError(f"shard {sid}: self-dependency")

    indeg = {sid: len(shards_by_id[sid]["after"]) for sid in ordered_ids}
    children: dict[str, list[str]] = {sid: [] for sid in ordered_ids}
    for sid in ordered_ids:
        for dep in shards_by_id[sid]["after"]:
            children[dep].append(sid)

    q = deque([sid for sid in ordered_ids if indeg[sid] == 0])
    topo: list[str] = []
    while q:
        u = q.popleft()
        topo.append(u)
        for v in children[u]:
            indeg[v] -= 1
            if indeg[v] == 0:
                q.append(v)
    if len(topo) != len(ordered_ids):
        raise UsageError("manifest DAG contains a cycle")

    # Compute transitive ancestors for overlap & input checks
    ancestors: dict[str, set[str]] = {}
    for sid in topo:
        anc: set[str] = set()
        for dep in shards_by_id[sid]["after"]:
            anc.add(dep)
            anc.update(ancestors[dep])
        ancestors[sid] = anc

    # Two shards may have overlapping writes iff one is a transitive ancestor of the other
    for i, a_id in enumerate(topo):
        ws_a = shards_by_id[a_id]["writes"]
        if not ws_a:
            continue
        for b_id in topo[i + 1 :]:
            ws_b = shards_by_id[b_id]["writes"]
            if not ws_b:
                continue
            if write_sets_overlap(ws_a, ws_b):
                if a_id not in ancestors[b_id] and b_id not in ancestors[a_id]:
                    raise UsageError(
                        f"concurrent shards {a_id!r} and {b_id!r} have overlapping writes; add an 'after' edge"
                    )

    # Static input existence / ancestor write check
    if check_paths:
        for sid in topo:
            anc_writes = [w for a in ancestors[sid] for w in shards_by_id[a]["writes"]]
            for inp in shards_by_id[sid]["inputs"]:
                if not Path(inp).exists() and not any(paths_overlap(os.path.realpath(inp), w) for w in anc_writes):
                    raise UsageError(
                        f"shard {sid}: input {inp} does not exist and is not produced by any prerequisite shard"
                    )

    normalized = {
        "version": 1,
        "label": str(raw.get("label") or ""),
        "workspace": str(workspace),
        "packages": packages,
        "shards": [shards_by_id[sid] for sid in topo],
    }
    if pin is not None:  # its shards are placed only on that host (`scheduler.plan`)
        normalized["pin"] = pin
    if unpinned is not None:
        normalized["unpinned"] = unpinned
    return normalized, warnings
