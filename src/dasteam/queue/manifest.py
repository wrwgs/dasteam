"""Job Manifest schema, DAG validation, write-set & build-root detection."""

from __future__ import annotations

import json
import math
import os
import re
import shlex
import tempfile
import tomllib
from collections import deque
from pathlib import Path
from typing import Any

from ..config import QueueConfig
from ..util import SHARD_ID_RE, UsageError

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

TRANSPARENT_WRAPPERS = frozenset({"env", "nice", "ionice", "time", "stdbuf", "timeout"})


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


def paths_overlap(a: str, b: str) -> bool:
    na = os.path.normpath(a)
    nb = os.path.normpath(b)
    if na == nb:
        return True
    sep = os.sep
    return na.startswith(nb.rstrip(sep) + sep) or nb.startswith(na.rstrip(sep) + sep)


def write_sets_overlap(ws_a: list[str], ws_b: list[str]) -> bool:
    for a in ws_a:
        for b in ws_b:
            if paths_overlap(a, b):
                return True
    return False


def normalize_cmd_keys(cmd: list[str] | str, cwd: str) -> tuple[str, str]:
    """Compute (key_exact, key_family) for History resource learning (portable macOS + Linux temp normalization)."""
    if isinstance(cmd, str):
        try:
            tokens = shlex.split(cmd)
        except ValueError:
            tokens = cmd.split()
    else:
        tokens = list(cmd)

    # Strip transparent wrappers & env assignments
    idx = 0
    while idx < len(tokens):
        t = tokens[idx]
        if "=" in t and not t.startswith("-"):
            idx += 1
            continue
        base = os.path.basename(t)
        if base in TRANSPARENT_WRAPPERS:
            idx += 1
            # skip wrapper flags/args
            while idx < len(tokens) and tokens[idx].startswith("-"):
                idx += 1
            continue
        break
    core = tokens[idx:] or tokens

    tmp_root = re.escape(tempfile.gettempdir())
    tmp_re = re.compile(rf"({tmp_root}|/private/tmp|/tmp|/var/folders/[^/\s]+/[^/\s]+/T)/[^/\s'\"]+")
    num_re = re.compile(r"\b\d+\b")

    norm_toks: list[str] = []
    for tok in core:
        t = tmp_re.sub("<tmp>", tok)
        t = num_re.sub("<N>", t)
        norm_toks.append(t)

    pkg = os.path.basename(os.path.normpath(cwd)) or "root"
    tool = os.path.basename(norm_toks[0]) if norm_toks else "cmd"
    exact = f"{pkg}|{' '.join(norm_toks[:8])}"
    family = f"{pkg}|{tool}"
    return exact, family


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
    pools: dict[str, int] | None = None,
    env: dict[str, str] | None = None,
    label: str = "",
) -> dict[str, Any]:
    cwd_p = Path(cwd).expanduser().resolve()
    if no_writes:
        kind = "task"
        outputs: list[str] | None = []
    elif writes:
        kind = "build"
        outputs = [str(w) for w in writes]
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
    if pools:
        shard["pools"] = dict(pools)
    if env:
        shard["env"] = dict(env)

    return {
        "version": 1,
        "label": label or (cmd if isinstance(cmd, str) else " ".join(cmd[:4])),
        "workspace": str(cwd_p),
        "shards": [shard],
    }


def validate_manifest(
    raw: dict[str, Any],
    *,
    base_dir: Path | None = None,
    queue_cfg: QueueConfig | None = None,
    cores_budget: int | None = None,
    check_paths: bool = True,
    history_lookup: Any = None,
) -> tuple[dict[str, Any], list[str]]:
    """Validate & normalize a Job Manifest into canonical JSON.

    Returns (normalized_manifest, warnings). Raises UsageError on invalid schema/DAG/rules.
    """
    qcfg = queue_cfg or QueueConfig()
    warnings: list[str] = []

    ver = raw.get("version", 1)
    if ver not in (1, 2):
        raise UsageError(f"unsupported manifest version {ver!r} (expected 1 or 2)")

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

    max_cores = cores_budget if cores_budget is not None else max(
        1, int(math.floor(qcfg.target_cpu * (os.cpu_count() or 1)))
    )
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

        cmd = merged.get("cmd")
        if isinstance(cmd, list):
            if not cmd or not all(isinstance(x, str) and x != "" for x in cmd):
                raise UsageError(f"shard {sid}: 'cmd' list must contain non-empty strings")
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

        has_outputs_key = "outputs" in merged
        raw_outputs = merged.get("outputs")
        kind = merged.get("kind")
        if kind is None:
            kind = "build" if raw_outputs else "task"
        if kind not in ("build", "task"):
            raise UsageError(f"shard {sid}: invalid kind {kind!r} (expected build|task)")

        if raw_outputs is None:
            if kind == "build":
                writes = list(packages) if packages else [str(workspace)]
            else:
                writes = []
        elif isinstance(raw_outputs, list):
            if kind == "build" and len(raw_outputs) == 0 and has_outputs_key:
                raise UsageError(f"shard {sid}: kind='build' forbids empty outputs=[] (use kind='task')")
            writes = [_norm_path(str(o), workspace) for o in raw_outputs]
        else:
            raise UsageError(f"shard {sid}: 'outputs' must be list[str] or null")

        raw_inputs = merged.get("inputs") or []
        if not isinstance(raw_inputs, list):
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

        shard_env = {str(k): str(v) for k, v in top_env.items()}
        for k, v in (rsh.get("env") or {}).items():
            shard_env[str(k)] = str(v)

        key_exact, key_family = normalize_cmd_keys(cmd, cwd_abs)

        # Enforce long_step_s (>300s) rule against declared AND learned median wall time
        eff_expected = expected_s
        if history_lookup is not None:
            learned = history_lookup.expected_s(key_exact, key_family, expected_s)
            eff_expected = max(eff_expected, learned)
        if eff_expected > qcfg.long_step_s and not long_reason:
            raise UsageError(
                f"shard {sid}: expected duration {eff_expected:.0f}s exceeds {qcfg.long_step_s:.0f}s; "
                "split into shorter shards (30-90s) or declare 'long': '<reason>'"
            )

        # The ceiling holds whatever the shard declares; only the queue's configuration lifts it
        if eff_expected > qcfg.max_shard_s:
            raise UsageError(
                f"shard {sid}: expected duration {eff_expected:.0f}s exceeds the queue's ceiling of "
                f"{qcfg.max_shard_s:.0f}s per shard; split it into shorter shards ('long' does not lift it)"
            )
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
            "pools": pools,
            "env": shard_env,
            "label": str(merged.get("label") or sid),
            "key_exact": key_exact,
            "key_family": key_family,
        }
        ordered_ids.append(sid)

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
                if not Path(inp).exists() and not any(paths_overlap(inp, w) for w in anc_writes):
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
    return normalized, warnings
