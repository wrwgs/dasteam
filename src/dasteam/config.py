# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Configuration discovery and the unsafe-FS (virtiofs/NFS) guard of the store."""

from __future__ import annotations

import math
import os
import re
import socket
import sys
import tomllib
from datetime import datetime, timezone
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .levels import LevelTable
from .prices import PriceTable
from .util import tcp_address

UNSAFE_SQLITE_FSTYPES = frozenset({
    "virtiofs",
    "fuse.virtiofs",
    "nfs",
    "nfs4",
    "cifs",
    "smb",
    "smb2",
    "smb3",
    "smbfs",
    "fuse.sshfs",
    "9p",
})


# The environment variables `load_config` reads a credential from: never a shard's (`runner.secret_env`).
CREDENTIAL_ENV = ("DASTEAM_TOKEN",)
# `[machine] drop_env` by default: the words of a variable's name, or their plurals, that say it
# holds a secret. Not AUTH: `SSH_AUTH_SOCK` names a socket.
SECRET_WORDS = ("TOKEN", "PAT", "SECRET", "PASSWORD", "PASSWD", "CREDENTIAL", "KEY", "APIKEY")

# A capability's name (`[capabilities]`, a shard's `requires`).
CAPABILITY_NAME_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
ENV_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")  # an environment variable's name


def parse_capabilities(raw: Any) -> dict[str, str]:
    """`[capabilities]`: name -> probe command (a shell command line; exit 0 = present)."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError('[capabilities] must be a table of name = "probe command"')
    out: dict[str, str] = {}
    for name, cmd in raw.items():
        if not CAPABILITY_NAME_RE.match(str(name)):
            raise ValueError(f"[capabilities] name {name!r}: use 1-64 chars of [A-Za-z0-9._-]")
        if not isinstance(cmd, str) or not cmd.strip():
            raise ValueError(f"[capabilities] {name} must be a non-empty probe command string")
        out[str(name)] = cmd.strip()
    return out


# The values of a queue's `predictor` setting.
PREDICTORS = ("default", "model")
SHARD_CPU_CAP_FLOOR = 2.0  # cores: the least `shard_cpu_cap_factor` leaves any shard

# `[compaction]` defaults and known keys (`dasteam.compaction`).
DEFAULT_RESTORE_MAX_CHARS = 12000
DEFAULT_RESTORE_PARTS = (
    "you",
    "creation",
    "offers",
    "mission",
    "rules",
    "tasks",
    "waiting",
    "watches",
    "status",
    "instructions",
)
VALID_RESTORE_PARTS = frozenset(DEFAULT_RESTORE_PARTS) | {"listener"}
COMPACTION_KEYS = frozenset({
    "restore",
    "restore_parts",
    "restore_max_chars",
    "instructions",
    "summary_instructions",
    "record",
    "notice",
})
REMOVED_COMPACTION_KEYS: dict[str, str] = {}


def shard_cpu_cap(factor: float, declared_cores: float) -> float | None:
    """The CPU limit in cores of a shard that declares `declared_cores` on a machine whose
    `shard_cpu_cap_factor` is `factor`, or None where that is off: the one its worker sets and the
    scheduler plans with. By the declaration, not by the cores the shard was admitted with: an
    estimate below what a command uses would starve it."""
    if factor <= 0:
        return None
    return max(SHARD_CPU_CAP_FLOOR, float(declared_cores) * factor)


# Queue settings that were removed, with what replaced them: a config that still sets one is not an
# error (the parser ignores keys it does not know), but the dispatcher names it at its start.
REMOVED_QUEUE_KEYS = {
    "remote_dir": "removed: a worker delivers each attempt's log and $QUEUE_OUT files to the coordinator "
                  "(`attempt_file_cap_mib`, `attempt_job_cap_mib`); no directory is shared",
    "mem_tail_k": "removed: each reservation is its command's peak quantile at 1 - mem_exceed_target "
                  "and the tails add with factor 1; set mem_exceed_target instead",
    "workers": "removed: each machine names the git server in its own [machine] remote",
    "tree_max_files": "removed: a worker runs every shard in a checkout of its job's commit, not a host tree",
    "persistent_tree_limit": "removed: a worker's checkouts are kept from job to job (checkout_limit)",
    "exclude_noop_build_memory": "removed: a successful reported no-op never enters the memory history "
                                 "(what `true` did)",
    "workload_model_collect": "removed: one model learns from every shard's run; workload_identity and "
                              "workload_identity_profiles decide only whose memory history is keyed by workload",
    "workload_reservation_shadow": "removed: the comparison of legacy and workload-keyed reservations "
                                   "ran only with workload_identity off",
    "predictor_shadow": "removed: with valid weights the model's and the default's predictions are always "
                        "logged beside each outcome (<logs>/queue-<name>-outcomes.jsonl)",
}


@dataclass
class WorkerSettings:
    """`[queues.<q>.worker]`: its presence makes this machine a build server of the queue, and
    `checkout_limit` bounds its ready checkouts; `dynamic_cores` is how it offers its cores. The name and the machine data are `[machine]`'s
    (`machine`), whichever queue the worker serves."""

    present: bool = False
    checkouts: str | None = None
    name: str | None = None
    cache_dirs: list[str] = field(default_factory=list)
    cache_cap: float | None = None
    checkout_limit: int | None = None
    # On a machine shared with other work (Linux only): the worker offers its core limit less the cores
    # busy outside the queue's shards, smoothed, at least `dynamic_cores_floor` and at most the limit
    # (`scheduler.host_capacity`). Off, or where that load cannot be read: the ordinary budget.
    dynamic_cores: bool = False
    dynamic_cores_floor: float = 4.0

    def machine(self, machine: MachineConfig) -> None:
        """Take the machine's name and worker data (`[machine]`, or the older settings read in its stead)."""
        self.name = machine.name
        self.checkouts = machine.checkouts
        self.cache_dirs = list(machine.cache_dirs)
        self.cache_cap = machine.cache_cap


@dataclass(frozen=True)
class PressureGroup:
    """A Mac's native reporter and the reserve on each worker sharing that Mac."""

    compressor_gib: float
    swap_used_gib: float
    reserves_gib: dict[str, float]


def _pressure_groups(raw: Any) -> dict[str, PressureGroup]:
    def positive(value: Any) -> float:
        if type(value) not in (int, float) or not 0 < value <= sys.float_info.max:
            raise ValueError("pressure_groups thresholds and reserves must be finite positive GiB")
        return float(value)

    if not isinstance(raw, dict):
        raise ValueError("pressure_groups must be a table by native reporter")
    groups: dict[str, PressureGroup] = {}
    seen: set[str] = set()
    for reporter, group in raw.items():
        if not isinstance(group, dict) or set(group) != {"compressor_gib", "swap_used_gib", "reserves_gib"}:
            raise ValueError("pressure_groups need compressor_gib, swap_used_gib and reserves_gib")
        reserves = group["reserves_gib"]
        if not isinstance(reserves, dict) or not reserves:
            raise ValueError("pressure_groups reserves_gib must name at least one worker")
        members = {reporter, *reserves}
        if seen & members or any(not isinstance(w, str) or not w.strip() or w.strip() != w for w in members):
            raise ValueError("pressure_groups need disjoint groups of named workers")
        seen.update(members)
        groups[reporter] = PressureGroup(positive(group["compressor_gib"]), positive(group["swap_used_gib"]),
                                         {worker: positive(n) for worker, n in reserves.items()})
    return groups


@dataclass
class QueueConfig:
    name: str = "default"
    target_cpu: float = 1.00
    mem_reserve_gib: float = 8.0
    mem_kill_gib: float = 4.0
    # The kernel's memory limit for all the queue's shards together, where cgroups are set up
    # (`dasteam-cgroup-setup`); admission keeps within it. None: no limit.
    mem_limit_gib: float | None = None
    # Hard kernel CPU core limit for all the queue's shards together (`cpu.max` in cgroup v2);
    # admission also caps cpu_budget to it so bursty threads cannot starve the host. None: no limit.
    cpu_limit_cores: float | None = None
    # Hard kernel CPU limit of each shard by itself (`cpu.max` of its cgroup, cgroup v2 only): its
    # declared cores times this factor, at least `SHARD_CPU_CAP_FLOOR` cores (`shard_cpu_cap`). Like
    # the two limits above, a worker reads it from its own machine's config, so it is set per
    # machine. 0: no limit of a shard's own.
    shard_cpu_cap_factor: float = 0.0
    # Cushion kept below `mem_limit_gib` (also sets cgroup `memory.high = mem_limit_gib - cushion`).
    mem_cgroup_reserve_gib: float = 2.0
    # Multiplier on uncommitted expected growth (`typical - mem`) in statistical admission
    # (1.0 = assume simultaneous peaks; < 1.0 under cgroup containment + graceful preemption).
    mem_pending_factor: float = 1.0
    # The share of runs allowed past their memory reservation: each shard reserves its command's
    # peak quantile at `1 - mem_exceed_target` (`queue/mem_spread.py`), and admission adds the
    # tails above the typical peaks with factor 1: linearly within a key family, in quadrature
    # across families. Replaces `mem_tail_k`.
    mem_exceed_target: float = 0.02
    # A command with few runs of its own starts on a low reservation where its machine caps each
    # shard's memory (cgroup v2), with a cap near it; killed there, it runs again at the cautious one
    # (`scheduler.PlanEstimate.doubted`). Off: the cautious reservation from the first run.
    mem_doubt: bool = True
    # Live memory bound on running shards (default off): once a shard has run
    # max(60 s, 0.5 * expected_s), its effective bound is min(start_bound, max(typical, 1.5 * mem_gib)),
    # recomputed every tick so it rises again at once when the shard grows.
    live_mem_bound: bool = False
    pressure_groups: dict[str, PressureGroup] = field(default_factory=dict)
    # An explicit cap overrides automatic cgroup-aware pacing (0 = unlimited).
    max_starts_per_tick: int | None = None
    # The most ready shards of one class (priority class and the machines that may run it) a plan
    # places anew beside those it always places (docs/scheduling.md, "What a plan places anew"),
    # whatever the room: more than ever wait turns the bound off. None: 64, and while there is room up
    # to 4 times the cores free on all machines.
    placement_touch_cap: int | None = None
    # Maximum times an idempotent shard is re-queued after aggregate memory pressure preemption.
    max_preemptions: int = 3
    # What a worker delivers of each attempt to the coordinator (docs/queue.md, "Logs and out
    # files"): a file at most this large (a log over it is kept as its head and tail, with a note;
    # an out file over it is not kept, with a note), and at most this much for all files of a job.
    attempt_file_cap_mib: float = 64.0
    attempt_job_cap_mib: float = 1024.0
    # How long after its job ended the coordinator keeps an attempt's files: the history window.
    attempt_keep_days: float = 7.0
    # Archive transfer (docs/scheduling.md, "Archive transfer"): a second build server may get a
    # build's outputs as one archive, fetched over ssh from the server that packed it, instead of
    # building them, when its sources are the same. Off: outputs reach a second server only by
    # building them there.
    archive_transfer: bool = False
    archive_cache_gib: float = 20.0  # the archives a build server keeps on its own disk, least recently used out first
    job_cap: int | None = None  # None: admission alone limits the running jobs
    max_shard_mem_cap_gib: float = 30.0  # the cap's floor and a manifest's ceiling: 1.25 x the 24 GiB a key without history is sized at
    shard_cap_margin: float = 1.25
    long_step_s: float = 300.0
    max_shard_s: float = 1800.0  # hard ceiling; no manifest field lifts it
    tree_prepare_timeout_s: float = 600.0  # separate limit for a run's checkout preparation on a worker
    # The machine whose seconds the queue's timeouts are written in (`queue/speed.py`): each
    # machine scales them by its measured speed against this one's, never below 1 nor above 3. None: no
    # scaling (factor 1 everywhere).
    timeout_reference: str | None = None
    # The git server (`queue/source.py`): the directory of the bare repositories on the
    # coordinator (None: it keeps none, and jobs carry no commit), and the largest untracked file and the
    # total of the untracked files a job's commit takes; more refuses the submit.
    git_root: str | None = None
    submit_untracked_max_mib: float = 50.0
    submit_untracked_total_mib: float = 500.0
    checkout_limit: int = 4  # ready checkouts a worker with a git server keeps (`queue/checkouts.py`)
    ramp_s: float = 30.0
    # Length of the windows delivered work is summed over (tick `delivered`, `window` events).
    delivered_window_s: float = 300.0
    # Size bound of the archive of the queue's rotated event and series logs (`<logs>/archive`,
    # compressed; the oldest files go first). 0: no archive, a rotation drops the oldest file.
    log_archive_gib: float = 2.0
    aging_s: float = 180.0
    aging_every: int = 10
    reap_grace_s: float = 10.0
    max_attempts: int = 3
    class_weights: dict[str, float] = field(
        default_factory=lambda: {"high": 6.0, "medium": 3.0, "low": 1.0}
    )
    nice_by_prio: dict[str, int] = field(
        default_factory=lambda: {"high": 5, "medium": 12, "low": 19}
    )
    teams: dict[str, dict[str, Any]] = field(default_factory=dict)
    pools: dict[str, int] = field(default_factory=lambda: {"exclusive": 1})
    # Shared services (e.g. a compile server); no shard owns them, and `dasteam top` shows
    # their memory, with everything they run, as `services`. `services = ["name", ...]` names
    # ones running outside the queue (accounting only); a `[queues.<q>.services.<name>]` table
    # with `cmd` (and optional `env`, `procs`) is a managed service: the machine's worker starts it
    # outside every shard and starts it again whenever its process is gone (`queue/services.py`).
    services: list[str] = field(default_factory=list)
    managed_services: dict[str, dict[str, Any]] = field(default_factory=dict)
    # Admission control (`queue busy`): the queue becomes busy when the work its admitted jobs
    # have not started (expected seconds x cores, in core-hours) exceeds `busy_core_h`, and has
    # room again at or below `room_core_h` (None: half of `busy_core_h`). Independently, it
    # becomes busy when the number of waiting shards exceeds `busy_shards`, and has room again at
    # or below `room_shards` (None: half of `busy_shards`). While busy, `queue submit` and
    # `queue run` refuse jobs (exit 76). 0 turns a limit off.
    busy_core_h: float = 0.0
    room_core_h: float | None = None
    busy_shards: int = 2000
    room_shards: int | None = None
    # What answers "what will this set of shards need on this machine over the next minutes"
    # (`dasteam.queue.predictor`): "default" (today's measured-history estimates) or "model"
    # (the learned model's weights file, the default applying while it has no valid weights).
    predictor: str = "default"
    # Keep CPU and duration on the selected predictor while choosing memory independently.
    memory_predictor: str = "model"  # model, or history-only
    # Reserve a qualifying shard by the spread of its private peaks, and charge mapped files
    # once per checkout on the host. Off: admission stays on the combined peak (`anon_gib`)
    # and ignores `memory_v1`. No private spread fit keeps the combined reservation.
    private_memory_admission: bool = False
    # Weights written longer ago than this are stale: the default applies until the trainer
    # writes new ones.
    predictor_max_age_s: float = 86400.0
    # The model takes a vector per machine (true) or one shared vector for every machine (false,
    # the default: a job's memory and CPU do not differ between machines). The weights file
    # records how it was trained; a file trained the other way is invalid (the default applies).
    predictor_per_machine: bool = False
    # The memory history of a tagged shard (`key_workload`) is keyed by its workload, not its
    # command (`History.memory_key`): from the first run for these profiles (all with an empty
    # list), for any other once the workload has 5 measured runs. That is all it
    # decides: the model knows every tagged shard by its workload tokens either way.
    workload_identity: bool = False
    workload_identity_profiles: list[str] = field(default_factory=list)
    # Runs the trainer does not learn from, in its first pass and online alike, by machine (a
    # worker's name, or `[machine] name` for the dispatcher's host): `{ <machine> = "all" }`
    # or `{ <machine> = "before <ISO-8601 time with its UTC offset>" }` (runs started before it).
    # Held as machine -> epoch bound, None for all.
    train_exclude: dict[str, float | None] = field(default_factory=dict)
    # How fast old runs fade from the model, in hours: `queue train-init` weights each run's loss
    # by 2^(-age / half-life), its age measured from the newest run's start in the logs, and the
    # online replay draws by the same weights. 0 means no fading (every run weighs 1): the default,
    # since on the history of 12-13 (`queue train-eval`) no half-life of 6, 24 or 72 h predicted
    # the most recent runs clearly better.
    train_half_life_h: float = 0.0
    # Online, each step of `queue train-serve` takes the runs finished since the last one plus a
    # replay sample of this many older stored runs, drawn with the same fading weights, so rare
    # commands are not forgotten and the distant past does not dominate. 0: no replay (one step
    # per finished run).
    train_replay: int = 4
    # PyTorch threads of the queue's trainer (`queue train-init`, `queue train-serve`), which
    # also runs at the niceness of the queue's low class (`nice_by_prio`).
    train_threads: int = 2
    # Hosts (`util.host_name`) on which `dasteam up` runs the queue's trainer
    # (`queue train-serve`, daemon `trainer`); none by default, so a host without PyTorch or
    # without the wish to train starts none.
    train_hosts: list[str] = field(default_factory=list)
    # The teams whose jobs may pin a host (`queue submit --pin`, docs/queue.md "pin"): a pin is
    # for a trial, a diagnosis or a manager's stopgap, so a submit whose job's team is not listed
    # is refused. None by
    # default: no job may pin.
    pin_teams: list[str] = field(default_factory=list)
    # Environment variables the dispatcher sets in each shard, each with its floor: the value is the
    # shard's declared cores rounded up, at least the floor, as a decimal integer (`core_env_values`),
    # unless the shard's own `env` sets the name: for a tool that sizes its threads by the host's CPUs
    # and not by the cores a shard declares. None by default.
    core_env: dict[str, int] = field(default_factory=dict)
    # Settings of the queue's table that are no longer read (`REMOVED_QUEUE_KEYS`), with why; the
    # dispatcher says so once at its start. Like any key the parser does not know, they change
    # nothing.
    ignored: dict[str, str] = field(default_factory=dict)
    # `[queues.<q>.worker]`: only the worker-local data, never a copy of the queue's limits.
    worker: WorkerSettings = field(default_factory=WorkerSettings)

    def workload_enabled(self, profile: str | None) -> bool:
        """Whether a tagged shard of this profile has its memory history keyed by its workload from the
        first run (of any other profile: from the fifth measured one, `History.memory_key`)."""
        return self.workload_identity and (
            not self.workload_identity_profiles or profile in self.workload_identity_profiles)

    def room_threshold_core_h(self) -> float:
        """The waiting work at or below which a busy queue has room again."""
        return self.busy_core_h / 2.0 if self.room_core_h is None else float(self.room_core_h)

    def room_threshold_shards(self) -> int:
        """The waiting shards at or below which a queue busy on shards has room again."""
        return self.busy_shards // 2 if self.room_shards is None else int(self.room_shards)

    def start_limit(self, queue_mem_room_gib: float | None = None) -> int:
        if self.max_starts_per_tick is not None:
            return self.max_starts_per_tick
        return 4 if queue_mem_room_gib is None else 0

    def shard_cpu_cap(self, declared_cores: float) -> float | None:
        """The CPU limit in cores of a shard that declares `declared_cores`, or None where
        `shard_cpu_cap_factor` is off."""
        return shard_cpu_cap(self.shard_cpu_cap_factor, declared_cores)

    def core_env_values(self, declared_cores: float) -> dict[str, str]:
        """The variables of `core_env` with the value each gets in a shard that declares
        `declared_cores`: those cores, rounded up, and at least the variable's floor, as a decimal
        integer."""
        cores = math.ceil(declared_cores)
        return {name: str(max(floor, cores)) for name, floor in self.core_env.items()}

    def class_cpu_share(self, prio: str) -> float:
        """What a shard of class `prio` gets of a contended machine's CPU per core, beside a `medium`
        one's 1: the ratio of their `class_weights` (6:3:1: high 2, low 1/3)."""
        medium, own = self.class_weights.get("medium", 1.0), self.class_weights.get(prio, 1.0)
        return own / medium if medium > 0 and own > 0 else 1.0

    def shard_timeout_s(self, declared: float | None) -> float:
        """The wall-clock limit of a shard: its declared timeout, never above the ceiling."""
        return self.max_shard_s if declared is None else min(float(declared), self.max_shard_s)


@dataclass
class MachineConfig:
    """`[machine]`: what this machine's own config says of it. `remote`: the queue's git server
    (`queue/source.py`) as this machine reaches it, the directory of the projects' bare
    repositories: an `ssh://` (or any git) URL, or the directory itself where this machine sees it
    (the fast path). Submit pushes a job's commit there and a worker fetches it from there; None:
    this machine's jobs carry no commit and its worker runs none in checkouts.

    `env`: variables every shard this machine runs gets, over the shard's own (on the
    dispatcher's host and on a worker alike): a per-machine directory such as a tool cache,
    which a job reaches through the variable and never declares as a write.

    `drop_env`, `pass_env`: which variables of its worker's environment no shard run here gets,
    by the words of their names, and the names exempt from that (`runner.secret_env`).

    `exclusive`: this machine's build server takes exclusive shards (`pools.exclusive`), each
    alone on it; a machine that does not say so takes none.

    `only`: capabilities (`[capabilities]`) of which this machine's build server takes only shards
    that require one, and the builds such a shard needs there (`queue/scheduler.py`); empty: any.

    `ssh`: the address other machines reach this one by over ssh (`user@host`), from which they
    fetch the build archives its build server packed (`queue/archive.py`); None: it packs none
    for others.

    `archive_tcp`: the address (`<IPv4 address>:<port>-<last port>`) on which this machine serves
    its archives by plain TCP to a fetch that asked over `ssh` (`queue/archive_link.py`): for a
    link between the machines alone, faster than ssh; None: ssh only. `archive_tcp_bind`: the
    address to listen on instead, where the other one is not this system's (a container with
    published ports).

    `name`: this machine's one name (`machine_name`): where the jobs submitted here are applied,
    what its worker is called, what the dashboard and the run records call the dispatcher's host;
    by default its short host name. A container is not a machine: what is one per container (the
    dashboard, listener recovery, a managed team's bridge, a session's host) keeps the container's
    own name. `checkouts`, `cache_dirs`, `cache_cap`: this machine's worker data (its checkout
    directory, its Lake caches and their size cap in GiB), whatever queue its worker serves.

    `keep_awake`: on macOS, `dasteam serve` and `queue worker` hold a sleep assertion while they
    run (`/usr/bin/caffeinate -i -s -w <pid>`); default true, no-op on other platforms.

    `notes`: the older settings read in their place, said once where a daemon starts."""

    remote: str | None = None
    env: dict[str, str] = field(default_factory=dict)
    drop_env: list[str] = field(default_factory=lambda: list(SECRET_WORDS))
    pass_env: list[str] = field(default_factory=list)
    exclusive: bool = False
    only: list[str] = field(default_factory=list)
    ssh: str | None = None
    archive_tcp: str | None = None
    archive_tcp_bind: str | None = None
    name: str = field(default_factory=lambda: default_local_name())
    checkouts: str | None = None
    cache_dirs: list[str] = field(default_factory=list)
    cache_cap: float | None = None
    keep_awake: bool = True
    notes: list[str] = field(default_factory=list)


def _machine_cfg(raw: Any, queue_raw: Any = None, queues_raw: Any = None) -> MachineConfig:
    """`[machine]`, with the older places of its name and worker data read in its stead (each said
    in `notes`): `[queue] local_name` and a `[queues.<q>.worker]` table's `name`, `checkouts`,
    `cache_dirs` and `cache_cap`."""
    raw = {} if raw is None else raw
    if not isinstance(raw, dict):
        raise ValueError("machine must be a table [machine]")
    notes: list[str] = []
    workers = [(str(q), t["worker"]) for q, t in sorted((queues_raw or {}).items())
               if isinstance(t, dict) and isinstance(t.get("worker"), dict)]
    name = raw.get("name")
    if name is not None and (not isinstance(name, str) or not name.strip()):
        raise ValueError(f"machine.name must be a non-empty string, not {name!r}")
    if name is None and isinstance(queue_raw, dict) and str(queue_raw.get("local_name") or "").strip():
        name = str(queue_raw["local_name"])
        notes.append("[queue] local_name is read as [machine] name")
    data: dict[str, Any] = {k: raw[k] for k in ("checkouts", "cache_dirs", "cache_cap") if k in raw}
    for q, w in workers:
        if name is None and w.get("name"):
            name = w["name"]
            notes.append(f"[queues.{q}.worker] name is read as [machine] name")
        elif w.get("name") and w["name"] != name:
            notes.append(f"[queues.{q}.worker] name {w['name']!r} is not read: the worker is [machine] name {name!r}")
        for key in ("checkouts", "cache_dirs", "cache_cap"):
            if key in w and key not in data:
                data[key] = w[key]
                notes.append(f"[queues.{q}.worker] {key} is read as [machine] {key}")
    checkouts = data.get("checkouts")
    if checkouts is not None and (not isinstance(checkouts, str) or not checkouts.strip()):
        raise ValueError("machine.checkouts must be a non-empty string")
    dirs = data.get("cache_dirs", [])
    if not isinstance(dirs, list) or not all(isinstance(d, str) and d.strip() for d in dirs):
        raise ValueError("machine.cache_dirs must be a list of strings")
    cap = data.get("cache_cap")
    if cap is not None and ((type(cap) not in (int, float)) or not math.isfinite(cap) or cap < 0):
        raise ValueError("machine.cache_cap must be a nonnegative finite number")
    remote = raw.get("remote")
    if remote is not None and not isinstance(remote, str):
        raise ValueError(f"machine.remote must be a git URL or a directory, not {remote!r}")
    env = raw.get("env") or {}
    if not isinstance(env, dict) or not all(isinstance(k, str) and k and isinstance(v, str) for k, v in env.items()):
        raise ValueError(f"machine.env must be a table of variable names and strings, not {env!r}")
    env_names = {"drop_env": raw.get("drop_env", list(SECRET_WORDS)), "pass_env": raw.get("pass_env", [])}
    for key, names in env_names.items():
        if not isinstance(names, list) or not all(isinstance(n, str) and re.fullmatch(r"\w+", n) for n in names):
            raise ValueError(f"machine.{key} must be a list of variable names or words of them, not {names!r}")
    exclusive = raw.get("exclusive", False)
    if not isinstance(exclusive, bool):
        raise ValueError(f"machine.exclusive must be true or false, not {exclusive!r}")
    only = raw.get("only", [])
    if not isinstance(only, list) or not all(isinstance(n, str) and n.strip() for n in only):
        raise ValueError(f"machine.only must be a list of capability names, not {only!r}")
    ssh = raw.get("ssh")
    if ssh is not None and (not isinstance(ssh, str) or not ssh.strip() or ssh.strip().startswith("-")):
        raise ValueError(f"machine.ssh must be the address other machines reach this one by (user@host), not {ssh!r}")
    archive_tcp, archive_tcp_bind = raw.get("archive_tcp"), raw.get("archive_tcp_bind")
    if archive_tcp is not None:
        try:
            tcp_address(str(archive_tcp))
        except ValueError as e:
            raise ValueError(f"machine.archive_tcp: {e}") from None
    if archive_tcp_bind is not None and (not isinstance(archive_tcp_bind, str) or not archive_tcp_bind.strip()):
        raise ValueError(f"machine.archive_tcp_bind must be an address to listen on, not {archive_tcp_bind!r}")
    keep_awake = raw.get("keep_awake", True)
    if not isinstance(keep_awake, bool):
        raise ValueError(f"machine.keep_awake must be true or false, not {keep_awake!r}")
    return MachineConfig(remote=os.path.expanduser((remote or "").strip().rstrip("/")) or None,
                         env={k: os.path.expanduser(v) for k, v in env.items()}, **env_names, exclusive=exclusive,
                         only=sorted({n.strip() for n in only}),
                         ssh=ssh.strip() if ssh else None, name=(name or "").strip() or default_local_name(),
                         archive_tcp=archive_tcp, archive_tcp_bind=archive_tcp_bind,
                         checkouts=os.path.expanduser(checkouts) if checkouts else None,
                         cache_dirs=[os.path.expanduser(d) for d in dirs], cache_cap=cap,
                         keep_awake=keep_awake, notes=notes)


@dataclass
class LocalConfig:
    """Servers agents run outside the queue (e.g. a language server), from `[local]`: their
    process names (`servers`), shown as `local` memory in `dasteam top`. Each server's process
    tree is stopped when it grows past `cap_gib` or uses no CPU for `idle_s` (0 turns either off):
    by its owner's listener, or by a dispatcher when the owner has none.

    `host_cgroups`: this home owns the host's queue cgroups (`dasteam/work/<queue>`), so its
    dispatcher and workers may detect and set them up. Only the home's own `config.toml` can
    say so (never the user config, never the environment): any other home (a test's, a second
    one) runs its shards without cgroups and never touches the live queue's limits."""

    servers: list[str] = field(default_factory=list)
    cap_gib: float = 10.0
    idle_s: float = 1800.0
    host_cgroups: bool = False


def _local_cfg(raw: Any, home_raw: Any = None) -> LocalConfig:
    lc = LocalConfig()
    own = home_raw if isinstance(home_raw, dict) else {}
    lc.host_cgroups = own.get("host_cgroups") is True
    if not isinstance(raw, dict):
        return lc
    if isinstance(raw.get("servers"), list):
        lc.servers = [str(x) for x in raw["servers"] if str(x).strip()]
    if "cap_gib" in raw:
        lc.cap_gib = float(raw["cap_gib"])
    if "idle_minutes" in raw:
        lc.idle_s = float(raw["idle_minutes"]) * 60.0
    return lc


def _scratch_root(raw: Any) -> Path | None:
    root = raw.get("root") if isinstance(raw, dict) else None
    return Path(str(root)).expanduser() if root else None


# Build output by rule (`dasteam.scratch.report`): a directory of this name beside one of these
# files (none: anywhere) is reproducible from its sibling manifest. A directory holding a
# `CACHEDIR.TAG` with the standard signature is build output whatever its name.
DEFAULT_SCRATCH_BUILD: list[tuple[str, tuple[str, ...]]] = [
    (".lake", ("lakefile.toml", "lakefile.lean")),
    ("target", ("Cargo.toml",)),
    ("node_modules", ("package.json",)),
    ("__pycache__", ()),
]


@dataclass
class ScratchIdentifier:
    """`[[scratch.identifier]]`: a directory holding `marker` (a relative path) is a checkout
    without `.git`, which `command` (`{dir}` is replaced by the directory) identifies, answering
    JSON (see `dasteam.scratch.report.identify`). `kind` names such trees in the report."""

    marker: str
    command: str
    kind: str = "identified"


def _scratch_build(raw: Any) -> list[tuple[str, tuple[str, ...]]]:
    rules = raw.get("build") if isinstance(raw, dict) else None
    if not isinstance(rules, list):
        return list(DEFAULT_SCRATCH_BUILD)
    out: list[tuple[str, tuple[str, ...]]] = []
    for r in rules:
        if isinstance(r, dict) and str(r.get("name") or "").strip():
            beside = r.get("beside") or []
            out.append((str(r["name"]), tuple(str(b) for b in ([beside] if isinstance(beside, str) else beside))))
    return out


def _scratch_identifiers(raw: Any) -> list[ScratchIdentifier]:
    rules = raw.get("identifier") if isinstance(raw, dict) else None
    out: list[ScratchIdentifier] = []
    for r in rules if isinstance(rules, list) else []:
        if isinstance(r, dict) and r.get("marker") and r.get("command"):
            out.append(ScratchIdentifier(marker=str(r["marker"]), command=str(r["command"]),
                                         kind=str(r.get("kind") or "identified")))
    return out


def _scratch_archive(raw: Any) -> Path | None:
    path = raw.get("archive") if isinstance(raw, dict) else None
    return Path(str(path)).expanduser() if path else None


def _scratch_answerer(raw: Any) -> str | None:
    who = raw.get("answerer") if isinstance(raw, dict) else None
    return str(who).strip() or None if who else None


def default_local_name() -> str:
    """This machine's short host name (without its domain)."""
    return socket.gethostname().split(".", 1)[0] or "local"


@dataclass
class DasteamConfig:
    home: Path
    url: str | None = None
    daemon_token: str | None = None
    artifacts_dir: Path | None = None
    timezone: str | None = None
    cache_warm_s: float = 240.0
    inline_body_limit: int = 4096
    wait_inline_budget: int = 2048
    artifact_max_bytes: int = 64 * 1024 * 1024
    wait_debounce_s: float = 2.0
    wait_max_debounce_s: float = 5.0
    listener_stale_s: float = 90.0
    who_stale_s: float = 1500.0
    allow_unsafe_fs: bool = False
    plain_brand: bool = False
    queues: dict[str, QueueConfig] = field(default_factory=dict)
    local: LocalConfig = field(default_factory=LocalConfig)
    machine: MachineConfig = field(default_factory=MachineConfig)
    # `[scratch] root`: the directory agents create their scratch trees in, each named after its
    # owner (see `dasteam.scratch`); None turns the scratch checks off.
    scratch_root: Path | None = None
    # `[scratch] answerer`: who answers for trees whose owner chain has ended (no active owner or
    # parent); `[[scratch.build]]` (name, beside) and `[[scratch.identifier]]` (marker, command):
    # the rules of `dasteam scratch report` (see `dasteam.scratch.report`).
    scratch_answerer: str | None = None
    # `[scratch] archive`: where tier 2 writes and restore-verifies bundles of unpreserved commits.
    scratch_archive: Path | None = None
    scratch_build: list[tuple[str, tuple[str, ...]]] = field(default_factory=lambda: list(DEFAULT_SCRATCH_BUILD))
    scratch_identifiers: list[ScratchIdentifier] = field(default_factory=list)
    # `[brief] cards`: project files appended to every `msg brief` (project rules for sub-agents).
    brief_cards: list[Path] = field(default_factory=list)
    # `[monitor]`: defaults for `dasteam monitor` (`manager`, `topic`), so `dasteam serve` needs no flags.
    monitor: dict[str, Any] = field(default_factory=dict)
    # `[web]`: `listen = "HOST:PORT"` for the dashboard page `dasteam serve` runs (`dasteam top --http`),
    # and optional `url = "https://..."` for cross-machine file links.
    web: dict[str, Any] = field(default_factory=dict)
    # `[files]`: host-level read-only file bridge settings (`enabled`, `listen`, `roots`).
    files: dict[str, Any] = field(default_factory=dict)
    # `[daemon]`: `listen = "HOST:PORT"` makes `dasteam up` run the store server (`dasteam daemon`)
    # for this home; none by default.
    daemon: dict[str, Any] = field(default_factory=dict)
    # `[managed]` configures this host's managed-team bridge under `dasteam serve`:
    # `enabled = false` opts out and `listen = "HOST:PORT"` overrides the default;
    # `[managed.hosts.<host>] listen` overrides both for one host (docs/managed.md).
    managed: dict[str, Any] = field(default_factory=dict)
    # `[accounts]`: `root = "/dir"` holds the logins of this machine's provider accounts, for all its
    # containers (docs/accounts.md); without it there are none.
    accounts: dict[str, Any] = field(default_factory=dict)
    # `[levels]`: the level of each model (and effort), authoritative (see `dasteam.levels`).
    levels: LevelTable = field(default_factory=lambda: LevelTable.from_config(None))
    # `[prices."<model>"]`: list prices that replace or add to the built-in ones (see `dasteam.prices`).
    prices: PriceTable = field(default_factory=PriceTable)
    # `[capabilities]`: name -> probe command (exit 0: present), the installed software a shard
    # may `require`; the dispatcher's alone (its workers and `queue submit` take them from it,
    # see `queue/capabilities.py`).
    capabilities: dict[str, str] = field(default_factory=dict)
    # `[compaction]`: restore block, instructions, summary instructions (Claude), recording, notice.
    compaction: CompactionConfig = field(default_factory=lambda: CompactionConfig())

    @property
    def db_path(self) -> Path:
        return self.home / "state.db"

    @property
    def resolved_artifacts_dir(self) -> Path:
        return self.artifacts_dir if self.artifacts_dir is not None else (self.home / "artifacts")

    @property
    def logs_dir(self) -> Path:
        return self.home / "logs"

    def queue_config(self, name: str = "default") -> QueueConfig:
        if name in self.queues:
            return self.queues[name]
        return QueueConfig(name=name)

    def resolve_artifact_path(self, rel_or_abs: str) -> Path:
        p = Path(rel_or_abs)
        if not p.is_absolute():
            return self.resolved_artifacts_dir / p
        return p


def default_home() -> Path:
    env_home = os.environ.get("DASTEAM_HOME")
    if env_home:
        return Path(env_home).expanduser()
    xdg = os.environ.get("XDG_DATA_HOME")
    if xdg:
        return Path(xdg).expanduser() / "dasteam"
    return Path.home() / ".local" / "share" / "dasteam"


def _load_toml(path: Path) -> dict[str, Any]:
    if not path.is_file():
        return {}
    with path.open("rb") as f:
        return tomllib.load(f)


def _train_exclude(queue: str, raw: Any) -> dict[str, float | None]:
    """`train_exclude`: machine -> "all" | "before <ISO-8601 time with UTC offset>"."""
    usage = (f'queues.{queue}.train_exclude takes {{ <machine> = "all" }} or '
             f'{{ <machine> = "before <ISO-8601 time with UTC offset>" }}')
    if not isinstance(raw, dict):
        raise ValueError(usage)
    out: dict[str, float | None] = {}
    for machine, spec in raw.items():
        text = str(spec).strip()
        if text == "all":
            out[str(machine)] = None
            continue
        if not text.startswith("before "):
            raise ValueError(f"{usage}, not {machine} = {spec!r}")
        try:
            at = datetime.fromisoformat(text[len("before "):].strip())
        except ValueError:
            raise ValueError(f"{usage}, not {machine} = {spec!r}") from None
        if at.tzinfo is None:
            raise ValueError(f"{usage}: {machine} = {spec!r} has no UTC offset")
        out[str(machine)] = at.timestamp()
    return out


def exclusion_text(exclude: dict[str, float | None]) -> str:
    """`train_exclude` as one line: `m1 before 2026-12-13T09:03:22Z, m2 all`."""
    def bound(t: float | None) -> str:
        if t is None:
            return "all"
        return "before " + datetime.fromtimestamp(t, timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    return ", ".join(f"{m} {bound(t)}" for m, t in sorted(exclude.items()))


def _bool(queue: str, key: str, value: Any) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"queues.{queue}.{key} must be true or false, not {value!r}")
    return value


def _worker_cfg(name: str, raw: Any) -> WorkerSettings:
    """Only worker-local settings: the queue's scheduling limits remain in [queues.<q>]."""
    if raw is None:
        return WorkerSettings()
    if not isinstance(raw, dict):
        raise ValueError(f"worker must be a table [queues.{name}.worker]")
    allowed = {"checkouts", "name", "cache_dirs", "cache_cap", "checkout_limit", "dynamic_cores", "dynamic_cores_floor"}
    unknown = sorted(set(raw) - allowed)
    if unknown:
        raise ValueError(f"queues.{name}.worker: unsupported key {unknown[0]!r}; use only {sorted(allowed)}")
    strings = {}
    for key in ("checkouts", "name"):
        value = raw.get(key)
        if value is not None and (not isinstance(value, str) or not value.strip()):
            raise ValueError(f"queues.{name}.worker.{key} must be a non-empty string")
        strings[key] = os.path.expanduser(value) if value is not None else None
    dirs = raw.get("cache_dirs", [])
    if not isinstance(dirs, list) or not all(isinstance(d, str) and d.strip() for d in dirs):
        raise ValueError(f"queues.{name}.worker.cache_dirs must be a list of strings")
    cap = raw.get("cache_cap")
    if cap is not None and ((type(cap) not in (int, float)) or not math.isfinite(cap) or cap < 0):
        raise ValueError(f"queues.{name}.worker.cache_cap must be a nonnegative finite number")
    limit = raw.get("checkout_limit")
    if limit is not None and ((type(limit) is not int) or limit < 0):
        raise ValueError(f"queues.{name}.worker.checkout_limit must be a nonnegative integer")
    dynamic = _bool(name, "worker.dynamic_cores", raw.get("dynamic_cores", False))
    floor = raw.get("dynamic_cores_floor", WorkerSettings.dynamic_cores_floor)
    if type(floor) not in (int, float) or not math.isfinite(floor) or floor < 1:
        raise ValueError(f"queues.{name}.worker.dynamic_cores_floor must be a finite number of cores >= 1")
    return WorkerSettings(present=True, **strings, cache_dirs=[os.path.expanduser(d) for d in dirs],
                          cache_cap=cap, checkout_limit=limit, dynamic_cores=dynamic, dynamic_cores_floor=float(floor))


def _merge_queue_cfg(name: str, raw: dict[str, Any]) -> QueueConfig:
    qc = QueueConfig(name=name)
    for k in (
        "target_cpu",
        "mem_reserve_gib",
        "mem_kill_gib",
        "mem_cgroup_reserve_gib",
        "mem_pending_factor",
        "mem_exceed_target",
        "max_preemptions",
        "max_shard_mem_cap_gib",
        "shard_cap_margin",
        "long_step_s",
        "max_shard_s",
        "tree_prepare_timeout_s",
        "submit_untracked_max_mib",
        "submit_untracked_total_mib",
        "checkout_limit",
        "ramp_s",
        "delivered_window_s",
        "log_archive_gib",
        "archive_cache_gib",
        "attempt_file_cap_mib",
        "attempt_job_cap_mib",
        "attempt_keep_days",
        "aging_s",
        "aging_every",
        "reap_grace_s",
        "max_attempts",
        "train_threads",
        "train_replay",
    ):
        if k in raw:
            setattr(qc, k, type(getattr(qc, k))(raw[k]))
    if not 0.0 < qc.mem_exceed_target < 0.5:
        raise ValueError(f"queues.{name}.mem_exceed_target must be a share in (0, 0.5), not {qc.mem_exceed_target!r}")
    if qc.tree_prepare_timeout_s <= 0:
        raise ValueError(f"queues.{name}.tree_prepare_timeout_s must be positive")
    if qc.checkout_limit < 0:
        raise ValueError(f"queues.{name}.checkout_limit must not be negative")
    if qc.submit_untracked_max_mib <= 0:
        raise ValueError(f"queues.{name}.submit_untracked_max_mib must be positive")
    if qc.submit_untracked_total_mib <= 0:
        raise ValueError(f"queues.{name}.submit_untracked_total_mib must be positive")
    qc.ignored = {k: why for k, why in REMOVED_QUEUE_KEYS.items() if k in raw}
    if "timeout_reference" in raw:
        ref = raw["timeout_reference"]
        if not isinstance(ref, str) or not ref.strip():
            raise ValueError(f"queues.{name}.timeout_reference must be a machine's name")
        qc.timeout_reference = ref.strip()
    if "max_starts_per_tick" in raw:
        qc.max_starts_per_tick = int(raw["max_starts_per_tick"])
    if "placement_touch_cap" in raw:
        cap = raw["placement_touch_cap"]
        if type(cap) is not int or cap < 1:
            raise ValueError(f"queues.{name}.placement_touch_cap must be a whole number of shards >= 1, not {cap!r}")
        qc.placement_touch_cap = cap
    if "job_cap" in raw:
        qc.job_cap = int(raw["job_cap"])
    if "mem_limit_gib" in raw:
        qc.mem_limit_gib = float(raw["mem_limit_gib"]) if raw["mem_limit_gib"] else None
    if "cpu_limit_cores" in raw:
        qc.cpu_limit_cores = float(raw["cpu_limit_cores"]) if raw["cpu_limit_cores"] else None
    if "shard_cpu_cap_factor" in raw:
        factor = raw["shard_cpu_cap_factor"]
        if type(factor) not in (int, float) or not math.isfinite(factor) or factor < 0:
            raise ValueError(f"queues.{name}.shard_cpu_cap_factor must be a finite number >= 0 (0: off), not {factor!r}")
        qc.shard_cpu_cap_factor = float(factor)
    if "busy_core_h" in raw:
        qc.busy_core_h = max(0.0, float(raw["busy_core_h"] or 0.0))
    if "room_core_h" in raw:
        qc.room_core_h = max(0.0, float(raw["room_core_h"]))
    if "busy_shards" in raw:
        qc.busy_shards = max(0, int(raw["busy_shards"] or 0))
    if "room_shards" in raw:
        qc.room_shards = max(0, int(raw["room_shards"]))
    if "predictor" in raw:
        qc.predictor = str(raw["predictor"]).strip()
        if qc.predictor not in PREDICTORS:
            raise ValueError(f"queues.{name}.predictor must be one of {', '.join(PREDICTORS)}, not {raw['predictor']!r}")
    if "mem_doubt" in raw:
        qc.mem_doubt = _bool(name, "mem_doubt", raw["mem_doubt"])
    if "private_memory_admission" in raw:
        qc.private_memory_admission = _bool(name, "private_memory_admission", raw["private_memory_admission"])
    if "memory_predictor" in raw:
        qc.memory_predictor = str(raw["memory_predictor"]).strip()
        if qc.memory_predictor not in ("model", "history"):
            raise ValueError(f"queues.{name}.memory_predictor must be model or history")
    if "predictor_max_age_s" in raw:
        qc.predictor_max_age_s = float(raw["predictor_max_age_s"])
    if "train_hosts" in raw:
        if not isinstance(raw["train_hosts"], list):
            raise ValueError(f"queues.{name}.train_hosts must be a list of host names")
        qc.train_hosts = [str(x).strip() for x in raw["train_hosts"] if str(x).strip()]
    if "core_env" in raw:
        core_env = raw["core_env"]
        if isinstance(core_env, list):  # shorthand: each name with floor 1
            core_env = {n: 1 for n in core_env}
        if not isinstance(core_env, dict) or any(
                not isinstance(n, str) or not ENV_NAME_RE.match(n) for n in core_env):
            raise ValueError(f"queues.{name}.core_env must be a table of environment variable names "
                             f"([A-Za-z_][A-Za-z0-9_]*) to floors, or a list of names, not {raw['core_env']!r}")
        for var, floor in core_env.items():
            if type(floor) is not int or floor < 1:
                raise ValueError(f"queues.{name}.core_env.{var} must be an integer floor >= 1, not {floor!r}")
        qc.core_env = dict(core_env)
    if "pin_teams" in raw:
        teams = raw["pin_teams"]
        if not isinstance(teams, list) or any(not isinstance(team, str) or not team.strip() for team in teams):
            raise ValueError(f"queues.{name}.pin_teams must be a list of team names")
        qc.pin_teams = [team.strip() for team in teams]
    if "train_exclude" in raw:
        qc.train_exclude = _train_exclude(name, raw["train_exclude"])
    if "train_half_life_h" in raw:
        qc.train_half_life_h = float(raw["train_half_life_h"])
        if not qc.train_half_life_h >= 0.0 or qc.train_half_life_h == float("inf"):
            raise ValueError(f"queues.{name}.train_half_life_h must be a number of hours >= 0 (0: no fading), "
                             f"not {raw['train_half_life_h']!r}")
    if qc.train_replay < 0:
        raise ValueError(f"queues.{name}.train_replay must be a number of runs >= 0 (0: no replay)")
    if "workload_identity" in raw:
        qc.workload_identity = _bool(name, "workload_identity", raw["workload_identity"])
    if "workload_identity_profiles" in raw:
        profiles = raw["workload_identity_profiles"]
        if not isinstance(profiles, list) or any(not isinstance(profile, str) or not profile for profile in profiles):
            raise ValueError(f"queues.{name}.workload_identity_profiles must be a list of profile names")
        qc.workload_identity_profiles = profiles.copy()
    if "predictor_per_machine" in raw:
        qc.predictor_per_machine = _bool(name, "predictor_per_machine", raw["predictor_per_machine"])
    if "archive_transfer" in raw:
        qc.archive_transfer = _bool(name, "archive_transfer", raw["archive_transfer"])
    if "pressure_groups" in raw:
        qc.pressure_groups = _pressure_groups(raw["pressure_groups"])
    if "live_mem_bound" in raw:
        qc.live_mem_bound = _bool(name, "live_mem_bound", raw["live_mem_bound"])
    for key in ("attempt_file_cap_mib", "attempt_job_cap_mib", "attempt_keep_days"):
        if getattr(qc, key) <= 0:
            raise ValueError(f"queues.{name}.{key} must be > 0")
    if qc.archive_cache_gib < 0:
        raise ValueError(f"queues.{name}.archive_cache_gib must be >= 0")
    if "git_root" in raw:
        qc.git_root = os.path.expanduser(str(raw["git_root"]).strip()) or None
    if "class_weights" in raw and isinstance(raw["class_weights"], dict):
        qc.class_weights = {str(k): float(v) for k, v in raw["class_weights"].items()}
    if "nice_by_prio" in raw and isinstance(raw["nice_by_prio"], dict):
        qc.nice_by_prio = {str(k): int(v) for k, v in raw["nice_by_prio"].items()}
    if "teams" in raw and isinstance(raw["teams"], dict):
        qc.teams = dict(raw["teams"])
    if "pools" in raw and isinstance(raw["pools"], dict):
        qc.pools = {str(k): int(v) for k, v in raw["pools"].items()}
    if "services" in raw and isinstance(raw["services"], list):
        qc.services = [str(x) for x in raw["services"] if str(x).strip()]
    elif "services" in raw and isinstance(raw["services"], dict):
        for sname, sspec in raw["services"].items():
            if isinstance(sspec, dict) and sspec.get("cmd"):
                qc.managed_services[str(sname)] = dict(sspec)
    qc.worker = _worker_cfg(name, raw.get("worker"))
    return qc


def _files_cfg(raw: Any) -> dict[str, Any]:
    """`[files]`: optional `enabled` (bool), `listen` (HOST:PORT), and `roots` (list of directories)."""
    if raw is None:
        return {}
    if not isinstance(raw, dict):
        raise ValueError("[files] must be a table")
    out = dict(raw)
    if "roots" in out:
        roots = out["roots"]
        if not isinstance(roots, list) or not all(isinstance(r, str) and r.strip() for r in roots):
            raise ValueError("[files] roots must be a list of non-empty directory paths")
        out["roots"] = [r.strip() for r in roots]
    if "enabled" in out and not isinstance(out["enabled"], bool):
        raise ValueError(f"[files] enabled must be true or false, not {out['enabled']!r}")
    if "listen" in out:
        listen = out["listen"]
        if not isinstance(listen, str) or not listen.strip():
            raise ValueError(f"[files] listen must be a non-empty HOST:PORT or PORT string, not {listen!r}")
    return out


def _web_cfg(raw: Any) -> dict[str, Any]:
    """`[web]`: dashboard settings; validates `url` when present."""
    if not isinstance(raw, dict):
        return {}
    out = dict(raw)
    if "url" in out:
        url = out["url"]
        if not isinstance(url, str) or not re.match(r"^https?://\S+$", url.strip()):
            raise ValueError(f"[web] url must be an http:// or https:// URL string, not {url!r}")
        out["url"] = url.strip()
    return out


@dataclass
class CompactionConfig:
    """`[compaction]` settings (read live by hooks; per-CLI overrides via `[compaction.<cli>]`)."""

    restore: bool = True
    restore_parts: list[str] = field(default_factory=lambda: list(DEFAULT_RESTORE_PARTS))
    restore_max_chars: int = DEFAULT_RESTORE_MAX_CHARS
    instructions: str = "default"
    summary_instructions: str = "default"
    record: bool = True
    notice: bool = True
    overrides: dict[str, dict[str, Any]] = field(default_factory=dict)
    ignored: dict[str, str] = field(default_factory=dict)
    notes: list[str] = field(default_factory=list)

    def for_cli(self, cli: str | None) -> CompactionConfig:
        """Return effective compaction settings for `cli` with `[compaction.<cli>]` applied."""
        key = str(cli or "").strip().lower()
        over = self.overrides.get(key) if key else None
        if not over:
            return CompactionConfig(
                restore=self.restore,
                restore_parts=list(self.restore_parts),
                restore_max_chars=self.restore_max_chars,
                instructions=self.instructions,
                summary_instructions=self.summary_instructions,
                record=self.record,
                notice=self.notice,
                ignored=dict(self.ignored),
                notes=list(self.notes),
            )
        return CompactionConfig(
            restore=over.get("restore", self.restore),
            restore_parts=list(over["restore_parts"]) if "restore_parts" in over else list(self.restore_parts),
            restore_max_chars=over.get("restore_max_chars", self.restore_max_chars),
            instructions=over.get("instructions", self.instructions),
            summary_instructions=over.get("summary_instructions", self.summary_instructions),
            record=over.get("record", self.record),
            notice=over.get("notice", self.notice),
            ignored=dict(self.ignored),
            notes=list(self.notes),
        )


def _validate_compaction_section(
    section: str,
    raw: dict[str, Any],
    *,
    ignored: dict[str, str],
    notes: list[str],
) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for key, val in raw.items():
        if key not in COMPACTION_KEYS:
            why = REMOVED_COMPACTION_KEYS.get(key, "unknown key ignored")
            ignored[f"{section}.{key}" if section != "compaction" else key] = why
            notes.append(f"[{section}] {key}: {why}")
            continue
        if key in ("restore", "record", "notice"):
            if not isinstance(val, bool):
                raise ValueError(f"[{section}] {key} must be true or false, not {val!r}")
            out[key] = val
        elif key == "restore_parts":
            if not isinstance(val, list) or not all(isinstance(p, str) and p.strip() for p in val):
                raise ValueError(f"[{section}] restore_parts must be a list of non-empty strings")
            cleaned: list[str] = []
            for p in val:
                name = p.strip().lower()
                if name not in VALID_RESTORE_PARTS:
                    notes.append(f"[{section}] restore_parts: unknown part {p!r} ignored")
                    continue
                if name == "listener":
                    name = "you"
                if name not in cleaned:
                    cleaned.append(name)
            out[key] = cleaned
        elif key == "restore_max_chars":
            if isinstance(val, bool) or not isinstance(val, int) or val < 0:
                raise ValueError(f"[{section}] restore_max_chars must be a non-negative integer, not {val!r}")
            out[key] = val
        elif key in ("instructions", "summary_instructions"):
            if not isinstance(val, str) or not val.strip():
                raise ValueError(f"[{section}] {key} must be a non-empty string (\"default\", \"off\", or a path)")
            out[key] = val.strip()
    return out


def _compaction_cfg(raw: Any) -> CompactionConfig:
    """`[compaction]` and optional `[compaction.<cli>]` override tables."""
    if raw is None:
        return CompactionConfig()
    if not isinstance(raw, dict):
        raise ValueError("[compaction] must be a table")
    ignored: dict[str, str] = {}
    notes: list[str] = []
    base_raw: dict[str, Any] = {}
    sub_tables: dict[str, dict[str, Any]] = {}
    for k, v in raw.items():
        if isinstance(v, dict):
            sub_tables[str(k).strip().lower()] = v
        else:
            base_raw[str(k)] = v
    base_vals = _validate_compaction_section("compaction", base_raw, ignored=ignored, notes=notes)
    overrides: dict[str, dict[str, Any]] = {}
    for cli_name, tbl in sub_tables.items():
        overrides[cli_name] = _validate_compaction_section(
            f"compaction.{cli_name}", tbl, ignored=ignored, notes=notes
        )
    return CompactionConfig(
        restore=base_vals.get("restore", True),
        restore_parts=base_vals.get("restore_parts", list(DEFAULT_RESTORE_PARTS)),
        restore_max_chars=base_vals.get("restore_max_chars", DEFAULT_RESTORE_MAX_CHARS),
        instructions=base_vals.get("instructions", "default"),
        summary_instructions=base_vals.get("summary_instructions", "default"),
        record=base_vals.get("record", True),
        notice=base_vals.get("notice", True),
        overrides=overrides,
        ignored=ignored,
        notes=notes,
    )


def user_config_path() -> Path:
    """The user-level config file (`$XDG_CONFIG_HOME/dasteam/config.toml` or `~/.config/dasteam/config.toml`)."""
    return Path(
        os.environ.get("XDG_CONFIG_HOME", str(Path.home() / ".config"))
    ).expanduser() / "dasteam" / "config.toml"


def config_signature(
    home: Path,
) -> tuple[tuple[int, int, int, int] | None, tuple[int, int, int, int] | None]:
    """Stat signature `(mtime_ns, ctime_ns, size, ino)` of the user and home `config.toml` files."""
    def _sig(path: Path) -> tuple[int, int, int, int] | None:
        try:
            st = path.stat()
            return (st.st_mtime_ns, st.st_ctime_ns, st.st_size, st.st_ino)
        except OSError:
            return None

    return (_sig(user_config_path()), _sig(Path(home) / "config.toml"))


def current_tokens(home: Path) -> list[str]:
    """The store tokens this machine names now, best first: `daemon_token` of the config files, then
    `DASTEAM_TOKEN`, which a running process keeps as it was at its start. A file that does not
    load (half written) names none."""
    found: list[Any] = []
    try:
        found.append({**_load_toml(user_config_path()), **_load_toml(Path(home) / "config.toml")}.get("daemon_token"))
    except (OSError, ValueError):
        pass
    found.append(os.environ.get(CREDENTIAL_ENV[0]))
    return list(dict.fromkeys(str(t) for t in found if t))


def load_config(
    *,
    home: str | Path | None = None,
    url: str | None = None,
    token: str | None = None,
    allow_unsafe_fs: bool | None = None,
) -> DasteamConfig:
    # Load user config (~/.config/dasteam/config.toml) first so a `home = ...` setting there
    # takes effect before reading `<home>/config.toml` (e.g. under non-login `docker exec`).
    raw = _load_toml(user_config_path())

    if home is not None:
        resolved_home = Path(home).expanduser()
    elif os.environ.get("DASTEAM_HOME"):
        resolved_home = Path(os.environ["DASTEAM_HOME"]).expanduser()
    elif "home" in raw:
        resolved_home = Path(str(raw["home"])).expanduser()
    else:
        resolved_home = default_home()

    home_raw = _load_toml(resolved_home / "config.toml")
    merged = {**raw, **home_raw}

    # An explicit home names a store: only an explicit url or that home's own config
    # makes it remote. The ambient endpoint (DASTEAM_URL, the user config) applies only
    # to a home that was not named, so a command given a home never reaches another store.
    if home is not None:
        resolved_url = url or home_raw.get("url")
    else:
        resolved_url = url or os.environ.get("DASTEAM_URL") or merged.get("url")
    resolved_token = token or os.environ.get(CREDENTIAL_ENV[0]) or merged.get("daemon_token")
    art_env = os.environ.get("DASTEAM_ARTIFACTS_DIR") or merged.get("artifacts_dir")
    art_dir = Path(str(art_env)).expanduser() if art_env else None

    unsafe_flag = (
        allow_unsafe_fs
        if allow_unsafe_fs is not None
        else (os.environ.get("DASTEAM_ALLOW_UNSAFE_FS", "").lower() in ("1", "true", "yes")
              or bool(merged.get("allow_unsafe_fs", False)))
    )
    plain_brand_raw = merged.get("plain_brand", False)
    if not isinstance(plain_brand_raw, bool):
        raise ValueError(f"plain_brand must be true or false, not {plain_brand_raw!r}")
    artifact_max_bytes = int(merged.get("artifact_max_bytes", 64 * 1024 * 1024))
    if artifact_max_bytes <= 0:
        raise ValueError(f"artifact_max_bytes must be positive, not {artifact_max_bytes!r}")

    machine = _machine_cfg(merged.get("machine"), merged.get("queue"), merged.get("queues"))
    queues: dict[str, QueueConfig] = {}
    for qname, qraw in (merged.get("queues") or {}).items():
        if isinstance(qraw, dict):
            queues[str(qname)] = _merge_queue_cfg(str(qname), qraw)
            queues[str(qname)].worker.machine(machine)

    return DasteamConfig(
        home=resolved_home,
        url=str(resolved_url) if resolved_url else None,
        daemon_token=str(resolved_token) if resolved_token else None,
        artifacts_dir=art_dir,
        timezone=os.environ.get("DASTEAM_TZ") or merged.get("timezone"),
        cache_warm_s=float(merged.get("cache_warm_s", 240.0)),
        inline_body_limit=int(merged.get("inline_body_limit", 4096)),
        wait_inline_budget=int(merged.get("wait_inline_budget", 2048)),
        artifact_max_bytes=artifact_max_bytes,
        wait_debounce_s=float(merged.get("wait_debounce_s", 2.0)),
        wait_max_debounce_s=float(merged.get("wait_max_debounce_s", 5.0)),
        listener_stale_s=float(merged.get("listener_stale_s", 90.0)),
        who_stale_s=float(merged.get("who_stale_s", 1500.0)),
        allow_unsafe_fs=unsafe_flag,
        plain_brand=plain_brand_raw,
        queues=queues,
        local=_local_cfg(merged.get("local"), home_raw.get("local")),
        machine=machine,
        scratch_root=_scratch_root(merged.get("scratch")),
        scratch_answerer=_scratch_answerer(merged.get("scratch")),
        scratch_archive=_scratch_archive(merged.get("scratch")),
        scratch_build=_scratch_build(merged.get("scratch")),
        scratch_identifiers=_scratch_identifiers(merged.get("scratch")),
        brief_cards=[Path(str(p)).expanduser() for p in ((merged.get("brief") or {}).get("cards") or [])]
        if isinstance(merged.get("brief"), dict) else [],
        monitor=dict(merged["monitor"]) if isinstance(merged.get("monitor"), dict) else {},
        web=_web_cfg(merged.get("web")),
        files=_files_cfg(merged.get("files")),
        daemon=dict(merged["daemon"]) if isinstance(merged.get("daemon"), dict) else {},
        managed=dict(merged["managed"]) if isinstance(merged.get("managed"), dict) else {},
        accounts=dict(merged["accounts"]) if isinstance(merged.get("accounts"), dict) else {},
        levels=LevelTable.from_config(merged.get("levels")),
        prices=PriceTable.from_config(merged.get("prices")),
        capabilities=parse_capabilities(merged.get("capabilities")),
        compaction=_compaction_cfg(merged.get("compaction")),
    )


def detect_fs_type(path: Path) -> str | None:
    """Best-effort filesystem type detection for guarding SQLite WAL on virtiofs/NFS."""
    if sys.platform != "linux":
        return None
    mounts = Path("/proc/mounts")
    if not mounts.is_file():
        return None
    target = path.resolve(strict=False)
    best_mp = ""
    best_fs: str | None = None
    try:
        for line in mounts.read_text(encoding="utf-8", errors="replace").splitlines():
            parts = line.split()
            if len(parts) < 3:
                continue
            mp = parts[1].replace("\\040", " ")
            fstype = parts[2]
            if str(target) == mp or str(target).startswith(mp.rstrip("/") + "/") or mp == "/":
                if len(mp) > len(best_mp):
                    best_mp = mp
                    best_fs = fstype
    except OSError:
        return None
    return best_fs


def assert_sqlite_safe_fs(path: Path, *, allow_unsafe: bool = False) -> None:
    if allow_unsafe:
        return
    fstype = detect_fs_type(path)
    if fstype and fstype.lower() in UNSAFE_SQLITE_FSTYPES:
        raise RuntimeError(
            f"refusing to open SQLite WAL on {fstype!r} ({path}); "
            "use a kernel-local volume for DASTEAM_HOME or connect via DASTEAM_URL (`dasteam daemon`). "
            "Override with DASTEAM_ALLOW_UNSAFE_FS=1 only for single-writer testing."
        )
