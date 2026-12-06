"""Guard for servers agents run outside the queue (e.g. a language server).

`[local] servers` in config.toml names their processes (see `LocalConfig`). Every
team member's long-lived listener (`msg wait`, `dasteam watch`) guards the servers started from
its own CLI session or a sub-agent's, in whatever container it runs; the dispatcher guards the
orphans in its container (servers whose session has no live listener). A guard measures each
server's process tree, stops one that outgrows `cap_gib` or used no CPU for `idle_minutes`
(SIGTERM, then SIGKILL on the next check), tells its owner, and reports the memory under
`service_status` `local:<host>:<who>` so `dasteam top` can show `local` for every container.
Its idle timers live in that report, so they survive a listener's re-arm.
"""

from __future__ import annotations

import os
import signal
import socket
import sys
from pathlib import Path
from typing import Any

from ..config import LocalConfig
from .metrics import named_process_trees, proc_cpu_seconds, proc_private_gib, process_table
from ..util import now_ts

# Environment variables naming the CLI session a process was started from, most specific first.
SESSION_ENV = ("CLAUDE_CODE_SESSION_ID", "ANTIGRAVITY_CONVERSATION_ID", "CODEX_SESSION_ID", "CODEX_THREAD_ID", "DASTEAM_SESSION_ID")
SIGKILL_AFTER_S = 5.0
CPU_ACTIVE_S = 0.5  # CPU seconds between two checks that count as activity


def process_session_ids(pid: int) -> list[str]:
    """The CLI session ids in a process's environment (Linux only: other systems do not let us
    read another process's environment)."""
    if sys.platform != "linux":
        return []
    try:
        raw = Path(f"/proc/{pid}/environ").read_bytes().decode("utf-8", "replace")
    except OSError:
        return []
    env = dict(kv.split("=", 1) for kv in raw.split("\0") if "=" in kv)
    return [env[v].strip() for v in SESSION_ENV if env.get(v, "").strip()]


class LocalServerGuard:
    """Guard the local servers of one listener (`session_id`) or, with `orphans=True`, those whose
    session has no live listener."""

    def __init__(
        self,
        store: Any,
        local: LocalConfig,
        *,
        session_id: str | None = None,
        orphans: bool = False,
        sender: str = "dasteam.guard",
    ) -> None:
        self.store = store
        self.local = local
        self.session_id = session_id
        self.orphans = orphans
        self.sender = sender
        self.host = socket.gethostname()
        self.report_name = f"local:{self.host}:{'orphans' if orphans else session_id}"
        self.state: dict[str, list[float]] | None = None  # root pid -> [cpu, active_at, stopping_at]
        self.fresh_s = 120.0

    @property
    def enabled(self) -> bool:
        return bool(self.local.servers) and (self.orphans or bool(self.session_id))

    def _owner(self, pid: int, mine: dict[str, Any] | None) -> tuple[bool, dict[str, Any] | None]:
        """(is this guard's server, its owning session)."""
        sess = None
        for sid in process_session_ids(pid):
            sess = self.store.get_session(session_id=sid)
            if sess:
                break
        if self.orphans:
            if sess and sess.get("state") == "active" and self.store.active_listeners(session_id=sess["session_id"]):
                return False, sess
            return True, sess
        if not sess or not mine:
            return False, sess
        own = sess["session_id"] == mine["session_id"] or sess.get("parent_agent") == mine["agent"]
        return own, sess

    def check(
        self, *, now: float | None = None, table: list[tuple[int, int, int, str]] | None = None,
        exclude_pgids: set[int] | None = None,
    ) -> dict[str, float]:
        """One round: measure, stop what must stop, report. Returns memory by process name."""
        if not self.enabled:
            return {}
        now = now_ts() if now is None else now
        if self.state is None:  # resume timers from this guard's last report (a re-armed listener)
            prev = next((d for d in self.store.current_services(prefix=self.report_name) if d.get("name") == self.report_name), None)
            self.state = {str(k): list(v) for k, v in ((prev or {}).get("roots") or {}).items()}
        rows = process_table() if table is None else table
        trees = named_process_trees(set(self.local.servers), exclude_pgids=exclude_pgids, table=rows)
        name_of = {pid: comm for pid, _, _, comm in rows}
        mine = self.store.get_session(session_id=self.session_id) if self.session_id else None
        mem_by_name: dict[str, float] = {}
        seen: set[str] = set()
        for root, pids in trees.items():
            own, owner = self._owner(root, mine)
            if not own:
                continue
            key = str(root)
            seen.add(key)
            cpu = sum(proc_cpu_seconds(p) for p in pids)
            prev_cpu, active_at, stopping_at = self.state.get(key, [cpu, now, 0.0])
            if stopping_at:
                if now - stopping_at >= SIGKILL_AFTER_S:
                    _signal_all(pids, signal.SIGKILL)
                continue
            mem = sum(proc_private_gib(p) for p in pids)
            name = name_of.get(root, "?")
            mem_by_name[name] = mem_by_name.get(name, 0.0) + mem
            if cpu - prev_cpu > CPU_ACTIVE_S:
                active_at = now
            reason = None
            if self.local.cap_gib > 0 and mem > self.local.cap_gib:
                reason = f"its memory grew to {mem:.1f}G, over the {self.local.cap_gib:g}G cap"
            elif self.local.idle_s > 0 and now - active_at >= self.local.idle_s:
                reason = f"it used no CPU for {int((now - active_at) // 60)}m while holding {mem:.1f}G"
            if reason:
                _signal_all(pids, signal.SIGTERM)
                self._tell(root, name, owner, reason, idle="no CPU" in reason)
                stopping_at = now
            self.state[key] = [cpu, active_at, stopping_at]
        self.state = {k: v for k, v in self.state.items() if k in seen}
        mem_out = {k: round(v, 3) for k, v in mem_by_name.items()}
        self.store.report_service(
            name=self.report_name,
            data={"host": self.host, "session_id": self.session_id, "local_mem_gib": mem_out, "roots": self.state},
            fresh_s=self.fresh_s,
        )
        return mem_out

    def _tell(self, root: int, name: str, owner: dict[str, Any] | None, reason: str, *, idle: bool) -> None:
        who = f" of {owner['agent_disp']}" if owner else ""
        detail = f"stopped local server {name} (pid {root} on {self.host}){who}: {reason}"
        topic = (owner.get("topics") or [None])[0] if owner else None
        self.store.create_alert(
            kind="local_server_stopped",
            dedup_key=f"local_stopped:{self.host}:{root}",
            detail=detail,
            agent=owner["agent"] if owner else None,
            topic=topic,
        )
        if owner and topic:
            try:
                to = self.store.route_recipients(topic=topic, agents=[owner["agent_disp"]])["to"]
                if not to:
                    return
                self.store.send_message(
                    topic=topic,
                    sender=self.sender,
                    to=to,
                    kind="alert",
                    priority="fyi" if idle else "normal",
                    subject=detail[:160],
                    body=detail + ". Start it again when you need it, and stop it yourself when idle.",
                )
            except Exception as e:
                print(f"dasteam: could not tell {owner['agent_disp']} that {name} was stopped: {e}", file=sys.stderr, flush=True)


def _signal_all(pids: set[int], sig: int) -> None:
    for p in pids:
        try:
            os.kill(p, sig)
        except OSError:
            pass
