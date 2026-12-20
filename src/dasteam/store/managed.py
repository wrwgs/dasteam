"""Managed teams (docs/managed.md). A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
from typing import Any

from ..util import Conflict, NotFound, now_ts, UsageError, VALID_ROLES, validate_agent, validate_topic


class ManagedMixin:
    # ------------------------------------------------------------------
    # Managed teams (docs/managed.md): written only by `dasteam managed` and its bridge
    # ------------------------------------------------------------------

    @staticmethod
    def _managed_team_dict(row: Any) -> dict[str, Any] | None:
        return dict(row) if row is not None else None

    @staticmethod
    def _managed_member_dict(row: Any) -> dict[str, Any]:
        d = dict(row)
        d["args"] = json.loads(d.get("args") or "[]")
        return d

    def create_managed_team(
        self, *, host: str, topic: str, socket: str, bridge_token: str, prompt_template: str | None = None,
        resume_template: str | None = None, reset_template: str | None = None,
    ) -> dict[str, Any]:
        """Bind `topic` to `host` as its managed team. Refused when the host has a managed team or
        the topic is managed on another host (each named), or the topic does not exist."""
        host = (host or "").strip()
        if not host:
            raise UsageError("a managed team needs a host")
        slug, _ = validate_topic(topic)
        ts = now_ts()
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone() is None:
                raise NotFound(f"no topic {slug!r}; create it first (`msg topic create {slug}`)")
            here = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if here is not None:
                raise Conflict(f"{host} already has a managed team: {here['topic']} (one per host)")
            there = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone()
            if there is not None:
                raise Conflict(f"{slug} is already managed on {there['host']}")
            conn.execute(
                "INSERT INTO managed_teams(host, topic, socket, prompt_template, resume_template, reset_template, "
                "bridge_token, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (host, slug, socket, prompt_template, resume_template, reset_template, bridge_token, ts),
            )
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def managed_team(self, *, host: str | None = None, topic: str | None = None) -> dict[str, Any] | None:
        """The managed team on `host`, or of `topic`; None when there is none."""
        if (host is None) == (topic is None):
            raise UsageError("name a host or a topic")
        with self._tx(write=False) as conn:
            if host is not None:
                row = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            else:
                row = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (validate_topic(topic or "")[0],)).fetchone()
            return self._managed_team_dict(row)

    def list_managed_teams(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return [dict(r) for r in conn.execute("SELECT * FROM managed_teams ORDER BY host").fetchall()]

    def update_managed_team(
        self, *, host: str, prompt_template: str | None = None, resume_template: str | None = None,
        reset_template: str | None = None, bridge_url: str | None = None,
    ) -> dict[str, Any]:
        """Replace the team's first-prompt, resume or reset template and/or record where its bridge
        listens."""
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE host = ?", (host,)).fetchone() is None:
                raise NotFound(f"{host} has no managed team")
            if prompt_template is not None:
                conn.execute("UPDATE managed_teams SET prompt_template = ? WHERE host = ?", (prompt_template, host))
            if resume_template is not None:
                conn.execute("UPDATE managed_teams SET resume_template = ? WHERE host = ?", (resume_template, host))
            if reset_template is not None:
                conn.execute("UPDATE managed_teams SET reset_template = ? WHERE host = ?", (reset_template, host))
            if bridge_url is not None:
                conn.execute("UPDATE managed_teams SET bridge_url = ? WHERE host = ?", (bridge_url or None, host))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def rehost_managed_team(self, *, old: str, host: str) -> dict[str, Any]:
        """Move the managed team keyed by host `old` to `host` (an operator's step when a host's key
        changes, `dasteam managed rehost`); its members and tmux server are unchanged. Refused when
        `host` has a team."""
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE host = ?", (old,)).fetchone() is None:
                raise NotFound(f"{old} has no managed team")
            here = conn.execute("SELECT topic FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if here is not None:
                raise Conflict(f"{host} already has a managed team: {here['topic']} (one per host)")
            conn.execute("UPDATE managed_teams SET host = ?, bridge_url = NULL WHERE host = ?", (host, old))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone())

    def delete_managed_team(self, *, host: str) -> dict[str, Any]:
        """Unbind the host's managed team and unregister its members; the topic stays."""
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT * FROM managed_teams WHERE host = ?", (host,)).fetchone()
            if row is None:
                raise NotFound(f"{host} has no managed team")
            n = conn.execute("DELETE FROM managed_members WHERE topic = ?", (row["topic"],)).rowcount
            conn.execute("DELETE FROM managed_teams WHERE host = ?", (host,))
            return {**dict(row), "members_removed": n}

    def add_managed_member(
        self, *, topic: str, name: str, cli: str, role: str, cwd: str, model: str | None = None,
        args: list[str] | None = None, prompt: str | None = None, proxy: str | None = None, unused: bool = False,
        host: str | None = None, start_token: str | None = None,
    ) -> dict[str, Any]:
        """Register a root member of a managed team. Its name is a session name, so it is a root
        member's (no `.`), unique in the team without case. `proxy`: the LLM gateway its CLI's
        launcher takes (`managed.team` checks it, as its CLI). `host`: its configured SSH host,
        None when it runs on the team's host; `start_token`: the credential of this first pane start.
        With `unused` (a name a model proposed for a blank add) the name must also be no member's of
        any team and no session's, retired ones included: checked and registered in one transaction,
        so concurrent adds get distinct names; Conflict when it is taken."""
        slug, _ = validate_topic(topic)
        _, disp = validate_agent(name)
        if "." in disp:
            raise UsageError(f"{disp} is a sub-agent: sub-agents live in their parent's session and get none")
        if role not in VALID_ROLES:
            raise UsageError(f"invalid role {role!r} (expected {'|'.join(VALID_ROLES)})")
        if not isinstance(args, (list, type(None))) or not all(isinstance(a, str) for a in args or []):
            raise UsageError("args is a list of strings")
        ts = now_ts()
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM managed_teams WHERE topic = ?", (slug,)).fetchone() is None:
                raise NotFound(f"{slug} is not a managed team")
            old = conn.execute("SELECT name FROM managed_members WHERE topic = ? AND name = ?", (slug, disp)).fetchone()
            if old is not None:
                raise Conflict(f"{old['name']} is already a member of managed team {slug}")
            if unused:
                taken = conn.execute("SELECT name FROM managed_members WHERE name = ?", (disp,)).fetchone() or \
                    conn.execute("SELECT agent_disp AS name FROM sessions WHERE agent = ? LIMIT 1",
                                  (disp.lower(),)).fetchone()
                if taken is not None:
                    raise Conflict(f"{taken['name']} is taken: a member or a session has that name")
            conn.execute(
                "INSERT INTO managed_members(topic, name, cli, role, cwd, model, args, prompt, proxy, host, "
                "start_token, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (slug, disp, cli, role, cwd, model, json.dumps(list(args or [])), prompt, proxy, host, start_token, ts),
            )
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, disp)).fetchone())

    def update_managed_member_start_token(self, *, topic: str, name: str, start_token: str) -> dict[str, Any]:
        """Replace a managed member's pane-start credential and return its registration."""
        with self._tx(write=True) as conn:
            slug, _ = validate_topic(topic)
            row = conn.execute("SELECT name FROM managed_members WHERE topic = ? AND name = ?",
                               (slug, name)).fetchone()
            if row is None:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            conn.execute("UPDATE managed_members SET start_token = ? WHERE topic = ? AND name = ?",
                         (start_token, slug, row["name"]))
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, row["name"])).fetchone())

    def managed_member(self, *, topic: str, name: str) -> dict[str, Any] | None:
        """The member `name` (any case) of managed team `topic`; None when it has none."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM managed_members WHERE topic = ? AND name = ?",
                               (validate_topic(topic)[0], (name or "").strip())).fetchone()
            return self._managed_member_dict(row) if row is not None else None

    def list_managed_members(self, *, topic: str) -> list[dict[str, Any]]:
        """The members of managed team `topic`, in the order they were added (the roster order)."""
        with self._tx(write=False) as conn:
            rows = conn.execute("SELECT * FROM managed_members WHERE topic = ? ORDER BY created_at, name",
                                (validate_topic(topic)[0],)).fetchall()
            return [self._managed_member_dict(r) for r in rows]

    def team_member_names(self, *, topic: str) -> list[str]:
        """The names of team `topic`'s members, without case duplicates, in order of first
        appearance: its managed members and every root member that had a session in it, retired
        included. A blank add takes its name's theme from them."""
        slug = validate_topic(topic)[0]
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT name, created_at AS t FROM managed_members WHERE topic = ? "
                "UNION ALL SELECT s.agent_disp AS name, COALESCE(s.joined_at, s.last_turn_at) AS t "
                "FROM sessions s, json_each(s.topics_json) j "
                "WHERE j.value = ? AND s.parent_agent IS NULL AND instr(s.agent, '.') = 0 "
                "ORDER BY t, name", (slug, slug)).fetchall()
        seen: dict[str, str] = {}
        for r in rows:
            seen.setdefault(str(r["name"]).lower(), str(r["name"]))
        return list(seen.values())

    def remove_managed_member(self, *, topic: str, name: str) -> dict[str, Any]:
        with self._tx(write=True) as conn:
            slug = validate_topic(topic)[0]
            row = conn.execute("SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, name)).fetchone()
            if row is None:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            conn.execute("DELETE FROM managed_members WHERE topic = ? AND name = ?", (slug, name))
            return self._managed_member_dict(row)
