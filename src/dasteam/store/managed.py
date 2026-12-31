# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Managed teams (docs/managed.md). A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
from typing import Any

from ..offers import load_offers, normalize_offers, offers_by, offers_json
from ..util import (
    Conflict,
    NotFound,
    now_ts,
    UsageError,
    VALID_ROLES,
    normalize_role,
    validate_agent,
    validate_topic,
)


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
        d["offers"] = load_offers(d.get("offers"))
        d["offers_updated_at"] = d.get("offers_updated_at")
        d["offers_by"] = offers_by(d.get("offers_history"))
        d["offers_history"] = json.loads(d.get("offers_history") or "[]")
        return d

    @staticmethod
    def _managed_team_topic(conn: Any, host: str, topic: str | None) -> str:
        """The topic of the managed team a command on `host` addresses: `topic`, which must be managed
        there, or the host's only one. Refused when the host has several and none is named."""
        if topic is not None:
            slug = validate_topic(topic)[0]
            if conn.execute("SELECT 1 FROM managed_teams WHERE host = ? AND topic = ?", (host, slug)).fetchone() is None:
                raise NotFound(f"{slug} is not a managed team on {host}")
            return slug
        topics = [r["topic"] for r in conn.execute(
            "SELECT topic FROM managed_teams WHERE host = ? ORDER BY created_at, topic", (host,)).fetchall()]
        if not topics:
            raise NotFound(f"{host} has no managed team")
        if len(topics) > 1:
            raise Conflict(f"{host} has several managed teams ({', '.join(topics)}): name one")
        return str(topics[0])

    @staticmethod
    def _managed_socket_free(conn: Any, host: str, socket: str, topic: str) -> None:
        """Refuse a tmux socket of `host` that another team's server has: ending one would end both."""
        other = conn.execute("SELECT topic FROM managed_teams WHERE host = ? AND socket = ? AND topic != ?",
                             (host, socket, topic)).fetchone()
        if other is not None:
            raise Conflict(f"the tmux socket {socket} on {host} is that of managed team {other['topic']}")

    def create_managed_team(
        self, *, host: str, topic: str, socket: str, bridge_token: str, prompt_template: str | None = None,
        resume_template: str | None = None, reset_template: str | None = None,
    ) -> dict[str, Any]:
        """Bind `topic` to `host` as a managed team, its tmux server on `socket`. Refused when the topic
        is managed already (its host is named), another team of the host has the socket, or the topic
        does not exist."""
        host = (host or "").strip()
        if not host:
            raise UsageError("a managed team needs a host")
        slug, _ = validate_topic(topic)
        ts = now_ts()
        with self._tx(write=True) as conn:
            if conn.execute("SELECT 1 FROM topics WHERE name = ?", (slug,)).fetchone() is None:
                raise NotFound(f"no topic {slug!r}; create it first (`msg topic create {slug}`)")
            there = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone()
            if there is not None:
                raise Conflict(f"{slug} is already managed on {there['host']}")
            self._managed_socket_free(conn, host, socket, slug)
            conn.execute(
                "INSERT INTO managed_teams(host, topic, socket, prompt_template, resume_template, reset_template, "
                "bridge_token, created_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (host, slug, socket, prompt_template, resume_template, reset_template, bridge_token, ts),
            )
            return dict(conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone())

    def managed_team(self, *, host: str | None = None, topic: str | None = None) -> dict[str, Any] | None:
        """The managed team of `topic`, or the first one made on `host` (a host can have several:
        `list_managed_teams`); None when there is none."""
        if (host is None) == (topic is None):
            raise UsageError("name a host or a topic")
        with self._tx(write=False) as conn:
            if host is not None:
                row = conn.execute("SELECT * FROM managed_teams WHERE host = ? ORDER BY created_at, topic LIMIT 1",
                                   (host,)).fetchone()
            else:
                row = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (validate_topic(topic or "")[0],)).fetchone()
            return self._managed_team_dict(row)

    def list_managed_teams(self) -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            return [dict(r) for r in conn.execute(
                "SELECT * FROM managed_teams ORDER BY host, created_at, topic").fetchall()]

    def update_managed_team(
        self, *, host: str, topic: str | None = None, prompt_template: str | None = None,
        resume_template: str | None = None, reset_template: str | None = None, bridge_url: str | None = None,
        socket: str | None = None,
    ) -> dict[str, Any]:
        """Replace a team's first-prompt, resume or reset template, and/or record where its bridge
        listens or its tmux server's socket. `topic`: which team of `host`, needed where it has several."""
        with self._tx(write=True) as conn:
            slug = self._managed_team_topic(conn, host, topic)
            if socket is not None:
                self._managed_socket_free(conn, host, socket, slug)
            for column, value in (("prompt_template", prompt_template), ("resume_template", resume_template),
                                  ("reset_template", reset_template), ("socket", socket)):
                if value is not None:
                    conn.execute(f"UPDATE managed_teams SET {column} = ? WHERE topic = ?", (value, slug))
            if bridge_url is not None:
                conn.execute("UPDATE managed_teams SET bridge_url = ? WHERE topic = ?", (bridge_url or None, slug))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone())

    def rehost_managed_team(self, *, old: str, host: str, topic: str | None = None) -> dict[str, Any]:
        """Move a managed team keyed by host `old` (`topic`, needed where it has several) to `host` (an
        operator's step when a host's key changes, `dasteam managed rehost`); its members and tmux
        server are unchanged. Refused when a team of `host` has the same tmux socket."""
        with self._tx(write=True) as conn:
            slug = self._managed_team_topic(conn, old, topic)
            row = conn.execute("SELECT socket FROM managed_teams WHERE topic = ?", (slug,)).fetchone()
            self._managed_socket_free(conn, host, row["socket"], slug)
            conn.execute("UPDATE managed_teams SET host = ?, bridge_url = NULL WHERE topic = ?", (host, slug))
            return dict(conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone())

    def delete_managed_team(self, *, host: str, topic: str | None = None) -> dict[str, Any]:
        """Unbind a managed team of `host` (`topic`, needed where it has several) and unregister its
        members; the topic stays."""
        with self._tx(write=True) as conn:
            slug = self._managed_team_topic(conn, host, topic)
            row = conn.execute("SELECT * FROM managed_teams WHERE topic = ?", (slug,)).fetchone()
            n = conn.execute("DELETE FROM managed_members WHERE topic = ?", (slug,)).rowcount
            conn.execute("DELETE FROM managed_teams WHERE topic = ?", (slug,))
            return {**dict(row), "members_removed": n}

    def add_managed_member(
        self, *, topic: str, name: str, cli: str, role: str, cwd: str, model: str | None = None,
        args: list[str] | None = None, prompt: str | None = None, proxy: str | None = None, unused: bool = False,
        host: str | None = None, start_token: str | None = None, offers: dict[str, int] | None = None,
        offers_by: str | None = None,
    ) -> dict[str, Any]:
        """Register a root member of a managed team. Its name is a session name, so it is a root
        member's (no `.`), unique in the team without case. `proxy`: the LLM gateway its CLI's
        launcher takes (`managed.team` checks it, as its CLI). `host`: its configured SSH host,
        None when it runs on the team's host; `start_token`: the credential of this first pane start;
        `offers`: optional sub-agent model->count map (None = not recorded); `offers_by`: who set it,
        None for whoever adds the member.
        With `unused` (a name a model proposed for a blank add) the name must also be no member's of
        any team and no session's, retired ones included: checked and registered in one transaction,
        so concurrent adds get distinct names; Conflict when it is taken."""
        slug, _ = validate_topic(topic)
        _, disp = validate_agent(name)
        if "." in disp:
            raise UsageError(f"{disp} is a sub-agent: sub-agents live in their parent's session and get none")
        role = normalize_role(role)
        if role not in VALID_ROLES:
            raise UsageError(f"invalid role {role!r} (expected {'|'.join(VALID_ROLES)})")
        if not isinstance(args, (list, type(None))) or not all(isinstance(a, str) for a in args or []):
            raise UsageError("args is a list of strings")
        norm_offers = normalize_offers(offers)
        ts = now_ts()
        offers_str = offers_json(norm_offers)
        offers_ts = ts if norm_offers is not None else None
        offers_hist = json.dumps([{"offers": norm_offers, "at": ts, "by": offers_by}]) if norm_offers is not None else "[]"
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
                "start_token, offers, offers_updated_at, offers_history, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (slug, disp, cli, role, cwd, model, json.dumps(list(args or [])), prompt, proxy, host,
                 start_token, offers_str, offers_ts, offers_hist, ts),
            )
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, disp)).fetchone())

    def set_managed_member_offers(
        self, *, topic: str, name: str, offers: dict[str, int] | None, by: str | None = None,
    ) -> dict[str, Any]:
        """Set or replace a managed member's sub-agent `offers`, recording history and timestamp."""
        norm_offers = normalize_offers(offers)
        ts = now_ts()
        with self._tx(write=True) as conn:
            slug, _ = validate_topic(topic)
            row = conn.execute("SELECT name, offers_history FROM managed_members WHERE topic = ? AND name = ?",
                               (slug, (name or "").strip())).fetchone()
            if row is None:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            history = json.loads(row["offers_history"] or "[]")
            history.append({"offers": norm_offers, "at": ts, "by": by})
            conn.execute(
                "UPDATE managed_members SET offers = ?, offers_updated_at = ?, offers_history = ? "
                "WHERE topic = ? AND name = ?",
                (offers_json(norm_offers), ts, json.dumps(history), slug, row["name"]),
            )
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, row["name"])).fetchone())

    def member_offers(self, *, agent: str, topic: str | None = None) -> dict[str, Any] | None:
        """Return `{topic, name, offers, offers_updated_at, offers_by}` for managed member `agent`, or None.
        `offers_by`: who last set them, None for whoever added the member."""
        name = (agent or "").strip()
        if not name or "." in name:
            return None
        with self._tx(write=False) as conn:
            if topic is not None:
                slug = validate_topic(topic)[0]
                row = conn.execute(
                    "SELECT topic, name, offers, offers_updated_at, offers_history FROM managed_members "
                    "WHERE topic = ? AND name = ?",
                    (slug, name),
                ).fetchone()
            else:
                row = conn.execute(
                    "SELECT topic, name, offers, offers_updated_at, offers_history FROM managed_members "
                    "WHERE name = ? ORDER BY COALESCE(offers_updated_at, created_at) DESC LIMIT 1",
                    (name,),
                ).fetchone()
        if row is None:
            return None
        return {
            "topic": row["topic"],
            "name": row["name"],
            "offers": load_offers(row["offers"]),
            "offers_updated_at": row["offers_updated_at"],
            "offers_by": offers_by(row["offers_history"]),
        }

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

    def set_managed_member_host(self, *, topic: str, name: str, host: str | None) -> dict[str, Any]:
        """Set the execution host of a managed member (None: the team's host; `managed.team` checks it)
        and return its registration."""
        with self._tx(write=True) as conn:
            slug, _ = validate_topic(topic)
            if conn.execute("UPDATE managed_members SET host = ? WHERE topic = ? AND name = ?",
                            (host, slug, name)).rowcount != 1:
                raise NotFound(f"{name} is not a member of managed team {slug}")
            return self._managed_member_dict(conn.execute(
                "SELECT * FROM managed_members WHERE topic = ? AND name = ?", (slug, name)).fetchone())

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
