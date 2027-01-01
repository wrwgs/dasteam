# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The queue's tables: jobs, shards, history, meta, results. A mixin of `LocalStore` (`store/db.py`), which owns the connection (`_tx`)."""

from __future__ import annotations

import json
import operator
import os
import re
import shutil
import sqlite3
from pathlib import Path
from typing import Any

from ..queue import capabilities, source
from ..queue.bell import dispatcher_bell, ring
from ..queue.eventlog import QueueEventLog
from ..queue.manifest import KeptManifest, pin_refused_team, unknown_capabilities
from ..queue.mem_spread import KILL_HOST, KILL_OWN
from ..queue.scheduler import PRIO_RANK, effective_prio
from ..util import (
    atomic_write_bytes,
    Conflict,
    flatten_one_line,
    NotFound,
    now_ts,
    sha256_bytes,
    sha256_file,
    STAFFING_ROLES,
    StoreBusy,
    UsageError,
    VALID_QUEUE_PRIOS,
    validate_agent,
    validate_topic,
)
from .common import SHARD_HISTORY_WINDOW_S, _job_id_candidates, _job_id_stamp

# The runs a command's or family's typical wall time is taken from (`scheduler.typical_wall_s`).
DIGEST_RUNS = 20
# The active jobs' manifests a store keeps parsed (`_manifest`): as many as a
# dispatcher's tick works on (`dispatcher.TICK_JOBS`).
MANIFESTS_KEPT = 200


# The ended jobs that have attempt files, for `sweep_attempt_files`. A job's row holds its whole
# manifest, so the jobs with files come first (`CROSS JOIN` keeps SQLite to that order) and no other
# job's row is read.
ENDED_JOBS_WITH_FILES_SQL = (
    "SELECT j.id FROM (SELECT DISTINCT job_id FROM attempt_files) f CROSS JOIN jobs j ON j.id = f.job_id "
    "WHERE j.state IN ('done', 'failed', 'cancelled') AND j.ended_at < ?")


class QueueMixin:
    # ------------------------------------------------------------------
    # Queue Tables
    # ------------------------------------------------------------------

    def _queue_event(self, queue_name: str, ev: str, t: float, **fields: Any) -> None:
        """Log an event of the store's own in queue `queue_name`'s event log (`queue.eventlog`), whose
        rotation is the dispatcher's."""
        QueueEventLog(self.config.logs_dir, queue_name, rotates=False).event(ev, t, **fields)

    def queue_pin_teams(self, *, queue_name: str) -> list[str]:
        """The coordinator's policy for preflight validation of a pinned job."""
        self.reload_config()
        return list(self.config.queue_config(queue_name).pin_teams)

    def submit_job(
        self,
        *,
        queue_name: str,
        who: str,
        team: str,
        prio: str,
        manifest: dict[str, Any],
        label: str | None = None,
        job_id: str | None = None,
        submitted: dict[str, Any] | None = None,
        notify_to: str | None = None,
        notify_topic: str | None = None,
        notify_on: str = "terminal",
        approval: str | None = None,
        approved_by: str | None = None,
        busy_admission: str | None = None,
    ) -> dict[str, Any]:
        """Queue a job. `submitted` is the manifest as submitted, before validation (`jobs.submitted`,
        kept for audit; `get_job` does not return it). `approval` is `pending` while its exclusive shards or its `high` class
        await an architect (`approve_job`), `approved` once granted, None when nothing needs approval.
        `busy_admission` is `admitted` for a job admitted while the queue was busy only because it
        asks for high: it starts nothing until approved.

        The store assigns the job id (`_job_id_candidates`) in the transaction of the insert: the
        first candidate no stored job has, so two jobs submitted in the same second never share one.
        An explicit `job_id` (tests) is taken as given and refused when a stored job has it. The
        label defaults to the id. Returns the stored job, its id included."""
        # A remote submitter may have validated against a different queue config.
        if manifest.get("pin") is not None and team not in self.queue_pin_teams(queue_name=queue_name):
            raise UsageError(pin_refused_team(team))
        if approval not in (None, "pending", "approved"):
            raise UsageError(f"invalid approval {approval!r}")
        if busy_admission not in (None, "admitted") or (busy_admission and approval != "pending"):
            raise UsageError(f"invalid busy admission {busy_admission!r} (only for a job awaiting approval)")
        ts = now_ts()
        manifest_json = json.dumps(manifest)
        submitted_json = None if submitted is None else json.dumps(submitted, default=str)
        with self._tx(write=True) as conn:
            # Validation can predate a dispatcher restart. Serialize this check with
            # set_queue_meta so no withdrawal can commit between the read and insert.
            if any(sh.get("requires") for sh in manifest.get("shards", [])):
                row = conn.execute(
                    "SELECT value_json FROM queue_meta WHERE queue_name = ? AND key = ?",
                    (queue_name, capabilities.META_KEY),
                ).fetchone()
                # A store may accept jobs before its first publication. Once published,
                # even an empty probes map is authoritative, regardless of online workers.
                if row is not None:
                    published = json.loads(row["value_json"])
                    probes = published.get("probes") if isinstance(published, dict) else None
                    defined = probes if isinstance(probes, dict) else {}
                    for sh in manifest["shards"]:
                        unknown = sorted(n for n in sh.get("requires", []) if n not in defined)
                        if unknown:
                            raise UsageError(unknown_capabilities(sh["id"], unknown, defined))
            for candidate in ([job_id] if job_id is not None else _job_id_candidates(ts)):
                inserted = conn.execute(
                    """
                    INSERT INTO jobs(
                        id, queue_name, who, team, prio, label, state, manifest, submitted,
                        notify_to, notify_topic, notify_on, approval, approved_by, busy_admission, created_at
                    ) VALUES (?, ?, ?, ?, ?, ?, 'queued', ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    ON CONFLICT(id) DO NOTHING
                    """,
                    (
                        candidate,
                        queue_name,
                        who,
                        team,
                        prio,
                        flatten_one_line(label or candidate),
                        manifest_json,
                        submitted_json,
                        notify_to,
                        notify_topic,
                        notify_on,
                        approval,
                        approved_by,
                        busy_admission,
                        ts,
                    ),
                ).rowcount
                if inserted:
                    job_id = candidate
                    break
            else:
                if job_id is not None:
                    raise UsageError(f"job id {job_id!r} is taken")
                raise StoreBusy(f"every job id of the second {_job_id_stamp(ts)} is taken: submit again")
            for sh in manifest.get("shards", []):
                st = "ready" if not sh.get("after") else "pending"
                conn.execute(
                    """
                    INSERT INTO shards(job_id, shard_id, state, ready_at)
                    VALUES (?, ?, ?, ?)
                    """,
                    (job_id, sh["id"], st, ts if st == "ready" else None),
                )
        shards = manifest.get("shards", [])
        self._queue_event(queue_name, "submitted", ts, job=job_id, who=who, team=team, prio=prio, shards=len(shards),
                          builds=sum(1 for sh in shards if sh.get("kind") == "build"), approval=approval,
                          submit=manifest.get("submit"))
        repositories = (manifest.get("source") or {}).get("repositories") or {}
        for name, r in sorted(repositories.items()):
            if r.get("pinned") is False:
                self._queue_event(queue_name, "unpinned", ts, job=job_id, who=who, team=team, repository=name,
                                  pin=r.get("pin"), commit=r.get("commit"), reason=r.get("unpinned_reason"))
        # The job is committed: ring the dispatcher's bell, as a worker does for a receipt, so its
        # rest ends now and not at its next tick. Every submit path (the CLI's own store, a store
        # server's) ends here. Where nobody listens, the next tick finds the job.
        ring(dispatcher_bell(self.config.home, queue_name))
        return self.get_job(job_id) or {}

    def approve_job(self, *, job_id: str, by: str, approve: bool = True, cancel: bool = True,
                    refuse_busy: bool = False) -> dict[str, Any]:
        """Decide a job awaiting approval: approved, its exclusive shards may run and a `high` job
        runs as high; denied (`approve=False`), it is cancelled, unless `cancel` is False (a `high`
        job without exclusive shards keeps running as `medium`). `refuse_busy` (a denial of a job
        admitted while the queue was busy, while it still is) cancels it as refused by a busy queue
        (`busy_admission = refused`). Returns the job; a job not awaiting approval is a usage error."""
        _, by_disp = validate_agent(by)
        if refuse_busy and approve:
            raise UsageError("refuse_busy: only for a denial")
        with self._tx(write=True) as conn:
            row = conn.execute("SELECT queue_name, who, approval, state, busy_admission FROM jobs WHERE id = ?",
                               (job_id,)).fetchone()
            if not row:
                raise UsageError(f"job {job_id!r} not found")
            if row["approval"] == "lapsed":
                raise UsageError(f"job {job_id} is not awaiting approval (lapsed: job {row['state']})")
            if row["approval"] != "pending" or row["state"] not in ("queued", "running"):
                raise UsageError(f"job {job_id} is not awaiting approval")
            if refuse_busy and row["busy_admission"] != "admitted":
                raise UsageError(f"job {job_id} was not admitted while the queue was busy")
            conn.execute(
                "UPDATE jobs SET approval = ?, approved_by = ?, cancel_requested = ?, busy_admission = ? WHERE id = ?",
                ("approved" if approve else "denied", by_disp, 0 if approve or not (cancel or refuse_busy) else 1,
                 "refused" if refuse_busy else row["busy_admission"], job_id),
            )
        self._queue_event(row["queue_name"], "approval", now_ts(), job=job_id, who=row["who"], by=by_disp,
                          state="approved" if approve else "refused" if refuse_busy else "denied")
        return self.get_job(job_id) or {}

    @staticmethod
    def _post_approval_lapsed(
        conn: sqlite3.Connection, *, job_id: str, final_state: str, request_msg_id: int, ts: float,
    ) -> int | None:
        """Append one passive (fyi) follow-up to `request_msg_id`'s thread and recipients inside
        the write transaction that transitioned `job_id`'s approval from `pending` to `lapsed`."""
        req = conn.execute(
            "SELECT id, topic, thread_id, sender, sender_disp FROM messages WHERE id = ?",
            (int(request_msg_id),),
        ).fetchone()
        if not req:
            return None
        recips = conn.execute(
            "SELECT recipient, recipient_disp FROM message_recipients WHERE message_id = ? AND delivery = 'to'",
            (int(request_msg_id),),
        ).fetchall()
        if not recips:
            return None
        seq = conn.execute(
            "SELECT COALESCE(MAX(seq), 0) + 1 FROM messages WHERE topic = ?", (req["topic"],)
        ).fetchone()[0]
        text = f"lapsed: job {job_id} ended ({final_state}); no action needed"
        subject = f"[queue] job {job_id} approval lapsed ({final_state})"
        cur = conn.execute(
            "INSERT INTO messages(topic, seq, sender, sender_disp, kind, priority, subject, body, reply_to, "
            "thread_id, task_id, job_id, broadcast, created_at, origin_topic) "
            "VALUES (?, ?, ?, ?, 'approval', 'fyi', ?, ?, ?, ?, NULL, ?, 0, ?, NULL)",
            (req["topic"], seq, req["sender"], req["sender_disp"], subject, text,
             int(req["id"]), int(req["thread_id"]), job_id, ts),
        )
        msg_id = int(cur.lastrowid)
        for r in recips:
            conn.execute(
                "INSERT INTO message_recipients(message_id, recipient, recipient_disp, delivery) VALUES (?, ?, ?, 'to')",
                (msg_id, r["recipient"], r["recipient_disp"]),
            )
        return msg_id

    def set_approval_message(self, *, job_id: str, message_id: int) -> dict[str, Any]:
        """Record the approval request message id with `job_id`'s approval state (`_request_approval`).
        If the job already ended while its approval was pending (before the message id was recorded),
        ensure `approval = 'lapsed'` and append the one passive follow-up now."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT state, approval, approval_msg_id FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if not row:
                raise UsageError(f"job {job_id!r} not found")
            if row["approval_msg_id"] is not None:
                return {"job_id": job_id, "approval_msg_id": int(row["approval_msg_id"]), "lapsed": False}
            if row["approval"] == "pending" and row["state"] in ("queued", "running"):
                conn.execute("UPDATE jobs SET approval_msg_id = ? WHERE id = ?", (int(message_id), job_id))
                return {"job_id": job_id, "approval_msg_id": int(message_id), "lapsed": False}
            if row["approval"] in ("pending", "lapsed") and row["state"] in ("done", "failed", "cancelled"):
                conn.execute(
                    "UPDATE jobs SET approval = 'lapsed', approval_msg_id = ? WHERE id = ?",
                    (int(message_id), job_id),
                )
                lapsed_msg_id = self._post_approval_lapsed(
                    conn, job_id=job_id, final_state=row["state"], request_msg_id=int(message_id), ts=ts,
                )
                return {
                    "job_id": job_id,
                    "approval_msg_id": int(message_id),
                    "lapsed": True,
                    "lapsed_msg_id": lapsed_msg_id,
                }
            return {"job_id": job_id, "approval_msg_id": None, "lapsed": False}

    def team_architects(self, *, topic: str) -> list[str]:
        """The architects of team `topic` who have not left or retired (display names)."""
        return [r["agent"] for r in self.who(topic=topic, include_all=False)
                if r.get("role") == "architect" and not r.get("parent") and r["state"] not in ("done", "retired")]

    def queue_project(self, *, queue_name: str, project: str) -> str | None:
        """Create `project`'s bare repository under the queue's `git_root` on this host, the
        coordinator's, unless it exists (`source.ensure_bare`): a submitter only pushes into it.
        Returns why it could not, or None."""
        git_root = self.config.queue_config(queue_name).git_root
        if not git_root:
            return f"queue {queue_name} has no git_root"
        if not re.fullmatch(r"[0-9a-f]{16}", project):
            return f"{project!r} is no project name"
        try:
            source.ensure_bare(source.bare_path(git_root, project))
        except (source.GitError, OSError) as e:
            return str(e)
        return None

    def queue_has_commit(self, *, queue_name: str, project: str, commit: str) -> bool:
        """Whether `project`'s repository under the queue's `git_root` on this host, the
        coordinator's, holds `commit`: then submit need not push it (`source.snapshot`)."""
        git_root = self.config.queue_config(queue_name).git_root
        if not git_root or not re.fullmatch(r"[0-9a-f]{16}", project) or not re.fullmatch(r"[0-9a-f]{40,64}", commit):
            return False
        try:
            source.git("--git-dir", str(source.bare_path(git_root, project)), "cat-file", "-e", f"{commit}^{{commit}}")
        except (source.GitError, OSError):
            return False
        return True

    def queue_promote(self, *, queue_name: str, job_id: str, incoming: str, repository: str | None = None) -> str | None:
        """Name the commit of job `job_id`, pushed to `incoming`, as the job's (`source.promote`;
        `repository`: as that second repository's), on this host, the coordinator's. Returns why
        it could not, or None."""
        git_root = self.config.queue_config(queue_name).git_root
        job = self.get_job(job_id)
        src = (job or {}).get("manifest", {}).get("source")
        if repository is not None and isinstance(src, dict):
            src = (src.get("repositories") or {}).get(repository)
        if not git_root or not isinstance(src, dict):
            what = f"job {job_id}" if repository is None else f"repository {repository} of job {job_id}"
            return f"{what} has no commit on queue {queue_name}'s git server"
        if not incoming.startswith(source.INCOMING) and not (incoming == "" and src.get("clean")):
            return f"{incoming!r} is no incoming ref"
        snap = source.Snapshot(project=str(src["project"]), commit=str(src["commit"]), tree=str(src["tree"]),
                               root=str(src["root"]), incoming=incoming or None, clean=bool(src.get("clean")))
        try:
            source.promote(git_root, snap, job_id, repository)
        except (source.GitError, OSError) as e:
            return str(e)
        return None

    def _manifest(self, job_id: str, text: str, state: str) -> dict[str, Any]:
        """Job `job_id`'s manifest `text`, parsed. That of an active job is kept while its text
        stays the same (`queue prio` changes it): a dispatcher reads its active jobs twice a tick."""
        if state not in ("queued", "running"):
            self._manifests.pop(job_id, None)
            return json.loads(text)
        kept = self._manifests.get(job_id)
        if kept is not None and kept[0] == text:
            return kept[1]
        manifest = KeptManifest(json.loads(text))
        self._manifests[job_id] = (text, manifest)
        for old in list(self._manifests)[:-MANIFESTS_KEPT]:
            self._manifests.pop(old, None)
        return manifest

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT * FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row:
                return None
            d = dict(row)
            d.pop("submitted", None)  # for audit only
            d.pop("approval_msg_id", None)  # store-internal: links pending approval to its request mail
            d["manifest"] = self._manifest(job_id, d["manifest"], d["state"])
            d["tree_unusable"] = json.loads(d["tree_unusable"] or "[]")
            d["cancel_shards"] = json.loads(d.pop("cancel_shards_json", "[]"))
            d["cancel_requested"] = bool(d["cancel_requested"])
            d["archived"] = bool(d["archived"])
            shards = conn.execute(
                "SELECT * FROM shards WHERE job_id = ? ORDER BY rowid ASC", (job_id,)
            ).fetchall()
            d["shards"] = [dict(s) for s in shards]
            for s in d["shards"]:
                s["result"] = json.loads(s["result"]) if s.get("result") else None
                s["attempt_timeout"] = json.loads(s["attempt_timeout"]) if s.get("attempt_timeout") else None
            d["build_hosts"] = [dict(r) for r in conn.execute(
                "SELECT build_id, host, state, run, tree, started_at, ended_at, via, source, out_bytes FROM build_hosts "
                "WHERE job_id = ? ORDER BY build_id, host", (job_id,)).fetchall()]
            for r in d["build_hosts"]:
                r["source"] = json.loads(r["source"]) if r["source"] else None
            return d

    def active_queue_names(self) -> list[str]:
        """Queues that have queued or running jobs."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT DISTINCT queue_name FROM jobs WHERE state IN ('queued', 'running') ORDER BY queue_name"
            ).fetchall()
            return [r["queue_name"] for r in rows]

    def unfinished_work(self, agent: str, *, limit: int = 5) -> dict[str, Any]:
        """What `agent` (a session's agent key) is still waiting on: its queued or running jobs
        (`job_count`, and the newest `limit` ids in `jobs`) and its PR and run watches (`watches`).
        One read of the jobs' and watches' own columns, no manifest. A job or watch of the agent's
        own sub-agents counts, as it does for `list_jobs`."""
        key = agent.lower()
        # `_` and `%` in a name are text here, not wildcards: the prefix test is `substr`, not `LIKE`.
        sub = f"{key}."
        with self._tx(write=False) as conn:
            ids = [str(r["id"]) for r in conn.execute(
                "SELECT id FROM jobs WHERE state IN ('queued', 'running') "
                "AND (LOWER(who) = ? OR substr(LOWER(who), 1, ?) = ?) ORDER BY rowid DESC", (key, len(sub), sub))]
            watches = sum(int(conn.execute(
                f"SELECT COUNT(*) FROM {table} WHERE agent = ? OR substr(agent, 1, ?) = ?",
                (key, len(sub), sub)).fetchone()[0]) for table in ("pr_watches", "run_watches"))
        return {"job_count": len(ids), "jobs": ids[:int(limit)], "watches": watches}

    def list_jobs(
        self,
        *,
        queue_name: str | None = None,
        who: str | None = None,
        include_archived: bool = False,
        active_only: bool = False,
        limit: int = 100,
    ) -> list[dict[str, Any]]:
        """The newest `limit` jobs, newest first: by `rowid`, the order they were submitted in, since
        `created_at` lies behind the manifest and sorting by it reads every job's manifest."""
        clauses: list[str] = []
        params: list[Any] = []
        if queue_name:
            clauses.append("queue_name = ?")
            params.append(queue_name)
        if who:
            w = who.lower()
            clauses.append("(LOWER(who) = ? OR LOWER(who) LIKE ?)")
            params.extend([w, f"{w}.%"])
        if active_only:
            clauses.append("state IN ('queued', 'running')")
        elif not include_archived:
            clauses.append("archived = 0")
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        params.append(int(limit))
        with self._tx(write=False) as conn:
            jrows = conn.execute(
                f"SELECT id FROM jobs {where} ORDER BY rowid DESC LIMIT ?", params
            ).fetchall()
            out: list[dict[str, Any]] = []
            for jr in jrows:
                j = self.get_job(jr["id"])
                if j:
                    out.append(j)
            return out

    def tick_jobs(self, *, queue_name: str, limit: int) -> list[dict[str, Any]]:
        """The jobs a dispatcher's tick works on, newest first (by `rowid`, the order they were
        submitted in): every running job (one that has started a shard), however many; every job
        with a cancel the tick has yet to act on; and of all the queue's active jobs the first
        `limit` by the class they are scheduled in (`effective_prio`), then the oldest. The tick
        decides from them which units on the workers belong to no job, so no job with a unit may be
        missing. Costs one read of each active job's row, and the whole of these jobs only."""
        with self._tx(write=False) as conn:
            rows = [dict(r) for r in conn.execute(
                "SELECT rowid AS n, id, state, prio, approval, cancel_requested OR EXISTS ("
                "SELECT 1 FROM json_each(jobs.cancel_shards_json) c JOIN shards s ON s.job_id = jobs.id "
                "AND s.shard_id = c.value WHERE s.state IN ('pending', 'ready')) AS to_cancel "
                "FROM jobs WHERE queue_name = ? AND state IN ('queued', 'running') ORDER BY rowid DESC",
                (queue_name,)).fetchall()]
            first = sorted(rows, key=lambda r: (PRIO_RANK[effective_prio(r)], r["n"]))[:int(limit)]
            ids = {r["id"] for r in first} | {r["id"] for r in rows if r["state"] == "running" or r["to_cancel"]}
            return [j for r in rows if r["id"] in ids and (j := self.get_job(r["id"]))]

    def claim_result_apply(self, job_id: str, shard_id: str, *, owner: str,
                           take_over: str | None = None) -> dict[str, Any] | None:
        """Claim the apply of shard `shard_id`'s result for `owner` (its apply row, or a `queue
        apply` process), in one transaction: its `apply` becomes `{state: applying, owner}` unless
        another owner holds it (`applying`), or holds it as `take_over` (a `queue apply` process
        that is gone). Either may come first: `queue apply` can start while a result has no apply
        state, and the apply row claims it before it is added. Returns the result as now stored,
        or None when another owner holds it."""
        with self._tx(write=True) as conn:
            result = self._result_row(conn, job_id, shard_id)
            ap = result.get("apply") or {}
            if ap.get("state") == "applying" and ap.get("owner") not in (owner, take_over):
                return None
            result["apply"] = {"state": "applying", "owner": owner, "since": now_ts(),
                               "before": ap.get("state")}
            self._put_result(conn, job_id, shard_id, result)
            return result

    def record_result_apply(self, job_id: str, shard_id: str, apply: dict[str, Any], *,
                            owner: str) -> dict[str, Any] | None:
        """Record the outcome `apply` of an apply of shard `shard_id`'s result by `owner`, if it
        still holds the claim (`claim_result_apply`); only the result's `apply` part is written,
        in one transaction, so nothing else of the result is lost. Returns the result as now
        stored, or None when `owner` holds no claim (nothing written)."""
        with self._tx(write=True) as conn:
            result = self._result_row(conn, job_id, shard_id)
            ap = result.get("apply") or {}
            if ap.get("state") != "applying" or ap.get("owner") != owner:
                return None
            result["apply"] = apply
            self._put_result(conn, job_id, shard_id, result)
            return result

    @staticmethod
    def _result_row(conn: Any, job_id: str, shard_id: str) -> dict[str, Any]:
        row = conn.execute("SELECT result FROM shards WHERE job_id = ? AND shard_id = ?",
                           (job_id, shard_id)).fetchone()
        if not row or not row["result"]:
            raise UsageError(f"shard {shard_id!r} of job {job_id!r} has no result")
        return json.loads(row["result"])

    @staticmethod
    def _put_result(conn: Any, job_id: str, shard_id: str, result: dict[str, Any]) -> None:
        conn.execute("UPDATE shards SET result = ? WHERE job_id = ? AND shard_id = ?",
                     (json.dumps(result, sort_keys=True), job_id, shard_id))

    def authorize_queue_hold(self, *, by: str, action: str) -> str:
        """Authorize `hold` or `resume` as `by`, returning the actor's display name. Admission is
        queue-wide, so an active top-level manager or architect of any team may act; a developer or
        sub-agent may not."""
        if action not in ("hold", "resume"):
            raise UsageError(f"unknown queue hold action {action!r}")
        by_key, by_disp = validate_agent(by)
        roles = ",".join("?" for _ in STAFFING_ROLES)
        with self._tx(write=False) as conn:
            row = conn.execute(
                f"SELECT s.role FROM sessions s, json_each(s.topics_json) t "
                f"WHERE s.agent = ? AND s.state = 'active' AND s.parent_agent IS NULL AND s.role IN ({roles}) "
                "ORDER BY s.heartbeat_at DESC LIMIT 1",
                (by_key, *STAFFING_ROLES),
            ).fetchone()
        if not row:
            raise UsageError(f"queue {action} is for a manager or architect of any team: a hold stops every team's "
                             "work and needs the owner's approval; ask yours")
        return by_disp

    @staticmethod
    def _job_change_owners(row: sqlite3.Row) -> str:
        who = str(row["who"])
        parent = f", its parent ({who.split('.', 1)[0]})" if "." in who else ""
        return f"only the job's submitter ({who}){parent}, or a manager or architect of team {row['team']}"

    def request_cancel(self, job_id: str, shard_id: str | None = None, by: str | None = None) -> dict[str, Any]:
        """Request cancellation, optionally as `by`. A named actor must be the job's submitter, its
        parent (for a sub-agent), or a manager or architect of its team; the CLI always names one.
        Internal cancellation and the owner's authenticated dashboard retain their existing path
        without an actor."""
        by_key, by_disp = validate_agent(by) if by is not None else (None, None)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT queue_name, who, team, state, cancel_shards_json FROM jobs WHERE id = ?", (job_id,)
            ).fetchone()
            if not row:
                raise UsageError(f"job {job_id!r} not found")
            if by_key is not None and not self._may_change_job(conn, row, by_key):
                raise UsageError(f"{self._job_change_owners(row)}, cancels job {job_id}")
            if shard_id is None:
                conn.execute("UPDATE jobs SET cancel_requested = 1 WHERE id = ?", (job_id,))
            else:
                cur_list = json.loads(row["cancel_shards_json"] or "[]")
                if shard_id not in cur_list:
                    cur_list.append(shard_id)
                conn.execute(
                    "UPDATE jobs SET cancel_shards_json = ? WHERE id = ?",
                    (json.dumps(cur_list), job_id),
                )
        if by_disp is not None:
            self._queue_event(
                row["queue_name"], "cancel", ts, job=job_id, shard=shard_id, who=row["who"], by=by_disp, requested=True)
        return {"job_id": job_id, "shard_id": shard_id, "requested": True, "by": by_disp}

    def change_job_prio(self, *, job_id: str, prio: str, old: str, by: str, approval: str | None,
                        approved_by: str | None, reason: str | None = None, as_owner: bool = False) -> dict[str, Any]:
        """Move a queued or running job from class `old` to `prio` on behalf of `by`, with the
        approval the caller decided (`queue prio`: `_approval` when raising to high). `reason` is
        why it asks for high; any earlier high reason is dropped with the class. Only the job's
        submitter, its parent (for a sub-agent), or a manager or architect of its team, changes it;
        `as_owner` (the dashboard's job menu, behind its page token; never the CLI) changes any job.
        Raises NotFound for no such job and Conflict for a job that has ended or is no longer in
        `old` (changed meanwhile). The change is appended to the manifest's `prio_changes` (`t`,
        `by`, `old`, `new`, `approval`) for `queue show`, and logged as a `prio` event in the
        queue's event log. Returns the job."""
        if prio not in VALID_QUEUE_PRIOS:
            raise UsageError(f"invalid prio {prio!r} (expected one of {', '.join(VALID_QUEUE_PRIOS)})")
        if approval not in (None, "pending", "approved", "denied"):
            raise UsageError(f"invalid approval {approval!r}")
        by_key, by_disp = validate_agent(by)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT queue_name, who, team, prio, state, approval, approval_msg_id, manifest FROM jobs WHERE id = ?",
                (job_id,),
            ).fetchone()
            if not row:
                raise NotFound(f"job {job_id!r} not found")
            if row["state"] not in ("queued", "running"):
                raise Conflict(f"job {job_id} is {row['state']}: only a queued or running job changes class")
            if row["prio"] != old:
                raise Conflict(f"job {job_id} is {row['prio']} now, not {old}")
            if not as_owner and not self._may_change_job(conn, row, by_key):
                raise UsageError(f"{self._job_change_owners(row)}, changes the class of job {job_id}")
            manifest = json.loads(row["manifest"])
            reasons = dict(manifest.get("reasons") or {})
            reasons.pop("high", None)
            if reason:
                reasons["high"] = flatten_one_line(reason)
            if reasons:
                manifest["reasons"] = reasons
            else:
                manifest.pop("reasons", None)
            manifest.setdefault("prio_changes", []).append(
                {"t": round(ts, 3), "by": by_disp, "old": old, "new": prio, "approval": approval})
            approval_msg_id = None if prio == "high" or approval != row["approval"] else row["approval_msg_id"]
            conn.execute(
                "UPDATE jobs SET prio = ?, approval = ?, approved_by = ?, approval_msg_id = ?, manifest = ? WHERE id = ?",
                (prio, approval, approved_by, approval_msg_id, json.dumps(manifest), job_id),
            )
        self._queue_event(
            row["queue_name"], "prio", ts, job=job_id, who=row["who"], by=by_disp, old=old, new=prio, approval=approval)
        return self.get_job(job_id) or {}

    def remove_job_pin(self, *, job_id: str, by: str) -> dict[str, Any]:
        """Take the pin off a queued or running job on behalf of `by` (`queue unpin`; who may:
        `_may_change_job`): its shards not started are placed as any other from the next plan.
        Logged as a `pin_removed` event. Returns `removed` (False: no such job, it has ended, or
        it has no pin; nothing is changed) and the `host` it was pinned to."""
        by_key, by_disp = validate_agent(by)
        ts = now_ts()
        with self._tx(write=True) as conn:
            row = conn.execute(
                "SELECT queue_name, who, team, state, manifest FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if not row or row["state"] not in ("queued", "running"):
                return {"removed": False, "host": None}
            manifest = json.loads(row["manifest"])
            pin = manifest.pop("pin", None)
            if not pin:
                return {"removed": False, "host": None}
            if not self._may_change_job(conn, row, by_key):
                raise UsageError(f"{self._job_change_owners(row)}, unpins job {job_id}")
            conn.execute("UPDATE jobs SET manifest = ? WHERE id = ?", (json.dumps(manifest), job_id))
        self._queue_event(row["queue_name"], "pin_removed", ts, job=job_id, who=row["who"], by=by_disp,
                          host=pin["host"], reason=pin["reason"])
        return {"removed": True, "host": pin["host"]}

    def _may_change_job(self, conn: sqlite3.Connection, job: sqlite3.Row, by_key: str) -> bool:
        """Whether `by_key` may change the job: its submitter, its submitter's parent (for a
        sub-agent), or a manager or architect of its team."""
        who_key = validate_agent(job["who"])[0]
        if who_key == by_key or ("." in who_key and who_key.split(".", 1)[0] == by_key):
            return True
        try:
            team, _ = validate_topic(job["team"])
        except UsageError:
            return False
        joined = self._joined(conn, by_key, team)
        return bool(joined and joined["role"] in STAFFING_ROLES)

    def update_job_state(
        self,
        *,
        job_id: str,
        state: str | None = None,
        started_at: float | None = None,
        ended_at: float | None = None,
        archived: bool | None = None,
        shards: list[dict[str, Any]] | None = None,
        instances: list[dict[str, Any]] | None = None,
        build_hosts: list[dict[str, Any]] | None = None,
        tree_unusable: list[str] | None = None,
    ) -> None:
        """Update a job and its shards in one transaction. `instances`: instance rows to add before `shards` updates them
        (`shard_id` `B@H`, `instance_of` `B`; one that exists already is left to `shards`).
        `build_hosts`: rows of the `build_hosts` table to write (`build_id`, `host`, and `state`,
        `run`, `tree`, `started_at`, `ended_at`, `via`, `source`), or to delete (`state` None). `tree_unusable`: the
        workers whose copy of the job's workspace could not be used (the whole list)."""
        with self._tx(write=True) as conn:
            for inst in instances or []:
                conn.execute(
                    "INSERT OR IGNORE INTO shards(job_id, shard_id, state, instance_of) VALUES (?, ?, 'pending', ?)",
                    (job_id, str(inst["shard_id"]), str(inst["instance_of"])))
            for b in build_hosts or []:
                if b.get("state") is None:
                    conn.execute("DELETE FROM build_hosts WHERE job_id = ? AND build_id = ? AND host = ?",
                                 (job_id, b["build_id"], b["host"]))
                else:
                    conn.execute(
                        "INSERT OR REPLACE INTO build_hosts(job_id, build_id, host, state, run, tree, started_at, "
                        "ended_at, via, source, out_bytes) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                        (job_id, b["build_id"], b["host"], b["state"], b["run"], b.get("tree"),
                         b.get("started_at"), b.get("ended_at"), b.get("via"),
                         json.dumps(b["source"], sort_keys=True) if b.get("source") else None, b.get("out_bytes")))
            lapse_msg_id: int | None = None
            sets: list[str] = []
            params: list[Any] = []
            if tree_unusable is not None:
                sets.append("tree_unusable = ?")
                params.append(json.dumps(sorted(set(tree_unusable))))
            if state is not None:
                sets.append("state = ?")
                params.append(state)
                if state in ("done", "failed", "cancelled"):
                    jrow = conn.execute(
                        "SELECT approval, approval_msg_id FROM jobs WHERE id = ?", (job_id,)
                    ).fetchone()
                    if jrow and jrow["approval"] == "pending":
                        sets.append("approval = 'lapsed'")
                        if jrow["approval_msg_id"] is not None:
                            lapse_msg_id = int(jrow["approval_msg_id"])
            if started_at is not None:
                sets.append("started_at = COALESCE(started_at, ?)")
                params.append(started_at)
            if ended_at is not None:
                sets.append("ended_at = ?")
                params.append(ended_at)
            if archived is not None:
                sets.append("archived = ?")
                params.append(1 if archived else 0)
            if sets:
                params.append(job_id)
                conn.execute(f"UPDATE jobs SET {', '.join(sets)} WHERE id = ?", params)
            if lapse_msg_id is not None and state is not None:
                self._post_approval_lapsed(
                    conn, job_id=job_id, final_state=state, request_msg_id=lapse_msg_id, ts=now_ts(),
                )

            for sh in shards or []:
                sh_sets: list[str] = []
                sh_params: list[Any] = []
                for col in (
                    "state",
                    "attempts",
                    "exit_code",
                    "peak_gib",
                    "cpu_s",
                    "wall_s",
                    "started_at",
                    "ended_at",
                    "ready_at",
                    "blocked_why",
                    "attempt_token",
                    "attempt_pid",
                    "attempt_pgid",
                    "attempt_host",
                    "tree",
                    "archive_source",
                    "archive_bytes",
                    "result",
                    "attempt_timeout",
                ):
                    if col in sh:
                        sh_sets.append(f"{col} = ?")
                        val = sh[col]
                        sh_params.append(json.dumps(val, sort_keys=True)
                                         if col in ("result", "attempt_timeout") and val is not None else val)
                if sh_sets:
                    sh_params.extend([job_id, sh["shard_id"]])
                    conn.execute(
                        f"UPDATE shards SET {', '.join(sh_sets)} WHERE job_id = ? AND shard_id = ?",
                        sh_params,
                    )

    def record_shard_history(
        self,
        *,
        queue_name: str,
        key_exact: str,
        key_family: str,
        anon_gib: float,
        mean_cores: float,
        wall_s: float,
        exit_code: int,
        recorded_at: float | None = None,
        mean_gib: float | None = None,
        typ_gib: float | None = None,
        censored: bool = False,
        host_pressure: bool = False,
        key_workload: str | None = None,
        work_done: bool | None = None,
        memory_v1: dict[str, Any] | None = None,
        cpu_contended: bool | None = None,
        worker: str | None = None,
        build_inputs: str | None = None,
        outputs_there: bool | None = None,
    ) -> None:
        """One run of a shard: its peak (`anon_gib`; for a run ended by a memory path, `censored`,
        its size at the kill; `host_pressure`: the kill was for the pressure of its host, not at its
        own limit, which the column `censored` records as `KILL_HOST` rather than `KILL_OWN`), the
        typical peak admission planned it with (`typ_gib`; None when
        unknown), whether its machine's CPU was contended while it ran or its own CPU limit throttled
        it (`cpu_contended`; None when unknown), the machine it ran on (`worker`) and its other
        measurements. Of a build also what it was built from (`build_inputs`) and whether its machine had
        built that before, as its start found it (`outputs_there`; `queue/build_estimates.py`)."""
        ts = recorded_at if recorded_at is not None else now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO shard_history(
                    queue_name, key_exact, key_family, anon_gib, mean_cores, wall_s, exit_code, recorded_at,
                    mean_gib, typ_gib, censored, key_workload, work_done, private_peak_v1_gib, mapped_peak_v1_gib, private_source_v1,
                    cpu_contended, worker, build_inputs, outputs_there
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (queue_name, key_exact, key_family, float(anon_gib), float(mean_cores), float(wall_s), int(exit_code), ts,
                 None if mean_gib is None else float(mean_gib), None if typ_gib is None else float(typ_gib),
                 (KILL_HOST if host_pressure else KILL_OWN) if censored else 0, key_workload,
                 int(work_done) if type(work_done) is bool and exit_code == 0 and not censored else None,
                 (memory_v1 or {}).get("private_peak_gib"), (memory_v1 or {}).get("mapped_peak_gib"),
                 (memory_v1 or {}).get("source"), None if cpu_contended is None else int(cpu_contended),
                 worker, build_inputs, None if outputs_there is None else int(outputs_there)),
            )

    def load_shard_history(
        self, *, queue_name: str, window_s: float = SHARD_HISTORY_WINDOW_S
    ) -> list[dict[str, Any]]:
        """The runs of queue `queue_name` recorded in the last `window_s` seconds, in the order they
        were recorded (by `recorded_at`, then `id`)."""
        cutoff = now_ts() - window_s
        with self._tx(write=False) as conn:
            return self._history_window(conn, queue_name, cutoff)

    @staticmethod
    def _history_window(conn: sqlite3.Connection, queue_name: str, cutoff: float) -> list[dict[str, Any]]:
        """The runs of queue `queue_name` recorded at `cutoff` or later, by `recorded_at`, then `id`.
        Read by id from the first of them on, as they are stored: runs are recorded in the order of
        time but for a clock set back, so that is the window and little else. Asked for in one
        statement, SQLite reads them through an index by command or family, a page for almost each
        run at a random place, and sorts them. Work: the index entries of the queue's runs (for the
        first id), the rows from that id on, and a sort of rows in order but for the late ones."""
        first = conn.execute("SELECT MIN(id) FROM shard_history WHERE queue_name = ? AND recorded_at >= ?",
                             (queue_name, cutoff)).fetchone()[0]
        if first is None:
            return []
        # `+` keeps the planner off the indexes on `queue_name`.
        rows = [dict(r) for r in conn.execute(
            "SELECT * FROM shard_history WHERE id >= ? AND +queue_name = ? AND +recorded_at >= ? ORDER BY id ASC",
            (first, queue_name, cutoff))]
        rows.sort(key=operator.itemgetter("recorded_at"))  # stable: runs recorded at one time stay by id
        return rows

    def shard_history_digest(
        self, *, queue_name: str, commands: list[str], families: list[str], window_s: float = SHARD_HISTORY_WINDOW_S
    ) -> dict[str, Any]:
        """What a submission asks of the runs of the last `window_s` seconds, without reading them
        all: for each command (`key_exact`) and family, `runs`, how many, and `walls`, the wall
        times of the successful ones among the last `DIGEST_RUNS`; for a family also `commands`, how
        many distinct ones. One index range per key."""
        cutoff = now_ts() - window_s
        out: dict[str, dict[str, Any]] = {"commands": {}, "families": {}}
        with self._tx(write=False) as conn:
            for kind, col, keys, count in (
                    ("commands", "key_exact", commands, "COUNT(*)"),
                    ("families", "key_family", families, "COUNT(*), COUNT(DISTINCT key_exact)")):
                where = f"FROM shard_history WHERE queue_name = ? AND {col} = ? AND recorded_at >= ?"
                for key in dict.fromkeys(keys):
                    n = conn.execute(f"SELECT {count} {where}", (queue_name, key, cutoff)).fetchone()
                    last = conn.execute(f"SELECT wall_s, exit_code {where} ORDER BY recorded_at DESC, id DESC LIMIT ?",
                                        (queue_name, key, cutoff, DIGEST_RUNS)).fetchall()
                    out[kind][key] = {"runs": int(n[0]), "walls": [float(r[0]) for r in last if int(r[1]) == 0]}
                    if kind == "families":
                        out[kind][key]["commands"] = int(n[1])
        return out

    def shard_history_after(
        self, *, queue_name: str, cutoff: float, after_id: int | None = None, rewrites: int | None = None
    ) -> dict[str, Any]:
        """The runs of queue `queue_name` recorded at `cutoff` or later, for a reader that keeps
        them. `after_id` and `rewrites` are the `last_id` and `rewrites` of the reader's last call:
        while the table's count of deleted or changed rows (`shard_history_rewrites`) is still
        `rewrites` and its last id not below `after_id`, the runs up to `after_id` are the ones read
        before, and only those with a higher id are returned, by id (`full` false); otherwise (and
        with `after_id` None) all of them, in the order `load_shard_history` gives (`full` true).
        With them, from the same snapshot: `last_id`, the highest id of the table (any queue; 0 when
        empty), and `rewrites`. Reads the rows returned by the primary key (when `full`, as
        `_history_window` does), plus two single-row lookups."""
        with self._tx(write=False) as conn:
            last_id = int(conn.execute("SELECT MAX(id) FROM shard_history").fetchone()[0] or 0)
            got = conn.execute("SELECT n FROM shard_history_rewrites WHERE id = 0").fetchone()
            now_rewrites = int(got[0]) if got else 0
            full = after_id is None or rewrites != now_rewrites or last_id < int(after_id)
            if full:
                rows = self._history_window(conn, queue_name, cutoff)
            else:
                # `+` keeps the planner off the indexes on `queue_name`: a scan of the id range only.
                rows = [dict(r) for r in conn.execute(
                    "SELECT * FROM shard_history WHERE id > ? AND +queue_name = ? AND +recorded_at >= ? ORDER BY id ASC",
                    (int(after_id), queue_name, cutoff))]
            return {"rows": rows, "full": full, "last_id": last_id, "rewrites": now_rewrites}

    def hold_queue_result(
        self, *, job_id: str, queue_name: str, who: str, notify_to: str, notify_topic: str, subject: str, line: str,
    ) -> None:
        """Keep a successful job's result mail (`subject`, one-line body `line`) for a later batch."""
        with self._tx(write=True) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO queue_held_results(job_id, queue_name, who, notify_to, notify_topic, subject, "
                "line, held_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, queue_name, who, notify_to, notify_topic, subject, line, now_ts()),
            )

    def held_queue_results(self, *, queue_name: str) -> list[dict[str, Any]]:
        """The results held for queue `queue_name` (see `hold_queue_result`), oldest first, each with
        `who_active`: its submitter has a job queued or running in the queue, whether or not a tick
        works on that job (`tick_jobs`). While any result is held, reads the submitter of each
        active job, once."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT * FROM queue_held_results WHERE queue_name = ? ORDER BY held_at, job_id", (queue_name,)
            ).fetchall()
            if not rows:
                return []
            active = {str(r["who"]).lower() for r in conn.execute(
                "SELECT DISTINCT who FROM jobs WHERE queue_name = ? AND state IN ('queued', 'running')", (queue_name,))}
        return [{**dict(r), "who_active": str(r["who"]).lower() in active} for r in rows]

    def release_queue_results(self, *, job_ids: list[str]) -> int:
        """Forget held results once mailed; returns how many."""
        with self._tx(write=True) as conn:
            return sum(conn.execute("DELETE FROM queue_held_results WHERE job_id = ?", (j,)).rowcount for j in job_ids)

    def add_room_waiter(self, *, queue_name: str, who: str, topic: str, label: str = "") -> dict[str, Any]:
        """Record that busy queue `queue_name` refused `who`'s job (`label`), subscribing `who` to
        one `queue_room` mail in `topic`. Returns `after_room` (the submitter's last refusal had been
        answered by a room mail: a re-refusal) and `waiting` (it was subscribed already)."""
        with self._tx(write=True) as conn:
            last = conn.execute(
                "SELECT mailed_at FROM queue_room_waiters WHERE queue_name = ? AND LOWER(who) = LOWER(?) "
                "ORDER BY id DESC LIMIT 1", (queue_name, who),
            ).fetchone()
            waiting = conn.execute(
                "SELECT 1 FROM queue_room_waiters WHERE queue_name = ? AND LOWER(who) = LOWER(?) AND mailed_at IS NULL "
                "LIMIT 1", (queue_name, who),
            ).fetchone() is not None
            after_room = bool(last is not None and last["mailed_at"] is not None and not waiting)
            conn.execute(
                "INSERT INTO queue_room_waiters(queue_name, who, topic, label, refused_at, after_room) "
                "VALUES (?, ?, ?, ?, ?, ?)",
                (queue_name, who, topic, flatten_one_line(label), now_ts(), int(after_room)),
            )
        self._queue_event(queue_name, "refused", now_ts(), who=who, label=flatten_one_line(label),
                          after_room=after_room, waiting=waiting)
        return {"after_room": after_room, "waiting": waiting}

    def room_waiters(self, *, queue_name: str) -> list[dict[str, Any]]:
        """The submitters waiting for a `queue_room` mail of `queue_name`, one row each: `who` and
        `topic` of the latest refusal, `refusals` (how many since the last mail), `labels` (the
        refused jobs', comma-separated) and `last_at`."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT who, topic, COUNT(*) AS refusals, GROUP_CONCAT(DISTINCT label) AS labels, "
                "MAX(refused_at) AS last_at FROM queue_room_waiters "
                "WHERE queue_name = ? AND mailed_at IS NULL GROUP BY LOWER(who) ORDER BY last_at",
                (queue_name,),
            ).fetchall()
        return [dict(r) for r in rows]

    def mark_room_mailed(self, *, queue_name: str, who: str, upto: float, keep_s: float = 7 * 86400.0) -> int:
        """Record that `who` got the room mail for its refusals up to `upto` (a later refusal
        keeps it subscribed); forget refusals mailed more than `keep_s` ago. Returns how many rows
        were marked."""
        ts = now_ts()
        with self._tx(write=True) as conn:
            n = conn.execute(
                "UPDATE queue_room_waiters SET mailed_at = ? WHERE queue_name = ? AND LOWER(who) = LOWER(?) "
                "AND mailed_at IS NULL AND refused_at <= ?", (ts, queue_name, who, float(upto)),
            ).rowcount
            conn.execute("DELETE FROM queue_room_waiters WHERE queue_name = ? AND mailed_at < ?",
                         (queue_name, ts - float(keep_s)))
        return n

    def room_refusal_counts(self, *, queue_name: str, since: float) -> dict[str, int]:
        """Refusals of busy queue `queue_name` since `since`: `refusals`, `rerefusals` (after a
        room mail, see `add_room_waiter`) and `waiters` (submitters subscribed now)."""
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT COUNT(*) AS n, COALESCE(SUM(after_room), 0) AS re FROM queue_room_waiters "
                "WHERE queue_name = ? AND refused_at >= ?", (queue_name, float(since)),
            ).fetchone()
            waiters = conn.execute(
                "SELECT COUNT(DISTINCT LOWER(who)) FROM queue_room_waiters WHERE queue_name = ? AND mailed_at IS NULL",
                (queue_name,),
            ).fetchone()[0]
        return {"refusals": int(row["n"]), "rerefusals": int(row["re"]), "waiters": int(waiters)}

    def set_queue_meta(self, queue_name: str, key: str, value: Any) -> None:
        ts = now_ts()
        with self._tx(write=True) as conn:
            conn.execute(
                """
                INSERT INTO queue_meta(queue_name, key, value_json, updated_at)
                VALUES (?, ?, ?, ?)
                ON CONFLICT(queue_name, key) DO UPDATE SET
                    value_json = excluded.value_json,
                    updated_at = excluded.updated_at
                """,
                (queue_name, key, json.dumps(value), ts),
            )

    @property
    def attempts_dir(self) -> Path:
        """Where the coordinator keeps the attempt files (`attempt_files`): beside the artifacts."""
        return self.config.resolved_artifacts_dir.with_name("attempts")

    def _attempt_file_path(self, job_id: str, shard_id: str, attempt: int, name: str) -> Path:
        """The file of an attempt file: `<attempts_dir>/<job>/<shard>/<attempt>/<name>`; refuses
        a name that is not `log` or `out/<relative path>` and ids that are not one path component."""
        name = str(name)
        parts = name.split("/")
        if not (name == "log" or (parts[0] == "out" and len(parts) > 1
                                  and all(p not in ("", ".", "..") for p in parts[1:]))) or "\0" in name:
            raise UsageError(f"an attempt file is `log` or `out/<relative path>`, not {name!r}")
        for v in (job_id, shard_id):
            if not v or "/" in v or v in (".", "..") or "\0" in v:
                raise UsageError(f"not a job or shard id: {v!r}")
        return self.attempts_dir / job_id / shard_id / str(int(attempt)) / name

    def attempt_caps(self, job_id: str) -> tuple[int, int]:
        """The caps of the coordinator's copy of a job's attempt files, from this store's own config
        of the job's queue: bytes per file (`attempt_file_cap_mib`) and per job
        (`attempt_job_cap_mib`). Raises `NotFound` for no such job."""
        with self._tx(write=False) as conn:
            row = conn.execute("SELECT queue_name FROM jobs WHERE id = ?", (job_id,)).fetchone()
        if row is None:
            raise NotFound(f"job {job_id!r} not found")
        qc = self.config.queue_config(str(row["queue_name"]))
        return int(qc.attempt_file_cap_mib * 1024 * 1024), int(qc.attempt_job_cap_mib * 1024 * 1024)

    def put_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str, data: bytes | None = None, *,
                         src: str | Path | None = None, note: str | None = None) -> dict[str, Any]:
        """Keep a file of an attempt (`attempt_files`): its log (`log`) or a file it wrote to
        `$QUEUE_OUT` (`out/<path>`), from `data` or moved from the file `src` (the daemon's
        upload), written under a temporary name and renamed, its sha256 recorded, replacing one
        of the same name. Refused (`stored` false, with the reason) when it is over the file cap,
        or the job's files would pass the job cap (`attempt_caps`: this store's own)."""
        dest = self._attempt_file_path(job_id, shard_id, attempt, name)
        if src is not None:
            digest, size = sha256_file(Path(src))
        else:
            data = data or b""
            digest, size = sha256_bytes(data), len(data)
        file_cap, job_cap = self.attempt_caps(job_id)
        if size > file_cap:
            if src is not None:
                Path(src).unlink(missing_ok=True)
            return {"stored": False, "note": f"{name}: not kept, {size} bytes over the cap of {file_cap}"}
        with self._tx(write=False) as conn:
            held = conn.execute(
                "SELECT COALESCE(SUM(size), 0) FROM attempt_files WHERE job_id = ? AND NOT "
                "(shard_id = ? AND attempt = ? AND name = ?)", (job_id, shard_id, int(attempt), name)).fetchone()[0]
        if int(held) + size > job_cap:
            if src is not None:
                Path(src).unlink(missing_ok=True)
            return {"stored": False, "note": f"{name}: not kept, the job's files would pass its cap of "
                                             f"{job_cap} bytes"}
        dest.parent.mkdir(parents=True, exist_ok=True)
        if src is not None:
            os.replace(src, dest)
        else:
            atomic_write_bytes(dest, data or b"")
        with self._tx(write=True) as conn:
            conn.execute(
                "INSERT OR REPLACE INTO attempt_files(job_id, shard_id, attempt, name, path, size, sha256, note, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (job_id, shard_id, int(attempt), name, str(dest), size, digest, note, now_ts()))
        return {"stored": True, "note": note}

    def attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str) -> dict[str, Any] | None:
        """The record of a file of an attempt: `path` (on the coordinator), `size`, `sha256` and
        `note`; None when none was kept or its file is gone."""
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT path, size, sha256, note FROM attempt_files WHERE job_id = ? AND shard_id = ? AND attempt = ? "
                "AND name = ?", (job_id, shard_id, int(attempt), name)).fetchone()
        if row is None or not Path(row["path"]).is_file():
            return None
        return dict(row)

    def get_attempt_file(self, job_id: str, shard_id: str, attempt: int, name: str) -> dict[str, Any] | None:
        """A file of an attempt (`put_attempt_file`): `data` (bytes), `size` and `note`; None when
        none was kept."""
        rec = self.attempt_file(job_id, shard_id, attempt, name)
        if rec is None:
            return None
        try:
            data = Path(rec["path"]).read_bytes()
        except OSError:
            return None
        return {"data": data, "size": len(data), "note": rec["note"]}

    def list_attempt_files(self, job_id: str, shard_id: str, attempt: int) -> list[dict[str, Any]]:
        """The files kept of an attempt: `name`, `size`, `sha256` and `note` of each, by name."""
        with self._tx(write=False) as conn:
            rows = conn.execute(
                "SELECT name, size, sha256, note FROM attempt_files WHERE job_id = ? AND shard_id = ? AND attempt = ? "
                "ORDER BY name", (job_id, shard_id, int(attempt))).fetchall()
        return [dict(r) for r in rows]

    def sweep_attempt_files(self, ended_before: float) -> int:
        """Remove the attempt files (records and files) of the jobs that ended before
        `ended_before` (docs/queue.md, "Logs and out files"); the count of jobs swept. Reads the
        rows of the jobs that have files, not every job's (`ENDED_JOBS_WITH_FILES_SQL`)."""
        with self._tx(write=False) as conn:
            jobs = [r["id"] for r in conn.execute(ENDED_JOBS_WITH_FILES_SQL, (float(ended_before),)).fetchall()]
        for job_id in jobs:
            with self._tx(write=True) as conn:
                conn.execute("DELETE FROM attempt_files WHERE job_id = ?", (job_id,))
            shutil.rmtree(self.attempts_dir / job_id, ignore_errors=True)
        return len(jobs)

    def get_queue_meta(self, queue_name: str, key: str) -> Any:
        with self._tx(write=False) as conn:
            row = conn.execute(
                "SELECT value_json FROM queue_meta WHERE queue_name = ? AND key = ?",
                (queue_name, key),
            ).fetchone()
            return json.loads(row["value_json"]) if row else None

    def delete_queue_meta(self, queue_name: str, key: str) -> None:
        with self._tx(write=True) as conn:
            conn.execute(
                "DELETE FROM queue_meta WHERE queue_name = ? AND key = ?", (queue_name, key)
            )

    def list_queue_meta(self, queue_name: str, prefix: str = "") -> list[dict[str, Any]]:
        with self._tx(write=False) as conn:
            if prefix:
                upper = prefix[:-1] + chr(ord(prefix[-1]) + 1)
                rows = conn.execute(
                    "SELECT key, value_json, updated_at FROM queue_meta "
                    "WHERE queue_name = ? AND key >= ? AND key < ? ORDER BY key",
                    (queue_name, prefix, upper),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT key, value_json, updated_at FROM queue_meta WHERE queue_name = ? ORDER BY key",
                    (queue_name,),
                ).fetchall()
            return [
                {"key": r["key"], "value": json.loads(r["value_json"]), "updated_at": float(r["updated_at"])}
                for r in rows
            ]
