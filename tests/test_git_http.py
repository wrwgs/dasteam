# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The queue's git repositories over the store server (`daemon/gitserve.py`; docs/deployment.md, "Git
server and checkouts"): fetch and push through `/git/<queue>/` with the store's bearer token; without
it 401 and no git process; a path that is not a repository endpoint under the queue's `git_root`
refused before any; `/rpc` and `/events` served while a fetch streams; a worker whose machine names
the server by `http://` runs a job end to end (its checkout fetched, a writer's result pushed,
`queue apply` on the submitter's machine); and the token in no argv, file or log."""

from __future__ import annotations

import contextlib
import dataclasses
import http.client
import io
import json
import os
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path
from typing import Any, Iterator
from unittest import mock

from dasteam.config import MachineConfig, QueueConfig, load_config
from dasteam.daemon import gitserve
from dasteam.daemon.server import start_daemon
from dasteam.platform import singleton
from dasteam.queue import cli, gittree, results, source
from dasteam.queue.dispatcher import REMOTE_HOST_PREFIX
from dasteam.queue.manifest import validate_manifest
from dasteam.store.db import LocalStore
from dasteam.util import code_commit

from cluster import Cluster, shard_log
from test_git_source import _Case, _git, _repo, coordinator
from test_results import WRITER, _metrics, _workspace_files

TOKEN = "tok-" + os.urandom(12).hex()
# The writer, also saying whether its command was given the token the runner fetches with.
WRITER_ENV = WRITER + (f"print('git token in env:', {gittree.GIT_TOKEN_ENV!r} in os.environ)\n"
                       "print('store token in env:', 'DASTEAM_TOKEN' in os.environ)\n")
GIT_WRAPPER = '#!/bin/sh\nprintf "%s\\n" "$*" >> "{log}"\nexec "{git}" "$@"\n'


@contextlib.contextmanager
def git_argv_log(tmp: Path) -> Iterator[Path]:
    """A `git` first on `PATH` (git commands run it by name) that logs each argv and runs git: the
    log of every git command line started meanwhile, by this process and its children."""
    bin_dir, log = tmp / "git-bin", tmp / "git-argv.log"
    bin_dir.mkdir()
    (bin_dir / "git").write_text(GIT_WRAPPER.format(log=log, git=shutil.which("git")))
    (bin_dir / "git").chmod(0o755)
    log.write_text("")
    with mock.patch.dict(os.environ, {"PATH": f"{bin_dir}{os.pathsep}{os.environ.get('PATH', '')}"}):
        yield log


class _ServedCase(_Case):
    """The store server of a queue `default` whose `git_root` holds one project's bare
    repository (`self.bare`), on a free port with token TOKEN; the git processes it starts are
    counted (`self.started`)."""

    def setUp(self) -> None:
        super().setUp()
        self.cfg = load_config(home=self.tmp / "home1")
        self.cfg.queues["default"] = QueueConfig(mem_reserve_gib=1.0, mem_kill_gib=0.5, max_starts_per_tick=4,
                                                 cpu_limit_cores=1.0, git_root=str(self.git_root),
                                                 submit_untracked_max_mib=1.0)
        self.started: list[list[str]] = []
        real = subprocess.Popen

        def counted(argv: Any, *a: Any, **kw: Any) -> subprocess.Popen:
            if isinstance(argv, list) and argv[1:2] == ["http-backend"]:
                self.started.append(list(argv))
            return real(argv, *a, **kw)

        patcher = mock.patch.object(gitserve.subprocess, "Popen", side_effect=counted)
        patcher.start()
        self.addCleanup(patcher.stop)
        self.srv, _ = start_daemon(self.cfg, port=0, token=TOKEN)
        threading.Thread(target=self.srv.serve_forever, kwargs={"poll_interval": 0.05}, daemon=True).start()
        self.port = self.srv.server_address[1]
        self.remote = f"http://127.0.0.1:{self.port}/git/default"

    def tearDown(self) -> None:
        self.srv.shutdown()
        self.srv.server_close()
        super().tearDown()

    def request(self, method: str, path: str, *, token: str | None = TOKEN, body: bytes | None = None,
                headers: dict[str, str] | None = None) -> tuple[int, dict[str, str], bytes]:
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        try:
            hdrs = dict(headers or {})
            if token is not None:
                hdrs["Authorization"] = f"Bearer {token}"
            conn.request(method, path, body=body, headers=hdrs)
            resp = conn.getresponse()
            return resp.status, {k.lower(): v for k, v in resp.getheaders()}, resp.read()
        finally:
            conn.close()

    def git_env(self, url: str, token: str | None = TOKEN) -> dict[str, str]:
        return gittree.git_env(**gittree.remote_env(url, token), GIT_AUTHOR_NAME="T", GIT_AUTHOR_EMAIL="t@example.com",
                               GIT_COMMITTER_NAME="T", GIT_COMMITTER_EMAIL="t@example.com")


class TestGitServer(_ServedCase):
    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", {"a.txt": "a1"})
        self.project = source.project_of(str(self.ws))
        self.bare = source.ensure_bare(source.bare_path(self.git_root, self.project))
        self.url = source.project_url(self.remote, self.project)

    def test_fetch_and_push_through_the_server_with_the_token(self) -> None:
        big = os.urandom(3 << 20)  # over git's http.postBuffer: the push's body is sent chunked
        (self.ws / "big.bin").write_bytes(big)
        _git(self.ws, "add", "-A")
        _git(self.ws, "commit", "--quiet", "-m", "c2")
        head = _git(self.ws, "rev-parse", "HEAD").strip()
        gittree.git("-C", str(self.ws), "push", "--quiet", self.url, "HEAD:refs/heads/main", env=self.git_env(self.url))
        self.assertEqual(_git(self.bare, "rev-parse", "refs/heads/main").strip(), head)
        into = self.tmp / "fetched.git"
        gittree.git("init", "--quiet", "--bare", str(into))
        gittree.git("--git-dir", str(into), "fetch", "--quiet", self.url, head, env=self.git_env(self.url))
        self.assertEqual(gittree.git("--git-dir", str(into), "cat-file", "blob", f"{head}:big.bin"), big)
        self.assertEqual({argv[1] for argv in self.started}, {"http-backend"})

    def test_without_the_token_401_and_no_git_process(self) -> None:
        for token in (None, "wrong", TOKEN[:-1]):
            status, headers, _ = self.request("GET", f"/git/default/{self.project}.git/info/refs?service=git-upload-pack",
                                              token=token)
            self.assertEqual((status, headers.get("www-authenticate")), (401, 'Bearer realm="dasteam"'))
            status, _, _ = self.request("POST", f"/git/default/{self.project}.git/git-receive-pack", token=token,
                                        body=b"0000", headers={"Content-Type": "application/x-git-receive-pack-request"})
            self.assertEqual(status, 401)
        with self.assertRaisesRegex(gittree.GitError, "terminal prompts disabled|Authentication failed"):
            gittree.git("ls-remote", self.url, env=self.git_env(self.url, token=None))
        self.assertEqual(self.started, [])

    def test_missing_git_returns_a_502_with_a_diagnostic(self) -> None:
        empty_path = self.tmp / "empty-path"
        empty_path.mkdir()
        path = f"/git/default/{self.project}.git/git-upload-pack"
        with mock.patch.dict(os.environ, {"PATH": str(empty_path)}):
            status, headers, body = self.request("POST", path, body=b"0000")
        self.assertEqual(status, 502)
        self.assertEqual(headers["connection"], "close")
        self.assertEqual(headers["content-type"], "text/plain")
        self.assertEqual(body, b"could not start git http-backend\n")

    def test_a_path_that_leaves_the_git_root_or_is_no_endpoint_is_refused_without_a_git_process(self) -> None:
        outside = source.ensure_bare(self.tmp / "outside.git")
        os.symlink(outside, self.git_root / "escape.git")
        (self.git_root / "plain.txt.git").write_text("")
        p = f"/git/default/{self.project}.git"
        for method, path in (
            ("GET", "/git/default/escape.git/info/refs?service=git-upload-pack"),  # a symbolic link out
            ("GET", "/git/default/../outside.git/info/refs?service=git-upload-pack"),
            ("GET", "/git/default/%2e%2e/outside.git/info/refs?service=git-upload-pack"),
            ("GET", "/git/default/..git/info/refs?service=git-upload-pack"),
            ("GET", "/git/default/plain.txt.git/info/refs?service=git-upload-pack"),  # not a directory
            ("GET", "/git/default/missing.git/info/refs?service=git-upload-pack"),
            ("GET", f"/git/other/{self.project}.git/info/refs?service=git-upload-pack"),  # no such queue
            ("GET", f"{p}/info/refs"),  # the dumb protocol
            ("GET", f"{p}/HEAD"),
            ("GET", f"{p}/objects/info/packs"),
            ("GET", f"{p}/git-upload-pack"),  # a service by the wrong method
            ("POST", f"{p}/info/refs?service=git-upload-pack"),
            ("GET", f"{p}/info/refs?service=git-upload-archive"),
            ("GET", "/git/default"),
        ):
            status, _, body = self.request(method, path, body=b"" if method == "POST" else None)
            self.assertEqual(status, 404, (method, path, body))
        self.assertEqual(self.started, [])

    def test_rpc_and_events_are_served_while_a_fetch_streams(self) -> None:
        (self.ws / "big.bin").write_bytes(os.urandom(24 << 20))
        _git(self.ws, "add", "-A")
        _git(self.ws, "commit", "--quiet", "-m", "big")
        head = _git(self.ws, "rev-parse", "HEAD").strip()
        gittree.git("-C", str(self.ws), "push", "--quiet", str(self.bare), "HEAD:refs/heads/main")
        # A client that reads the pack slowly: the server's thread and git process stay busy.
        conn = http.client.HTTPConnection("127.0.0.1", self.port, timeout=30)
        want = f"want {head} ofs-delta\n".encode()
        body = b"%04x%s" % (len(want) + 4, want) + b"0000" + b"0009done\n"
        conn.request("POST", f"/git/default/{self.project}.git/git-upload-pack", body=body,
                     headers={"Authorization": f"Bearer {TOKEN}",
                              "Content-Type": "application/x-git-upload-pack-request"})
        resp = conn.getresponse()
        self.assertEqual(resp.status, 200)
        got = resp.read(1 << 16)
        self.assertTrue(got)
        try:
            for _ in range(5):
                t0 = time.monotonic()
                status, _, raw = self.request("POST", "/rpc", body=json.dumps({"method": "latest_event_id",
                                                                               "params": {}}).encode())
                self.assertEqual(status, 200, raw)
                self.assertLess(time.monotonic() - t0, 2.0)
                resp.read(1 << 14)  # the fetch goes on
            ev = http.client.HTTPConnection("127.0.0.1", self.port, timeout=10)
            ev.request("GET", "/events", headers={"Authorization": f"Bearer {TOKEN}"})
            er = ev.getresponse()
            self.assertEqual((er.status, er.fp.readline()), (200, b": connected\n"))
            ev.close()
        finally:
            conn.close()
        self.assertEqual(len(self.started), 1)


class TestGitServerStartup(_Case):
    def test_git_roots_with_no_git_on_path_warn_once_at_startup(self) -> None:
        cfg = load_config(home=self.tmp / "home")
        empty_path = self.tmp / "empty-path"
        empty_path.mkdir()
        for configured in (False, True):
            with self.subTest(configured=configured):
                if configured:
                    cfg.queues.update({
                        name: QueueConfig(git_root=str(self.git_root / name))
                        for name in ("first", "second")
                    })
                stderr = io.StringIO()
                with mock.patch.dict(os.environ, {"PATH": str(empty_path)}), contextlib.redirect_stderr(stderr):
                    server, _ = start_daemon(cfg, port=0)
                    server.server_close()
                warning = "dasteam daemon: git_root is configured but git is not on PATH"
                self.assertEqual(stderr.getvalue().splitlines(), [warning] if configured else [])


class TestHttpRemoteEndToEnd(_ServedCase):
    """A dispatcher on the coordinator and two workers m2 and m3 on machines that name the git server
    by `http://` (its store server) with the store's token: a job submitted over http runs there,
    its writer's result comes back over http, and `queue apply` on the machine it was submitted on
    fetches it over http."""

    def setUp(self) -> None:
        super().setUp()
        self.ws = _repo(self.tmp / "ws", _workspace_files())
        self.store = LocalStore(self.cfg)
        self.c = Cluster(self.store, self.cfg, self.tmp, lock=False, coordinator=False)
        for name in ("m2", "m3"):
            worker_cfg = dataclasses.replace(self.cfg, daemon_token=TOKEN,
                                             machine=MachineConfig(remote=self.remote, name=name))
            self.c.add_worker(name, cfg=worker_cfg, work_home=self.tmp / f"home-{name}",
                              checkouts_dir=self.tmp / f"checkouts-{name}")
        self.c.load.update({"m2": _metrics(16.0, 10.0), "m3": _metrics(8.0, 40.0)})

    def tearDown(self) -> None:
        self.c.close()
        self.store.close()
        super().tearDown()

    def submit(self, job_id: str) -> None:
        """Submit over http, as `queue submit` on a machine whose remote is the server."""
        raw = {"workspace": str(self.ws), "shards": [
            {"id": "W", "kind": "task", "outputs": ["res"], "cores": 1, "mem_gib": 0.5, "expected_s": 30,
             "idempotent": True, "after": [], "cmd": [sys.executable, "-c", WRITER_ENV]}]}
        manifest, _ = validate_manifest(raw, base_dir=self.ws, cores_budget=16,
                                        queue_cfg=dataclasses.replace(self.cfg.queue_config("default"),
                                                                      cpu_limit_cores=None))
        snap, why = source.snapshot(self.ws, self.remote, ensure_project=coordinator(self.git_root), token=TOKEN,
                                    max_untracked_bytes=2**20, max_untracked_total_bytes=2**30)
        assert snap is not None, why
        manifest["source"] = {**snap.manifest_source(), "machine": "laptop"}  # no worker there: kept for `queue apply`
        results.classify_writes(manifest, snap.root)
        self.store.submit_job(job_id=job_id, queue_name="default", who="alice", team="default", prio="medium",
                              label="http", manifest=manifest)
        source.promote(self.git_root, snap, job_id)

    def test_a_job_runs_end_to_end_over_http_and_the_token_is_in_no_argv_file_or_log(self) -> None:
        # `queue apply` takes the token from its home's config, not from an ambient DASTEAM_TOKEN.
        ambient = {k: v for k, v in os.environ.items() if k not in ("DASTEAM_TOKEN", "DASTEAM_URL")}
        with mock.patch.dict(os.environ, ambient, clear=True), git_argv_log(self.tmp) as argv_log:
            self.c.tick()
            self.c.tick()
            self.submit("j1")
            with mock.patch.dict(os.environ, {"DASTEAM_TOKEN": TOKEN}):  # the worker's, as its host sets it
                job = self.c.run("j1")[0]
            self.assertEqual(job["state"], "done", json.dumps(job["shards"]))
            w = next(s for s in job["shards"] if s["shard_id"] == "W")
            self.assertTrue(str(w["attempt_host"]).startswith(REMOTE_HOST_PREFIX), w["attempt_host"])
            self.assertIn("/.checkouts/", shard_log(self.store, job, "W"))
            # The runner fetched and pushed with the token (`argv` below); its command has it in no variable.
            self.assertIn("git token in env: False", shard_log(self.store, job, "W"))
            self.assertIn("store token in env: False", shard_log(self.store, job, "W"))
            self.assertIn("kept: no worker of machine laptop is online", "\n".join(results.summaries(job)))
            self.assertFalse((self.ws / "res" / "new.txt").exists())
            home_config = self.tmp / "home1" / "config.toml"
            home_config.write_text(f'daemon_token = "{TOKEN}"\n[machine]\nremote = "{self.remote}"\n')
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(cli.run_cli(["--home", str(self.tmp / "home1"), "apply", "j1"]), 0)
            self.assertIn("W: applied 6 files", out.getvalue())
            self.assertEqual((self.ws / "res" / "new.txt").read_text(), "new from v1")
        argv = argv_log.read_text()
        self.assertIn("http-backend", argv)  # the server served it
        self.assertIn(f"push --quiet --no-verify {self.remote}/", argv)  # submit and the writer pushed over http
        self.assertIn(f"fetch --quiet --no-tags --no-write-fetch-head {self.remote}/", argv)  # checkout and apply
        # The token is in no command line, and in no file under the test's tree (repository
        # configurations, specs, logs, the store) but the config it was given in.
        self.assertNotIn(TOKEN, argv)
        holders = [p for p in self.tmp.rglob("*") if p.is_file() and p != home_config
                   and TOKEN.encode() in p.read_bytes()]
        self.assertEqual(holders, [])


class TestCodeCommit(_ServedCase):
    def test_a_worker_and_a_daemon_publish_the_commit_of_their_code(self) -> None:
        commit = code_commit()
        self.assertRegex(commit or "", r"^[0-9a-f]{40,64}$")  # the tests run from a checkout
        store = LocalStore(self.cfg)
        self.addCleanup(store.close)
        with Cluster(store, self.cfg, self.tmp, lock=False) as c:
            c.tick_workers()
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(cli.cmd_workers(args=mock.Mock(json=True), bg=None, config=self.cfg, qcfg=None,
                                                 queue_name="default", store=store), 0)
            self.assertEqual([w["commit"] for w in json.loads(out.getvalue())["workers"]], [commit])
        lock = self.tmp / "x.lock"
        fh = singleton.acquire(lock)
        try:
            self.assertEqual(singleton.holder(lock)["commit"], commit)
        finally:
            singleton.release(fh)
