"""Web terminal pages that are hidden or unfocused cannot resize the shared session."""

from __future__ import annotations

import os
import re
import subprocess
from pathlib import Path

import fcntl
import select
import shutil
import unittest
import termios
import tempfile
import struct
import pty
import sys
import time

from dasteam.managed.bridge import _CTTY, ignore_size

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"


class TestClientVisibility(unittest.TestCase):
    def test_ignore_size_flags_follow_the_actual_client_tty(self) -> None:
        calls = []
        def record(*args):
            calls.append(args)

        ignore_size("/dev/pts/42", False, record)
        self.assertEqual(calls, [("refresh-client", "-t", "/dev/pts/42", "-f", "ignore-size")])
        ignore_size("/dev/pts/42", True, record)
        self.assertEqual(calls[-1], ("refresh-client", "-t", "/dev/pts/42", "-f", "!ignore-size"))
        self.assertEqual([call[0] for call in calls], ["refresh-client", "refresh-client"])


class TestTerminalPageActivity(unittest.TestCase):
    def test_unfocused_page_is_suppressed_and_focus_restores_one_fit(self) -> None:
        script = r"""
const assert = require("node:assert/strict");
const fs = require("node:fs");
const text = fs.readFileSync(process.argv[1], "utf8");
const pick = name => text.match(new RegExp("^function " + name + "\\(.*?^}", "ms"))[0];
const fit = { fit() { this.calls = (this.calls || 0) + 1; } };
const c = { ws: { readyState: 1, messages: [], send(text) { this.messages.push(JSON.parse(text)); } },
            xt: { cols: 80, rows: 24 }, active: false, fit };
const document = { visibilityState: "visible", focused: false, hasFocus() { return this.focused; } };
eval([pick("terminalActive"), pick("termFit"), pick("termActivity")].join("\n"));
assert.equal(termFit(c), false);
assert.equal(fit.calls, undefined);
termActivity(c);
assert.equal(fit.calls, undefined);
document.focused = true;
termActivity(c);
assert.equal(fit.calls, 1);
assert.deepEqual(c.ws.messages, [{ active: false }, { active: true }, { resize: [80, 24] }]);
// An open terminal selects fitting only on the active page; this is the only on-site path.
assert.equal(typeof termActivity, "function");
termActivity(c);
assert.equal(fit.calls, 1);
document.visibilityState = "hidden";
assert.equal(termFit(c), false);
"""
        subprocess.run(["node", "-e", script, str(PAGE)], check=True)


class TestHeadlessTerminalActivity(unittest.TestCase):
    @unittest.skipUnless(os.environ.get("DASTEAM_TEST_PLAYWRIGHT") and os.environ.get("DASTEAM_TEST_CHROMIUM"),
                         "requires headless Chromium via the test opt-in paths")
    def test_unfocused_visible_page_never_fits_or_resends_resize_until_focus(self) -> None:
        browser = os.environ["DASTEAM_TEST_CHROMIUM"]
        probe = subprocess.run([browser, "--version"], text=True, capture_output=True, timeout=20)
        if probe.returncode != 0:
            self.skipTest(f"Chromium cannot start: {probe.stderr.strip()}")
        subprocess.run(["node", "-e", BROWSER, str(PAGE)], check=True, env=os.environ)


class TestTmuxVisibility(unittest.TestCase):
    def test_ignore_size_excludes_then_restores_latest_new_client_size(self) -> None:
        if not shutil.which("tmux"):
            self.skipTest("tmux is not installed")
        # tmux CHANGES (FROM 3.1c TO 3.2) introduces ignore-size and #{client_flags}.
        version = subprocess.check_output(["tmux", "-V"], text=True).strip()
        print(f"tmux version for ignore-size validation: {version}")
        match = re.fullmatch(r"tmux ([0-9]+)\.([0-9]+)[a-z]*", version)
        if not match:
            self.fail(f"unrecognized tmux version: {version!r}")
        if (int(match.group(1)), int(match.group(2))) < (3, 2):
            self.skipTest(f"{version}: ignore-size requires tmux >= 3.2")

        root = Path(tempfile.mkdtemp(prefix="dasteam-resize-test-"))
        self.addCleanup(shutil.rmtree, root, True)
        home = root / "home"
        home.mkdir()
        config = PAGE.parents[1] / "managed/tmux.conf"
        env = {**os.environ, "HOME": str(home), "TMUX_TMPDIR": str(root)}
        env.pop("TMUX", None)
        env["TERM"] = "xterm-256color"

        def run(*args: str) -> str:
            return subprocess.check_output(["tmux", "-L", "resize-test", *args], env=env, text=True).strip()

        def set_size(fd: int, columns: int, rows: int) -> None:
            fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))

        def dimensions() -> str:
            return run("display-message", "-p", "-t", "main", "#{window_width}x#{window_height}")

        def wait_for(expected: str, read=dimensions) -> None:
            end = time.monotonic() + 5.0
            while time.monotonic() < end:
                if read() == expected:
                    return
                time.sleep(0.05)
            raise AssertionError((expected, read(), diagnostics()))

        children = []
        def diagnostics():
            reports = []
            for index, [child, master, *_] in enumerate(children):
                data = b""
                while select.select([master], [], [], 0)[0]:
                    try:
                        chunk = os.read(master, 65536)
                    except OSError as e:
                        data += f"\n{e}".encode()
                        break
                    if not chunk:
                        break
                    data += chunk
                    if len(data) >= 65536:
                        break
                output = data.decode("utf-8", errors="replace")
                reports.append(f"client {index + 1}: returncode={child.poll()}, output={output[-4096:]!r}")
            return "; ".join(reports)

        def client_flags(tty: str) -> str:
            rows = run("list-clients", "-F", "#{client_name}\t#{client_flags}").splitlines()
            return next((row for row in rows if row.startswith(tty + "\t")), "")

        try:
            run("-f", config, "new-session", "-d", "-s", "main", "-x", "100", "-y", "30", "cat")
            for cols, rows in [(140, 40), (80, 20)]:
                master, slave = pty.openpty()
                set_size(slave, cols, rows)
                child = subprocess.Popen([sys.executable, "-c", _CTTY,
                                          "tmux", "-L", "resize-test", "-f", config,
                                          "attach-session", "-t", "main"],
                                         stdin=slave, stdout=slave, stderr=slave, env=env, start_new_session=True)
                children.append([child, master, slave, cols, rows])
            wait_for("2", lambda: run("display-message", "-p", "-t", "main", "#{session_attached}"))
            _child, _master, fd, _cols, _rows = children[0]
            tty = os.ttyname(fd)
            clients = run("list-clients", "-F", "#{client_name}\t#{client_tty}\t#{client_flags}")
            self.assertTrue(any(line.split("\t")[0] == tty for line in clients.splitlines()), (clients, diagnostics()))
            set_size(_master, 130, 35)
            wait_for("130x35")
            run("refresh-client", "-t", tty, "-f", "ignore-size")
            self.assertIn("ignore-size", client_flags(tty), diagnostics())
            set_size(children[1][1], 70, 18)
            wait_for("70x18")
            set_size(_master, 40, 10)
            self.assertEqual(dimensions(), "70x18", diagnostics())
            run("refresh-client", "-t", tty, "-f", "!ignore-size")
            self.assertNotIn("ignore-size", client_flags(tty), diagnostics())
            set_size(_master, 42, 13)
            wait_for("42x13")
        finally:
            for child, master, _slave, _cols, _rows in children:
                child.kill()
                child.wait(timeout=10)
                os.close(master)
            run("kill-server")


BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);

const html = fs.readFileSync(process.argv[1], "utf8");
const assets = new Set(["xterm.js", "addon-fit.js", "addon-web-links.js", "xterm.css"]);
const staticRoot = process.argv[1].replace(/\/[^/]+$/, "") + "/static/";
let baseUrl;
const server = http.createServer((req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (req.url.startsWith("/static/")) {
    const asset = req.url.slice("/static/".length);
    if (assets.has(asset)) { res.end(fs.readFileSync(staticRoot + asset)); return; }
  }
  res.writeHead(404); res.end();
});

function early() {
  window.__sent = [];
  window.__esCount = 0;
  window.EventSource = class EventSource {
    constructor(url) { this.url = url; window.__esCount++; }
    close() {}
  };
  window.WebSocket = class FakeWS {
    constructor(url) {
      this.url = url;
      this.readyState = 1;
      this.binaryType = "arraybuffer";
      this.messages = [];
      Promise.resolve().then(() => { if (this.onopen) this.onopen(); });
    }
    send(data) {
      if (typeof data === "string") this.messages.push(JSON.parse(data));
      window.__sent.push(data);
    }
    close() { this.readyState = 3; if (this.onclose) this.onclose(); }
  };
}

async function attach(browser, name, focused) {
  const page = await browser.newPage();
  await page.route("**/events*", route => route.abort());
  await page.addInitScript(early);
  await page.goto(baseUrl);
  await page.evaluate(() => {
    snap = { token: "activity-test" };
    const c = termCard("t", "Ada");
    c.host.style.width = "300px";
    c.host.style.height = "160px";
    document.querySelector("main").append(c.box);
    term.cards.set(c.id, c);
    window.__card = c;
  });
  await page.evaluate(focused => {
    Object.defineProperty(document, "visibilityState", { configurable: true, get: () => "visible" });
    Object.defineProperty(document, "hasFocus", { configurable: true, value: () => focused });
    window.dispatchEvent(new Event(focused ? "focus" : "blur"));
  }, focused);
  await page.evaluate(() => termAttach(window.__card));
  await page.evaluate(() => {
    window.__fits = 0;
    const orig = window.__card.fit.fit;
    window.__card.fit.fit = () => { window.__fits++; return orig.call(window.__card.fit); };
  });
  if (!focused) await page.evaluate(() => window.__card.xt.resize(42, 17));
  return page;
}

(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  baseUrl = `http://127.0.0.1:${server.address().port}/`;
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const inactive = await attach(browser, "inactive", false);
    const active = await attach(browser, "active", true);
    const before = await inactive.evaluate(() => ({
      fits: window.__fits, messages: window.__sent.slice(),
      visibility: document.visibilityState, focused: document.hasFocus(),
    }));
    assert.equal(before.visibility, "visible");
    assert.equal(before.focused, false);
    await inactive.evaluate(() => {
      window.__card.host.style.width = "640px";
      window.__card.host.style.height = "320px";
      window.__card.xt.resize(50, 22);
    });
    await active.evaluate(() => window.__card.xt.resize(80, 24));
    await active.evaluate(() => new Promise(resolve => requestAnimationFrame(resolve)));
    assert.equal(before.fits, 0);
    const after = await inactive.evaluate(() => ({ fits: window.__fits, messages: window.__sent.slice() }));
    assert.equal(after.fits, before.fits);
    assert.equal(after.messages.length, before.messages.length);
    const restored = await inactive.evaluate(() => {
      Object.defineProperty(document, "hasFocus", { configurable: true, value: () => true });
      window.dispatchEvent(new Event("focus"));
      return { active: window.__card.active, fits: window.__fits, ws: window.__card.ws.messages };
    });
    assert.equal(restored.active, true);
    assert.equal(restored.fits, before.fits + 1);
    assert.equal(restored.ws.filter(m => m.active === true).length, 1);
    assert.equal(restored.ws.filter(m => Array.isArray(m.resize)).length, 1);
    const streamsBeforeFocus = await inactive.evaluate(() => window.__esCount);
    await inactive.evaluate(() => {
      window.dispatchEvent(new Event("focus"));
      window.dispatchEvent(new Event("focus"));
    });
    assert.equal(await inactive.evaluate(() => window.__esCount), streamsBeforeFocus,
                 "repeated focus must not recreate EventSource or request a fresh snapshot");
    console.log("Visible page without focus: no fit or resize; focus gives one fit and one size", {
      before, after, restored,
    });
  } finally { await browser.close(); await new Promise(resolve => server.close(resolve)); }
})().catch(err => { console.error(err); server.close(); process.exitCode = 1; });
"""
