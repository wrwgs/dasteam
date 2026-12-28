# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Headless Chromium checks for the Appearance popup (opt-in browser tool path)."""

from __future__ import annotations

import os
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(os.environ.get("DASTEAM_TEST_PAGE", str(Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html")))
HAVE_BROWSER = bool(os.environ.get("DASTEAM_TEST_PLAYWRIGHT") and os.environ.get("DASTEAM_TEST_CHROMIUM"))


@unittest.skipUnless(shutil.which("node") and HAVE_BROWSER, "requires Node, Playwright and Chromium paths")
class TestAppearanceBrowser(unittest.TestCase):
    def test_popup_migration_modes_terminal_themes_and_phone_sheet(self) -> None:
        subprocess.run(["node", "-e", BROWSER, str(PAGE)], check=True, env=os.environ)

    def test_team_select_filter_reload_and_phone(self) -> None:
        subprocess.run(["node", "-e", TEAM_SELECT_BROWSER, str(PAGE)], check=True, env=os.environ)

    def test_add_member_team_choice(self) -> None:
        subprocess.run(["node", "-e", ADD_MEMBER_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_files_dialog_and_terminal_file_links(self) -> None:
        subprocess.run(["node", "-e", FILES_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_header_control_spacing(self) -> None:
        subprocess.run(["node", "-e", HEADER_SPACING_BROWSER, str(PAGE)], check=True, env=os.environ)

    def test_asleep_member_remove_confirmation(self) -> None:
        subprocess.run(["node", "-e", MEMBER_REMOVE_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_two_windows_on_two_teams_keep_their_arrangements(self) -> None:
        subprocess.run(["node", "-e", TEAMS_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_selected_text_reads_in_every_palette(self) -> None:
        subprocess.run(["node", "-e", SELECTION_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_cards_narrow_to_their_minimum_whatever_they_hold(self) -> None:
        subprocess.run(["node", "-e", WIDTH_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_two_tabs_settle(self) -> None:
        subprocess.run(["node", "-e", SETTLE_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_arrangement_and_team_survive_reload_team_change_and_tabs(self) -> None:
        subprocess.run(["node", "-e", STATE_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_queue_worker_metrics(self) -> None:
        subprocess.run(["node", "-e", WORKER_METRICS_BROWSER, str(PAGE)], check=True, env=os.environ)

    def test_task_and_message_open_one_detail_popup(self) -> None:
        subprocess.run(["node", "-e", DETAIL_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_identifier_tokens_never_split_in_narrow_cards(self) -> None:
        subprocess.run(["node", "-e", IDENTIFIER_BROWSER, str(PAGE), str(Path(__file__).resolve().parents[1] / "src/dasteam/tui/static")], check=True, env=os.environ)

    def test_chat_transcript_is_as_wide_as_its_card(self) -> None:
        subprocess.run(["node", "-e", CHAT_WIDTH_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_new_below_pill_click_reaches_the_end(self) -> None:
        subprocess.run(["node", "-e", NEW_BELOW_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

    def test_question_card_table_is_as_wide_as_its_card(self) -> None:
        subprocess.run(["node", "-e", QUESTION_TABLE_BROWSER, str(PAGE), str(PAGE.parent / "static")], check=True, env=os.environ)

# A browser whose user has every card open, in two columns: the default has the Team card alone. For a
# page or a context, before it loads; a record it has, or one of before to migrate, stays.
TWO_COLUMNS = r"""
const twoColumns = (target, teams = []) => target.addInitScript(teams => {
  if (localStorage.getItem("dasteam-layout") !== null) return;
  const w = Math.max(340, Math.floor((innerWidth - 66) / 2)), col = (id, ...cards) => ({ id, w, cards: cards.map(id => ({ id, h: null })) });
  const rec = JSON.stringify({ v: 2, next: 2, places: {}, open: [], cols: [col(0, "team", "queue", "machines", "prs"), col(1, "messages", "tasks", "alerts")] });
  for (const key of ["all", ...teams.map(t => "team:" + t)]) if (localStorage.getItem("dasteam-layout:" + key) === null) localStorage.setItem("dasteam-layout:" + key, rec);
}, teams);
"""

CHAT_WIDTH_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  res.writeHead(404); res.end();
});
const LONG = "averyveryverylongunbrokentokenwithoutanyspacesatall_0123456789_".repeat(4);
const table = cell => `| File | Change |\n|---|---|\n| a.py | ${cell} |\n`;
const turns = {
  prose: [{ kind: "assistant", text: `${LONG} \`${LONG}\`\n\n# ${LONG}\n\n> ${LONG}` }],
  code: [{ kind: "assistant", text: "```\n" + LONG + LONG + "\n```" }],
  table: [{ kind: "assistant", text: table("some words of a cell ".repeat(30)) }],
  "table of many columns": [{ kind: "assistant", text: `|${" heading |".repeat(30)}\n|${"---|".repeat(30)}\n|${" value |".repeat(30)}\n` }],
  user: [{ kind: "user", text: LONG }],
  tools: [{ kind: "tool_call", id: "t1", name: "Bash", summary: LONG, input: { command: LONG } }, { kind: "tool_result", tool_use_id: "t1", text: LONG }],
  notice: [{ kind: "notice", notice_kind: "command", label: LONG, summary: LONG, detail: LONG }],
};
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage({ viewport: { width: 900, height: 700 } });
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    const seen = await page.evaluate(async turns => {
      await loadQuestionMarkdown();
      const c = { name: "M", view: "chat", chatAvailable: true, chatStick: true, chatEvents: [], chatResults: Object.create(null), chatQueued: [] };
      termChatMount(c);
      c.chatPane.hidden = false;
      const card = el("section", { class: "tcard" }, el("div", { class: "cbody" }, c.chatPane));
      card.style.cssText = "position: fixed; left: 0; top: 0; width: 560px";
      document.querySelector("main").append(card);
      return Object.entries(turns).map(([name, events]) => {
        c.chatEvents = events;
        termChatRenderAll(c);
        for (const b of c.chatFlow.querySelectorAll("button")) b.click();
        const t = c.chatFlow.querySelector("table");
        return { name, shown: c.chatFlow.textContent.length, width: c.chatLog.clientWidth, content: c.chatLog.scrollWidth,
                 table: t && { width: t.clientWidth, content: t.scrollWidth } };
      });
    }, turns);
    for (const s of seen) assert.ok(s.shown > 0 && s.width > 0 && s.content <= s.width, `the transcript does not scroll sideways: ${JSON.stringify(s)}`);
    const [words, columns] = seen.filter(s => s.table).map(s => s.table);
    assert.ok(words.content <= words.width, "a table's cells wrap: " + JSON.stringify(words));
    assert.ok(columns.content > columns.width, "a table too wide to wrap scrolls in its own box: " + JSON.stringify(columns));
  } finally { await browser.close(); server.close(); }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

NEW_BELOW_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage({ viewport: { width: 900, height: 700 } });
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(() => {
      const c = { name: "M", view: "chat", chatAvailable: true, chatStick: true, chatEvents: [], chatResults: Object.create(null), chatQueued: [] };
      termChatMount(c);
      c.chatPane.hidden = false;
      const card = el("section", { class: "tcard" }, el("div", { class: "cbody" }, c.chatPane));
      card.style.cssText = "position: fixed; left: 0; top: 0; width: 560px; height: 500px; z-index: 100";
      c.chatPane.style.height = "500px";
      document.querySelector("main").append(card);
      c.chatEvents = Array.from({ length: 60 }, (_, i) => ({ kind: "user", text: "message " + i }));
      termChatRenderAll(c);
      window.card = c;
    });
    // A real press and release at several places across the pill: each one reaches the end.
    for (const at of [0.08, 0.3, 0.5, 0.7, 0.92]) {
      await page.evaluate(() => { const c = window.card; c.chatLog.scrollTop = 0; });
      await page.waitForFunction(() => window.card.chatStick === false);
      await page.evaluate(() => termChatGrew(window.card, 3));
      const box = await page.locator(".tchat-pill").boundingBox();
      await page.mouse.move(box.x + box.width * at, box.y + box.height / 2);
      await page.mouse.down();
      await page.waitForTimeout(150);
      await page.mouse.up();
      const after = await page.evaluate(() => {
        const log = window.card.chatLog;
        return { gap: log.scrollHeight - log.scrollTop - log.clientHeight, height: log.scrollHeight - log.clientHeight, pill: window.card.chatPill.hidden };
      });
      assert.ok(after.height > 200, "the transcript scrolls: " + JSON.stringify(after));
      assert.ok(after.gap <= 1 && after.pill, `a click at ${at} of the pill reaches the end: ${JSON.stringify(after)}`);
    }
  } finally { await browser.close(); server.close(); }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

QUESTION_TABLE_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  res.writeHead(404); res.end();
});
const table = cell => `| File | Change |\n|---|---|\n| a.py | ${cell} |\n`;
const tables = {
  words: table("some words of a cell ".repeat(30)),
  columns: `|${" heading |".repeat(30)}\n|${"---|".repeat(30)}\n|${" value |".repeat(30)}\n`,
};
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage({ viewport: { width: 900, height: 700 } });
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    const seen = await page.evaluate(async tables => {
      await loadQuestionMarkdown();
      const card = el("div", { class: "q" });
      card.style.cssText = "position: fixed; left: 0; top: 0; width: 560px";
      document.querySelector("main").append(card);
      return Object.entries(tables).map(([name, text]) => {
        const box = renderQuestionMarkdown(text, "qbody md");
        card.replaceChildren(box);
        const t = box.querySelector("table");
        return { name, box: { width: box.clientWidth, content: box.scrollWidth }, table: t && { width: t.clientWidth, content: t.scrollWidth } };
      });
    }, tables);
    for (const s of seen) assert.ok(s.table && s.box.width > 0 && s.box.content <= s.box.width, `the question text does not scroll sideways: ${JSON.stringify(s)}`);
    const [words, columns] = seen.map(s => s.table);
    assert.ok(words.content <= words.width, "a table's cells wrap: " + JSON.stringify(words));
    assert.ok(columns.content > columns.width, "a table too wide to wrap scrolls in its own box: " + JSON.stringify(columns));
  } finally { await browser.close(); server.close(); }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

IDENTIFIER_BROWSER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const agent = "Heimdall.tickplan.with.a.long.identifier";
const team = "team.with.a.very.long.identifier";
const machine = "machine.with.a.long.identifier";
const host = "host.with.a.very.long.identifier";
const jobId = "1220-identifier-with.a.long.job-suffix";
const snapshot = {
  t: 2000, clock: "12:30 PST", timezone: "America/Los_Angeles", token: "tokens-test", page: "tokens-test",
  ui: { layout: { top: ["team", "queue", "machines", "tasks"] } },
  host: { machine_name: machine, cpu_busy_pct: 25, cores_effective: 4, runq: 0,
          mem_used_gib: 32, mem_total_gib: 64, mem_headroom_gib: 20, mem_slab_gib: 4,
          disk_summary: "100g/500g free", swap_out_mib_s: 1.5, pressure_level: "normal" },
  queue: { name: "default", running: 1, ready: 0, delivered: null,
           mem: { shards: 3.5, services: 2, local: 6.5, rest: 20, slab: 4 },
           workers: [{ name: machine, queue: "default", machine, online: true, running: 0 },
                     { name: "worker.host.identifier", queue: "default", machine: "worker.host.identifier", online: true,
                       running: 1, cpu_meas: 5.5, cpu_used: 2.5, cpu_budget: 8, cores_effective: 8,
                       mem_used_gib: 10, mem_headroom_gib: 22, mem_slab_gib: 0, mem_avail_gib: 22, avail_room_gib: 7,
                       disk_summary: "50g/100g free", containment: "cgroup", capabilities: ["node", "kvm"],
                       host, capabilities_absent: {}, seen_t: 1999, jobs: [{ id: jobId, label: "ordinary prose job label", shards: 1, cores: 4, mem_gib: 8 }] },
                     { name: "offline.host.identifier", queue: "default", online: false, seen_t: 1700,
                       capabilities: ["node"], containment: "cgroup" }], model: {} },
  machine_series: { slots: 120, step_s: 30, end_t: 2000, since: 100, machines: { default: {} } },
  roster: [{ agent, agent_key: agent.toLowerCase(), role: "developer", state: "listening",
             topics: [team], age_s: 5, host, cli: "claude", model: "opus" }],
  jobs: [{ id: jobId, label: "Ordinary job prose is allowed to wrap across words of its label",
           state: "running", team, who: agent, created_at: 1900, prio: "medium", eff_prio: "medium",
           cpu_cores: 4, mem_gib: 8, shards: [{ shard_id: "shard-with.a.long.identifier.17", state: "running", kind: "task", worker: "worker.host.identifier", peak_gib: 3 }],
           done: 0, running: 1, ready: 0, workers: { [machine]: 1 }, cpu_by_host: { [machine]: 4 }, waits: [] }],
  tasks: [{ id: 750, topic: team, owner_disp: agent, state: "in_progress", priority: "medium", updated_at: 1990,
            title: "Ordinary prose which has enough words to wrap naturally over several lines in a narrow card",
            summary: "Another ordinary prose sentence which must keep wrapping without splitting identifiers.", kind: "task", pr: "#270" }],
  prs: [], messages: [], alerts: [], mail: { as: "Viewer", messages: [] }, questions: [],
  managed: [{ topic: team, host: "central", online: true, shells: [], members: [{ name: agent, cli: "claude", role: "developer", model: "opus",
              host, state_known: true, session: { running: true, activity: 100 } }] }],
};
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.basename(url.pathname);
    const allowed = new Set(["xterm.js", "addon-fit.js", "addon-web-links.js", "xterm.css"]);
    if (allowed.has(file)) {
      res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "application/javascript");
      res.end(fs.readFileSync(path.join(staticDir, file))); return;
    }
  }
  if (url.pathname === "/api/events") {
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write("data: " + JSON.stringify(snapshot) + "\n\n"); return;
  }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    await twoColumns(page, ["alpha", "beta", "t"]);
    page.on("pageerror", error => console.error("Page error:", error));
    const url = `http://127.0.0.1:${server.address().port}/`;
    await page.goto(url);
    await page.evaluate(s => accept(s), snapshot);
    const dir = process.env.DASTEAM_TEST_SCREENSHOT_DIR;
    if (dir) fs.mkdirSync(dir, { recursive: true });
    for (const width of [1440, 900, 520, 320]) {
      await page.setViewportSize({ width, height: 900 });
      await page.evaluate(() => hideCard());
      if (width < 760 && await page.locator("#sec-tasks").isVisible()) await page.locator("#sec-tasks .sheet-close").click();
      if (width < 760 && !(await page.locator("#sec-queue").isVisible())) await page.click("#queuebtn");
      if (await page.locator("tr.detail").count() === 0) await page.locator("tr.row.job").first().click();
      await page.locator("tr.detail").waitFor();
      if (width < 760) {
        await page.click("#sec-queue .sheet-close");
        await page.click("#machinesbtn");
      }
      const workerSummary = await page.locator("#machinebody .wn").nth(1).evaluate(n => {
        const r = document.createRange(); r.selectNode(n.firstChild);
        return { text: n.textContent, whiteSpace: getComputedStyle(n).whiteSpace,
          lines: new Set([...r.getClientRects()].map(x => x.y)).size };
      });
      check(workerSummary.text === "@" + snapshot.queue.workers[1].name && workerSummary.whiteSpace === "nowrap" && workerSummary.lines === 1,
            `${width}: the worker host chip keeps its identifier on one line`);
      await page.locator(".wchip").nth(1).click();
      await page.locator("#card.on .machine-details").waitFor();
      const fields = await page.evaluate(({ agent, team, machine }) => {
        const specs = [["member name", "#sec-team .member .name", agent],
                       ["team name", "#sec-team .team", team],
                       ["machine name", "#card .chead .num", "@" + machine]];
        return specs.flatMap(([what, selector, text]) => [...document.querySelectorAll(selector)]
          .filter(n => n.textContent.includes(text) && n.getClientRects().length)
          .map(n => {
            const r = document.createRange(); r.selectNode(n.firstChild);
            return { what, text: n.textContent, whiteSpace: getComputedStyle(n).whiteSpace,
                     lines: new Set([...r.getClientRects()].map(x => x.y)).size,
                     rects: [...r.getClientRects()].map(x => ({ x: x.x, y: x.y, width: x.width, height: x.height })) };
          }));
      }, { agent, team, machine: snapshot.queue.workers[1].name });
      check((await page.locator("#card .kv dd [data-name-token]").allTextContents()).some(text => text === "node, kvm"),
            `${width}: a capability identifier keeps the shared identifier rule`);
      check(fields.length === 3, `${width}: every member/team/machine identifier is rendered (${JSON.stringify(fields)})`);
      for (const field of fields) {
        check(field.whiteSpace === "nowrap", `${width}: ${field.what} cannot break inside its identifier`);
        check(field.lines === 1, `${width}: ${field.what} is a single rendered line (${JSON.stringify(field)})`);
      }
      const measurements = await page.locator("#jobs .num:not([data-name-token]), #card .num:not([data-name-token]), #sec-machines .num:not([data-name-token])").evaluateAll(nodes => nodes.filter(n => n.getClientRects().length && n.childNodes.length === 1 && n.firstChild.nodeType === Node.TEXT_NODE).map(n => ({
        text: n.textContent, whiteSpace: getComputedStyle(n).whiteSpace, overflow: getComputedStyle(n).textOverflow,
        lines: (() => { const r = document.createRange(); r.selectNode(n.firstChild);
                        return new Set([...r.getClientRects()].map(x => x.y)).size; })() })));
      check(measurements.length > 12, `${width}: job, worker, memory, time and machine measurements are present`);
      for (const metric of measurements) {
        check(metric.whiteSpace === "nowrap" && metric.overflow !== "ellipsis", `${width}: measurement ${metric.text} stays complete and unbroken`);
        check(metric.lines === 1, `${width}: ${metric.text} does not become multiple lines`);
      }
      await page.evaluate(() => hideCard());
      if (width <= 520 && await page.locator("#sec-machines").isVisible()) await page.locator("#sec-machines .sheet-close").click();
      else if (width <= 520 && await page.locator("#sec-queue").isVisible()) await page.locator("#sec-queue .sheet-close").click();
      if (width <= 520 && !(await page.locator("#sec-tasks").isVisible())) await page.click("#tasksbtn");
      await page.locator("#sec-tasks").waitFor({ state: "visible" });
      const prose = await page.locator("#sec-tasks .title").first().evaluate(n => {
        const r = document.createRange(); r.selectNode(n.firstChild);
        return { whiteSpace: getComputedStyle(n).whiteSpace, lines: new Set([...r.getClientRects()].map(x => x.y)).size };
      });
      check(prose.whiteSpace !== "nowrap" && (width > 520 || prose.lines >= 2),
            `${width}: ordinary prose is allowed to wrap and does wrap when phone width requires it`);
      const owner = await page.locator("#sec-tasks .status > span:first-child").first().evaluate(n => {
        const r = document.createRange(); r.selectNode(n.firstChild);
        return { title: n.title, whiteSpace: getComputedStyle(n).whiteSpace, lines: new Set([...r.getClientRects()].map(x => x.y)).size };
      });
      check(owner.title === agent && owner.whiteSpace === "nowrap" && owner.lines === 1,
            `${width}: the task owner is one unbroken identifier with its complete title`);
      const names = await page.locator("#sec-team .member .name").first().evaluate(n => ({ width: n.clientWidth, textWidth: n.scrollWidth,
        title: n.title, overflow: getComputedStyle(n).textOverflow }));
      check(names.title === agent && (names.textWidth <= names.width + 1 || names.overflow === "ellipsis"),
            `${width}: the name never splits; if it does not fit, it elides and its title remains complete`);
      const opaqueId = await page.locator("tr.detail td .num[data-name-token]").first().evaluate(n => ({ title: n.title,
        text: n.textContent, whiteSpace: getComputedStyle(n).whiteSpace }));
      check(opaqueId.text.includes(jobId) && opaqueId.title.includes(jobId) && opaqueId.whiteSpace === "nowrap",
            `${width}: a long opaque job identifier protects a resource identifier with a full tooltip`);
      check(await page.locator(".wchip").nth(1).getAttribute("data-card") === "machine:default:worker.host.identifier",
            `${width}: the remote machine name targets its own details`);
      if (width === 320) {
        check(names.textWidth > names.width && names.overflow === "ellipsis" && names.title === agent,
              "at 320 px the long member name elides with its complete title, never a mid-word split");
        check(await page.evaluate(() => document.documentElement.scrollWidth <= window.innerWidth + 1),
              "the name ellipsis does not introduce horizontal page scroll");
      }
    }
    if (!(await page.locator("#sec-tasks").isVisible())) await page.click("#tasksbtn");
    await page.locator("#sec-tasks").waitFor({ state: "visible" });
    const png = await page.screenshot({ fullPage: true });
    if (dir) fs.writeFileSync(path.join(dir, "identifier-nowrap-320.png"), png);
    if (process.env.DASTEAM_TEST_SCREENSHOT_BASE64) console.log(`SCREENSHOT identifier-nowrap-320.png ${png.toString("base64")}`);
    console.log(`Identifier and numeric token Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8");
const server = http.createServer((req, res) => {
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const url = `http://127.0.0.1:${server.address().port}/`;
    const legacy = await browser.newPage();
    await legacy.route("**/events*", route => route.abort());
    await legacy.addInitScript(() => {
      if (!localStorage.getItem("dasteam-appearance")) {
        localStorage.setItem("dasteam-theme", "dark");
        localStorage.setItem("dasteam-palette", "solarized");
      }
    });
    await legacy.goto(url);
    let migrated = await legacy.evaluate(() => ({
      mode: appearance.mode, pairs: appearance.pairs,
      saved: JSON.parse(localStorage.getItem("dasteam-appearance")),
      oldTheme: localStorage.getItem("dasteam-theme"), oldPalette: localStorage.getItem("dasteam-palette"),
    }));
    check(migrated.mode === "dark", "legacy mode migrated");
    for (const phase of ["light", "dark"]) check(migrated.pairs[phase].page === "solarized" && migrated.pairs[phase].terminal === "solarized", `legacy ${phase} pair migrated`);
    check(migrated.saved.v === 1 && migrated.oldTheme === null && migrated.oldPalette === null, "new record saved and old keys removed");
    await legacy.reload();
    check(await legacy.evaluate(() => appearance.mode === "dark" && appearance.pairs.light.page === "solarized"), "migrated record survives reload");
    await legacy.close();

    const page = await browser.newPage();
    await page.emulateMedia({ colorScheme: "light" });
    await page.route("**/events*", route => route.abort());
    await page.goto(url);
    await page.evaluate(() => applySettings({ theme: "system", palette: "nord", layout: {} }));
    check(await page.evaluate(() => appearance.mode === "system" && appearance.pairs.light.page === "nord" && appearance.pairs.dark.terminal === "nord"), "configured palette fills both pairs");
    check(await page.locator("#palette").count() === 0 && await page.locator("#theme").count() === 0, "old theme and palette controls removed");
    check(await page.evaluate(() => {
      const reset = document.getElementById("layoutreset"), add = document.getElementById("addcol");
      return Boolean(reset.compareDocumentPosition(add) & Node.DOCUMENT_POSITION_FOLLOWING);
    }), "+ Column follows reset layout");

    await page.click("#appearance-btn");
    check(await page.locator("body").getAttribute("data-popup") === "appearance", "Appearance popup opens");
    check(await page.locator(".apair").count() === 2, "both pairs are visible");
    await page.evaluate(() => term.cards.set("probe", { xt: { options: {} } }));
    await page.selectOption("#appearance-light-page", "solarized");
    await page.selectOption("#appearance-light-terminal", "nord");
    await page.selectOption("#appearance-dark-page", "contrast");
    await page.selectOption("#appearance-dark-terminal", "default");
    await page.check('input[name="appearance-mode"][value="light"]');
    check(await page.locator('[data-appearance-pair="light"]').getAttribute("data-active") === "true", "Light selects the light pair");
    check(await page.locator('[data-appearance-pair="dark"]').getAttribute("data-active") === "false", "dark pair is not active in Light mode");
    check(await page.locator("html").getAttribute("data-palette") === "solarized", "page uses the independent page palette");
    check(await page.locator("html").getAttribute("data-terminal-palette") === "nord", "terminal uses the independent terminal palette");
    await page.waitForFunction(() => term.cards.get("probe").xt.options.theme.selectionBackground === "#d8dee9");
    const terminalBackground = await page.evaluate(() => ({
      actual: term.cards.get("probe").xt.options.theme.background,
      expected: cssColor("--bg", "nord"), term: cssColor("--term", "nord"),
    }));
    check(terminalBackground.actual === terminalBackground.expected,
          `default terminal background is the terminal palette background: ${JSON.stringify(terminalBackground)}`);
    await page.selectOption("#appearance-light-page", "contrast");
    check(await page.locator("html").getAttribute("data-palette") === "contrast", "page palette changes alone");
    check(await page.evaluate(() => term.cards.get("probe").xt.options.theme.selectionBackground === "#d8dee9"), "page edit leaves terminal palette unchanged");

    await page.check('input[name="appearance-mode"][value="system"]');
    await page.emulateMedia({ colorScheme: "dark" });
    await page.waitForFunction(() => document.documentElement.dataset.theme === "dark");
    check(await page.locator('[data-appearance-pair="dark"]').getAttribute("data-active") === "true", "System follows the OS dark preference");
    check(await page.locator("html").getAttribute("data-palette") === "contrast", "System selects the dark page palette");
    await page.check('input[name="appearance-mode"][value="light"]');
    check(await page.locator("html").getAttribute("data-theme") === "light", "Light overrides the OS preference");
    await page.check('input[name="appearance-mode"][value="dark"]');
    check(await page.locator("html").getAttribute("data-theme") === "dark", "Dark stays visible as an explicit radio choice");
    const beforeReload = await page.evaluate(() => JSON.parse(localStorage.getItem("dasteam-appearance")));
    await page.reload();
    const afterReload = await page.evaluate(() => JSON.parse(localStorage.getItem("dasteam-appearance")));
    check(JSON.stringify(beforeReload) === JSON.stringify(afterReload), "mode and both independent pairs persist unchanged");
    await page.click("#appearance-btn");
    check(await page.locator("#appearance-light-page").inputValue() === "contrast" && await page.locator("#appearance-light-terminal").inputValue() === "nord", "popup restores edited pair members");

    await page.click("#appearanceclose");
    await page.setViewportSize({ width: 375, height: 812 });
    await page.click("#filterbtn");
    await page.click("#appearance-btn");
    check(await page.locator("#appearancecard").isVisible(), "Appearance opens from the phone Filter sheet");
    check(await page.locator('[data-appearance-pair="light"]').isVisible() && await page.locator('[data-appearance-pair="dark"]').isVisible(), "phone sheet retains both pairs");
    const box = await page.locator("#appearancecard").boundingBox();
    check(box.x >= 0 && box.x + box.width <= 375, "phone sheet fits the viewport");
    await page.evaluate(() => term.cards.set("probe", { xt: { options: {} } }));
    const adopted = [
      { id: "rose-pine", day: { bg: "#faf4ed", text: "#575279", selection: "#dfdad9", selectionText: "#575279" }, night: { bg: "#191724", text: "#e0def4", selection: "#403d52", selectionText: "#e0def4" } },
      { id: "dracula", day: { bg: "#fffbeb", text: "#1f1f1f", selection: "#cfcfde", selectionText: "#1f1f1f" }, night: { bg: "#282a36", text: "#f8f8f2", selection: "#44475a", selectionText: "#f8f8f2" } },
      { id: "gruvbox", day: { bg: "#fbf1c7", text: "#3c3836", selection: "#bdae93", selectionText: "#3c3836" }, night: { bg: "#282828", text: "#ebdbb2", selection: "#665c54", selectionText: "#ebdbb2" } },
      { id: "everforest", day: { bg: "#fdf6e3", text: "#5c6a72", selection: "#eaedc8", selectionText: "#5c6a72" }, night: { bg: "#2d353b", text: "#d3c6aa", selection: "#543a48", selectionText: "#d3c6aa" } },
      { id: "catppuccin", day: { bg: "#eff1f5", text: "#4c4f69", selection: "#dc8a78", selectionText: "#eff1f5" }, night: { bg: "#1e1e2e", text: "#cdd6f4", selection: "#f5e0dc", selectionText: "#1e1e2e" } },
      { id: "tokyo-night", day: { bg: "#e1e2e7", text: "#3760bf", selection: "#b7c1e3", selectionText: "#3760bf" }, night: { bg: "#1a1b26", text: "#c0caf5", selection: "#283457", selectionText: "#c0caf5" } },
    ];
    const rgb = hex => "rgb(" + [1, 3, 5].map(i => parseInt(hex.slice(i, i + 2), 16)).join(", ") + ")";
    for (const item of adopted) for (const mode of ["day", "night"]) {
      const phase = mode === "day" ? "light" : "dark", expected = item[mode];
      await page.check(`input[name="appearance-mode"][value="${phase}"]`);
      await page.selectOption(`#appearance-${phase}-page`, item.id);
      await page.selectOption(`#appearance-${phase}-terminal`, item.id);
      await page.waitForFunction(selection => term.cards.get("probe").xt.options.theme.selectionBackground === selection, expected.selection);
      const actual = await page.evaluate(id => {
        const selected = getComputedStyle(document.body, "::selection"), terminal = term.cards.get("probe").xt.options.theme;
        return { pageBackground: getComputedStyle(document.body).backgroundColor, pageText: getComputedStyle(document.body).color,
                 selectionBackground: selected.backgroundColor, selectionForeground: selected.color,
                 terminalBackground: terminal.background, expectedTerminalBackground: cssColor("--term", id),
                 terminalForeground: terminal.foreground, terminalSelectionBackground: terminal.selectionBackground,
                 terminalSelectionForeground: terminal.selectionForeground };
      }, item.id);
      const label = `${item.id} ${mode}`;
      check(actual.pageBackground === rgb(expected.bg), `${label} page background`);
      check(actual.pageText === rgb(expected.text), `${label} page text`);
      // The palette's selection pair as published where it reads (4.5:1), else its colour with text that
      // does (selectionPair; test_selected_text_reads_in_every_palette measures it as painted).
      const reads = (fg, bg) => page.evaluate(([fg, bg]) => contrastRatio(fg, bg) >= 4.5, [fg, bg]);
      const published = await reads(expected.selectionText, expected.selection);
      const hexOf = css => "#" + css.match(/\d+/g).slice(0, 3).map(v => Number(v).toString(16).padStart(2, "0")).join("");
      check(actual.selectionBackground === rgb(expected.selection), `${label} page selection background`);
      check(published ? actual.selectionForeground === rgb(expected.selectionText) : await reads(hexOf(actual.selectionForeground), expected.selection),
            `${label} page selection text`);
      check(actual.terminalBackground === actual.expectedTerminalBackground, `${label} terminal background resolves its palette`);
      check(actual.terminalForeground === expected.text, `${label} terminal text`);
      check(actual.terminalSelectionBackground === expected.selection, `${label} terminal selection background`);
      check(published ? actual.terminalSelectionForeground === expected.selectionText : await reads(actual.terminalSelectionForeground, expected.selection),
            `${label} terminal selection text`);
    }
    console.log(`Appearance Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

TEAM_SELECT_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8");
const snapshot = {
  t: 2000, clock: "10:25 PST", timezone: "America/Los_Angeles", token: "", page: "team-select-test",
  ui: { layout: { top: ["queue", "prs", "alerts", "tasks", "team", "messages"] } },
  host: { cpu_busy_pct: 0, cores_effective: 1, runq: 0, mem_used_gib: 0, mem_total_gib: 1,
          mem_headroom_gib: 1, mem_slab_gib: 0, disk_summary: "", swap_out_mib_s: 0, pressure_level: "normal" },
  queue: { running: 0, ready: 0, delivered: null, workers: [], mem: null, model: {} },
  roster: [], jobs: [], prs: [], alerts: [], managed: [], mail: null, questions: [],
  messages: ["alpha", "beta"].map((topic, i) => ({ id: i + 1, topic, time: "10:20", sender_disp: "Alice", kind: "note",
    priority: "normal", subject: `${topic}-message`, to: [], cc: [], broadcast: false })),
  tasks: ["alpha", "beta"].map((topic, i) => ({ id: i + 1, topic, state: "assigned", priority: "medium", kind: "task",
    title: `${topic}-task`, owner_disp: "Alice", updated_at: 1990, summary: "", pr: null })),
};
const server = http.createServer((req, res) => {
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    page.on("pageerror", error => console.error("Page error:", error));
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(s => accept(s), snapshot);
    check(await page.locator("#teamselect").count() === 1 && await page.locator("#teamselect").evaluate(e => e.tagName) === "SELECT"
          && await page.locator("#chips").count() === 0, "one native select and no team-button container");
    check(await page.locator("#teamselect option").allTextContents().then(xs => xs.join(",")) === "all teams,alpha,beta",
          "all teams precedes sorted team options");
    check(await page.locator("#mcount").textContent() === "2" && await page.locator("#tcount").textContent() === "2",
          "all teams initially shows both messages and tasks");
    await page.selectOption("#teamselect", "alpha");
    check(await page.evaluate(() => ui.topic === "alpha" && localStorage.getItem("dasteam-topic") === "alpha")
          && await page.locator("#filterbadge").textContent() === "alpha", "selection uses setTopic persistence and the header badge");
    check(await page.locator("#mcount").textContent() === "1" && await page.locator("#tcount").textContent() === "1",
          "selection filters message and task sections");
    const subjects = await page.locator("#messages .subj").allTextContents();
    check(subjects.length === 1 && subjects[0] === "alpha-message", "the filtered card leaves only the selected team's content");
    await page.reload();
    await page.evaluate(s => accept(s), snapshot);
    check(await page.locator("#teamselect").inputValue() === "alpha" && await page.evaluate(() => ui.topic === "alpha"),
          "reload restores the stored selected option");
    check(await page.locator("#mcount").textContent() === "1" && await page.locator("#tcount").textContent() === "1"
          && (await page.locator("#messages .subj").allTextContents()).join() === "alpha-message",
          "reload keeps sections filtered");
    await page.selectOption("#teamselect", "");
    check(await page.evaluate(() => ui.topic === null && localStorage.getItem("dasteam-topic") === "")
          && await page.locator("#mcount").textContent() === "2" && await page.locator("#tcount").textContent() === "2",
          "all teams is the one clear action");
    await page.setViewportSize({ width: 375, height: 812 });
    await page.click("#filterbtn");
    const phoneBox = await page.locator("#teamselect").boundingBox();
    check(await page.locator("body").getAttribute("data-popup") === "filter" && await page.locator("#teamselect").isVisible()
          && phoneBox.x >= 0 && phoneBox.x + phoneBox.width <= 375, "the Filter sheet keeps the native select inside the phone viewport");
    await page.selectOption("#teamselect", "beta");
    check(await page.locator("#teamselect").inputValue() === "beta" && await page.evaluate(() => ui.topic === "beta")
          && await page.locator("body").getAttribute("data-popup") === "filter", "phone selection commits without closing the sheet");
    await page.click("#filterclose");
    check(await page.locator("#filterbadge").textContent() === "beta" && await page.locator("#mcount").textContent() === "1"
          && (await page.locator("#messages .subj").allTextContents()).join() === "beta-message",
          "phone selection remains visible in the header and filtered card");
    console.log(`Team select Chromium checks: ${checks}/12`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

HEADER_SPACING_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
const html = fs.readFileSync(process.env.DASTEAM_TEST_HTML || process.argv[1], "utf8");
const server = http.createServer((req, res) => {
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(() => {
      for (const id of ["mailbtn", "qbtn"]) document.getElementById(id).hidden = false;
      renderFilters({ roster: [{ topics: ["alpha", "beta"] }], messages: [], clock: "11:50 PST" });
    });
    const measure = scope => page.evaluate(scope => {
      const gapLimit = parseFloat(getComputedStyle(document.documentElement).getPropertyValue("--header-gap")) || 8;
      const controls = [...document.querySelector(scope).querySelectorAll("button, select, #clock")]
        .filter(e => e.getClientRects().length && !e.hidden)
        .map(e => { const r = e.getBoundingClientRect(); return { id: e.id || e.textContent.trim(),
          x: r.x, y: r.y, right: r.right, bottom: r.bottom, width: r.width, height: r.height }; });
      const groups = new Map();
      for (const r of controls) {
        const key = Math.round((r.y + r.height / 2) / 8);
        if (!groups.has(key)) groups.set(key, []);
        groups.get(key).push(r);
      }
      const rows = [...groups.values()].map(row => row.sort((a, b) => a.x - b.x)), gaps = [];
      for (const row of rows) for (let i = 1; i < row.length; i++) {
        gaps.push({ between: `${row[i - 1].id}|${row[i].id}`, px: Math.round((row[i].x - row[i - 1].right) * 100) / 100 });
      }
      return { scope, width: innerWidth, gapLimit, rows: rows.map(row => row.map(r => r.id)),
               gaps, outside: controls.filter(r => r.x < -0.5 || r.right > innerWidth + 0.5).map(r => r.id) };
    }, scope);
    const dir = process.env.DASTEAM_TEST_SCREENSHOT_DIR, label = process.env.DASTEAM_TEST_SCREENSHOT_LABEL || "measurement";
    if (dir) fs.mkdirSync(dir, { recursive: true });
    const shot = async width => {
      if (dir) await page.screenshot({ path: path.join(dir, `header-spacing-${label}-${width}.png`) });
    };
    const results = [];
    for (const width of [1440, 1024]) {
      await page.setViewportSize({ width, height: 700 });
      await page.evaluate(() => placePageActions(false));
      results.push(await measure("header"));
      await shot(width);
    }
    await page.setViewportSize({ width: 390, height: 812 });
    await page.evaluate(() => placePageActions(true));
    results.push(await measure("header"));
    await shot(390);
    await page.click("#filterbtn");
    results.push(await measure("#filters"));
    if (dir) await page.screenshot({ path: path.join(dir, `header-spacing-${label}-390-sheet.png`) });
    for (const r of results) console.log("Header spacing", JSON.stringify(r));
    const gaps = results.flatMap(r => r.gaps.map(g => ({ ...g, width: r.width, scope: r.scope, limit: r.gapLimit })));
    console.log(`Header adjacent gaps: ${gaps.map(g => `${g.width}px ${g.scope} ${g.between}=${g.px}`).join("; ")}`);
    const wrong = gaps.filter(g => g.px < -0.01 || g.px > g.limit + 0.01);
    if (!process.env.DASTEAM_TEST_SCREENSHOT_ONLY) {
      assert.deepEqual(wrong, [], "every adjacent control gap is nonnegative and at most --header-gap");
      assert.deepEqual(results.flatMap(r => r.outside.map(id => ({ width: r.width, scope: r.scope, id }))), [],
                       "no control leaves its viewport");
      console.log(`Header spacing Chromium layouts: ${results.length}/4 (1440, 1024, 390, phone sheet), ${gaps.length} adjacent gaps`);
    } else console.log("Header screenshot measurements only; no verdict");
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""


FILES_BROWSER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const requests = [], files = new Map([
  ["documents/note.txt", "/workspace/documents/note.txt"],
  ["/workspace/documents/note.txt", "/workspace/documents/note.txt"],
  ["/workspace/documents/guide.md", "/workspace/documents/guide.md"],
  ["/workspace/documents/large.txt", "/workspace/documents/large.txt"],
  ["/workspace/documents/outside.md", "/outside/outside.md"],
]);
let note = { text: "alpha\nbeta\ngamma\n", version: "first" };
const listings = new Map([
  ["", { path: "/workspace", entries: [{ name: "documents", dir: true }, { name: "README.txt", dir: false, size: 12 }] }],
  ["/workspace/documents", { path: "/workspace/documents", entries: [
    { name: "note.txt", dir: false, size: 17 }, { name: "guide.md", dir: false, size: 9 },
    { name: "large.txt", dir: false, size: 2 ** 21 }, { name: "outside.md", dir: false, size: 11 },
  ] }],
]);
const file = (path, data, truncated = false) => ({ path, ...data, size: truncated ? 2 ** 21 : Buffer.byteLength(data.text), truncated });
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  if (url.pathname === "/term/demo/Alice/list") {
    const requested = url.searchParams.get("path");
    requests.push({ kind: "list", path: requested, token: req.headers["x-dasteam-token"] });
    const listing = listings.get(requested);
    res.setHeader("content-type", "application/json");
    if (!listing) { res.writeHead(404); res.end(JSON.stringify({ error: "no such directory" })); }
    else res.end(JSON.stringify(listing));
    return;
  }
  if (url.pathname === "/term/demo/Alice/file") {
    res.setHeader("content-type", "application/json");
    if (req.method === "POST") {
      let body = "";
      req.setEncoding("utf8");
      req.on("data", chunk => { body += chunk; });
      req.on("end", () => {
        const data = JSON.parse(body);
        requests.push({ kind: "save", token: req.headers["x-dasteam-token"], ...data });
        if (data.path !== "/workspace/documents/note.txt" || data.version !== note.version) {
          res.writeHead(409); res.end(JSON.stringify({ error: "file changed" })); return;
        }
        note = { text: data.text, version: note.version + "-next" };
        res.end(JSON.stringify(file(data.path, note)));
      });
      return;
    }
    const requested = url.searchParams.get("path");
    requests.push({ kind: "file", path: requested, token: req.headers["x-dasteam-token"] });
    if (!files.has(requested)) { res.writeHead(404); res.end(JSON.stringify({ error: "no such file" })); }
    else if (requested.endsWith("guide.md")) res.end(JSON.stringify(file(requested, { text: "# Guide\r\n", version: "guide" })));
    else if (requested.endsWith("large.txt")) res.end(JSON.stringify(file(requested, { text: "file preview", edit_error: "File is too large to edit" }, true)));
    else if (requested.endsWith("outside.md")) res.end(JSON.stringify(file("/outside/outside.md", {
      text: "# Outside\n", edit_error: "/outside/outside.md is outside the member's working directory or scratch folder"
    })));
    else res.end(JSON.stringify(file(files.get(requested), note)));
    return;
  }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    await twoColumns(page, ["alpha", "beta", "t"]);
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    // A real member card, attached through the production xterm path; only its bridge responses
    // are fixtures. Every file view below is entered by a DOM click, never by calling openDir/openFile.
    await page.evaluate(() => {
      snap = { token: "browser-token" };
      const c = termCard("demo", "Alice");
      term.cards.set(c.id, c);
      layoutStore(layoutOpen(layoutRec(), c.id, true));
    });
    await page.evaluate(async () => {
      const c = term.cards.get(termId("demo", "alice"));
      const attached = termAttach(c);
      layoutUpdate();
      await attached;
      layoutUpdate();
    });
    await page.waitForFunction(() => {
      const c = term.cards.get(termId("demo", "alice"));
      return c.xt && c.box.isConnected && c.xt.cols >= 40 && c.xt.rows >= 5;
    });

    await page.locator(".tcard").getByRole("button", { name: "Files", exact: true }).click();
    await page.waitForFunction(() => fileView.open && fileView.kind === "dir" && fileView.path === "/workspace");
    check(await page.locator("#sec-file").isVisible(), "the card's Files button opens its working directory");
    const rootNames = await page.locator("#filebody .fname").allTextContents();
    check(rootNames.includes("documents") && rootNames.includes("README.txt"), "the real directory response renders directory and file entries");
    check(requests.length === 1 && requests[0].kind === "list" && requests[0].path === "" && requests[0].token === "browser-token",
          "Files requests the member's working directory with the page token");
    await page.locator("#filebody .fent").filter({ hasText: "documents" }).click();
    await page.waitForFunction(() => fileView.kind === "dir" && fileView.path === "/workspace/documents");
    check(await page.locator("#fileinfo").textContent() === "4 entries" && await page.locator("#fileback").isVisible(),
          "a directory entry navigates in place and creates Back history");
    check((await page.locator("#filebody .fname").allTextContents()).includes("note.txt"), "the nested directory renders its served entries");
    await page.locator("#filebody .fent").filter({ hasText: "note.txt" }).click();
    await page.waitForFunction(() => fileView.kind === "file" && fileView.path === "/workspace/documents/note.txt");
    check(await page.locator("#filepath").textContent() === "/workspace/documents/note.txt" && await page.locator("#fileinfo").textContent() === "3 lines",
          "a file entry opens the file at its resolved path");
    check((await page.locator("#filebody .fl").allTextContents()).join("") === "alpha\nbeta\ngamma\n", "the served file's lines render in the file card");
    await page.click("#filefiles");
    await page.waitForFunction(() => fileView.kind === "dir" && fileView.path === "/workspace/documents");
    check(await page.locator("#filebody .fname").filter({ hasText: "note.txt" }).count() === 1, "the file card's Files button returns to its directory");
    await page.click("#fileback");
    await page.waitForFunction(() => fileView.kind === "file" && fileView.path === "/workspace/documents/note.txt");
    check(await page.locator("#filebody .fl").count() === 3, "Back returns from the directory to the file");
    await page.click("#fileback");
    await page.waitForFunction(() => fileView.kind === "dir" && fileView.path === "/workspace/documents");
    check(await page.locator("#filebody .fname").filter({ hasText: "note.txt" }).count() === 1, "Back returns from the file to its directory");
    await page.click("#fileclose");
    await page.waitForFunction(() => !fileView.open);
    check(await page.locator(".tcard").isVisible(), "closing Files leaves the terminal card available");

    const write = text => page.evaluate(async text => {
      const c = term.cards.get(termId("demo", "alice"));
      await new Promise(resolve => c.xt.write(text, resolve));
      // Fixture bytes bypass the session socket; flush xterm's parsed rows before pointing at them.
      c.xt.refresh(0, c.xt.rows - 1);
    }, text);
    const linkRect = text => page.evaluate(text => {
      const c = term.cards.get(termId("demo", "alice")), b = c.xt.buffer.active;
      for (let y = 0; y < b.length; y++) {
        const line = b.getLine(y)?.translateToString(true) || "", x = line.indexOf(text);
        if (x < 0) continue;
        const r = c.xt.element.querySelector(".xterm-screen").getBoundingClientRect();
        const cellWidth = r.width / c.xt.cols, cellHeight = r.height / c.xt.rows;
        return { x: r.x + (x + text.length / 2) * cellWidth, y: r.y + (y - b.baseY + 0.5) * cellHeight,
                 width: text.length * cellWidth, height: cellHeight };
      }
      return null;
    }, text);
    const clickLink = async text => {
      await page.waitForFunction(text => {
        const c = term.cards.get(termId("demo", "alice")), b = c.xt.buffer.active;
        return Array.from({ length: b.length }, (_, y) => b.getLine(y)?.translateToString(true) || "").some(line => line.includes(text));
      }, text);
      await page.locator(".tcard .xterm-screen").waitFor({ state: "visible" });
      const rect = await linkRect(text);
      check(rect && rect.width > 0 && rect.height > 0, `${text} has a visible terminal cell range`);
      await page.mouse.move(rect.x, rect.y);
      await page.waitForFunction(() => term.cards.get(termId("demo", "alice")).overLink !== null);
      await page.locator(".tcard .xterm-cursor-pointer").waitFor({ state: "attached", timeout: 5000 });
      check(await page.locator(".tcard .xterm-cursor-pointer").count() > 0, `${text} shows xterm's hover pointer`);
      await page.mouse.down(); await page.mouse.up();
      await page.waitForFunction(() => [...fileCards.values()].some(fc => fc.open && fc.kind === "file" && fc.path === "/workspace/documents/note.txt")
                                    && document.querySelectorAll(".fcard .filebody .fl").length === 3);
    };
    const noteCard = page.locator('.fcard[data-file-card$=":/workspace/documents/note.txt"]');
    await write("read documents/note.txt:2:3 now\r\n");
    await clickLink("documents/note.txt:2:3");
    check(await noteCard.locator(".fileinfo").textContent() === "3 lines · line 2", "a terminal path opens at its line");
    check(await noteCard.locator(".filebody .fl.hit").getAttribute("data-n") === "2" && await noteCard.locator(".filebody .fl.hit").textContent() === "beta\n",
          "the target source line is highlighted in the real file view");
    const relative = requests.filter(r => r.kind === "file" && r.path === "documents/note.txt");
    check(relative.length === 1 && relative[0].token === "browser-token", "the path link preserves its relative path and page token in the file request");
    await noteCard.locator(".fileclose").click();
    await page.waitForFunction(() => fileCards.size === 0);

    const absoluteBefore = requests.filter(r => r.kind === "file" && r.path === "/workspace/documents/note.txt").length;
    await write("\u001b]8;;file:///workspace/documents/note.txt\u0007linked note\u001b]8;;\u0007\r\n");
    await clickLink("linked note");
    check(await noteCard.locator(".filebody .fl").count() === 3, "a file:// OSC 8 hyperlink opens the same real file view");
    const absolute = requests.filter(r => r.kind === "file" && r.path === "/workspace/documents/note.txt");
    check(absolute.length === absoluteBefore + 1 && absolute[absolute.length - 1].token === "browser-token",
          "the file:// link requests its absolute path with the page token");

    const dirCard = page.locator('.fcard[data-file-card^="file:dir:"]');
    const edit = noteCard.locator("textarea.fedit");
    const openEntry = name => dirCard.locator(".filebody .fent").filter({ hasText: name }).click();
    const startEdit = (card = noteCard) => card.locator(".fileedit").click();
    const closeEditor = (card = noteCard) => card.locator(".fileclose").click();
    await startEdit();
    check(await edit.inputValue() === note.text, "Edit starts with the original text, including its final newline");
    check(await noteCard.locator(".filesave").isDisabled(), "Save is disabled before an edit");
    await edit.fill("saved text\nwithout a final newline");
    check(await noteCard.locator(".filedirty").isVisible(), "editing marks unsaved changes");
    let prompt = "";
    const replyToPrompt = (accept) => page.once("dialog", dialog => {
      prompt = dialog.message();
      return accept ? dialog.accept() : dialog.dismiss();
    });
    replyToPrompt(false);
    await closeEditor();
    check(prompt.includes("unsaved changes") && await edit.inputValue() === "saved text\nwithout a final newline",
          "cancelling Close keeps the source and the draft");
    replyToPrompt(false);
    await page.evaluate(() => location.reload());
    check(await edit.isVisible(), "cancelling browser reload keeps the draft");
    await edit.press("Control+s");
    await noteCard.locator(".fileedit").waitFor();
    check(requests.at(-1).kind === "save" && requests.at(-1).token === "browser-token"
          && requests.at(-1).path === "/workspace/documents/note.txt" && requests.at(-1).version === "first"
          && note.text === "saved text\nwithout a final newline", "Ctrl-S sends the path, version and editor bytes with the dashboard token");
    await noteCard.locator(".filefiles").click();
    await dirCard.waitFor();
    await noteCard.locator(".fileclose").click();
    await openEntry("note.txt");
    await startEdit();
    check(await edit.inputValue() === note.text, "reopening the file fetches the saved text");
    await edit.fill("draft");
    note = { text: "changed elsewhere\n", version: "external" };
    await noteCard.locator(".filesave").click();
    await noteCard.getByRole("button", { name: "Reload file" }).waitFor();
    check(requests.at(-1).version === "first-next", "the next save uses the updated version");
    check(await edit.inputValue() === "draft" && await noteCard.getByText("The file changed on disk.", { exact: false }).isVisible()
          && await noteCard.locator(".filesave").isDisabled() && note.text === "changed elsewhere\n",
          "409 explains the conflict, keeps the draft and prevents overwriting");
    await page.context().grantPermissions(["clipboard-read", "clipboard-write"]);
    await noteCard.getByRole("button", { name: "Copy changes" }).click();
    check(await page.evaluate(() => navigator.clipboard.readText()) === "draft", "conflict copy writes the draft to the clipboard");
    await noteCard.getByText("Changes copied.", { exact: false }).waitFor();
    await edit.fill("newer draft");
    const conflictMessage = noteCard.getByText("The file changed on disk.", { exact: false });
    check(await conflictMessage.isVisible(), "typing clears the notice for a completed copy");
    await page.evaluate(() => {
      navigator.clipboard.writeText = text => new Promise(resolve => {
        window.finishCopy = () => { resolve(); return text; };
      });
    });
    await noteCard.getByRole("button", { name: "Copy changes" }).click();
    await edit.fill("latest draft");
    check(await page.evaluate(() => window.finishCopy()) === "newer draft", "pending copy uses the draft at the time of the click");
    check(await conflictMessage.isVisible() && await noteCard.getByRole("button", { name: "Copy changes" }).isVisible()
          && await noteCard.getByRole("button", { name: "Reload file" }).isVisible(), "pending copy cannot report success for a newer draft or remove conflict actions");
    replyToPrompt(true);
    await noteCard.getByRole("button", { name: "Reload file" }).click();
    await noteCard.locator(".fileedit").waitFor();
    check(await noteCard.getByText("changed elsewhere", { exact: true }).isVisible(), "conflict reload shows the current saved file");
    await startEdit();
    await edit.fill("new uncommitted wording");
    await noteCard.locator(".filediscard").click();
    check(await noteCard.getByText("changed elsewhere", { exact: true }).isVisible(), "Discard restores the saved view");

    await openEntry("large.txt");
    const largeCard = page.locator('.fcard[data-file-card$=":/workspace/documents/large.txt"]');
    await largeCard.getByText("file preview", { exact: true }).waitFor();
    const reason = largeCard.locator(".fileeditreason");
    check(await largeCard.locator(".fileedit").isHidden() && await reason.isVisible()
          && (await reason.textContent()).includes("File is too large to edit")
          && !(await largeCard.locator(".fileinfo").textContent()).includes("File is too large to edit"),
          "truncated files hide Edit and show the reason where Edit would be");
    const largeBoxes = await largeCard.evaluate(sec => {
      const box = sel => sec.querySelector(sel).getBoundingClientRect();
      return {
        adjacent: sec.querySelector(".fileedit").nextElementSibling === sec.querySelector(".fileeditreason")
          && sec.querySelector(".fileeditreason").parentElement === sec.querySelector(".fileedit").parentElement,
        files: box(".filefiles"), reason: box(".fileeditreason"), close: box(".fileclose"),
        header: sec.querySelector("h2").getBoundingClientRect(),
      };
    });
    const visuallyAfter = (a, b) => b.top >= a.bottom - 1 || b.left >= a.right - 1;
    check(largeBoxes.adjacent && largeBoxes.reason.width > 0 && largeBoxes.reason.height > 0
          && visuallyAfter(largeBoxes.files, largeBoxes.reason) && visuallyAfter(largeBoxes.reason, largeBoxes.close)
          && largeBoxes.reason.right <= largeBoxes.header.right + 1,
          "the non-editable reason sits in the Edit button slot between Files and Close inside the header");
    await openEntry("outside.md");
    const outsideCard = page.locator('.fcard[data-file-card$=":/workspace/documents/outside.md"]');
    await outsideCard.getByRole("heading", { name: "Outside", exact: true }).waitFor();
    const outReason = outsideCard.locator(".fileeditreason");
    check(await outsideCard.locator(".fileedit").isHidden() && await outReason.isVisible()
          && (await outReason.textContent()) === "Read-only: outside the member's working directory or scratch folder",
          "outside Markdown files show the non-editable reason where Edit would be in rendered view");
    await outsideCard.locator(".filemode").click();
    check(await outsideCard.locator(".fileedit").isHidden() && await outReason.isVisible()
          && (await outReason.textContent()) === "Read-only: outside the member's working directory or scratch folder",
          "outside Markdown files keep the non-editable reason visible in source view");
    await openEntry("guide.md");
    const guideCard = page.locator('.fcard[data-file-card$=":/workspace/documents/guide.md"]');
    await guideCard.getByRole("heading", { name: "Guide", exact: true }).waitFor();
    check(await guideCard.locator(".fileedit").isHidden() && await guideCard.locator(".fileeditreason").isHidden(), "rendered Markdown has no Edit button and no false reason");
    await guideCard.locator(".filemode").click();
    await startEdit(guideCard);
    const guideEdit = guideCard.locator("textarea.fedit");
    check(await guideCard.locator(".filesave").isDisabled(), "opening CRLF source does not mark it edited");
    const draft = "# Guide\n\nEdit documentation in the source view.\n\n"
      + "This line wraps in the editor when the card is narrow. ".repeat(9) + "\n";
    await guideEdit.fill(draft);
    const shots = process.env.DASTEAM_TEST_FILE_EDIT_SCREENSHOTS;
    const checkWidth = async (width, height, name) => {
      await page.setViewportSize({ width, height });
      if (shots) await page.screenshot({ path: path.join(shots, `file-edit-${name}.png`) });
      check(await guideEdit.evaluate(e => e.clientWidth === e.parentElement.clientWidth && e.scrollWidth === e.clientWidth),
            `${name} editor fills the card and wraps long lines`);
      if (name === "phone") {
        const layout = await guideCard.evaluate(sec => {
          window.scrollTo(1000, scrollY);
          const card = sec.getBoundingClientRect();
          return { scrollX, left: card.left, right: card.right, viewport: document.documentElement.clientWidth };
        });
        check(layout.scrollX === 0 && layout.left >= 0 && layout.right <= layout.viewport,
              `phone page cannot scroll horizontally and the card fits the viewport: ${JSON.stringify(layout)}`);
      }
      for (const sel of [".filesave", ".filediscard"]) {
        const box = await guideCard.locator(sel).boundingBox();
        check(box && box.x >= 0 && box.x + box.width <= width && box.y >= 0 && box.y + box.height <= height,
              `${name} ${sel} is reachable in the header`);
      }
    };
    await checkWidth(1440, 900, "desktop");
    await checkWidth(375, 812, "phone");
    console.log(`Files, terminal links and editing Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

MEMBER_REMOVE_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2], requests = [];
const snapshot = {
  t: 2000, clock: "13:00 PST", timezone: "America/Los_Angeles", token: "browser-token", page: "remove-test",
  ui: { team: "alpha", layout: { top: ["team", "queue", "prs", "alerts", "tasks", "messages"] } },
  host: { cpu_busy_pct: 0, cores_effective: 1, runq: 0, mem_used_gib: 0, mem_total_gib: 1,
          mem_headroom_gib: 1, mem_slab_gib: 0, disk_summary: "", swap_out_mib_s: 0, pressure_level: "normal" },
  queue: { running: 0, ready: 0, delivered: null, workers: [], mem: null, model: {} },
  roster: [], jobs: [], prs: [], alerts: [], messages: [], tasks: [], mail: null, questions: [],
  managed: [{ topic: "alpha", host: "central", online: true, shells: [], members: [
    { name: "Ares", cli: "claude", role: "developer", model: "opus", host: "satellite", state_known: true,
      session: { running: false, exit_status: 1, exit_reason: "exit", activity: 100 } }] }],
};
let refuse = true;
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  if (url.pathname === "/term/alpha/Ares/control" && req.method === "POST") {
    let body = ""; req.on("data", chunk => { body += chunk; });
    req.on("end", () => {
      requests.push({ path: url.pathname, body: JSON.parse(body), token: req.headers["x-dasteam-token"], origin: req.headers.origin });
      res.setHeader("content-type", "application/json");
      res.writeHead(refuse ? 400 : 200);
      res.end(JSON.stringify(refuse ? { error: "Ares has not retired (`msg retire --as Ares`, or `remove --force`)" } : { name: "Ares" }));
    });
    return;
  }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    page.on("pageerror", error => console.error("Page error:", error));
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(s => accept(s), snapshot);
    await page.locator(".asleepfold button").click();
    const row = page.locator(".tmember").filter({ hasText: "Ares" });
    await row.waitFor();
    const rowRemove = row.locator("button.tstart").last();
    // The row has Remove; its exit state and execution host are in its accessible name and its hover card.
    check(await rowRemove.isVisible() && (await row.getAttribute("aria-label")).includes("exited (1)")
          && (await row.getAttribute("aria-label")).includes("on satellite"), "the SSH-hosted asleep row names its exit state and has Remove");
    await row.locator(".mname").hover();
    await page.locator("#card.on.mhover").waitFor();
    check((await page.locator("#card").textContent()).includes("exited (1)") && (await page.locator("#card").textContent()).includes("satellite"),
          "the row's hover card shows the exit state and the execution host");
    await page.mouse.move(0, 0);
    await page.evaluate(() => hideCard());
    await row.click();
    await page.waitForFunction(() => {
      const c = term.cards.get(termId("alpha", "ares"));
      return c && c.open && c.xt && c.box.isConnected;
    });
    const cardRemove = page.locator(".tcard .tbtns button").last();
    check(await cardRemove.isVisible(), "Remove is visible on the exited terminal card too");
    await page.evaluate(() => { window.removedCard = term.cards.get(termId("alpha", "ares")); });

    await rowRemove.click();
    check(await rowRemove.textContent() === "confirm remove Ares" && requests.length === 0,
          "the first row click names Ares for confirmation and sends nothing");
    await rowRemove.click();
    await page.waitForFunction(() => !window.removedCard.busy);
    check(requests[0].body.action === "remove" && requests[0].body.fresh === false && !("force" in requests[0].body)
          && requests[0].token === "browser-token" && requests[0].origin === `http://127.0.0.1:${server.address().port}`,
          "row refusal uses the authenticated existing control route without force");
    check((await page.locator(".tmember .tnote.bad").textContent()).includes("Ares has not retired")
          && (await page.locator(".tcard .tnote.bad").textContent()).includes("remove --force")
          && await row.count() === 1 && await page.locator(".tcard").count() === 1,
          "the active-session refusal explains itself on row and card and removes nothing");
    await cardRemove.click();
    check(await cardRemove.textContent() === "confirm remove Ares" && requests.length === 1,
          "the exited card also requires name-bearing confirmation before removal");
    refuse = false;
    await cardRemove.click();
    await page.waitForFunction(() => !window.removedCard.busy);
    check(requests.every(r => r.body.action === "remove" && r.body.fresh === false && !("force" in r.body))
          && (await page.locator(".tcard .tnote").first().textContent()) === "removed Ares",
          "success reuses the same no-force request and names the removed member");
    await page.evaluate(s => accept(s), { ...snapshot, managed: [{ ...snapshot.managed[0], members: [] }] });
    check(await page.evaluate(() => !term.cards.has(termId("alpha", "ares")) && !window.removedCard.box.isConnected),
          "the next snapshot drops the removed member's card");
    check(await row.count() === 0 && await page.locator(".tcard").count() === 0,
          "the asleep row and exited card both disappear from the page");
    console.log(`Asleep member removal Chromium checks: ${checks}/9`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

WORKER_METRICS_BROWSER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8");
const wave = (base, amplitude) => Array.from({ length: 120 }, (_, i) => base + amplitude * Math.sin(i / 11));
const swap = [...Array(118).fill(null), 1024, 2048];
const snapshot = {
  t: 2000, clock: "12:30 PST", timezone: "America/Los_Angeles", token: "metrics-token", page: "metrics-test",
  ui: { layout: { top: ["queue", "machines", "jobs", "team", "messages", "tasks", "prs", "alerts"] } },
  host: { machine_name: "dashboard", cpu_busy_pct: 25.0, cores_effective: 4, runq: 0, mem_used_gib: 40.0,
          mem_total_gib: 64.0, mem_headroom_gib: 20.0, mem_slab_gib: 4.0, mem_avail_gib: 24.0,
          disk_summary: "100g/500g free", swap_out_mib_s: 2048, pressure_level: "normal" },
  queue: { name: "default", running: 0, ready: 0, delivered: null, mem: { shards: 3.5, services: 2, local: 6.5, rest: 28, slab: 4 },
           workers: [{ name: "dashboard", queue: "default", machine: "dashboard", online: true, running: 0, cpu_meas: 1, cpu_budget: 4, jobs: [] },
                     { name: "worker-b", queue: "default", machine: "worker-b-host", online: true, running: 0,
                       draining: true, commit: "f9abcd123456", checkouts: { ready: 1, checkouts: 3, limit: 8 },
                       backpressure: "cpu_throttled", backpressure_words: "CPU throttled", backpressure_glyph: "◔",
                       busy_cores: 2, cores_effective: 8, jobs: [{ id: "j1", shards: 1, cores: 2.5, mem_gib: 4.5 }], cpu_meas: 2.5, cpu_used: 3.0, cpu_budget: 4,
                       mem_used_gib: 10, mem_headroom_gib: 22, mem_slab_gib: 0, mem_avail_gib: 40, avail_room_gib: 32,
                       queue_priv_gib: 4, services_mem_gib: { http: 1 }, local_mem_gib: 2, disk_summary: "50g/100g free",
                       containment: "cgroup", capabilities: ["lean", "cargo"], host: "cargo.example", seen_t: 1999 }],
           model: { panel: { chip: { text: "Model", compact: "Model", title: "Predictor status" },
                              badge: "Normal", sentence: "Predictor status", state: "normal" } } },
  machine_series: { slots: 120, step_s: 30, end_t: 2000, since: 100,
    machines: { default: { dashboard: { cpu: wave(0.35, 0.2), mem: wave(25, 7), swap },
                           "worker-b": { cpu: wave(0.5, 0.25), mem: wave(20, 8), swap } } } },
  roster: [{ agent: "Ares", agent_key: "ares", role: "developer", state: "listening", topics: ["alpha"], age_s: 5, cli: "claude", model: "opus" },
           { agent: "Bob", agent_key: "bob", role: "developer", state: "listening", topics: ["beta"], age_s: 5, cli: "claude", model: "opus" }],
  jobs: [], prs: [], messages: [], tasks: [], alerts: [], managed: [],
  mail: { as: "Viewer", messages: [] },
  questions: [{ id: 7, topic: "alpha", state: "waiting_agent", task_id: null, text: "Example question",
                options: [], asker: "Worker", created_at: 1900, time: "12:29", thread: [] }],
};
const server = http.createServer((req, res) => {
  if (req.url === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (req.url === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const context = await browser.newContext(), page = await context.newPage();
    await twoColumns(context, ["alpha", "beta"]);
    page.on("pageerror", error => console.error("Page error:", error));
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.evaluate(s => accept(s), snapshot);
    check(await page.locator("#sec-machines").count() === 1, "one placeable Machines card contains all workers");
    check(await page.locator("#machinebody tr.mrow").count() === 2, "two distinct machines share only their publication");
    check(await page.locator("#machinebody table.mtable thead th").count() === 8
          && (await page.locator("#machinebody thead").textContent()).replace(/\s+/g, "") === "StateMachineCPUFreememFreediskLasthourCodeRunning",
          "one header row names the columns once");
    check(await page.locator("#qworkers, #sec-queue .wchip").count() === 0, "no worker lines in Queue");
    check(((await page.locator("#machinebody").textContent()).match(/@dashboard/g) || []).length === 1,
          "the dashboard worker is not duplicated");
    check(await page.locator("#hostloadvalue").textContent() === "2.5 cores, 4.5G used"
          && await page.locator("header .metric").count() === 1, "header keeps only the running jobs' total");
    const summary = await page.locator("#machinebody").textContent();
    for (const part of ["1/4c", "24G", "3/4c", "40G", "f9abcd1", "100g", "50g"])
      check(summary.includes(part), "missing summary " + part);
    check(!/online|offline|CPU|used|running/.test(await page.locator("#machinebody tbody").textContent()), "no repeated labels in the rows");
    for (const width of [1440, 900]) {
      await page.setViewportSize({ width, height: 900 });
      const gap = await page.locator("#machinebody").evaluate(body => {
        const chips = [...body.querySelectorAll("tbody .wchip")].map(c => c.getBoundingClientRect());
        const cell = body.querySelector("tbody tr td:nth-child(2)").getBoundingClientRect();
        const cpu = body.querySelector("tbody tr td:nth-child(3)").getBoundingClientRect();
        return { widest: Math.max(...chips.map(c => c.width)), name: cell.width, gap: cpu.left - cell.right,
                 table: body.querySelector("table").getBoundingClientRect().width };
      });
      check(gap.name <= gap.widest + 16 && gap.gap <= 1, `${width}: the name column fits its names, so the figures sit next to them (${JSON.stringify(gap)})`);
    }
    await page.setViewportSize({ width: 1440, height: 900 });
    const dots = page.locator("#machinebody tbody .mdot");
    check(await dots.count() === 2 && await dots.first().getAttribute("aria-label") === "online"
          && await dots.first().getAttribute("title") === "online" && await dots.first().getAttribute("role") === "img",
          "a state dot with its word as label");
    check(await page.locator("#machinebody tbody tr").nth(0).locator("td").nth(3).getAttribute("title") === "of 64G"
          && await page.locator("#machinebody tbody tr").nth(1).locator("td").nth(3).getAttribute("title") === "room 32G",
          "available memory names its total and the queue's room on hover");
    check(await page.locator("#machinebody tbody tr").nth(1).locator("td").nth(4).getAttribute("title")
          === "free of 100g: the filesystem containing this machine's work", "free disk cell names the total");
    check(!/Disk|Servers|Swap|slab|reclaimable|cgroup/.test(summary), "details stay out of the compact rows");
    const marks = page.locator("#machinebody tr.mrow").nth(1).locator("td.mrun [aria-label]");
    const assertMark = async (glyph, label) => {
      const mark = marks.filter({ hasText: glyph });
      check(await mark.count() === 1 && await mark.getAttribute("title") === label
            && await mark.getAttribute("aria-label") === label, "missing labelled " + glyph);
    };
    await assertMark("◔", "backpressure: CPU throttled");
    await assertMark("◇", "draining for a waiting exclusive shard");
    check(/^◔\s*◇\s*0$/.test(await page.locator("#machinebody tr.mrow").nth(1).locator("td.mrun").textContent()), "state indicators precede the count");
    // Header and cells of the numeric columns end at the same right edge in every row (content, not box).
    const edges = await page.locator("#machinebody table").evaluate(t => [2, 3, 4, 7].map(i => {
      const right = c => { const r = document.createRange(); r.selectNodeContents(c); return Math.round(r.getBoundingClientRect().right); };
      const cells = [t.tHead.rows[0].cells[i], ...[...t.tBodies[0].rows].map(r => r.cells[i])];
      return cells.filter(c => c.textContent.trim()).map(right);
    }));
    check(edges.every(col => col.length > 1 && col.every(x => Math.abs(x - col[0]) <= 1)), "numeric columns align with their headers: " + JSON.stringify(edges));
    // Last hour: one labelled queue CPU chart in every online row, so a row stays one line high.
    const rowCharts = page.locator("#machinebody tr.mrow").nth(1).locator(".mchart");
    check(await rowCharts.count() === 1 && await rowCharts.nth(0).getAttribute("aria-label") === "worker-b: queue CPU, last hour, 30 s steps"
          && await rowCharts.nth(0).locator("svg").count() === 1, "one labelled chart: queue CPU");
    const chartBoxes = await rowCharts.evaluateAll(n => n.map(c => c.getBoundingClientRect().toJSON()));
    check(Math.round(chartBoxes[0].width) === 120, "120 px wide");
    const rowHeights = await page.locator("#machinebody tr.mrow").evaluateAll(rows => rows.map(row => row.offsetHeight));
    check(rowHeights.every(h => h <= 32), "rows are one line high: " + rowHeights);
    check(await page.locator("#machinebody tr.mrow").first().locator("td.mrun [aria-label]").count() === 0,
          "healthy row has no marks");
    const heights = await page.locator("#machinebody tr.mrow").evaluateAll(rows => rows.map(row => row.offsetHeight));
    check(heights[1] <= heights[0] + 1, "state indicators add no height");
    const details = page.locator("#card.on .machine-details");
    const local = page.locator(".wchip").first(), remote = page.locator(".wchip").nth(1);
    await local.focus();
    await details.waitFor();
    const desktop = await details.textContent();
    for (const part of ["Services 2.0G", "Servers 6.5G", "Rest 32G", "Free 20G", "Disk 100g/500g free", "90.0 GiB/min avg"])
      check(desktop.includes(part), "missing detail " + part);
    check(!/slab|reclaimable/i.test(desktop), "no slab wording");
    check(await details.locator("svg.wspark").count() === 2, "separate CPU and free-memory curves");
    check((await details.locator("svg.wspark polyline").first().getAttribute("style")).includes("stroke:var(--accent)"),
          "history curves reference the active palette variable");
    await page.keyboard.press("Tab");
    await details.filter({ hasText: "worker-b" }).waitFor();
    await page.waitForTimeout(250); // beyond the previous name's 200 ms leave timer
    check(await details.isVisible(), "Tab keeps the next details open");
    const remoteText = await details.textContent();
    for (const part of ["Services 1.0G", "Servers 2.0G", "Rest 7.0G", "Free 22G", "Disk 50g/100g free",
                        "cgroup", "lean, cargo", "4.0c", "8.0c (its cores)", "2.5c measured · 3.0c counted",
                        "40G · room 32G", "f9abcd123456", "1 ready / 3 total / 8 limit", "◔ CPU throttled (cpu_throttled)"])
      check(remoteText.includes(part), "missing worker detail " + part);
    await remote.blur();
    await page.evaluate(() => hideCard());
    const dir = process.env.DASTEAM_TEST_SCREENSHOT_DIR;
    if (dir) fs.mkdirSync(dir, { recursive: true });
    const capture = async name => {
      const png = await page.screenshot();
      if (dir) fs.writeFileSync(path.join(dir, name), png);
      if (process.env.DASTEAM_TEST_SCREENSHOT_BASE64) console.log(`SCREENSHOT ${name} ${png.toString("base64")}`);
    };
    await page.evaluate(s => accept(s), {
      ...snapshot, queue: { ...snapshot.queue, workers: [...snapshot.queue.workers,
        { name: "stale", queue: "default", online: false, seen_t: 1900, containment: "cgroup", capabilities: ["node"] }] },
      machine_series: { ...snapshot.machine_series, machines: { ...snapshot.machine_series.machines,
        default: { ...snapshot.machine_series.machines.default, stale: { cpu: [99], mem: [99], swap: [99999] } } } },
    });
    const stale = page.locator("#machinebody tr.mrow").last();
    check(await stale.locator(".mchart").count() === 0, "an offline row has no charts");
    const staleHeights = await page.locator("#machinebody tr.mrow").evaluateAll(rows => rows.map(row => row.offsetHeight));
    check(staleHeights.every(h => Math.abs(h - staleHeights[0]) <= 1), "all rows, offline ones too, are equally tall: " + staleHeights);
    check(await stale.locator(".mdot.off").getAttribute("aria-label") === "offline", "offline dot in row");
    check((await stale.locator("td").allTextContents()).slice(2, 5).every(t => t === ""), "offline row's live cells are empty, not 0");
    await capture("machines-1440.png");
    await stale.locator(".wchip").hover();
    await details.filter({ hasText: "stale" }).waitFor();
    check((await details.textContent()).includes("last heartbeat 2m ago; no current measurements")
          && await details.locator("svg").count() === 0 && !/99999|99G/.test(await details.textContent()),
          "offline worker shows age without stale data");
    await remote.hover();
    await details.filter({ hasText: "worker-b" }).waitFor();
    await capture("machines-hover-1440.png");
    await page.evaluate(() => {
      const next = structuredClone(snap);
      next.t += 1;
      Object.assign(next.queue.workers[1], { running: 3, exclusive: true, draining: false });
      accept(next);
    });
    check((await details.textContent()).includes("3 shards"), "open hover follows the new snapshot");
    await page.mouse.move(0, 0);
    await page.evaluate(() => hideCard());
    await page.setViewportSize({ width: 390, height: 844 });
    await page.click("#machinesbtn");
    await page.locator("#sec-machines").waitFor({ state: "visible" });
    check(await page.locator("#machinebody tr.mrow").count() === 3, "all three machines on phone");
    check(await page.locator("#machinebody th.mcode").isHidden() && await page.locator("#machinebody th", { hasText: "CPU" }).isVisible()
          && await page.locator("#machinebody th", { hasText: "Free disk" }).isVisible(), "Code hides first on the phone; CPU, memory and free disk stay");
    // A card narrower than 410 px has no room for a row's name, figures and chart: the chart goes, the figures stay.
    check(await page.locator("#machinebody tr.mrow").nth(1).locator(".mcpu").isHidden()
          && await page.locator("#machinebody th", { hasText: "Last hour" }).isHidden(), "the narrow phone sheet gives up the CPU chart");
    const phoneHeights = await page.locator("#machinebody tr.mrow").evaluateAll(rows => rows.map(row => row.offsetHeight));
    check(phoneHeights.every(h => Math.abs(h - phoneHeights[0]) <= 1), "equal row heights on the phone: " + phoneHeights);
    check(await page.locator("#machinebody").evaluate(n => n.scrollWidth <= n.clientWidth + 1), "no sideways scrolling at 390 px");
    check((await page.locator("#sec-machines").boundingBox()).height < 300, "the short phone sheet fits its rows");
    await assertMark("◆", "held by an exclusive shard");
    check(!(await marks.allTextContents()).includes("◇"), "held replaces draining");
    await capture("machines-390.png");
    const touch = await context.newCDPSession(page);
    await touch.send("Emulation.setTouchEmulationEnabled", { enabled: true });
    await local.evaluate(n => n.scrollIntoView({ block: "nearest" }));
    const tap = async locator => {
      const { x, y, width, height } = await locator.boundingBox();
      await touch.send("Input.dispatchTouchEvent", { type: "touchStart", touchPoints: [{ x: x + width / 2, y: y + height / 2 }] });
      await touch.send("Input.dispatchTouchEvent", { type: "touchEnd", touchPoints: [] });
    };
    await tap(local);
    await details.filter({ hasText: "dashboard" }).waitFor();
    await capture("machines-hover-390.png");
    const bounds = await page.locator("#machinebody").evaluateAll(rows => rows.map(row => ({ scroll: row.scrollWidth, client: row.clientWidth })));
    check(bounds.every(b => b.scroll <= b.client + 1), "metric parts wrap within the phone card without horizontal overflow");
    const box = await page.locator("#sec-machines").boundingBox();
    check(box.x >= 0 && box.x + box.width <= 390, "the full Machines sheet fits the phone viewport");
    const cpuTitle = await details.locator(".wmetrics").first().locator("span[title='machine CPU load']").locator("xpath=following-sibling::*[1]").getAttribute("title");
    check(cpuTitle === "dashboard: queue CPU, last hour, 30 s steps", "the CPU history follows its figure and names last hour at 30 s steps");
    const freeTitle = await details.locator(".mfree").first().locator("xpath=./span[contains(@title, 'free memory')]").getAttribute("title");
    check(freeTitle === "dashboard: free memory, last hour, 30 s steps", "Free 20G and its curve share one unit with the named interval");
    const freeUnit = await details.locator(".mfree").first().evaluate(unit => ({
      value: unit.children[0].textContent,
      curve: unit.children[1].querySelector("svg") !== null,
      display: getComputedStyle(unit).display,
      whiteSpace: getComputedStyle(unit).whiteSpace,
    }));
    check(freeUnit.value === "Free 20G" && freeUnit.curve
          && freeUnit.display === "flex" && freeUnit.whiteSpace === "nowrap",
          "the Free value and its curve are an unbreakable unit: " + JSON.stringify(freeUnit));
    check(await details.locator(".wmetrics [title^='swap-out: ']").count() === 1,
          "one swap entry per worker");
    check(await details.locator(".wmetrics [title^='swap-out: mean']").count() === 1,
          "a reported mean is shown exactly once in its compact line");
    check((await details.locator("dt").allTextContents()).every(t => !t.startsWith("Swap out")),
          "averaged swap has no duplicate detail row");
    check(desktop.includes("90.0 GiB/min avg") && !desktop.includes("90.00 GiB/min avg"),
          "averaged swap is shown with one decimal");
    const swapTooltip = await page.locator(".wmetrics [title^='swap-out: mean']").getAttribute("title");
    check(swapTooltip.includes("60 seconds"), "swap tooltip names the averaging window");
    await page.keyboard.press("Tab");
    await details.filter({ hasText: "worker-b" }).waitFor();
    await page.keyboard.press("PageDown");
    await page.waitForFunction(() => document.getElementById("card").scrollTop > 0);
    check(await details.isVisible(), "keyboard reaches overflowing details after touch");
    await page.keyboard.press("Escape");
    check(!await details.isVisible(), "Escape closes only the details");
    await page.click("#sec-machines .sheet-close");
    const headerControls = ["queuebtn", "modelchip", "mailbtn", "qbtn"];
    const chipsVisible = await Promise.all(headerControls.map(id => page.locator(`#${id}`).isVisible()));
    check(chipsVisible.every(Boolean), "Queue, model, Mail and Questions chips are visible beside compact host load");
    await capture("header-controls-390.png");
    const zero = structuredClone(snapshot);
    zero.queue.workers[1].swap_out_mib_s = 0;
    zero.machine_series.machines.default["worker-b"].swap = [0, 0];
    await page.evaluate(s => accept(s), zero);
    await page.click("#machinesbtn");
    await tap(remote);
    const zeroRow = details.filter({ hasText: "worker-b" });
    check((await zeroRow.textContent()).includes("Swap 0") && !(await zeroRow.textContent()).includes("GiB/min avg"),
          "a measured zero is just Swap 0, not a zero rate and unit noise");
    await page.locator("#card").evaluate(n => n.scrollTop = n.scrollHeight);
    await page.waitForFunction(() => document.getElementById("card").scrollTop > 0);
    check(await details.isVisible(), "scrolling the tapped card keeps it open");
    await page.evaluate(() => {
      hideCard();
      const many = structuredClone(snap);
      many.queue.workers.push(...Array.from({ length: 28 }, (_, i) => ({ name: "worker-" + i, queue: "default" })));
      accept(many);
    });
    const last = page.locator("#machinebody .wchip").last();
    await last.scrollIntoViewIfNeeded();
    check(await page.locator("#machinebody").evaluate(n => n.scrollTop > 0)
          && (await last.boundingBox()).y < 844, "the last of 30 workers scrolls into view");
    await page.evaluate(() => hideCard());
    await page.click("#sec-machines .sheet-close");
    await page.setViewportSize({ width: 1440, height: 900 });
    await page.evaluate(s => accept(s), snapshot);
    await page.evaluate(() => {
      snap.ui = { ...snap.ui, layout: { ...snap.ui.layout, top: snap.ui.layout.top.filter(id => id !== "machines") } };
      applySettings(snap.ui);
      render();
    });
    const hidden = await page.evaluate(() => ({ has: layoutHas.has("machines"),
      visible: document.getElementById("sec-machines").getClientRects().length > 0,
      parent: document.getElementById("sec-machines").parentElement.id }));
    check(!hidden.visible && hidden.parent === "area-hidden" && !hidden.has,
          `the configuration hides the Machines card (${JSON.stringify(hidden)})`);
    check(await page.locator("#machinesbtn").evaluate(n => n.hidden), "no phone shortcut to excluded card");
    await page.evaluate(() => {
      snap.ui = { ...snap.ui, layout: { ...snap.ui.layout, top: [...snap.ui.layout.top, "machines"] } };
      applySettings(snap.ui);
      render();
    });
    check(await page.locator("#sec-machines").isVisible(), "an explicitly enabled Machines card is visible again");
    await page.evaluate(() => {
      const col = layoutRec().cols.at(-1).id;
      layoutChange(r => layoutMove(r, "machines", col, 0, layoutShown(r)));
      layoutChange(r => layoutSizeColumn(r, col, 0));
    });
    const width = await page.locator("#sec-machines").evaluate(n => ({ card: n.getBoundingClientRect().width,
      column: n.closest(".lcol").getBoundingClientRect().width }));
    check(Math.abs(width.card - 390) < 1 && Math.abs(width.column - 390) < 1,
          "Machines clamps to the same minimum as Queue at its independent placement");
    const beforeClick = await page.evaluate(() => JSON.stringify(layoutRec()));
    await local.click();
    await page.evaluate(() => hideCard());
    check(await page.evaluate(() => JSON.stringify(layoutRec())) === beforeClick,
          "focusing another worker does not move the card or rewrite its arrangement");
    const columns = () => page.evaluate(() => JSON.stringify(layoutRec().cols));
    await page.selectOption("#teamselect", "alpha");
    await page.evaluate(() => {
      const col = layoutRec().cols.at(-1).id;
      layoutChange(r => layoutMove(r, "machines", col, 0, layoutShown(r)));
      layoutChange(r => layoutSizeColumn(r, col, 0));
    });
    const alphaColumns = await columns();
    await page.selectOption("#teamselect", "beta");
    check(await columns() !== alphaColumns, "beta does not inherit alpha's personal arrangement");
    await page.selectOption("#teamselect", "alpha");
    check(await columns() === alphaColumns, "alpha restores its manual Machines placement and minimum width");
    await page.reload();
    await page.evaluate(s => accept(s), snapshot);
    check(await columns() === alphaColumns, "the manual per-team Machines placement survives a reload");
    const other = await page.context().newPage();
    other.on("pageerror", error => console.error("Page error in the other tab:", error));
    await other.route("**/events*", route => route.abort());
    await other.goto(`http://127.0.0.1:${server.address().port}/`);
    await other.evaluate(s => accept(s), snapshot);
    await other.selectOption("#teamselect", "alpha");
    await page.evaluate(() => layoutChange(r => layoutMove(r, "machines", layoutRec().cols[0].id, 0, layoutShown(r))));
    await other.waitForFunction(() => {
      const p = layoutFind(layoutRec(), "machines"); return p && p[1] === 0;
    });
    const sharedColumns = await columns();
    await other.selectOption("#teamselect", "beta");
    check(await columns() === sharedColumns, "the other tab adopts the shared move without changing the original record");
    await other.close();
    console.log(`Worker metrics Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""


if __name__ == "__main__":
    unittest.main()

# The owner (12-19): "Every time we reload web, my card arrangement is lost, often also it resets to
# some arbitrary team." Terminal cards in a column of their own, another team shown, a reload, and a
# second tab of the same browser: the arrangement and each tab's team survive.
STATE_SERVER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const member = name => ({ name, cli: "claude", role: "developer", model: "opus", host: null, state_known: true, session: { running: true, activity: 100 } });
const snapshot = {
  t: 2000, clock: "13:00 PST", timezone: "America/Los_Angeles", token: "browser-token", page: "state-test",
  ui: { team: "alpha", layout: { top: ["team", "queue", "prs", "alerts", "tasks", "messages"] } },
  host: { cpu_busy_pct: 0, cores_effective: 1, runq: 0, mem_used_gib: 0, mem_total_gib: 1,
          mem_headroom_gib: 1, mem_slab_gib: 0, disk_summary: "", swap_out_mib_s: 0, pressure_level: "normal" },
  queue: { running: 0, ready: 0, delivered: null, workers: [], mem: null, model: {} },
  roster: ["Ares", "Bob", "Cyd"].map((agent, i) => ({ agent, agent_key: agent.toLowerCase(), role: "developer", state: "listening", cli: "claude",
                                                        topics: [i ? "beta" : "alpha"], age_s: 5 })),
  jobs: [], prs: [], alerts: [], messages: [], tasks: [], mail: null, questions: [],
  managed: [{ topic: "alpha", host: "central", online: true, shells: [], members: [member("Ares")] },
            { topic: "beta", host: "central", online: true, shells: [], members: [member("Bob"), member("Cyd")] }],
};
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname === "/favicon.ico") { res.writeHead(204); res.end(); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  if (url.pathname === "/api/events") {  // the dashboard's stream: the whole snapshot first
    res.writeHead(200, { "content-type": "text/event-stream" });
    res.write("data: " + JSON.stringify(snapshot) + "\n\n");
    return;
  }
  res.writeHead(404); res.end();
});
// The cards on the page, column by column, by their card ids; the selected team.
const shown = page => page.evaluate(() => [...document.querySelector("main").children].map(w => [...w._box.children].map(n => n._cardId || n.id.replace(/^sec-/, ""))));
const team = page => page.evaluate(() => [ui.topic, document.getElementById("teamselect").value]);
const loaded = async page => {  // the first snapshot rendered: its cards placed in the columns
  await page.waitForFunction(() => snap && [...document.querySelector("main").children].some(w => w._box && w._box.children.length));
};
"""

ADD_MEMBER_BROWSER = STATE_SERVER + r"""
(async () => {
  snapshot.managed[1].proxy_clis = ["codex"];
  snapshot.managed[1].host = "west";
  snapshot.managed[1].prompt_template = "Welcome to beta";
  for (const t of snapshot.managed) t.bridge_code = { current: true };
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    for (const width of [1440, 390]) {
      const page = await browser.newPage({ viewport: { width, height: width === 390 ? 844 : 900 } });
      page.setDefaultTimeout(5000);
      await page.goto(`http://127.0.0.1:${server.address().port}/`); await loaded(page);
      const button = page.locator("#termaddbtn"), choice = page.locator("#addteam");
      await button.click();
      check(await page.isVisible("#addcard") && !await choice.count(), "single team uses its existing form");
      await page.click("#addclose");
      if (width === 390) await page.click("#filterbtn");
      await page.selectOption("#teamselect", "");
      if (width === 390) await page.click("#filterclose");
      const shots = process.env.DASTEAM_ADD_MEMBER_SHOTS;
      if (shots) await page.screenshot({ path: path.join(shots, `add-member-${width}.png`) });
      await button.click();
      assert.deepEqual(await choice.locator("option").allTextContents(), ["alpha", "beta"]);
      assert.equal(await choice.inputValue(), "alpha");
      const draft = { name: "Dora", role: "reviewer", model: "custom", args: "--foo" };
      for (const [key, value] of Object.entries(draft)) await page.fill(`#addbody [name=${key}]`, value);
      await page.selectOption("#addbody [name=cli]", "codex");
      await choice.selectOption("beta");
      const retained = await page.locator("#addbody form").evaluate(form => {
        const { name, role, model, args, cli } = Object.fromEntries(new FormData(form));
        return { name, role, model, args, cli };
      });
      assert.ok(await choice.evaluate(e => e === document.activeElement));
      assert.ok(await page.locator("#addcard").evaluate(e => e.scrollWidth <= e.clientWidth));
      assert.ok(await page.isEnabled("#addbody [name=proxy]"));
      const cwd = page.locator("#addbody [name=cwd]");
      await cwd.fill("/work/beta");
      await page.evaluate(() => termSync({ ...snap, managed: [...snap.managed].reverse() }));
      assert.equal(await choice.inputValue(), "beta");
      assert.equal(await cwd.inputValue(), "/work/beta");
      assert.equal(await page.inputValue("#addbody textarea"), "Welcome to beta");
      assert.match(await page.textContent("#addhost"), /west/);
      assert.equal(await page.inputValue("#teamselect"), "");
      if (shots) await page.screenshot({ path: path.join(shots, `add-member-popup-${width}.png`) });
      await page.route("**/term/*/add", route => route.fulfill({ json: {} }));
      const request = page.waitForRequest(/\/term\/.*\/add$/);
      await page.click("#addbody button[type=submit]");
      assert.equal(new URL((await request).url()).pathname, "/term/beta/add");
      await page.waitForSelector("#addcard", { state: "hidden" });
      // Only managed teams changed. No roster entry or message mentions this team yet.
      await page.evaluate(() => accept({ ...snap, managed: [...snap.managed,
        { topic: "empty", host: "east", online: true, members: [], shells: [] }] }));
      await button.click();
      assert.equal(await choice.inputValue(), "beta", "reopening keeps the last team after success");
      // Hold the add until the snapshot removes its team and a different form is open.
      const late = await page.evaluate(async () => {
        const alerts = [], original = termPost, originalAlert = window.alert, before = snap;
        window.alert = message => alerts.push(message);
        const finish = async fail => {
          let resolve, reject;
          termPost = () => new Promise((ok, err) => { resolve = ok; reject = err; });
          const pending = submitAdd(term.add);
          accept({ ...before, managed: before.managed.filter(t => t.topic !== "beta") });
          const closed = activePopup === null;
          document.getElementById("termaddbtn").click();
          if (fail) reject(new Error("name taken")); else resolve({});
          await pending;
          return [closed, activePopup, term.add.team.topic];
        };
        const success = await finish(false);
        accept(before);
        const select = document.getElementById("addteam");
        select.value = "beta"; select.dispatchEvent(new Event("change"));
        const failure = await finish(true);
        termPost = original; window.alert = originalAlert;
        return { success, failure, alerts };
      });
      assert.deepEqual(late, { success: [true, "addmember", "alpha"], failure: [true, "addmember", "alpha"],
                               alerts: ["Could not add a member to beta: name taken"] });
      assert.deepEqual(retained, { ...draft, cli: "codex" });
      assert.equal(await button.getAttribute("title"), "Add member");
      assert.equal(await button.getAttribute("aria-label"), "Add member");
      await page.click("#addclose");
      assert.ok(await page.isHidden("#addcard"));
      if (width === 390) await page.click("#filterbtn");
      assert.deepEqual(await page.locator("#teamselect option").allTextContents(), ["all teams", "alpha", "beta", "empty"]);
      await page.selectOption("#teamselect", "empty");
      if (width === 390) await page.click("#filterclose");
      assert.equal(await page.textContent("#rcount"), "0");
      assert.equal(await page.textContent("#termhost"), "on east");
      assert.ok(await button.isVisible() && await page.isVisible('#cardpalette [data-palette-card="mterm:east"]'));
      if (shots) await page.screenshot({ path: path.join(shots, `empty-team-${width}.png`) });
      await button.click();
      assert.match(await page.textContent("#addhost"), /east/);
      await page.evaluate(() => accept({ ...snap, managed: [] }));
      assert.ok(await page.isHidden("#addcard"));
      assert.ok(await button.isHidden());
      await page.close();
    }
  } finally {
    await browser.close();
    server.close();
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

STATE_BROWSER = STATE_SERVER + r"""
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const url = `http://127.0.0.1:${server.address().port}/`;
    const context = await browser.newContext({ viewport: { width: 2400, height: 1000 } });
    await twoColumns(context, ["alpha", "beta"]);
    const a = await context.newPage();
    a.on("pageerror", error => console.error("Page error:", error));
    await a.goto(url); await loaded(a);
    // Tab A: team beta, Bob's and Cyd's terminals in a column of their own, Cyd sized.
    await a.selectOption("#teamselect", "beta");
    await a.locator(".tmember").filter({ hasText: "Bob" }).click();
    await a.locator(".tmember").filter({ hasText: "Cyd" }).click();
    await a.evaluate(() => {
      layoutChange(layoutAddColumn);
      const col = layoutRec().cols.at(-1).id, bob = termId("beta", "bob"), cyd = termId("beta", "cyd");
      layoutChange(r => layoutMove(r, bob, col, 0, layoutShown(r)));
      layoutChange(r => layoutMove(r, cyd, col, 1, layoutShown(r)));
      layoutChange(r => layoutSizeCard(r, cyd, 480));
    });
    const arranged = [["team", "queue", "prs"], ["messages", "tasks", "alerts"], ["term:beta/bob", "term:beta/cyd"]];
    check(JSON.stringify(await shown(a)) === JSON.stringify(arranged), "the terminals are in a column of their own");
    // Another team shown, then a reload, then beta again: the column is back as arranged.
    await a.selectOption("#teamselect", "alpha");
    check(JSON.stringify(await shown(a)) === JSON.stringify(arranged.slice(0, 2)), "alpha shows no column of beta's");
    await a.reload(); await loaded(a);
    check(JSON.stringify(await team(a)) === JSON.stringify(["alpha", "alpha"]), "the reload keeps the selected team");
    await a.selectOption("#teamselect", "beta");
    check(JSON.stringify(await shown(a)) === JSON.stringify(arranged), `beta shown again: its column as arranged (${JSON.stringify(await shown(a))})`);
    check(await a.evaluate(() => term.cards.get(termId("beta", "cyd")).box.style.height) === "480px", "at its height");
    await a.reload(); await loaded(a);
    check(JSON.stringify(await team(a)) === JSON.stringify(["beta", "beta"]) && JSON.stringify(await shown(a)) === JSON.stringify(arranged),
          `a reload in beta: the team and the arrangement (${JSON.stringify([await team(a), await shown(a)])})`);

    // Tab B of the same browser, on alpha. Tab A's team and B's are each the tab's own.
    const b = await context.newPage();
    await b.goto(url); await loaded(b);
    check(JSON.stringify(await team(b)) === JSON.stringify(["beta", "beta"]), "a new tab starts at the browser's last team");
    await b.selectOption("#teamselect", "alpha");
    await a.reload(); await loaded(a);
    check(JSON.stringify(await team(a)) === JSON.stringify(["beta", "beta"]), "a reload of A keeps A's team, not the one B selected");
    // B on A's team: the team's one arrangement, each tab following the other's changes. A moves a
    // card; B, which loaded the record before, then changes it (sizes Bob's card): A's move stays.
    await b.selectOption("#teamselect", "beta");
    await a.evaluate(() => layoutChange(r => layoutMove(r, "alerts", 0, 0, layoutShown(r))));
    await b.waitForFunction(() => layoutRec().cols[0].cards[0].id === "alerts");
    await b.evaluate(() => layoutChange(r => layoutSizeCard(r, termId("beta", "bob"), 420)));
    await a.reload(); await loaded(a);
    const after = await shown(a);
    check(after[0][0] === "alerts" && JSON.stringify(after[2]) === JSON.stringify(arranged[2])
          && await a.evaluate(() => term.cards.get(termId("beta", "bob")).box.style.height) === "420px", `B's change keeps A's move (${JSON.stringify(after)})`);
    // B closes Cyd's terminal: A, which follows the team's record, has it closed too.
    await b.evaluate(() => termClose(term.cards.get(termId("beta", "cyd"))));
    await a.waitForFunction(() => !term.cards.get(termId("beta", "cyd")).open);
    check(true, "a terminal closed in B is closed in A");
    console.log(`Arrangement and team across reloads and tabs Chromium checks: ${checks}/10`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

# Two tabs share the record and follow each other's writes (the `storage` event). Each reconciles it
# with its own cards shown, which differ: a file card open in one tab only, a narrow tab beside a wide
# one, a tab whose first snapshot has not arrived. They settle: after a user's change, no tab writes
# the record again.
SETTLE_BROWSER = STATE_SERVER + r"""
const writes = async page => page.evaluate(() => window.layoutWrites);
const quiet = async (tabs, message) => {  // no write of the record in any tab for two seconds
  const before = await Promise.all(tabs.map(writes));
  await tabs[0].waitForTimeout(2000);
  const after = await Promise.all(tabs.map(writes));
  check(JSON.stringify(before) === JSON.stringify(after), `${message}: writes ${JSON.stringify(before)} -> ${JSON.stringify(after)}`);
};
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const url = `http://127.0.0.1:${server.address().port}/`;
    const context = await browser.newContext({ viewport: { width: 2400, height: 1000 } });
    await twoColumns(context, ["alpha", "beta"]);
    await context.addInitScript(() => {  // count this tab's writes of the record
      window.layoutWrites = 0;
      const set = Storage.prototype.setItem;
      Storage.prototype.setItem = function (k, v) { if (k === "dasteam-layout") window.layoutWrites++; return set.call(this, k, v); };
    });
    const a = await context.newPage(), b = await context.newPage();
    for (const p of [a, b]) { p.on("pageerror", error => console.error("Page error:", error)); await p.goto(url); await loaded(p); }
    await a.selectOption("#teamselect", "beta");
    await b.selectOption("#teamselect", "beta");
    await a.locator(".tmember").filter({ hasText: "Bob" }).click();
    await quiet([a, b], "a terminal opened in A");
    // A opens the file card from Bob's terminal; B has none open.
    await a.evaluate(() => fileGo(term.cards.get(termId("beta", "bob")), {}));
    await quiet([a, b], "the file card open in A only");
    check((await shown(a)).flat().includes("file") && !(await shown(b)).flat().includes("file"), "A shows the file card, B does not");
    // A moves it; then closes it.
    await a.evaluate(() => layoutChange(r => layoutMove(r, "file", layoutRec().cols[1].id, 0, layoutShown(r))));
    await quiet([a, b], "the file card moved in A");
    check((await shown(a))[1][0] === "file", `it is where A moved it, at once (${JSON.stringify(await shown(a))})`);
    await a.evaluate(() => setFileOpen(false));
    await quiet([a, b], "the file card closed in A");
    // A tab whose snapshot has not arrived, and a narrow tab beside the wide one.
    const c = await context.newPage();
    await c.route("**/api/events", route => route.abort());
    await c.goto(url);
    const d = await context.newPage();
    await d.setViewportSize({ width: 600, height: 900 });
    await d.goto(url); await loaded(d);
    await a.evaluate(() => layoutChange(r => layoutMove(r, "alerts", layoutRec().cols[0].id, 0, layoutShown(r))));
    await quiet([a, b, c, d], "a move in A beside a narrow tab and one without a snapshot");
    check(await d.evaluate(() => layoutRec().cols[0].cards[0].id) === "alerts", "the narrow tab has A's move");
    console.log(`Two tabs settle Chromium checks: ${checks}/8`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

# The owner (12-19): "Same address but two chrome windows, pointing to different teams." Each team has
# its own arrangement (docs/dashboard.md, "Saved state"): two windows on two teams arranged at once
# (their changes milliseconds apart) keep each its own, the cards other than terminals included,
# across reloads of either or both; the browser's single record of before migrates into its teams.
TEAMS_BROWSER = STATE_SERVER + r"""
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const url = `http://127.0.0.1:${server.address().port}/`;
    const context = await browser.newContext({ viewport: { width: 2400, height: 1000 } });
    await twoColumns(context, ["alpha", "beta"]);
    const a = await context.newPage(), b = await context.newPage();
    for (const p of [a, b]) { p.on("pageerror", error => console.error("Page error:", error)); await p.goto(url); await loaded(p); }
    await a.selectOption("#teamselect", "alpha");
    await b.selectOption("#teamselect", "beta");
    // Each window its team's terminals in a column of their own, with one other card under them.
    const arrange = (page, team, names, card) => page.evaluate(([team, names, card]) => {
      for (const n of names) termShow(term.cards.get(termId(team, n)));
      layoutChange(layoutAddColumn);
      const col = layoutRec().cols.at(-1).id;
      names.forEach((n, i) => layoutChange(r => layoutMove(r, termId(team, n), col, i, layoutShown(r))));
      layoutChange(r => layoutMove(r, card, col, names.length, layoutShown(r)));
    }, [team, names, card]);
    await Promise.all([arrange(a, "alpha", ["ares"], "prs"), arrange(b, "beta", ["bob", "cyd"], "tasks")]);
    await a.waitForTimeout(300);
    const alpha = [["team", "queue"], ["messages", "tasks", "alerts"], ["term:alpha/ares", "prs"]];
    const beta = [["team", "queue", "prs"], ["messages", "alerts"], ["term:beta/bob", "term:beta/cyd", "tasks"]];
    const both = async message => {
      const [sa, sb] = [await shown(a), await shown(b)], [ta, tb] = [await team(a), await team(b)];
      check(JSON.stringify([ta[0], sa]) === JSON.stringify(["alpha", alpha]) && JSON.stringify([tb[0], sb]) === JSON.stringify(["beta", beta]),
            `${message}: ${JSON.stringify({ a: [ta[0], sa], b: [tb[0], sb] })}`);
    };
    await both("arranged at once: each window its team's arrangement, B's Tasks not in A");
    for (const [message, pages] of [["reload A", [a]], ["reload B", [b]], ["reload both", [a, b]]]) {
      for (const p of pages) { await p.reload(); await loaded(p); }
      await both(message);
    }
    // A third window on alpha shares alpha's arrangement and follows its changes.
    const c = await context.newPage();
    await c.goto(url); await loaded(c);
    await c.selectOption("#teamselect", "alpha");
    check(JSON.stringify(await shown(c)) === JSON.stringify(alpha), "a window on the same team: the same arrangement");
    await c.evaluate(() => layoutChange(r => layoutMove(r, "queue", layoutRec().cols[1].id, 0, layoutShown(r))));
    await a.waitForFunction(() => layoutRec().cols[1].cards[0].id === "queue");
    check(JSON.stringify(await shown(b)) === JSON.stringify(beta), "beta's window is not moved by alpha's");
    await c.close();

    // The browser's single record of before: as the page of before saved it in a window on alpha
    // (beta's open terminal out of its column, its place kept), and the browser's last team alpha.
    await a.evaluate(() => {
      localStorage.clear();
      localStorage.setItem("dasteam-topic", "alpha");
      localStorage.setItem("dasteam-layout", JSON.stringify({ v: 2, next: 3, open: ["term:alpha/ares", "term:beta/bob"],
        places: { "term:beta/bob": { col: 0, at: 1, h: null } },
        cols: [{ id: 0, w: 600, cards: [{ id: "team", h: null }, { id: "queue", h: null }] },
               { id: 1, w: 600, cards: ["messages", "tasks", "alerts"].map(id => ({ id, h: null })) },
               { id: 2, w: 700, cards: [{ id: "term:alpha/ares", h: 500 }, { id: "prs", h: null }] }] }));
    });
    const fresh = await context.newPage();
    await fresh.goto(url); await loaded(fresh);
    check(JSON.stringify([await team(fresh), await shown(fresh)]) === JSON.stringify([["alpha", "alpha"], alpha])
          && await fresh.evaluate(() => term.cards.get(termId("alpha", "ares")).box.style.height) === "500px", "migrated: alpha's arrangement");
    await fresh.selectOption("#teamselect", "beta");
    check(JSON.stringify(await shown(fresh)) === JSON.stringify([["team", "term:beta/bob", "queue"], ["messages", "tasks", "alerts"], ["prs"]]),
          `migrated: beta's open terminal at its last place (${JSON.stringify(await shown(fresh))})`);
    check(await fresh.evaluate(() => localStorage.getItem("dasteam-layout") === null && localStorage.getItem("dasteam-layout:all") !== null),
          "the record of before is gone; the all-teams view has it");
    console.log(`Two windows on two teams Chromium checks: ${checks}/9`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

# The owner (12-19): selecting text in a terminal card in dark mode gave white text on a light
# highlight. Selected text must read (4.5:1) in every palette, by day and by night: on the page (a
# textarea, an input, text) and in a terminal, wherever the selection is (default, dim, bold, ANSI,
# bright, inverse and true-colour text, a prompt line with its own background, the scrollback). The
# terminal is measured as painted: per line of a screenshot, its most frequent colour (the
# selection) against the colour that contrasts most with it among the next ones (the text).
SELECTION_BROWSER = r"""
const assert = require("node:assert/strict");
const http = require("node:http"), fs = require("node:fs"), path = require("node:path"), zlib = require("node:zlib");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  res.writeHead(404); res.end();
});
// A PNG screenshot's pixels, rows of [r, g, b].
function pixels(png) {
  let i = 8, data = [], w = 0, h = 0, bpp = 4;
  while (i < png.length) {
    const len = png.readUInt32BE(i), type = png.toString("ascii", i + 4, i + 8), body = png.subarray(i + 8, i + 8 + len);
    if (type === "IHDR") { w = body.readUInt32BE(0); h = body.readUInt32BE(4); bpp = body[9] === 6 ? 4 : 3; }
    if (type === "IDAT") data.push(body);
    i += 12 + len;
  }
  const raw = zlib.inflateSync(Buffer.concat(data)), stride = w * bpp, rows = [];
  let prev = Buffer.alloc(stride);
  for (let y = 0, o = 0; y < h; y++, o += stride + 1) {
    const f = raw[o], line = Buffer.from(raw.subarray(o + 1, o + 1 + stride));
    for (let x = 0; x < stride; x++) {
      const a = x >= bpp ? line[x - bpp] : 0, b = prev[x], c = x >= bpp ? prev[x - bpp] : 0;
      const p = a + b - c, pr = Math.abs(p - a) <= Math.abs(p - b) && Math.abs(p - a) <= Math.abs(p - c) ? a : Math.abs(p - b) <= Math.abs(p - c) ? b : c;
      line[x] = (line[x] + [0, a, b, (a + b) >> 1, pr][f]) & 255;
    }
    rows.push(Array.from({ length: w }, (_, x) => [line[x * bpp], line[x * bpp + 1], line[x * bpp + 2]]));
    prev = line;
  }
  return rows;
}
const hex = c => "#" + c.map(v => v.toString(16).padStart(2, "0")).join("");
// The contrast ratio (WCAG 2) of two #rrggbb colours, computed here, not by the page.
const contrast = (a, b) => {
  const lum = h => [1, 3, 5].map(i => parseInt(h.slice(i, i + 2), 16) / 255)
    .map(v => v <= 0.03928 ? v / 12.92 : ((v + 0.055) / 1.055) ** 2.4).reduce((s, v, i) => s + v * [0.2126, 0.7152, 0.0722][i], 0);
  const [x, y] = [lum(a), lum(b)].sort((p, q) => q - p);
  return (x + 0.05) / (y + 0.05);
};
const rgbHex = css => hex(css.match(/\d+/g).slice(0, 3).map(Number));
const LINES = ["plain", "\x1b[2mdim", "\x1b[1mbold", ...[30, 31, 32, 33, 34, 35, 36, 37, 90, 91, 92, 93, 94, 95, 96, 97].map(n => `\x1b[${n}mansi${n}`),
               "\x1b[7minverse", "\x1b[2;7mdim inverse", "\x1b[38;2;255;255;255mwhite", "\x1b[48;2;55;55;55m\x1b[38;2;230;230;230m> prompt line  "]
  .map(t => t + "\x1b[0m" + " MMMMMMMMMMMM".slice(0, Math.max(0, 16 - t.replace(/\x1b\[[\d;]*m/g, "").length)));
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  const failures = [];
  let checks = 0;
  try {
    const page = await browser.newPage({ viewport: { width: 900, height: 1400 } });
    page.on("pageerror", error => console.error("Page error:", error));
    await page.route("**/events*", route => route.abort());
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(() => loadXterm());
    const names = await page.evaluate(() => PALETTE_NAMES);
    for (const phase of ["dark", "light"]) for (const palette of names) {
      const where = `${phase} ${palette}`;
      // The page: each kind of text entry, and text.
      const pagePairs = await page.evaluate(([phase, palette]) => {
        appearance = { v: 1, mode: phase, pairs: { light: { page: palette, terminal: palette }, dark: { page: palette, terminal: palette } } };
        applyAppearance();
        const kinds = { textarea: document.getElementById("maildraft"), input: document.createElement("input"), text: document.createElement("div") };
        document.body.append(kinds.input, kinds.text);
        const out = Object.fromEntries(Object.entries(kinds).map(([k, e]) => { const s = getComputedStyle(e, "::selection"); return [k, [s.color, s.backgroundColor]]; }));
        kinds.input.remove(); kinds.text.remove();
        return out;
      }, [phase, palette]);
      for (const [kind, [fg, bg]] of Object.entries(pagePairs)) {
        const r = contrast(rgbHex(fg), rgbHex(bg));
        checks++; if (r < 4.5) failures.push(`${where} page ${kind}: ${rgbHex(fg)} on ${rgbHex(bg)} ${r.toFixed(2)}`);
      }
      // A terminal card's terminal with the page's theme, 40 lines of scrollback and the probe lines.
      const lineH = await page.evaluate(async lines => {
        document.getElementById("xtprobe")?.remove();
        const host = Object.assign(document.createElement("div"), { id: "xtprobe" });
        Object.assign(host.style, { position: "fixed", left: "0", top: "0", width: "420px", height: `${(lines.length + 1) * 26}px`, zIndex: 99999 });
        document.body.append(host);
        window.xtp?.dispose();
        const xt = window.xtp = new Terminal({ cursorBlink: false, fontSize: 20, scrollback: 500, theme: termTheme(), fontFamily: getComputedStyle(document.body).getPropertyValue("--mono") });
        xt.open(host);
        await new Promise(r => xt.write([...lines, ...lines].join("\r\n"), r));
        xt.focus();
        xt.selectAll();
        return host.querySelector(".xterm-rows > div").getBoundingClientRect().height;
      }, LINES);
      for (const at of ["bottom", "top"]) {  // the last screen, and the scrollback
        if (at === "top") await page.evaluate(() => xtp.scrollToTop());
        await page.waitForTimeout(50);
        const rows = pixels(await page.screenshot({ clip: { x: 0, y: 0, width: 400, height: Math.floor(lineH * LINES.length) } }));
        for (let i = 0; i < LINES.length; i++) {
          const count = new Map();
          for (const row of rows.slice(Math.round(i * lineH) + 2, Math.round((i + 1) * lineH) - 2))
            for (const c of row) { const k = hex(c); count.set(k, (count.get(k) || 0) + 1); }
          const ranked = [...count.entries()].sort((a, b) => b[1] - a[1]).map(e => e[0]);
          const bg = ranked[0];
          const r = Math.max(...ranked.slice(1, 8).map(c => contrast(bg, c)));
          checks++; if (r < 4.5) failures.push(`${where} terminal ${at} line ${JSON.stringify(LINES[i].replace(/\x1b/g, "ESC").slice(0, 24))}: ${r.toFixed(2)} on ${bg}`);
        }
      }
    }
    assert.deepEqual(failures, [], `selected text below 4.5:1:\n${failures.join("\n")}`);
    console.log(`Selected text Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""

# The owner (12-19): "Minimal size of tasks is sometimes flexible to a point (text is wrapped),
# sometimes can't be made smaller than a large amount." Every standard card, filled with the worst
# rows (long unbroken ids, names, titles, paths and URLs), fits its column at the column's minimum
# with nothing beyond its edge and no sideways scrolling; and a column is as narrow as the cards it
# shows let it be, not held wide by a card waiting off the page (here the file card after a reload).
WIDTH_BROWSER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http"), fs = require("node:fs"), path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const LONG = "averyveryverylongunbrokentokenwithoutanyspacesatall_0123456789_abcdefghijklmnopqrstuvwxyz";
const URL_ = "https://github.com/wrwgs/dasteam/pull/270/files/" + LONG, PATH = "/home/user/work/scratch/" + LONG + "/" + LONG + ".html";
const snapshot = {
  t: 2000, clock: "13:00 PST", timezone: "America/Los_Angeles", token: "tok", page: "width", can_clear_alerts: true,
  ui: { layout: { top: ["team", "queue", "prs", "alerts", "tasks", "messages"] } },
  host: { cpu_busy_pct: 0, cores_effective: 1, runq: 0, mem_used_gib: 0, mem_total_gib: 1, mem_headroom_gib: 1, mem_slab_gib: 0, disk_summary: "", swap_out_mib_s: 0, pressure_level: "normal" },
  queue: { running: 1, ready: 0, delivered: null, workers: [], mem: null, model: {} },
  roster: [{ agent: "Member." + LONG, agent_key: "m", role: "developer-" + LONG, state: "listening", cli: "claude", model: "claude-" + LONG,
             topics: ["team-" + LONG], age_s: 5, status: PATH + " " + URL_ }],
  jobs: [{ id: "1220-" + LONG, label: LONG, prio: "medium", state: "running", who: "Member." + LONG, team: "team-" + LONG,
           shards: [{ id: "shard-" + LONG, state: "running" }], created_at: 1000 }],
  prs: [{ label: "owner/" + LONG, trees: [{ number: 270, url: "https://github.com/o/r/pull/270", state: {}, children: [], title: LONG }] }],
  alerts: [{ id: 1, kind: "kind_" + LONG, agent: "Agent." + LONG, topic: "team-" + LONG, created_at: 1000, detail: PATH + URL_ }],
  messages: [{ id: 1, time: "12:00", sender_disp: "Sender." + LONG, to: ["To." + LONG], cc: ["Cc." + LONG], kind: "note", topic: "team-" + LONG,
               subject: "Subject" + LONG + URL_, priority: "normal" }],
  tasks: [{ id: 5504, topic: "team-" + LONG, state: "in_progress", priority: "high", title: "Title" + LONG, updated_at: 1000,
            owner_disp: "Owner." + LONG, kind: "kind" + LONG, pr: URL_, summary: PATH }],
  mail: null, questions: [], managed: [],
};
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname.startsWith("/static/")) {
    const file = path.join(staticDir, decodeURIComponent(url.pathname.slice("/static/".length)));
    res.setHeader("content-type", file.endsWith(".css") ? "text/css" : "text/javascript");
    fs.readFile(file, (error, data) => { if (error) { res.writeHead(404); res.end(); } else res.end(data); });
    return;
  }
  if (url.pathname === "/api/events") { res.writeHead(200, { "content-type": "text/event-stream" }); res.write("data: " + JSON.stringify(snapshot) + "\n\n"); return; }
  res.writeHead(404); res.end();
});
const loaded = page => page.waitForFunction(() => snap && [...document.querySelector("main").children].some(w => w._box && w._box.children.length));
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage({ viewport: { width: 2800, height: 1200 } });
    await twoColumns(page);
    page.on("pageerror", error => console.error("Page error:", error));
    await page.goto(`http://127.0.0.1:${server.address().port}/`); await loaded(page);
    // Each card alone in a column at the column's minimum.
    const cards = await page.evaluate(long => {
      const ids = ["team", "queue", "prs", "messages", "tasks", "alerts"];
      layoutChange(r => ({ ...r, next: ids.length, places: {}, cols: ids.map((id, i) => ({ id: i, w: 0, cards: [{ id, h: null }] })) }));
      return ids.map(id => {
        const sec = document.getElementById("sec-" + id), body = sec.querySelector(".cbody"), edge = sec.getBoundingClientRect().right;
        const beyond = [...sec.querySelectorAll("*")].filter(e => e.getClientRects().length && e.getBoundingClientRect().right > edge + 0.5)
          .slice(0, 3).map(e => `${e.tagName.toLowerCase()}.${e.className}`);
        return { id, width: sec.getBoundingClientRect().width, min: layoutColMin({ cards: [{ id }] }), sideways: body.scrollWidth - body.clientWidth,
                 beyond, rows: body.textContent.includes(long.slice(0, 20)) };
      });
    }, LONG);
    for (const c of cards)
      check(c.rows && c.width <= c.min + 0.5 && c.sideways <= 0 && !c.beyond.length,
            `${c.id} fits its column's minimum: ${JSON.stringify(c)}`);
    // A long name remains within that fixed minimum, elided but never split; its title is complete.
    const named = await page.locator("#sec-team .member .name").first().evaluate(n => ({
      title: n.title, intrinsic: n.scrollWidth, shown: n.clientWidth, overflow: getComputedStyle(n).textOverflow }));
    check(named.title === "Member." + LONG && named.intrinsic > named.shown && named.overflow === "ellipsis",
          "a very long name elides at the fixed minimum with the full name in its title");
    // A column holding the file card off the page (it waits there after a reload) is as narrow as
    // its Tasks card lets it be, not the file card's minimum.
    await page.evaluate(() => {
      fileGo({ id: "term:none/none" }, {});
      layoutChange(r => layoutMove(r, "file", layoutRec().cols.find(c => c.cards.some(x => x.id === "tasks")).id, 1, layoutShown(r)));
    });
    await page.reload(); await loaded(page);
    const before = await page.evaluate(() => { const w = [...document.querySelector("main").children].find(w => w._box.querySelector("#sec-tasks"));
      const g = w._grip.getBoundingClientRect(); return { x: g.x + g.width / 2, y: g.y + 20, held: layoutRec().cols.some(c => c.cards.some(x => x.id === "file")) }; });
    check(before.held, "the file card waits in the Tasks column, off the page");
    await page.mouse.move(before.x, before.y); await page.mouse.down();
    await page.mouse.move(before.x - 1200, before.y, { steps: 10 }); await page.mouse.up();
    const width = await page.evaluate(() => document.getElementById("sec-tasks").getBoundingClientRect().width);
    check(width <= 340.5, `the Tasks column narrows to its minimum (340 px): ${width}`);
    console.log(`Card minimum width Chromium checks: ${checks}`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""


DETAIL_BROWSER = TWO_COLUMNS + r"""
const assert = require("node:assert/strict");
const http = require("node:http");
const fs = require("node:fs");
const path = require("node:path");
const { chromium } = require(process.env.DASTEAM_TEST_PLAYWRIGHT);
let checks = 0;
const check = (value, message) => { assert.ok(value, message); checks++; };
const html = fs.readFileSync(process.argv[1], "utf8"), staticDir = process.argv[2];
const long = Array.from({ length: 60 }, (_, i) => "line " + i).join("\n\n");
const msg = (id, extra) => ({ id, topic: "t", sender_disp: "Priam", kind: "note", priority: "normal", subject: "subject " + id,
  reply_to: null, task_id: null, broadcast: false, created_at: 1900 + id, to: ["Hector"], cc: [], body: "body " + id, ...extra });
const task = { id: 7, topic: "t", title: "Build the popup", owner_disp: "Hector", assigner_disp: "Priam", state: "in_progress",
  priority: "high", kind: "task", level: 4, pr: "https://github.com/o/r/pull/12", created_at: 1000, updated_at: 1990, ack_due_at: null,
  summary: "Half **done**", brief: { goal: "Make **one** popup\n\n- tasks\n- messages", done: "PR up", cap: "150m", tree: "~/x", checks: "run `tests`" },
  events: [{ at: 1100, actor: "Hector", change: "state assigned -> in_progress" }], earlier: 0,
  messages: [msg(21, { task_id: 7, kind: "result", subject: "First result", body: "## Result\n\n- one\n- two" })] };
const message = msg(21, { task_id: 7, kind: "result", subject: "First result", body: long, thread: [msg(22, { reply_to: 21, subject: "re: First result" })], acks: [], artifacts: [] });
const snapshot = {
  t: 2000, clock: "12:30 PST", timezone: "America/Los_Angeles", token: "t", page: "t",
  ui: { layout: { top: ["team", "tasks", "messages"] } },
  host: { machine_name: "m", cpu_busy_pct: 1, cores_effective: 4, runq: 0, mem_used_gib: 1, mem_total_gib: 8, mem_headroom_gib: 6, disk_summary: "" },
  queue: { name: "default", running: 0, ready: 0, workers: [], model: {} },
  roster: [], jobs: [], prs: [], alerts: [], questions: [], mail: { as: "Viewer", messages: [] }, managed: [],
  tasks: [{ id: 7, topic: "t", owner_disp: "Hector", state: "in_progress", priority: "high", updated_at: 1990, title: task.title, summary: "Half", kind: "task", pr: null }],
  messages: [{ ...msg(21, { task_id: 7, kind: "result", subject: "First result" }), time: "12:00", body_cut: false },
             { ...msg(22, { reply_to: 21, subject: "re: First result" }), time: "12:01", body_cut: false }],
};
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://127.0.0.1");
  const send = o => { res.setHeader("content-type", "application/json"); res.end(JSON.stringify(o)); };
  if (url.pathname === "/") { res.setHeader("content-type", "text/html"); res.end(html); return; }
  if (url.pathname === "/api/task/7") return send(task);
  if (url.pathname === "/api/message/21") return send(message);
  if (url.pathname === "/api/message/31") return send({ ...msg(31, { subject: "Mail for you", body: "mail body", to: ["Viewer"] }), thread: [], acks: [], artifacts: [] });
  if (url.pathname === "/api/message/22") return send({ ...message, id: 22, subject: "re: First result", reply_to: 21, thread: [], body: "body 22" });
  if (url.pathname === "/api/events") { res.writeHead(200, { "content-type": "text/event-stream" }); res.write("data: " + JSON.stringify(snapshot) + "\n\n"); return; }
  res.writeHead(404); res.end();
});
(async () => {
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  const browser = await chromium.launch({ headless: true, executablePath: process.env.DASTEAM_TEST_CHROMIUM });
  try {
    const page = await browser.newPage();
    await twoColumns(page, ["alpha", "beta", "t"]);
    page.on("pageerror", error => { console.error("Page error:", error); process.exitCode = 1; });
    await page.goto(`http://127.0.0.1:${server.address().port}/`);
    await page.evaluate(s => accept(s), snapshot);
    for (const [width, height] of [[1200, 800], [390, 700]]) {
      await page.setViewportSize({ width, height });
      if (width < 760) await page.click("#tasksbtn");
      check(await page.locator("#dsheet").isHidden(), `${width}: no popup before a click`);
      await page.locator("#tasks .task").first().click();
      await page.locator("#dsheet .dbody .dchips").waitFor();
      const body = page.locator("#dbody");
      const text = (await body.innerText()).toLowerCase();
      for (const want of ["in progress", "high priority", "level L4", "Hector", "Priam", "Goal", "Done when", "Time cap", "Tree", "Checks", "Summary", "Updates", "state assigned -> in_progress", "First result"])
        check(text.includes(want.toLowerCase()), `${width}: task popup shows ${want}`);
      check(await body.locator(".dsec .md ul li").count() === 2, `${width}: the goal's list is formatted`);
      check(await body.locator(".dsec .md code").count() >= 1 && await body.locator(".dsec .md strong").count() >= 1, `${width}: code and emphasis are formatted`);
      check(await body.locator(".dupd .upd .md ul li").count() === 2, `${width}: a message among the updates is formatted`);
      check(text.indexOf("goal") < text.indexOf("updates") && text.indexOf("state assigned") < text.indexOf("first result"), `${width}: text, then updates in time order`);
      check(await page.locator("#dsheet .dchip.green").count() === 1, `${width}: the state chip is coloured`);
      if (process.env.DASTEAM_TEST_SCREENSHOT_DIR) { fs.mkdirSync(process.env.DASTEAM_TEST_SCREENSHOT_DIR, { recursive: true }); await page.screenshot({ path: path.join(process.env.DASTEAM_TEST_SCREENSHOT_DIR, `task-popup-${width}.png`) }); }
      // The same frame opens a message from the task, and the task from the message.
      await body.locator(".usubj").first().click();
      await page.waitForFunction(() => document.getElementById("dbody").innerText.includes("line 59"));
      check((await body.innerText()).toLowerCase().includes("thread"), `${width}: the message popup shows its thread as the updates`);
      check(await page.locator("#dback").isVisible(), `${width}: back is offered after following a link`);
      const scroll = await page.locator("#dbody").evaluate(n => ({ sh: n.scrollHeight, ch: n.clientHeight }));
      check(scroll.sh > scroll.ch, `${width}: a long body scrolls inside the popup`);
      const box = await page.locator("#dsheet .dbox").boundingBox();
      check(box.y + box.height <= height + 1 && box.width <= width, `${width}: the popup fits the viewport`);
      await body.locator(".dchip.link").click();
      await page.waitForFunction(() => document.getElementById("dbody").innerText.toLowerCase().includes("goal"));
      await page.click("#dback"); await page.click("#dback").catch(() => {});
      await page.keyboard.press("Escape");
      check(await page.locator("#dsheet").isHidden(), `${width}: Esc closes`);
      // A message row opens the same popup.
      if (width < 760) { await page.click("#sec-tasks .sheet-close"); await page.click("#msgsbtn"); }
      await page.locator("#messages .msg").first().click();
      await page.waitForFunction(() => document.getElementById("dbody").innerText.toLowerCase().includes("thread"));
      check(await page.locator("#dsheet .dchip.link").count() === 1 && (await page.locator("#dtitle").innerText()).includes("First result"), `${width}: a message opens the same popup with subject and task link`);
      await page.locator("#dclose").click();
      check(await page.locator("#dsheet").isHidden(), `${width}: × closes`);
      await page.locator("#messages .msg").first().click();
      await page.locator("#dsheet").waitFor();
      if (width >= 760) {
        await page.mouse.click(2, 2);
        check(await page.locator("#dsheet").isHidden(), `${width}: the backdrop closes`);
      }
    }
    if (await page.locator("#dsheet").isVisible()) await page.locator("#dclose").click();
    // The Mail entry and the task link of a question (in its question card) open the same popup.
    await page.setViewportSize({ width: 1200, height: 800 });
    const withMail = { ...snapshot, t: 2001,
      mail: { as: "Viewer", messages: [{ ...msg(31, { subject: "Mail for you", body: "mail body", to: ["Viewer"] }), time: "12:02", body_cut: false }] },
      questions: [{ id: 41, topic: "t", asker: "Priam", asker_key: "priam", subject: "Ship?", text: "Ship it?", options: ["yes", "no"],
                    task_id: 7, created_at: 1950, state: "waiting_owner", thread: [] }] };
    await page.evaluate(s => accept(s), withMail);
    await page.locator(".qcard").waitFor({ state: "visible" });
    const chipBox = await page.evaluate(() => { const n = [...document.querySelectorAll(".qcard .q span")].find(x => x.textContent === "task #7");
      const r = n.getBoundingClientRect(); return { x: r.x, y: r.y, width: r.width, height: r.height }; });
    await page.mouse.click(chipBox.x + chipBox.width / 2, chipBox.y + chipBox.height / 2);
    await page.waitForFunction(() => document.getElementById("dbody").innerText.toLowerCase().includes("goal"));
    const top = await page.evaluate(() => { const r = document.querySelector("#dsheet .dbox").getBoundingClientRect();
      return !!document.elementFromPoint(r.x + r.width / 2, r.y + 20).closest("#dsheet"); });
    check(top, "the popup opened from a question card is above the cards");
    await page.keyboard.press("Escape");
    check(await page.locator("#dsheet").isHidden() && await page.locator(".qcard").isVisible(), "Esc closes the popup, the question card stays");
    await page.locator("#qbtn").click();
    check(await page.evaluate(() => document.activeElement.dataset.qctl) === "opt:yes", "the badge goes to the question card's first control");
    await page.locator("#mailbtn").click();
    await page.locator("#maillist .m").first().click();
    await page.waitForFunction(() => document.getElementById("dbody").innerText.includes("mail body"));
    check((await page.locator("#dtitle").innerText()).includes("Mail for you"), "a Mail entry opens the message popup");
    await page.keyboard.press("Escape");
    check(await page.locator("#dsheet").isHidden() && await page.locator("#mail").isVisible(), "Esc closes the popup, the Mail panel stays");
    console.log("detail popup checks: " + checks);
  } finally { await browser.close(); server.close(); }
})().catch(e => { console.error(e); process.exit(1); });
"""
