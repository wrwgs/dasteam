"""Headless Chromium checks for the Appearance popup (opt-in browser tool path)."""

from __future__ import annotations

import os
import shutil
import subprocess
import unittest
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
HAVE_BROWSER = bool(os.environ.get("DASTEAM_TEST_PLAYWRIGHT") and os.environ.get("DASTEAM_TEST_CHROMIUM"))


@unittest.skipUnless(shutil.which("node") and HAVE_BROWSER, "requires Node, Playwright and Chromium paths")
class TestAppearanceBrowser(unittest.TestCase):
    def test_popup_migration_modes_terminal_themes_and_phone_sheet(self) -> None:
        subprocess.run(["node", "-e", BROWSER, str(PAGE)], check=True, env=os.environ)

    def test_team_select_filter_reload_and_phone(self) -> None:
        subprocess.run(["node", "-e", TEAM_SELECT_BROWSER, str(PAGE)], check=True, env=os.environ)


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
      check(actual.selectionBackground === rgb(expected.selection), `${label} page selection background`);
      check(actual.selectionForeground === rgb(expected.selectionText), `${label} page selection text`);
      check(actual.terminalBackground === actual.expectedTerminalBackground, `${label} terminal background resolves its palette`);
      check(actual.terminalForeground === expected.text, `${label} terminal text`);
      check(actual.terminalSelectionBackground === expected.selection, `${label} terminal selection background`);
      check(actual.terminalSelectionForeground === expected.selectionText, `${label} terminal selection text`);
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


if __name__ == "__main__":
    unittest.main()
