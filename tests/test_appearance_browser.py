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
    console.log(`Appearance Chromium checks: ${checks}/26`);
  } finally {
    await browser.close();
    await new Promise(resolve => server.close(resolve));
  }
})().catch(error => { console.error(error); server.close(); process.exitCode = 1; });
"""


if __name__ == "__main__":
    unittest.main()
