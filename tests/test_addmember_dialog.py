# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""The Add member popup as the owner used it: SSH hosts configured after the dashboard started, a
bridge still running the code from before an update, the template shown, and a form submitted with
a blank name."""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import types
import unittest
from pathlib import Path
from unittest import mock

from dasteam.config import load_config
from dasteam.managed.bridge import Bridge
from dasteam.managed.team import DEFAULT_PROMPT, Managed
from dasteam.store.db import LocalStore
from dasteam.tui.web import Dashboard

from test_addmember import ADD_MEMBER_PAGE, PAGE

# The harness of test_addmember (its fake DOM, storage and fetch), with these checks in place of its own.
HARNESS = ADD_MEMBER_PAGE[:ADD_MEMBER_PAGE.index("(async () => {")]
DIALOG_PAGE = HARNESS + r"""
listings["/home/user"] = listings[""];
listings["/srv"] = { host: "dev2", path: "/srv", parent: "/", entries: ["w"], truncated: false };
(async () => {
// No stored template: the field shows the built-in one, says so, and Reset names it.
const builtin = "Join {team} as {name} with role {role} and follow the team skill.";
const t = { ...team("o", null), default_prompt_template: builtin, ssh_hosts: [], online: true, bridge_code: { current: true } };
const a = addCard(t);
assert.equal(a.f.prompt.value, builtin);
assert.match(a.promptNote.textContent, /built-in template/);
assert.ok(button(a.form, /^reset to the built-in template$/i));
a.f.prompt.value = "my own words"; a.f.prompt.on.input();
assert.match(a.promptNote.textContent, /^edited/);
await button(a.form, /reset to the built-in template/i).on.click();
assert.equal(a.f.prompt.value, builtin);
assert.match(a.promptNote.textContent, /built-in template/);
const own = addCard({ ...t, topic: "p", prompt_template: "Team words" });
assert.match(own.promptNote.textContent, /team's template/);

// The form is a two-column grid of label and field pairs: a hidden directory picker takes no cell, so a
// filler beside it would shift every later label into the field column ("model", "LLM gateway", ...).
const cells = [...a.form.children].filter(c => !/tbridge|tdirpicker|tactions/.test(c.className));
assert.equal(cells.length % 2, 0);
cells.forEach((c, i) => assert.equal(c.tag === "label", i % 2 === 0, `cell ${i} is ${c.tag}`));
assert.match(page, /\.taddform \.tdirpicker \{ grid-column: 1 \/ -1;/);

// A host configured after the form was built appears with the next snapshot; the selection stays.
assert.deepEqual([...a.f.host.children].map(o => o.value), [""]);
addSync(a, { ...t, ssh_hosts: ["dev3"] });
assert.deepEqual([...a.f.host.children].map(o => o.value), ["", "dev3"]);
a.f.host.value = "dev3";
addSync(a, { ...t, ssh_hosts: ["dev3", "dev4"] });
assert.equal(a.f.host.value, "dev3");

// A bridge running older code (or code from before the check) is named, with the restart.
assert.equal(a.bridgeNote.textContent, "");
addSync(a, { ...t, ssh_hosts: ["dev3"], bridge_code: undefined });
assert.match(a.bridgeNote.textContent, /older than this dashboard.*dasteam restart serve/);
addSync(a, { ...t, ssh_hosts: ["dev3"], bridge_code: { current: false } });
assert.match(a.bridgeNote.textContent, /older than its checkout.*dasteam restart serve/);
addSync(a, { ...t, ssh_hosts: ["dev3"], online: false });
assert.match(a.bridgeNote.textContent, /offline/);
addSync(a, { ...t, ssh_hosts: ["dev3"] });

// Browse lists on the host chosen under Run on (dev3 here), which it sends; never used starts at home;
// a directory that is gone falls back to home; the listing says on which host it reads.
a.f.cwd.value = "";
await a.browse.on.click();
assert.equal(calls.at(-1)[0], "term/o/dirs?path=&host=dev3");
assert.equal(a.dirPath.textContent, "/home/user");
await a.browse.on.click();  // closes
a.f.cwd.value = "/gone";
await a.browse.on.click();
assert.deepEqual(calls.slice(-2).map(c => c[0]), ["term/o/dirs?path=%2Fgone&host=dev3", "term/o/dirs?path=&host=dev3"]);
assert.equal(a.dirPath.textContent, "/home/user");
assert.match(a.dirNote.textContent, /^\/gone: .*showing the home directory$/);
await a.browse.on.click();
a.f.cwd.value = "/srv";
await a.browse.on.click();
assert.equal(a.dirWhere.textContent, "directories on dev2");
await a.dirSelect.on.click();
assert.equal(a.f.cwd.value, "/srv");

// Changing Run on closes the picker and forgets its path; this machine sends no host.
await a.browse.on.click();
assert.equal(a.picker.hidden, false);
assert.equal(a.cwdPath, "/srv");
a.f.host.value = "";
a.f.host.on.change();
assert.equal(a.picker.hidden, true);
assert.equal(a.cwdPath, null);
assert.equal(a.dirPath.textContent, "");
assert.equal(a.dirList.children.length, 0);
a.f.cwd.value = "";
await a.browse.on.click();
assert.equal(calls.at(-1)[0], "term/o/dirs?path=");
await a.browse.on.click();
a.f.host.value = "dev3";
a.f.host.on.change();
a.f.cwd.value = "/srv";

// The owner's form: name blank, CLI chosen, role, a working directory, host dev3: it is sent whole.
a.f.name.value = ""; a.f.role.value = "developer";
await submitAdd(a);
const [where, body] = posted.at(-1);
assert.equal(where, "term/o/add");
assert.deepEqual([body.name, body.cli, body.role, body.cwd, body.host, body.prompt], [null, "claude", "developer", "/srv", "dev3", null]);
assert.equal(a.f.name.attrs.required, undefined);
assert.equal(a.f.cli.attrs.required, undefined);
// The form has no team dropdown: the clicked button fixes the team.
assert.equal(a.choice, undefined);
assert.equal(a.form.all().filter(n => n.attrs.id === "addteam" || n.attrs.for === "addteam").length, 0);

// addCardPlace positions the popup beside the trigger button (right, else left, else below/above), always inside the 8px viewport margin.
eval(fn("addCardPlace"));
// Room on the right (typical desktop: team card on the left).
assert.deepEqual(addCardPlace({ left: 360, right: 390, top: 200, bottom: 222 }, 560, 400, 1440, 900), [396, 200]);
// Right overflows bottom: clamp vertically inside viewport.
assert.deepEqual(addCardPlace({ left: 360, right: 390, top: 700, bottom: 722 }, 560, 400, 1440, 900), [396, 492]);
// No room on the right, room on the left.
assert.deepEqual(addCardPlace({ left: 900, right: 930, top: 200, bottom: 222 }, 560, 400, 1440, 900), [334, 200]);
// Neither side fits: below the button, clamped horizontally inside viewport.
assert.deepEqual(addCardPlace({ left: 400, right: 430, top: 100, bottom: 122 }, 560, 400, 800, 700), [8, 128]);
// Neither side fits and below overflows: above the button.
assert.deepEqual(addCardPlace({ left: 400, right: 430, top: 550, bottom: 572 }, 560, 400, 800, 700), [8, 144]);
})().catch(e => { console.error(e); process.exit(1); });
"""


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestDialogPage(unittest.TestCase):
    def test_template_hosts_bridge_note_browse_and_the_owners_form(self) -> None:
        subprocess.run(["node", "-e", DIALOG_PAGE, str(PAGE)], check=True)


class DialogCase(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.home = Path(self.tmp.name)
        self.config = load_config(home=self.home, allow_unsafe_fs=True)
        self.store = LocalStore(self.config)
        self.store.create_topic("alpha")
        self.store.create_managed_team(host="local", topic="alpha", socket="dasteam", bridge_token="t")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def write_config(self, text: str) -> None:
        """Change config.toml with a modification time other than the one read before."""
        path = self.home / "config.toml"
        before = path.stat().st_mtime_ns if path.exists() else 0
        path.write_text(text, encoding="utf-8")
        os.utime(path, ns=(before + 10**9, before + 10**9))


class TestConfigCurrent(DialogCase):
    def test_dashboard_offers_ssh_hosts_configured_after_it_started(self) -> None:
        dash = Dashboard(self.store, self.config)
        self.assertEqual(dash.managed_teams()[0]["ssh_hosts"], [])
        self.write_config('[managed]\nssh_hosts = ["dev3"]\n')
        dash.reload_settings()
        team = dash.managed_teams()[0]
        self.assertEqual(team["ssh_hosts"], ["dev3"])
        self.assertIsNone(team["prompt_template"])
        self.assertEqual(team["default_prompt_template"], DEFAULT_PROMPT)

    def test_bridge_checks_the_host_against_the_current_configuration(self) -> None:
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        bridge = Bridge(self.store, self.config, managed=mg)
        self.assertEqual(mg.ssh_hosts("alpha"), [])
        self.write_config('[managed]\nssh_hosts = ["dev3"]\n')
        bridge.refresh()
        self.assertEqual(mg.ssh_hosts("alpha"), ["dev3"])
        self.assertEqual(mg.remote_host("alpha", "dev3"), "dev3")
        self.write_config("[managed\n")  # half written: the configuration in use stays
        bridge.refresh()
        self.assertEqual(mg.ssh_hosts("alpha"), ["dev3"])


class TestBridgeCode(DialogCase):
    def test_bridge_publishes_whether_it_runs_its_checkouts_code(self) -> None:
        source = self.home / "probe.py"
        source.write_text("X = 1\n", encoding="utf-8")
        probe = types.ModuleType("dasteam._dialog_probe")
        probe.__file__ = str(source)
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        mg.tmux.running.return_value = False
        with mock.patch.dict(sys.modules, {probe.__name__: probe}):
            bridge = Bridge(self.store, self.config, managed=mg)
            bridge.publish()
            self.assertEqual(mg.list(local=False)[0]["bridge_code"], {"current": True, "started": bridge.started})
            self.assertTrue(Dashboard(self.store, self.config).managed_teams()[0]["bridge_code"]["current"])
            st = source.stat()
            source.write_text("X = 2\n", encoding="utf-8")
            os.utime(source, ns=(st.st_atime_ns, st.st_mtime_ns + 10**9))
            bridge.publish()
            self.assertFalse(mg.list(local=False)[0]["bridge_code"]["current"])
            self.assertFalse(Dashboard(self.store, self.config).managed_teams()[0]["bridge_code"]["current"])

    def test_a_bridge_from_before_the_check_publishes_no_code_state(self) -> None:
        mg = Managed(self.store, self.config, tmux=mock.Mock(), host="local", env={})
        mg.tmux.running.return_value = False
        mg.publish_state()  # what a bridge of the older code publishes
        team = Dashboard(self.store, self.config).managed_teams()[0]
        self.assertTrue(team["online"])
        self.assertIsNone(team["bridge_code"])


if __name__ == "__main__":
    unittest.main()
