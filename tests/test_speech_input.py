# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Speech input in a terminal card: a microphone toggle on the browser's own SpeechRecognition. The
page's functions run in Node against a recogniser that records what the page sets and does and lets
the test fire `result`, `error` and `end` events, a clock the test moves, and a terminal that records
`paste` calls. A click turns the button on, red, and it stays on until the next click; a recogniser
that ends by itself while on is replaced and the text heard so far is kept; a recogniser that keeps
ending at once turns it off. The words heard show in the card's line and never reach the terminal;
the final text is pasted once, without a newline, into the card that listened; one card listens at a
time; every error says what it means; a browser without recognition, or a page that is not a secure
context, gets a disabled button that says which; `[web] speech_lang` is validated and passed on."""

from __future__ import annotations

import shutil
import subprocess
import unittest
from pathlib import Path

from dasteam.tui.web import DEFAULT_UI, ui_settings

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"

HARNESS = r"""
const assert = require("node:assert/strict");
const page = require("node:fs").readFileSync(process.argv[1], "utf8");
const pick = re => page.match(re)[0];
const fn = name => (page.match(new RegExp("^function " + name + "\\(.*?^}", "ms")) || [""])[0];
class Node {
  constructor(tag) { this.tag = String(tag).toLowerCase(); this.children = []; this.textContent = ""; this.className = ""; this.title = ""; this.on = {}; this.disabled = false; this.attrs = {}; }
  setAttribute(k, v) { this.attrs[k] = String(v); if (k === "class") this.className = String(v); if (k === "title") this.title = String(v); }
  getAttribute(k) { return Object.prototype.hasOwnProperty.call(this.attrs, k) ? this.attrs[k] : null; }
  append(...kids) { this.children.push(...kids); }
  replaceChildren(...kids) { this.children = [...kids]; }
  addEventListener(kind, f) { this.on[kind] = f; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
}
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); attrs = attrs || {};
  n.className = attrs.class || ""; n.textContent = attrs.text || ""; n.title = attrs.title || "";
  for (const [k, v] of Object.entries(attrs)) {
    if (v == null || v === false) continue;
    if (k.startsWith("on")) n.on[k.slice(2)] = v;
    else if (k !== "class" && k !== "text" && k !== "title") n.setAttribute(k, v);
  }
  n.append(...kids.flat().filter(k => k != null && typeof k === "object")); return n;
};
// The recogniser as a browser has it: it records what the page sets and calls.
const recs = [];
class FakeRec {
  constructor() { this.started = 0; this.stopped = 0; this.aborted = 0; recs.push(this); }
  start() { this.started++; }
  stop() { this.stopped++; }
  abort() { this.aborted++; }
  // The result list of a session: [transcript, isFinal] each.
  result(list) { this.onresult({ results: list.map(([t, f]) => Object.assign([{ transcript: t }], { isFinal: f })) }); }
  error(code) { this.onerror({ error: code }); }
  end() { this.onend(); }
}
const window = { SpeechRecognition: FakeRec, isSecureContext: true, on: {}, addEventListener(kind, f) { this.on[kind] = f; } };
// The clock the page reads, moved by the test (in ms).
let clock = 0;
const performance = { now: () => clock };
// setTimeout, as a list the test runs by hand.
const timers = [];
const setTimeout = (f, ms) => { timers.push({ f, ms, cleared: false }); return timers.length; };
const clearTimeout = id => { if (id) timers[id - 1].cleared = true; };
const termId = (t, n) => `term:${t}/${n}`, TERM_CONTROLS = { start: null }, termControl = () => {}, termRetryCopy = () => {}, termClose = () => {}, openDir = () => {};
const termClearHeldCopy = () => {}, termDrop = () => {}, termNote = () => {}, termLinkStep = l => l, term = { selected: null };
const ui = {};
// What applySettings reads and writes besides the speech language.
const root = { dataset: {}, style: { setProperty() {} } };
const document = { documentElement: root, getElementById: () => ({ hidden: false }), createElementNS: (_ns, tag) => new Node(tag) };
let applied = "", appearanceTouched = true, ownTopic = true, activePopup = null, layoutHas = new Set();
const setPalette = () => {}, setPopup = () => {}, setText = () => {}, memo = {};
// The page's window-level speech listeners, if it has any, are installed on the fake window.
const winListeners = [...page.matchAll(/^window\.addEventListener\("(\w+)", (speech\w+)\);$/gm)];
eval(pick(/^let speechLang = null, speechCard = null;$/m) + "\n" + pick(/^const SPEECH_ERRORS = \{.*?^\};/ms) + "\n"
     + (page.match(/^const SPEECH_(?!ERRORS)\w+ = .*$/gm) || []).join("\n") + "\n"
     + ["speechSupport", "speechSay", "speechShow", "speechMic", "speechToggle", "speechText", "speechStart", "speechListen",
        "speechStop", "speechEnd", "speechCancel", ...winListeners.map(m => m[2]), "cardGlyph", "termChatIcon", "termChatSetIcon", "termChatCaps", "termChatPrimaryMode", "termChatComposerSync", "speechBoxWrite", "speechBoxOn", "speechBoxOff", "termChatMount", "termCard", "termDetach", "applySettings"].map(fn).join("\n")
     + "\nfor (const m of winListeners) window.addEventListener(m[1], eval(m[2]));"
     + "\nglobalThis.S = { setLang: l => { speechLang = l; }, card: () => speechCard, applySettings, ERRORS: SPEECH_ERRORS,"
     + " QUICK_MS: typeof SPEECH_QUICK_MS === 'undefined' ? 0 : SPEECH_QUICK_MS, QUICK_LIMIT: typeof SPEECH_QUICK_LIMIT === 'undefined' ? 0 : SPEECH_QUICK_LIMIT };");
// A card with an attached terminal that records its pastes.
const card = name => {
  const c = termCard("t", name);
  c.xt = { pastes: [], paste(text) { this.pastes.push(text); } };
  return c;
};
const click = c => c.mic.on.click({});
const last = () => recs[recs.length - 1];
// The recogniser ends by itself after `ms` (silence, the browser's time limit).
const endsAfter = (r, ms) => { clock += ms; r.end(); };
"""


def node(script: str) -> None:
    subprocess.run(["node", "-e", HARNESS + script, str(PAGE)], check=True)


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestSpeechInputPage(unittest.TestCase):
    def test_the_button_is_in_each_card_and_the_line_is_in_its_body(self) -> None:
        node(r"""
const a = card("Ada"), b = card("Zed");
for (const c of [a, b]) {
  assert.ok(c.box.all().includes(c.mic), "the card holds its button");
  assert.ok(c.box.all().includes(c.heard), "the card holds its line");
}
assert.notEqual(a.mic, b.mic);
assert.notEqual(a.heard, b.heard);
assert.equal(a.mic.disabled, false);
assert.match(a.mic.title, /click to turn on/);
""")

    def test_mic_button_renders_inline_svg_glyph_with_accessible_label_and_states(self) -> None:
        node(r"""
const a = card("Ada");
assert.equal(a.mic.getAttribute("aria-label"), "Mic");
assert.equal(a.mic.textContent.trim(), "", "Mic button renders SVG glyph without text label");
const svg = a.mic.all().find(n => n.tag === "svg");
assert.ok(svg, "Mic button contains inline <svg>");
assert.equal(svg.getAttribute("viewBox"), "0 0 16 16");
assert.equal(svg.getAttribute("width"), "14");
assert.equal(svg.getAttribute("height"), "14");
assert.equal(svg.getAttribute("stroke"), "currentColor");
assert.equal(svg.getAttribute("fill"), "none");
assert.equal(svg.getAttribute("stroke-width"), "1.6");
assert.equal(svg.getAttribute("stroke-linecap"), "round");
assert.equal(svg.getAttribute("stroke-linejoin"), "round");
assert.equal(svg.getAttribute("aria-hidden"), "true");
assert.ok(svg.children.length >= 3, "microphone SVG has capsule, cradle and stand primitives");
// Active recording state keeps SVG glyph, aria-label, listening class, and aria-pressed.
assert.equal(a.mic.getAttribute("aria-pressed"), "false");
click(a);
assert.equal(a.mic.className, "tmic listening");
assert.equal(a.mic.getAttribute("aria-pressed"), "true");
assert.equal(a.mic.getAttribute("aria-label"), "Mic");
assert.ok(a.mic.all().includes(svg), "SVG glyph remains intact while listening");
click(a); recs[0].end();
assert.equal(a.mic.className, "tmic");
assert.equal(a.mic.getAttribute("aria-pressed"), "false");
// Unsupported browser keeps SVG glyph, disabled state, aria-label, and reason title.
delete window.SpeechRecognition; delete window.webkitSpeechRecognition;
const disabled = card("Zed");
assert.equal(disabled.mic.disabled, true);
assert.equal(disabled.mic.getAttribute("aria-label"), "Mic");
assert.match(disabled.mic.title, /Chrome or Safari/);
assert.ok(disabled.mic.all().some(n => n.tag === "svg"), "disabled Mic button still renders inline <svg>");
""")

    def test_the_recogniser_is_set_up_for_interim_results_and_the_setting_language(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
assert.equal(recs.length, 1);
const r = recs[0];
assert.deepEqual([r.interimResults, r.continuous, r.started, r.lang], [true, true, 1, undefined]);  // no setting: the browser's language
click(a); r.end();
S.setLang("de-DE");
click(a);
assert.equal(recs[1].lang, "de-DE");
""")

    def test_a_click_turns_it_on_and_the_next_click_turns_it_off_and_pastes_once(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
assert.equal(recs.length, 1);
assert.deepEqual([recs[0].started, recs[0].stopped], [1, 0]);
assert.equal(S.card(), a);
recs[0].result([["make it so", true]]);
click(a);
assert.deepEqual([recs.length, recs[0].started, recs[0].stopped], [1, 1, 1]);
// A click while the recogniser is ending neither starts nor stops anything.
click(a);
assert.deepEqual([recs.length, recs[0].stopped], [1, 1]);
assert.deepEqual(a.xt.pastes, []);
recs[0].end();
assert.deepEqual(a.xt.pastes, ["make it so"]);
assert.equal(S.card(), null);
// Ended, the next click turns it on again with a new recogniser.
click(a);
assert.deepEqual([recs.length, recs[1].started], [2, 1]);
""")

    def test_it_stays_on_through_pointer_release_key_release_and_blur(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
for (const kind of ["pointerup", "pointercancel", "keyup", "blur"]) if (a.mic.on[kind]) a.mic.on[kind]({ key: " ", preventDefault() {} });
if (window.on.blur) window.on.blur();  // the page loses the focus
assert.equal(recs[0].stopped, 0);
assert.equal(S.card(), a);
assert.equal(a.mic.className, "tmic listening");
""")

    def test_the_on_state_is_red_and_the_off_state_is_not(self) -> None:
        node(r"""
const css = sel => (page.match(new RegExp("^" + sel.replace(/\./g, "\\.") + " \\{([^}]*)\\}", "m")) || ["", ""])[1];
const on = css(".tbtns button.tmic.listening");
assert.match(on, /background: var\(--red\)/);
assert.match(on, /border-color: var\(--red\)/);
assert.match(on, /color: var\(--bg\)/);  // the palette's own ground: readable on its red in every palette
assert.match(on, /animation: micpulse/);
assert.doesNotMatch(css(".tbtns button.tmic"), /--red/);
const a = card("Ada");
assert.equal(a.mic.className, "tmic");
click(a);
assert.equal(a.mic.className, "tmic listening");
assert.match(a.mic.title, /click to turn off/);
click(a);  // off at once, while the recogniser still ends
assert.equal(a.mic.className, "tmic");
assert.match(a.mic.title, /click to turn on/);
recs[0].end();
assert.equal(a.mic.className, "tmic");
""")

    def test_interim_text_shows_on_the_card_and_never_reaches_the_terminal(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
const r = recs[0];
r.result([["hello wor", false]]);
assert.equal(a.heard.textContent, "hello wor");
r.result([["hello world", false]]);
assert.equal(a.heard.textContent, "hello world");
assert.deepEqual(a.xt.pastes, []);
click(a);
assert.deepEqual(a.xt.pastes, []);  // turned off, but the recogniser has not ended: still nothing
""")

    def test_the_final_text_is_pasted_once_without_a_newline_into_that_card(self) -> None:
        node(r"""
const a = card("Ada"), b = card("Zed");
click(a);
const r = recs[0];
// Several results, as a continuous recogniser gives: two final, one still interim.
r.result([["run the tests", true]]);
r.result([["run the tests", true], [" and then", true], [" commit", false]]);
assert.equal(a.heard.textContent, "run the tests and then commit");
assert.deepEqual(a.xt.pastes, []);
r.result([["run the tests", true], [" and then commit", true]]);
click(a);
assert.equal(r.stopped, 1);
r.end();
assert.deepEqual(a.xt.pastes, ["run the tests and then commit"]);
assert.ok(!/[\r\n]/.test(a.xt.pastes[0]));
assert.deepEqual(b.xt.pastes, []);
assert.equal(a.heard.textContent, "");
assert.equal(a.mic.className, "tmic");
assert.equal(S.card(), null);
// A second end event or the cut-off timer paste nothing again.
r.end();
for (const t of timers) if (!t.cleared) t.f();
assert.equal(a.xt.pastes.length, 1);
// Text with spaces and a newline around it is trimmed.
click(a);
recs[1].result([["  spaced out \n", true]]);
click(a); recs[1].end();
assert.deepEqual(a.xt.pastes, ["run the tests and then commit", "spaced out"]);
""")

    def test_interim_text_alone_is_not_pasted(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
recs[0].result([["only interim", false]]);
click(a); recs[0].end();
assert.deepEqual(a.xt.pastes, []);
assert.equal(a.heard.textContent, "nothing was recognised");
assert.match(a.heard.className, /\bbad\b/);
""")

    def test_a_recogniser_that_ends_by_itself_is_replaced_and_the_text_of_both_is_pasted_in_order(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
recs[0].result([["first part", true], [" and more", false]]);
endsAfter(recs[0], 8000);  // the browser ended it: a new one listens on
assert.equal(recs.length, 2);
assert.equal(recs[1].started, 1);
assert.equal(recs[0].stopped, 0);
assert.equal(S.card(), a);
assert.equal(a.mic.className, "tmic listening");
assert.deepEqual(a.xt.pastes, []);
recs[1].result([["second", false]]);
assert.equal(a.heard.textContent, "first part second");  // the line shows all heard so far
recs[1].result([["second part", true]]);
// A late event of the replaced recogniser changes nothing.
recs[0].result([["stale", true]]); recs[0].end();
assert.equal(recs.length, 2);
endsAfter(recs[1], 60000);
recs[2].result([["third", true]]);
click(a);
assert.equal(recs[2].stopped, 1);
recs[2].end();
assert.deepEqual(a.xt.pastes, ["first part second part third"]);
assert.equal(recs.length, 3);
""")

    def test_no_speech_keeps_it_on_and_a_real_failure_turns_it_off_with_the_message(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
recs[0].result([["kept", true]]);
recs[0].error("no-speech");
assert.equal(a.heard.className, "tnote tspeech");  // not said as a failure
endsAfter(recs[0], 8000);
assert.equal(recs.length, 2);
assert.equal(S.card(), a);
recs[1].error("aborted"); endsAfter(recs[1], 5000);
assert.equal(recs.length, 3);
assert.equal(a.mic.className, "tmic listening");
// The microphone refused: off, said, and the text heard so far pasted; no new recogniser.
recs[2].error("not-allowed");
assert.equal(a.mic.className, "tmic");
assert.equal(recs[2].stopped, 1);
recs[2].end();
assert.equal(recs.length, 3);
assert.equal(S.card(), null);
assert.equal(a.heard.textContent, S.ERRORS["not-allowed"]);
assert.match(a.heard.className, /\bbad\b/);
assert.deepEqual(a.xt.pastes, ["kept"]);
""")

    def test_a_recogniser_that_keeps_ending_at_once_turns_it_off(self) -> None:
        node(r"""
assert.ok(S.QUICK_LIMIT >= 2 && S.QUICK_MS > 0);
const a = card("Ada");
click(a);
recs[0].result([["before", true]]);
endsAfter(recs[0], 10);  // something was heard: not counted
// Ends at once with nothing heard, one fewer than the limit, then one that lasts: the count starts again.
for (let i = 1; i < S.QUICK_LIMIT; i++) endsAfter(last(), 10);
endsAfter(last(), S.QUICK_MS + 1);
assert.equal(S.card(), a);
const n = recs.length;
for (let i = 1; i < S.QUICK_LIMIT; i++) endsAfter(last(), 10);
assert.equal(S.card(), a);
endsAfter(last(), 10);  // the limit: turned off, said, and what was heard pasted
assert.equal(recs.length, n + S.QUICK_LIMIT - 1);
assert.equal(S.card(), null);
assert.equal(a.mic.className, "tmic");
assert.match(a.heard.textContent, /ended at once/);
assert.match(a.heard.className, /\bbad\b/);
assert.deepEqual(a.xt.pastes, ["before"]);
// A new recogniser that cannot start turns it off as well, with the text heard so far.
click(a);
last().result([["heard", true]]);
FakeRec.prototype.start = () => { throw new Error("busy"); };  // the browser refuses a new one
endsAfter(last(), 8000);
assert.equal(S.card(), null);
assert.equal(a.mic.className, "tmic");
assert.match(a.heard.textContent, /did not start.*busy/);
assert.deepEqual(a.xt.pastes, ["before", "heard"]);
""")

    def test_a_second_card_turning_on_turns_the_first_off(self) -> None:
        node(r"""
const a = card("Ada"), b = card("Zed");
click(a);
recs[0].result([["for ada", true]]);
click(b);
assert.equal(recs[0].stopped, 1, "the first card's recogniser is stopped");
assert.equal(a.mic.className, "tmic");
assert.equal(b.mic.className, "tmic listening");
assert.equal(recs.length, 2);
assert.equal(recs[1].started, 1);
assert.equal(S.card(), b);
// The first, ended, pastes what it heard into its own card, and not into the second.
recs[0].end();
assert.deepEqual([a.xt.pastes, b.xt.pastes], [["for ada"], []]);
assert.equal(S.card(), b);  // the first ending does not take the second's place
assert.equal(recs.length, 2);  // nor does it listen again
recs[1].result([["for zed", true]]);
click(b); recs[1].end();
assert.deepEqual([a.xt.pastes, b.xt.pastes], [["for ada"], ["for zed"]]);
""")

    def test_closing_the_card_drops_its_recogniser_and_pastes_nothing(self) -> None:
        node(r"""
// A card that closes drops its recogniser at once: nothing is pasted, even a final text, also one
// of a recogniser already replaced.
const a = card("Ada");
click(a);
recs[0].result([["too", true]]);
endsAfter(recs[0], 8000);
recs[1].result([["late", true]]);
speechCancel(a);
assert.equal(recs[1].aborted, 1);
assert.deepEqual(a.xt.pastes, []);
assert.equal(S.card(), null);
assert.equal(a.mic.className, "tmic");
assert.equal(recs[1].onend, null);
assert.equal(recs.length, 2);
""")

    def test_closing_the_terminal_card_drops_its_recogniser(self) -> None:
        node(r"""
const a = card("Ada");
a.link = { state: "attached" }; a.xt.dispose = () => {}; a.host.replaceChildren = () => {};
const xt = a.xt;
click(a);
recs[0].result([["unsaid", true]]);
termDetach(a);  // the card's x
assert.equal(recs[0].aborted, 1);
assert.deepEqual(xt.pastes, []);
assert.equal(S.card(), null);
assert.equal(a.speech, null);
""")

    def test_a_recogniser_that_never_ends_is_cut_off(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
recs[0].result([["stuck", true]]);
click(a);
assert.equal(timers.length, 1);
assert.equal(timers[0].ms, 3000);
timers[0].f();  // the browser never sent `end`
assert.equal(recs[0].aborted, 1);
assert.deepEqual(a.xt.pastes, ["stuck"]);
assert.equal(S.card(), null);
click(a);  // the button works again
assert.equal(recs.length, 2);
""")

    def test_every_error_says_what_it_means(self) -> None:
        node(r"""
const codes = ["not-allowed", "network", "audio-capture", "service-not-allowed", "language-not-supported"];
const said = new Set();
for (const code of codes) {
  const a = card("Ada");
  click(a);
  const r = last();
  r.error(code);
  assert.ok(a.heard.textContent.length > 10, code);
  assert.match(a.heard.className, /\bbad\b/);
  assert.equal(a.heard.textContent, S.ERRORS[code]);
  said.add(a.heard.textContent);
  r.end();  // the browser ends the session after an error: the message stays
  assert.equal(a.heard.textContent, S.ERRORS[code]);
  assert.deepEqual(a.xt.pastes, []);
  assert.equal(S.card(), null);
}
assert.equal(said.size, codes.length, "each code has a message of its own");
// A code the page does not know is still shown, with the code, and turns it off.
const b = card("Zed");
click(b); last().error("bad-grammar");
assert.match(b.heard.textContent, /bad-grammar/);
assert.equal(b.mic.className, "tmic");
// A recogniser that cannot start says so.
window.SpeechRecognition = class extends FakeRec { start() { throw new Error("already started"); } };
const c = card("Eve");
click(c);
assert.match(c.heard.textContent, /did not start.*already started/);
assert.equal(S.card(), null);
assert.equal(c.mic.className, "tmic");
""")

    def test_text_heard_before_an_error_is_still_pasted(self) -> None:
        node(r"""
const a = card("Ada");
click(a);
recs[0].result([["half", true]]);
recs[0].error("network");
recs[0].end();
assert.deepEqual(a.xt.pastes, ["half"]);
assert.equal(a.heard.textContent, S.ERRORS.network);
""")

    def test_without_recognition_or_a_secure_context_the_button_is_disabled_and_says_why(self) -> None:
        node(r"""
const titles = [];
// A recogniser and a secure context: enabled (also by the prefixed name, as Safari and Chrome have it).
assert.equal(card("a").mic.disabled, false);
const Rec = window.SpeechRecognition;
delete window.SpeechRecognition; window.webkitSpeechRecognition = Rec;
assert.equal(card("a").mic.disabled, false);
// Firefox: no recogniser.
delete window.webkitSpeechRecognition;
const none = card("a");
assert.equal(none.mic.disabled, true);
assert.match(none.mic.title, /Chrome or Safari/);
titles.push(none.mic.title);
// Plain http to a name that is not localhost.
window.SpeechRecognition = Rec; window.isSecureContext = false;
const plain = card("a");
assert.equal(plain.mic.disabled, true);
assert.match(plain.mic.title, /https or localhost/);
titles.push(plain.mic.title);
assert.notEqual(titles[0], titles[1]);
// Clicking a disabled button (a key reaches it) starts nothing and says why.
click(plain);
assert.equal(recs.length, 0);
assert.equal(plain.heard.textContent, titles[1]);
assert.match(plain.heard.className, /\bbad\b/);
assert.equal(plain.mic.className, "tmic");
""")

    def test_speech_lang_setting_reaches_the_recogniser_through_apply_settings(self) -> None:
        node(r"""
S.applySettings({ theme: "dark", palette: "default", speech_lang: "fr-CA", layout: {} });
const a = card("Ada");
click(a);
assert.equal(recs[0].lang, "fr-CA");
click(a); recs[0].end();
// Unset again: the browser's language.
S.applySettings({ theme: "dark", palette: "default", speech_lang: null, layout: {} });
click(a);
assert.equal(recs[1].lang, undefined);
""")


class TestSpeechLangSetting(unittest.TestCase):
    def test_default_is_none_and_not_reported(self) -> None:
        ui, errors = ui_settings({})
        self.assertEqual((ui["speech_lang"], errors), (None, []))
        self.assertIsNone(DEFAULT_UI["speech_lang"])

    def test_a_language_tag_is_accepted(self) -> None:
        for tag in ("en", "en-US", "de-DE", "zh-Hant-TW", "sr-Latn-RS", "es-419"):
            with self.subTest(tag=tag):
                self.assertEqual(ui_settings({"speech_lang": tag}), ({**DEFAULT_UI, "speech_lang": tag}, []))

    def test_other_values_keep_the_default_and_are_reported(self) -> None:
        for invalid in ("", " ", "e", "en US", "en_US", "-en", "en-", "en--US", "x" * 36, "en-" + "a" * 9, 5, True, None, ["en-US"], {"a": 1}):
            with self.subTest(invalid=invalid):
                ui, errors = ui_settings({"speech_lang": invalid})
                self.assertIsNone(ui["speech_lang"])
                self.assertEqual(errors, ["[web] speech_lang: a BCP 47 language tag such as en-US; using None"])


if __name__ == "__main__":
    unittest.main()
