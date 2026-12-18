"""Speech input in a terminal card: a push-to-talk microphone button on the browser's own
SpeechRecognition. The page's functions run in Node against a recogniser that records what the page
sets and does and lets the test fire `result`, `error` and `end` events, and a terminal that records
`paste` calls. The words heard show in the card's line and never reach the terminal; the final text
is pasted once, without a newline, into the card that listened; one card listens at a time; every
error says what it means; a browser without recognition, or a page that is not a secure context,
gets a disabled button that says which; `[web] speech_lang` is validated and passed on."""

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
const fn = name => pick(new RegExp("^function " + name + "\\(.*?^}", "ms"));
class Node {
  constructor(tag) { this.tag = tag; this.children = []; this.textContent = ""; this.className = ""; this.title = ""; this.on = {}; this.disabled = false; }
  append(...kids) { this.children.push(...kids); }
  addEventListener(kind, f) { this.on[kind] = f; }
  all() { return [this, ...this.children.flatMap(c => c.all())]; }
}
const el = (tag, attrs, ...kids) => {
  const n = new Node(tag); attrs = attrs || {};
  n.className = attrs.class || ""; n.textContent = attrs.text || ""; n.title = attrs.title || "";
  for (const [k, v] of Object.entries(attrs)) if (k.startsWith("on")) n.on[k.slice(2)] = v;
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
const window = { SpeechRecognition: FakeRec, isSecureContext: true, addEventListener() {} };
// setTimeout, as a list the test runs by hand.
const timers = [];
const setTimeout = (f, ms) => { timers.push({ f, ms, cleared: false }); return timers.length; };
const clearTimeout = id => { if (id) timers[id - 1].cleared = true; };
const termId = (t, n) => `term:${t}/${n}`, TERM_CONTROLS = { start: null }, termControl = () => {}, termRetryCopy = () => {}, termClose = () => {}, openDir = () => {};
const termClearHeldCopy = () => {}, termDrop = () => {}, termNote = () => {}, termLinkStep = l => l, term = { selected: null };
const ui = {};
// What applySettings reads and writes besides the speech language.
const root = { dataset: {}, style: { setProperty() {} } };
const document = { documentElement: root, getElementById: () => ({ hidden: false }) };
let applied = "", ownTheme = "dark", ownPalette = "nord", ownTopic = true, activePopup = null, layoutHas = new Set();
const setPalette = () => {}, setPopup = () => {}, setText = () => {}, memo = {};
eval(pick(/^let speechLang = null, speechCard = null;$/m) + "\n" + pick(/^const SPEECH_ERRORS = \{.*?^\};/ms) + "\n" + pick(/^const SPEECH_STOP_MS = .*$/m) + "\n"
     + ["speechSupport", "speechSay", "speechMic", "speechStart", "speechStop", "speechEnd", "speechCancel", "speechBlur", "termCard", "termDetach", "applySettings"].map(fn).join("\n")
     + "\nglobalThis.S = { setLang: l => { speechLang = l; }, card: () => speechCard, applySettings, ERRORS: SPEECH_ERRORS };");
// A card with an attached terminal that records its pastes.
const card = name => {
  const c = termCard("t", name);
  c.xt = { pastes: [], paste(text) { this.pastes.push(text); } };
  return c;
};
const press = c => c.mic.on.pointerdown({ preventDefault() {}, pointerId: 1 });
const release = c => c.mic.on.pointerup({});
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
assert.match(a.mic.title, /hold to speak/);
""")

    def test_the_recogniser_is_set_up_for_interim_results_and_the_setting_language(self) -> None:
        node(r"""
const a = card("Ada");
press(a);
assert.equal(recs.length, 1);
const r = recs[0];
assert.deepEqual([r.interimResults, r.continuous, r.started, r.lang], [true, true, 1, undefined]);  // no setting: the browser's language
assert.equal(a.mic.className, "tmic listening");
release(a); r.end();
S.setLang("de-DE");
press(a);
assert.equal(recs[1].lang, "de-DE");
""")

    def test_interim_text_shows_on_the_card_and_never_reaches_the_terminal(self) -> None:
        node(r"""
const a = card("Ada");
press(a);
const r = recs[0];
r.result([["hello wor", false]]);
assert.equal(a.heard.textContent, "hello wor");
r.result([["hello world", false]]);
assert.equal(a.heard.textContent, "hello world");
assert.deepEqual(a.xt.pastes, []);
release(a);
assert.deepEqual(a.xt.pastes, []);  // released, but the recogniser has not ended: still nothing
""")

    def test_the_final_text_is_pasted_once_without_a_newline_into_that_card(self) -> None:
        node(r"""
const a = card("Ada"), b = card("Zed");
press(a);
const r = recs[0];
// Several results, as a continuous recogniser gives: two final, one still interim.
r.result([["run the tests", true]]);
r.result([["run the tests", true], [" and then", true], [" commit", false]]);
assert.equal(a.heard.textContent, "run the tests and then commit");
assert.deepEqual(a.xt.pastes, []);
r.result([["run the tests", true], [" and then commit", true]]);
release(a);
assert.equal(r.stopped, 1);
r.end();
assert.deepEqual(a.xt.pastes, ["run the tests and then commit"]);
assert.ok(!/[\r\n]/.test(a.xt.pastes[0]));
assert.deepEqual(b.xt.pastes, []);
assert.equal(a.heard.textContent, "");
assert.equal(a.mic.className, "tmic");
assert.equal(S.card(), null);
// A second end event, a second release or the cut-off timer paste nothing again.
r.end(); release(a);
for (const t of timers) if (!t.cleared) t.f();
assert.equal(a.xt.pastes.length, 1);
// Text with spaces and a newline around it is trimmed.
press(a);
recs[1].result([["  spaced out \n", true]]);
release(a); recs[1].end();
assert.deepEqual(a.xt.pastes, ["run the tests and then commit", "spaced out"]);
""")

    def test_interim_text_alone_is_not_pasted(self) -> None:
        node(r"""
const a = card("Ada");
press(a);
recs[0].result([["only interim", false]]);
release(a); recs[0].end();
assert.deepEqual(a.xt.pastes, []);
assert.equal(a.heard.textContent, "nothing was recognised");
assert.match(a.heard.className, /\bbad\b/);
""")

    def test_a_second_card_starting_stops_the_first(self) -> None:
        node(r"""
const a = card("Ada"), b = card("Zed");
press(a);
recs[0].result([["for ada", true]]);
press(b);
assert.equal(recs[0].stopped, 1, "the first card's recogniser is stopped");
assert.equal(recs.length, 2);
assert.equal(recs[1].started, 1);
assert.equal(S.card(), b);
// The first, ended, pastes what it heard into its own card, and not into the second.
recs[0].end();
assert.deepEqual([a.xt.pastes, b.xt.pastes], [["for ada"], []]);
assert.equal(S.card(), b);  // the first ending does not take the second's place
recs[1].result([["for zed", true]]);
release(b); recs[1].end();
assert.deepEqual([a.xt.pastes, b.xt.pastes], [["for ada"], ["for zed"]]);
""")

    def test_closing_or_losing_the_focus_stops_the_recogniser(self) -> None:
        node(r"""
// A card that closes drops its recogniser at once: nothing is pasted, even a final text.
const a = card("Ada");
press(a);
recs[0].result([["too late", true]]);
speechCancel(a);
assert.equal(recs[0].aborted, 1);
assert.deepEqual(a.xt.pastes, []);
assert.equal(S.card(), null);
assert.equal(a.mic.className, "tmic");
assert.equal(recs[0].onend, null);
// The button losing the focus stops, and the text is pasted when the recogniser ends.
const b = card("Zed");
press(b);
recs[1].result([["by blur", true]]);
b.mic.on.blur();
assert.equal(recs[1].stopped, 1);
recs[1].end();
assert.deepEqual(b.xt.pastes, ["by blur"]);
// The page losing the focus (the window's blur) stops the card that listens.
press(b);
speechBlur();
assert.equal(recs[2].stopped, 1);
speechBlur();  // nothing listens any more than this one: a second call stops nothing again
assert.equal(recs[2].stopped, 1);
""")

    def test_closing_the_terminal_card_drops_its_recogniser(self) -> None:
        node(r"""
const a = card("Ada");
a.link = { state: "attached" }; a.xt.dispose = () => {}; a.host.replaceChildren = () => {};
const xt = a.xt;
press(a);
recs[0].result([["unsaid", true]]);
termDetach(a);  // the card's x
assert.equal(recs[0].aborted, 1);
assert.deepEqual(xt.pastes, []);
assert.equal(S.card(), null);
assert.equal(a.speech, null);
""")

    def test_push_to_talk_by_the_pointer_and_the_keys(self) -> None:
        node(r"""
const a = card("Ada");
const key = (k, repeat) => ({ key: k, repeat: !!repeat, prevented: 0, preventDefault() { this.prevented++; } });
// Space held: one start, key repeats do not start again, the release stops.
let ev = key(" ");
a.mic.on.keydown(ev);
a.mic.on.keydown(key(" ", true));
a.mic.on.keydown(key(" ", true));
assert.equal(recs.length, 1);
assert.equal(recs[0].started, 1);
assert.equal(ev.prevented, 1);  // the page does not scroll
a.mic.on.keyup(key(" "));
assert.equal(recs[0].stopped, 1);
recs[0].end();
// Enter works as Space does; another key does nothing.
a.mic.on.keydown(key("Enter"));
assert.equal(recs.length, 2);
a.mic.on.keydown(key("x")); a.mic.on.keyup(key("x"));
assert.equal(recs[1].stopped, 0);
a.mic.on.keyup(key("Enter"));
assert.equal(recs[1].stopped, 1);
recs[1].end();
// The pointer: a press starts, a cancelled pointer stops.
press(a);
assert.equal(recs.length, 3);
a.mic.on.pointercancel({});
assert.equal(recs[2].stopped, 1);
""")

    def test_a_recogniser_that_never_ends_is_cut_off(self) -> None:
        node(r"""
const a = card("Ada");
press(a);
recs[0].result([["stuck", true]]);
release(a);
assert.equal(timers.length, 1);
assert.equal(timers[0].ms, 3000);
timers[0].f();  // the browser never sent `end`
assert.equal(recs[0].aborted, 1);
assert.deepEqual(a.xt.pastes, ["stuck"]);
assert.equal(S.card(), null);
press(a);  // the button works again
assert.equal(recs.length, 2);
""")

    def test_every_error_says_what_it_means(self) -> None:
        node(r"""
const codes = ["not-allowed", "no-speech", "network", "audio-capture", "service-not-allowed"];
const said = new Set();
for (const code of codes) {
  const a = card("Ada");
  press(a);
  const r = recs[recs.length - 1];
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
// A code the page does not know is still shown, with the code.
const b = card("Zed");
press(b); recs[recs.length - 1].error("bad-grammar");
assert.match(b.heard.textContent, /bad-grammar/);
// A recogniser that cannot start says so.
window.SpeechRecognition = class extends FakeRec { start() { throw new Error("already started"); } };
const c = card("Eve");
press(c);
assert.match(c.heard.textContent, /did not start.*already started/);
assert.equal(S.card(), null);
assert.equal(c.mic.className, "tmic");
""")

    def test_text_heard_before_an_error_is_still_pasted(self) -> None:
        node(r"""
const a = card("Ada");
press(a);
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
// Pressing a disabled button (a key reaches it) starts nothing and says why.
press(plain);
assert.equal(recs.length, 0);
assert.equal(plain.heard.textContent, titles[1]);
assert.match(plain.heard.className, /\bbad\b/);
""")

    def test_speech_lang_setting_reaches_the_recogniser_through_apply_settings(self) -> None:
        node(r"""
S.applySettings({ theme: "dark", palette: "default", speech_lang: "fr-CA", layout: {} });
const a = card("Ada");
press(a);
assert.equal(recs[0].lang, "fr-CA");
release(a); recs[0].end();
// Unset again: the browser's language.
S.applySettings({ theme: "dark", palette: "default", speech_lang: null, layout: {} });
press(a);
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
