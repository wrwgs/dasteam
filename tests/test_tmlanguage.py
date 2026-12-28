# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Unit and JS tests for project-neutral TextMate (*.tmLanguage.json) highlighting."""

from __future__ import annotations

import json
import shutil
import subprocess
import tempfile
import unittest
from pathlib import Path

from dasteam.config import DasteamConfig
from dasteam.managed.bridge import (
    TMLANG_MAX_BYTES,
    TMLANG_MAX_MATCH_LEN,
    TMLANG_MAX_PARENTS,
    TMLANG_MAX_PATTERNS,
    _file_etag,
    _host_file_response,
    find_tmlanguage_for_file,
    sanitize_tmlanguage,
)

REPO_ROOT = Path(__file__).resolve().parent.parent
PAGE = REPO_ROOT / "src" / "dasteam" / "tui" / "web_page.html"


def _write_grammar(path: Path, data: dict) -> Path:
    path.write_text(json.dumps(data), encoding="utf-8")
    return path


class TestSanitizeTmLanguage(unittest.TestCase):
    def test_valid_subset_and_drops_unsupported_entries(self) -> None:
        raw = {
            "scopeName": "source.example-spec",
            "fileTypes": [".Spec.Lean", "proof.lean", "bad/slash", "", "   ", 123],
            "repository": {"ignored": {}},
            "patterns": [
                {"include": "#ignored"},
                {"begin": "/-", "end": "-/", "name": "comment.block"},
                {"match": r"\b(mykw|otherkw)\b", "name": "keyword.control.example", "captures": {"1": {"name": "x"}}},
                {"match": r"\bMyType\b", "name": "storage.type.example"},
                {"match": r"\bmyfunc\b", "name": "support.function.example"},
                {"match": r"\bMYCONST\b", "name": "constant.language.example"},
                {"match": r"\b(bad)\b", "name": "not allowed scope!"},
                {"match": "a" * (TMLANG_MAX_MATCH_LEN + 1), "name": "keyword.other"},
                {"match": "", "name": "keyword.other"},
                "not-a-dict",
            ],
        }
        got = sanitize_tmlanguage(raw)
        assert got is not None
        self.assertEqual(got["scopeName"], "source.example-spec")
        self.assertEqual(got["fileTypes"], ["spec.lean", "proof.lean"])
        self.assertNotIn("repository", got)
        self.assertEqual(
            got["patterns"],
            [
                {"match": r"\b(mykw|otherkw)\b", "name": "keyword.control.example"},
                {"match": r"\bMyType\b", "name": "storage.type.example"},
                {"match": r"\bmyfunc\b", "name": "support.function.example"},
                {"match": r"\bMYCONST\b", "name": "constant.language.example"},
            ],
        )

    def test_rejects_malformed_top_level(self) -> None:
        self.assertIsNone(sanitize_tmlanguage([]))
        self.assertIsNone(sanitize_tmlanguage({"fileTypes": ["spec.lean"], "patterns": [{"match": "a", "name": "keyword.a"}]}))
        self.assertIsNone(sanitize_tmlanguage({"scopeName": "s", "fileTypes": [], "patterns": [{"match": "a", "name": "keyword.a"}]}))
        self.assertIsNone(sanitize_tmlanguage({"scopeName": "s", "fileTypes": ["spec.lean"], "patterns": []}))
        self.assertIsNone(sanitize_tmlanguage({"scopeName": "s", "fileTypes": ["spec.lean"], "patterns": [{"include": "#x"}]}))

    def test_caps_pattern_count(self) -> None:
        patterns = [{"match": rf"\bk{i}\b", "name": "keyword.other"} for i in range(TMLANG_MAX_PATTERNS + 50)]
        got = sanitize_tmlanguage({"scopeName": "s", "fileTypes": ["spec.lean"], "patterns": patterns})
        assert got is not None
        self.assertEqual(len(got["patterns"]), TMLANG_MAX_PATTERNS)


class TestFindTmLanguage(unittest.TestCase):
    def test_walk_up_finds_grammar_at_git_root_and_stops(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            outer = Path(td).resolve()
            _write_grammar(outer / "outer.tmLanguage.json", {
                "scopeName": "source.outer",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bouterkw\b", "name": "keyword.other"}],
            })
            repo = outer / "repo"
            (repo / ".git").mkdir(parents=True)
            sub = repo / "a" / "b"
            sub.mkdir(parents=True)
            target = sub / "foo.spec.lean"
            target.write_text("def x := 1\n", encoding="utf-8")

            # Must stop at .git and NOT escape to outer
            self.assertIsNone(find_tmlanguage_for_file(target))

            _write_grammar(repo / "example.tmLanguage.json", {
                "scopeName": "source.example",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\binnerkw\b", "name": "keyword.control"}],
            })
            got = find_tmlanguage_for_file(target)
            assert got is not None
            self.assertEqual(got["scopeName"], "source.example")

    def test_longest_suffix_match_wins(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            (root / ".git").mkdir()
            _write_grammar(root / "base.tmLanguage.json", {
                "scopeName": "source.base-lean",
                "fileTypes": ["lean"],
                "patterns": [{"match": r"\bbasekw\b", "name": "keyword.other"}],
            })
            _write_grammar(root / "spec.tmLanguage.json", {
                "scopeName": "source.spec-lean",
                "fileTypes": [".SPEC.lean"],
                "patterns": [{"match": r"\bspeckw\b", "name": "keyword.control"}],
            })
            sub = root / "pkg"
            sub.mkdir()
            spec_file = sub / "foo.spec.lean"
            spec_file.write_text("def x := 1\n", encoding="utf-8")
            plain_file = sub / "foo.lean"
            plain_file.write_text("def x := 1\n", encoding="utf-8")
            no_match = sub / "foo.my_lean"
            no_match.write_text("x\n", encoding="utf-8")

            got_spec = find_tmlanguage_for_file(spec_file)
            assert got_spec is not None
            self.assertEqual(got_spec["scopeName"], "source.spec-lean")

            got_plain = find_tmlanguage_for_file(plain_file)
            assert got_plain is not None
            self.assertEqual(got_plain["scopeName"], "source.base-lean")

            # Must match on dot boundary only
            self.assertIsNone(find_tmlanguage_for_file(no_match))

    def test_respects_allowed_roots_and_max_parents(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            outer = Path(td).resolve()
            _write_grammar(outer / "outer.tmLanguage.json", {
                "scopeName": "source.outer",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bouterkw\b", "name": "keyword.other"}],
            })
            root = outer / "allowed"
            sub = root / "x" / "y"
            sub.mkdir(parents=True)
            target = sub / "demo.spec.lean"
            target.write_text("def a := 1\n", encoding="utf-8")
            self.assertIsNone(find_tmlanguage_for_file(target, allowed_roots=[root]))

            # Respects max_parents bound
            deep = root
            for i in range(TMLANG_MAX_PARENTS + 2):
                deep = deep / f"d{i}"
            deep.mkdir(parents=True)
            deep_target = deep / "demo.spec.lean"
            deep_target.write_text("def a := 1\n", encoding="utf-8")
            _write_grammar(root / "far.tmLanguage.json", {
                "scopeName": "source.far",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bfarkw\b", "name": "keyword.other"}],
            })
            self.assertIsNone(find_tmlanguage_for_file(deep_target, allowed_roots=[root]))

    def test_skips_symlinks_oversized_and_malformed_json(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            (root / ".git").mkdir()
            secret = root / "secret.json"
            _write_grammar(secret, {
                "scopeName": "source.symlinked",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bsymkw\b", "name": "keyword.other"}],
            })
            (root / "a-symlink.tmLanguage.json").symlink_to(secret)
            (root / "b-broken.tmLanguage.json").write_text("{not valid json", encoding="utf-8")
            oversized = root / "c-huge.tmLanguage.json"
            oversized.write_text(
                json.dumps({
                    "scopeName": "source.huge",
                    "fileTypes": ["spec.lean"],
                    "patterns": [{"match": "x" * 200, "name": "keyword.other"}] * 2000,
                }),
                encoding="utf-8",
            )
            self.assertGreater(oversized.stat().st_size, TMLANG_MAX_BYTES)
            target = root / "demo.spec.lean"
            target.write_text("def x := 1\n", encoding="utf-8")

            # All three bad candidates must be skipped silently
            self.assertIsNone(find_tmlanguage_for_file(target))

            # Valid grammar alongside bad ones still works
            _write_grammar(root / "d-good.tmLanguage.json", {
                "scopeName": "source.good",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bgoodkw\b", "name": "keyword.control"}],
            })
            got = find_tmlanguage_for_file(target)
            assert got is not None
            self.assertEqual(got["scopeName"], "source.good")

    def test_rejects_redos_patterns_and_keeps_safe(self) -> None:
        raw = {
            "scopeName": "source.redos",
            "fileTypes": ["spec.lean"],
            "patterns": [
                {"match": "(a+)+$", "name": "keyword.control"},
                {"match": "a*", "name": "keyword.control"},
                {"match": "a{2,}", "name": "keyword.control"},
                {"match": r"(a)\1", "name": "keyword.control"},
                {"match": "(?<=x)a", "name": "keyword.control"},
                {"match": "(?<!x)a", "name": "keyword.control"},
                {"match": r"\b(?:safe|ok)\b", "name": "keyword.other"},
                {"match": r"\bfoo\?", "name": "keyword.other"},
                {"match": r"[a+b]", "name": "keyword.other"},
            ],
        }
        got = sanitize_tmlanguage(raw)
        assert got is not None
        self.assertEqual(
            [p["match"] for p in got["patterns"]],
            [r"\b(?:safe|ok)\b", r"\bfoo\?", r"[a+b]"],
        )

    def test_host_file_response_includes_highlight_and_updates_etag(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td).resolve()
            (root / ".git").mkdir()
            target = root / "demo.spec.lean"
            target.write_text("def x := 1\n", encoding="utf-8")
            cfg = DasteamConfig(home=root)

            etag0, payload0 = _host_file_response(cfg, [root], str(target))
            assert payload0 is not None
            self.assertNotIn("highlight", payload0)

            gpath = _write_grammar(root / "demo.tmLanguage.json", {
                "scopeName": "source.demo",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\bdemokw\b", "name": "keyword.control"}],
            })
            etag1, payload1 = _host_file_response(cfg, [root], str(target), if_none_match=etag0)
            assert payload1 is not None
            self.assertNotEqual(etag0, etag1)
            self.assertEqual(payload1["highlight"]["scopeName"], "source.demo")

            etag2, payload2 = _host_file_response(cfg, [root], str(target), if_none_match=etag1)
            self.assertEqual(etag1, etag2)
            self.assertIsNone(payload2)

            # Updating grammar changes ETag
            _write_grammar(gpath, {
                "scopeName": "source.demo",
                "fileTypes": ["spec.lean"],
                "patterns": [{"match": r"\botherkw\b", "name": "keyword.control"}],
            })
            etag3, payload3 = _host_file_response(cfg, [root], str(target), if_none_match=etag1)
            assert payload3 is not None
            self.assertNotEqual(etag1, etag3)
            self.assertEqual(payload3["highlight"]["patterns"][0]["match"], r"\botherkw\b")

            # Backwards-compatible _file_etag signature without grammar_digest
            self.assertEqual(_file_etag(target, 1, False, "abc", None), _file_etag(target, 1, False, "abc", None, grammar_digest=""))


@unittest.skipUnless(shutil.which("node"), "requires Node to exercise the dashboard JavaScript")
class TestTmLanguageJS(unittest.TestCase):
    def test_tmlanguage_overlay_and_safety(self) -> None:
        subprocess.run(["node", "-e", r"""
const assert = require("node:assert/strict");
const fs = require("node:fs"), path = require("node:path");
const page = fs.readFileSync(process.argv[1], "utf8"), stat = path.join(path.dirname(process.argv[1]), "static");
const pick = re => {
  const m = page.match(re);
  if (!m) throw new Error("missing pattern in web_page.html: " + re);
  return m[0];
};
global.window = global;
const hljs = require(path.join(stat, "highlight.js"));
const markdownit = require(path.join(stat, "markdown-it.js"));
eval(
  pick(/^function HL_LEAN\(hljs\) \{.*?^\}/ms)
  + pick(/^function tmEscHtml\(s\) \{.*?^\}/ms)
  + pick(/^function tmScopeClass\(scope\) \{.*?^\}/ms)
  + pick(/^const TMLANG_MAX_MATCH_LEN = \d+;/m)
  + pick(/^function tmSafePattern\(pat\) \{.*?^\}/ms)
  + pick(/^function compileTmGrammar\(grammar\) \{.*?^\}/ms)
  + pick(/^function applyTmOverlay\(html, compiled\) \{.*?^\}/ms)
  + pick(/^function highlightWithTm\(hl, code, lang, compiled\) \{.*?^\}/ms)
  + pick(/^const tmGrammars = new Map\(\);/m)
  + pick(/^const tmMemberGrammars = new Map\(\);/m)
  + pick(/^function tmRememberGrammar\(card, grammar\) \{.*?^\}/ms)
  + pick(/^function tmGrammarForCard\(card\) \{.*?^\}/ms)
);
hljs.registerLanguage("lean", HL_LEAN);

const src = "theorem t : MyType := by\n  mykw myfunc MYCONST -- mykw in comment\n  let s := \"mykw in string\"";
const baseHtml = hljs.highlight(src, { language: "lean", ignoreIllegals: true }).value;

// No grammar: unchanged HL_LEAN output
assert.equal(highlightWithTm(hljs, src, "lean", null), baseHtml);

// Matching grammar overlays scopes on plain tokens without corrupting comments/strings/keywords
const compiled = compileTmGrammar({
  scopeName: "source.example-spec",
  fileTypes: ["spec.lean"],
  patterns: [
    { match: "\\bmykw\\b", name: "keyword.control.example" },
    { match: "\\bMyType\\b", name: "storage.type.example" },
    { match: "\\bmyfunc\\b", name: "support.function.example" },
    { match: "\\bMYCONST\\b", name: "constant.language.example" },
    { match: "\\bfoo\\b", name: "comment.line.example" },
    { match: "\\bbar\\b", name: "string.quoted.example" },
    { match: "\\bBaz\\b", name: "entity.name.type.example" },
    // Invalid regex and unsupported/unsafe entries must be skipped cleanly
    { match: "([unclosed", name: "keyword.control" },
    { match: "(?x)foo", name: "keyword.control" },
    { match: "", name: "keyword.control" },
    { match: "\\bmykw\\b", name: "evil\" onclick=\"alert(1)" },
  ],
});
assert.ok(compiled && compiled.rules.length > 0);
const out = highlightWithTm(hljs, src, "lean", compiled);
assert.match(out, /<span class="hljs-keyword">theorem<\/span>/);
assert.match(out, /<span class="hljs-type">MyType<\/span>/);
assert.match(out, /<span class="hljs-keyword">mykw<\/span>/);
assert.match(out, /<span class="hljs-built_in">myfunc<\/span>/);
assert.match(out, /<span class="hljs-literal">MYCONST<\/span>/);
// Comment and string must remain intact (not double-wrapped)
assert.match(out, /<span class="hljs-comment">-- mykw in comment<\/span>/);
assert.match(out, /<span class="hljs-string">&quot;mykw in string&quot;<\/span>/);

// Zero-length match rule must not hang or throw; unsafe regexes (.*, (a+)+$) are skipped
const zCompiled = compileTmGrammar({
  scopeName: "source.zero",
  fileTypes: ["spec.lean"],
  patterns: [{ match: "(?=mykw)", name: "keyword.control" }, { match: ".*", name: "keyword.control" }],
});
assert.ok(zCompiled && zCompiled.rules.length === 1 && typeof highlightWithTm(hljs, src, "lean", zCompiled) === "string");

// Catastrophic backtracking pattern is skipped, rest of grammar still applies
const redosCompiled = compileTmGrammar({
  scopeName: "source.redos",
  fileTypes: ["spec.lean"],
  patterns: [
    { match: "(a+)+$", name: "keyword.control" },
    { match: "a*", name: "keyword.control" },
    { match: "a{2,}", name: "keyword.control" },
    { match: "(a)\\1", name: "keyword.control" },
    { match: "(?<=x)a", name: "keyword.control" },
    { match: "(?<!x)a", name: "keyword.control" },
    { match: "\\bmykw\\b", name: "keyword.control" },
  ],
});
assert.ok(redosCompiled && redosCompiled.rules.length === 1);
assert.match(highlightWithTm(hljs, "mykw", "lean", redosCompiled), /<span class="hljs-keyword">mykw<\/span>/);

// 1,229-character keyword alternation pattern highlights
const padWords = [];
let patStr = "\\b(?:targetkw";
while (patStr.length < 1220) { const w = "kw_" + padWords.length; padWords.push(w); patStr += "|" + w; }
patStr += ")\\b";
while (patStr.length < 1229) patStr = patStr.replace(")\\b", "x)\\b");
assert.equal(patStr.length, 1229);
const longCompiled = compileTmGrammar({
  scopeName: "source.long",
  fileTypes: ["spec.lean"],
  patterns: [{ match: patStr, name: "support.function.long" }],
});
assert.ok(longCompiled && longCompiled.rules.length === 1);
assert.match(highlightWithTm(hljs, "targetkw", "lean", longCompiled), /<span class="hljs-built_in">targetkw<\/span>/);

// No page-wide fallback across members / teams
const cardA = { topic: "teamA", name: "Alice" };
const cardB = { topic: "teamB", name: "Bob" };
tmRememberGrammar(cardA, { scopeName: "source.a", fileTypes: ["spec.lean"], patterns: [{ match: "\\bmykw\\b", name: "keyword.control" }] });
assert.ok(tmGrammarForCard(cardA) !== null);
assert.equal(tmGrammarForCard(cardB), null);
assert.equal(tmGrammarForCard(null), null);

// XSS / raw HTML safety
const xssSrc = "def f := <script>alert(1)</script> mykw";
const xssOut = highlightWithTm(hljs, xssSrc, "lean", compileTmGrammar({
  scopeName: "source.xss",
  fileTypes: ["spec.lean"],
  patterns: [
    { match: "<script>alert\\(1\\)</script>", name: "keyword.other" },
    { match: "mykw", name: "keyword.other\"><img src=x onerror=1>" },
  ],
}));
assert.doesNotMatch(xssOut, /<script>/i);
assert.doesNotMatch(xssOut, /<img/i);
assert.doesNotMatch(xssOut, /onerror=/i);
assert.match(xssOut, /&lt;script&gt;alert\(<span class="hljs-number">1<\/span>\)&lt;\/script&gt;/);

// Scope mapping allowlist
assert.equal(tmScopeClass("keyword.control"), "hljs-keyword");
assert.equal(tmScopeClass("storage.type"), "hljs-type");
assert.equal(tmScopeClass("storage.modifier"), "hljs-keyword");
assert.equal(tmScopeClass("support.function"), "hljs-built_in");
assert.equal(tmScopeClass("constant.numeric"), "hljs-number");
assert.equal(tmScopeClass("constant.language"), "hljs-literal");
assert.equal(tmScopeClass("comment.line"), "hljs-comment");
assert.equal(tmScopeClass("string.quoted"), "hljs-string");
assert.equal(tmScopeClass("entity.name.function"), "hljs-title");
assert.equal(tmScopeClass("unknown.scope"), null);
""", str(PAGE)], check=True)


if __name__ == "__main__":
    unittest.main()
