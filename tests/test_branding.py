# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Logo and visual identity (`docs/branding.md`): SVG glyph outlines, terminal fallback, config & web header."""

from __future__ import annotations

import hashlib
import json
import os
import re
import tempfile
import unicodedata
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from dasteam.config import load_config
from dasteam.platform.metrics import DiskSpace, HostMetrics
from dasteam.store.db import LocalStore
from dasteam.tui import web as web_mod
from dasteam.tui.top import Style, _cut, _pad, _visible_len, render_frame

ROOT = Path(__file__).resolve().parents[1]
BRANDING_DOC = ROOT / "docs" / "branding.md"
README = ROOT / "README.md"
DESIGN = ROOT / "DESIGN.md"
WEB_PAGE = ROOT / "src" / "dasteam" / "tui" / "web_page.html"
STATIC_DIR = ROOT / "src" / "dasteam" / "tui" / "static"

EXPECTED_WORDMARK = "\U0001d4d3\U0001d4ea\U0001d4fc\U0001d5e7\U0001d5f2\U0001d5ee\U0001d5fa"
EXPECTED_BRANDING_SHA256 = "95c4be8ec302604051582e3cd5a3190b45a8bb4135287b6542acc7fbc57bd4c9"


def _local_tag(tag: str) -> str:
    return tag.rsplit("}", 1)[-1]


def _assert_pure_glyph_outline_svg(tc: unittest.TestCase, svg_text: str, *, label: str) -> ET.Element:
    """Assert `svg_text` is a pure `<path>` glyph-outline SVG with zero `<text>` and zero fonts."""
    tc.assertNotIn(EXPECTED_WORDMARK, svg_text, f"{label}: must not contain raw astral wordmark glyphs")
    for ch in EXPECTED_WORDMARK:
        tc.assertNotIn(ch, svg_text, f"{label}: must not contain raw astral glyph {ch!r}")
    for forbidden in ("@font-face", "font-family", "http://", "https://"):
        if forbidden == "http://":
            # Allow only the standard SVG XML namespace URI.
            stripped = svg_text.replace("http://www.w3.org/2000/svg", "")
            tc.assertNotIn(forbidden, stripped, f"{label}: unexpected external reference")
        else:
            tc.assertNotIn(forbidden, svg_text, f"{label}: unexpected {forbidden!r}")

    root = ET.fromstring(svg_text)
    tc.assertEqual(_local_tag(root.tag), "svg", label)
    vb = root.attrib.get("viewBox", "").split()
    tc.assertEqual(len(vb), 4, f"{label}: invalid viewBox {root.attrib.get('viewBox')!r}")
    tc.assertGreater(float(vb[2]), 0.0, label)
    tc.assertGreater(float(vb[3]), 0.0, label)

    tags = [_local_tag(el.tag) for el in root.iter()]
    tc.assertNotIn("text", tags, f"{label}: SVG must use glyph <path> outlines, never <text>")
    tc.assertNotIn("tspan", tags, f"{label}: SVG must not contain <tspan>")
    tc.assertNotIn("rect", tags, f"{label}: SVG must preserve transparent background (no <rect>)")

    paths = [el for el in root.iter() if _local_tag(el.tag) == "path"]
    tc.assertGreaterEqual(len(paths), 1, f"{label}: expected at least one <path> element")
    for p in paths:
        d = (p.attrib.get("d") or "").strip()
        tc.assertTrue(d.startswith("M"), f"{label}: path must contain outline commands: {d[:32]!r}")
        tc.assertGreater(len(d), 20, f"{label}: path unexpectedly short")
    return root


class TestBrandingDocs(unittest.TestCase):
    def test_branding_doc_matches_verbatim_spec(self) -> None:
        self.assertTrue(BRANDING_DOC.is_file(), "docs/branding.md must exist")
        raw = BRANDING_DOC.read_bytes()
        self.assertEqual(len(raw), 1824)
        self.assertEqual(hashlib.sha256(raw).hexdigest(), EXPECTED_BRANDING_SHA256)

    def test_readme_has_left_aligned_svg_wordmark_prose_name_and_branding_link(self) -> None:
        text = README.read_text(encoding="utf-8")
        self.assertNotIn(EXPECTED_WORDMARK, text, "README.md must use glyph-outline SVG, not raw astral glyphs")

        h1_m = re.match(r"\s*<h1>(.*?)</h1>", text, re.DOTALL)
        self.assertIsNotNone(h1_m, "README.md must begin with a left-aligned <h1> wordmark")
        assert h1_m is not None
        header_html = h1_m.group(1)

        img_m = re.search(r"<img\b([^>]+)>", header_html)
        self.assertIsNotNone(img_m, "README.md <h1> must contain an <img> wordmark")
        assert img_m is not None
        img_attrs = img_m.group(1)
        self.assertRegex(img_attrs, r'\balt="DasTeam"')
        src_m = re.search(r'\bsrc="([^"]+\.svg)"', img_attrs)
        self.assertIsNotNone(src_m, "README.md <img> must reference an .svg asset")
        assert src_m is not None

        dark_m = re.search(
            r'<source\b[^>]*media="\(prefers-color-scheme:\s*dark\)"[^>]*srcset="([^"]+\.svg)"',
            header_html,
        )
        light_m = re.search(
            r'<source\b[^>]*media="\(prefers-color-scheme:\s*light\)"[^>]*srcset="([^"]+\.svg)"',
            header_html,
        )
        self.assertIsNotNone(dark_m, "README.md <picture> must declare a dark-mode SVG <source>")
        self.assertIsNotNone(light_m, "README.md <picture> must declare a light-mode SVG <source>")
        assert dark_m is not None and light_m is not None

        svg_rels = {src_m.group(1), dark_m.group(1), light_m.group(1)}
        fills: dict[str, str] = {}
        for rel in sorted(svg_rels):
            asset = ROOT / rel
            self.assertTrue(asset.is_file(), f"README.md SVG asset missing: {rel}")
            svg_root = _assert_pure_glyph_outline_svg(self, asset.read_text(encoding="utf-8"), label=rel)
            fills[rel] = svg_root.attrib.get("fill", "")
        self.assertNotEqual(
            fills[light_m.group(1)],
            fills[dark_m.group(1)],
            "light and dark README SVG assets must use distinct foreground colors",
        )

        rest = text[h1_m.end():].splitlines()
        first_para = next(ln.strip() for ln in rest if ln.strip())
        self.assertIn("DasTeam", first_para)
        self.assertNotIn(EXPECTED_WORDMARK, first_para)
        self.assertIn("[docs/branding.md](docs/branding.md)", text)

    def test_design_top_uses_prose_name(self) -> None:
        lines = DESIGN.read_text(encoding="utf-8").splitlines()
        self.assertEqual(lines[0], "# DasTeam Design")
        first_para = next(ln.strip() for ln in lines[1:] if ln.strip())
        self.assertTrue(first_para.startswith("DasTeam "), first_para)


class TestBrandingModule(unittest.TestCase):
    def test_single_wordmark_constant_and_astral_properties(self) -> None:
        from dasteam.branding import BRAND_NAME, WORDMARK

        self.assertEqual(WORDMARK, EXPECTED_WORDMARK)
        self.assertEqual(BRAND_NAME, "DasTeam")
        self.assertEqual(len(WORDMARK), 7)
        for ch in WORDMARK:
            self.assertGreater(ord(ch), 0xFFFF, f"expected astral codepoint: {ch!r}")
            self.assertEqual(unicodedata.east_asian_width(ch), "N")
            self.assertEqual(unicodedata.combining(ch), 0)

    def test_terminal_brand_fallback_matrix(self) -> None:
        from dasteam.branding import BRAND_NAME, PLAIN_BRAND_ENV, WORDMARK, terminal_brand, use_wordmark

        utf8_tty = SimpleNamespace(encoding="UTF-8", isatty=lambda: True)
        utf8_pipe = SimpleNamespace(encoding="UTF-8", isatty=lambda: False)
        ascii_tty = SimpleNamespace(encoding="ascii", isatty=lambda: True)
        latin1_tty = SimpleNamespace(encoding="latin-1", isatty=lambda: True)
        no_enc_tty = SimpleNamespace(encoding=None, isatty=lambda: True)
        utf8_env = {"LANG": "en_US.UTF-8", "TERM": "xterm-256color"}

        # Positive cases: UTF-8 TTY with UTF-8 locale (NO_COLOR does not disable wordmark)
        self.assertTrue(use_wordmark(utf8_tty, env=utf8_env))
        self.assertEqual(terminal_brand(utf8_tty, env=utf8_env), WORDMARK)
        self.assertEqual(terminal_brand(utf8_tty, env={**utf8_env, "NO_COLOR": "1"}), WORDMARK)
        self.assertEqual(terminal_brand(utf8_tty, env={"LC_ALL": "C.UTF-8"}), WORDMARK)
        self.assertEqual(terminal_brand(utf8_tty, env={"LANG": "en_US.utf8"}), WORDMARK)
        self.assertEqual(terminal_brand(utf8_tty, env={**utf8_env, PLAIN_BRAND_ENV: "0"}), WORDMARK)
        self.assertEqual(terminal_brand(utf8_tty, env={**utf8_env, "NO_UNICODE": "false"}), WORDMARK)

        # Fallback: non-TTY
        self.assertFalse(use_wordmark(utf8_pipe, env=utf8_env))
        self.assertEqual(terminal_brand(utf8_pipe, env=utf8_env), BRAND_NAME)

        # Fallback: plain=True
        self.assertEqual(terminal_brand(utf8_tty, plain=True, env=utf8_env), BRAND_NAME)

        # Fallback: non-UTF-8 stream encoding
        for stream in (ascii_tty, latin1_tty, no_enc_tty):
            self.assertEqual(terminal_brand(stream, env=utf8_env), BRAND_NAME)

        # Fallback: non-UTF-8 locale (respecting LC_ALL > LC_CTYPE > LANG precedence)
        for bad_env in (
            {"LC_ALL": "C", "LANG": "en_US.UTF-8"},
            {"LC_CTYPE": "POSIX", "LANG": "en_US.UTF-8"},
            {"LC_ALL": "   ", "LC_CTYPE": "POSIX", "LANG": "en_US.UTF-8"},
            {"LANG": "C"},
            {"LANG": "en_US.ISO-8859-1"},
        ):
            self.assertEqual(terminal_brand(utf8_tty, env=bad_env), BRAND_NAME, bad_env)

        # Fallback: explicit environment switches and dumb terminal
        for switch_env in (
            {**utf8_env, PLAIN_BRAND_ENV: "1"},
            {**utf8_env, PLAIN_BRAND_ENV: "true"},
            {**utf8_env, PLAIN_BRAND_ENV: "yes"},
            {**utf8_env, PLAIN_BRAND_ENV: "on"},
            {**utf8_env, "NO_UNICODE": "1"},
            {**utf8_env, "TERM": "dumb"},
        ):
            self.assertEqual(terminal_brand(utf8_tty, env=switch_env), BRAND_NAME, switch_env)

        # Config key `plain_brand` and env/--plain precedence
        cfg_plain = SimpleNamespace(plain_brand=True)
        cfg_rich = SimpleNamespace(plain_brand=False)
        self.assertFalse(use_wordmark(utf8_tty, config=cfg_plain, env=utf8_env))
        self.assertEqual(terminal_brand(utf8_tty, config=cfg_plain, env=utf8_env), BRAND_NAME)
        self.assertEqual(
            terminal_brand(utf8_tty, config=cfg_plain, env={**utf8_env, PLAIN_BRAND_ENV: ""}),
            BRAND_NAME,
        )
        self.assertTrue(use_wordmark(utf8_tty, config=cfg_rich, env=utf8_env))
        # Explicit falsy env var overrides config.plain_brand, while --plain always wins.
        self.assertEqual(
            terminal_brand(utf8_tty, config=cfg_plain, env={**utf8_env, PLAIN_BRAND_ENV: "0"}),
            WORDMARK,
        )
        self.assertEqual(
            terminal_brand(utf8_tty, plain=True, config=cfg_plain, env={**utf8_env, PLAIN_BRAND_ENV: "0"}),
            BRAND_NAME,
        )

    def test_config_plain_brand_loading_and_validation(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            home, xdg = Path(tmp, "home"), Path(tmp, "xdg")
            home.mkdir()
            (xdg / "dasteam").mkdir(parents=True)
            base_env = {k: v for k, v in os.environ.items() if not k.startswith("DASTEAM_")}
            base_env["XDG_CONFIG_HOME"] = str(xdg)

            with mock.patch.dict(os.environ, base_env, clear=True):
                self.assertFalse(load_config(home=home, allow_unsafe_fs=True).plain_brand)

                (xdg / "dasteam" / "config.toml").write_text("plain_brand = true\n", encoding="utf-8")
                self.assertTrue(load_config(home=home, allow_unsafe_fs=True).plain_brand)

                (home / "config.toml").write_text("plain_brand = false\n", encoding="utf-8")
                self.assertFalse(load_config(home=home, allow_unsafe_fs=True).plain_brand)

                (home / "config.toml").write_text("plain_brand = true\n", encoding="utf-8")
                self.assertTrue(load_config(home=home, allow_unsafe_fs=True).plain_brand)

                (home / "config.toml").write_text('plain_brand = "yes"\n', encoding="utf-8")
                with self.assertRaises(ValueError):
                    load_config(home=home, allow_unsafe_fs=True)


class TestTopWordmarkAndWidth(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.cfg = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
        self.store = LocalStore(self.cfg)
        self.store.create_topic("team-t")

    def tearDown(self) -> None:
        self.store.close()
        self.tmp.cleanup()

    def test_astral_wordmark_cell_width_pad_and_cut(self) -> None:
        self.assertEqual(_visible_len(EXPECTED_WORDMARK), 7)
        for ch in EXPECTED_WORDMARK:
            self.assertEqual(_visible_len(ch), 1, ch)
        padded = _pad(EXPECTED_WORDMARK, 10)
        self.assertEqual(padded, EXPECTED_WORDMARK + "   ")
        self.assertEqual(_visible_len(padded), 10)
        cut = _cut(f"{EXPECTED_WORDMARK} top [darwin]", 7)
        self.assertEqual(cut, EXPECTED_WORDMARK[:6] + "~")
        self.assertEqual(_visible_len(cut), 7)

    @mock.patch.object(DiskSpace, "sample", return_value=DiskSpace(512 * 1024 ** 3, 2 * 1024 ** 4))
    def test_top_header_alignment_and_fallback(self, _sample) -> None:
        m = HostMetrics(
            128, 128.0, 100.0, 0.0, 1024, 1024.0, 512.5, 511.5, 64.0, 32.0, 123.4, "critical", "b1", True,
            mem_free_gib=100.4, mem_cache_gib=200.0, mem_slab_gib=320.0, mem_headroom_gib=192.5,
        )
        sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
        for width, expected_header_lines in ((140, 1), (110, 2), (100, 2), (60, 3), (40, 4)):
            with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((width, 40))):
                rich = render_frame(
                    self.store, self.cfg, sampler, topics=["team-t"],
                    style=Style(glyphs=True, color=True, wordmark=True),
                )
                plain = render_frame(
                    self.store, self.cfg, sampler, topics=["team-t"],
                    style=Style(glyphs=True, wordmark=False),
                )
            rich_lines = rich.splitlines()
            plain_lines = plain.splitlines()
            self.assertTrue(rich_lines[0].startswith(f"{EXPECTED_WORDMARK} top [container]"), rich_lines[0])
            self.assertTrue(plain_lines[0].startswith("DasTeam top [container]"), plain_lines[0])
            # Wordmark inherits terminal foreground color: no ANSI escape wraps the wordmark.
            self.assertNotIn("\033[", rich_lines[0][: len(EXPECTED_WORDMARK) + 12])
            rich_hdr = rich_lines[: next(i for i, ln in enumerate(rich_lines) if "─" * min(width, 120) in ln)]
            plain_hdr = plain_lines[: next(i for i, ln in enumerate(plain_lines) if "─" * min(width, 120) in ln)]
            self.assertEqual(len(rich_hdr), expected_header_lines, (width, rich_hdr))
            self.assertEqual(len(plain_hdr), expected_header_lines, (width, plain_hdr))
            self.assertTrue(all(_visible_len(ln) <= width for ln in rich_lines), width)
            self.assertEqual(
                [_visible_len(ln) for ln in rich_hdr],
                [_visible_len(ln) for ln in plain_hdr],
                width,
            )

    @mock.patch.object(DiskSpace, "sample", return_value=DiskSpace(512 * 1024 ** 3, 2 * 1024 ** 4))
    def test_config_plain_brand_forces_plain_in_style_detect_and_render_frame(self, _sample) -> None:
        utf8_tty = SimpleNamespace(encoding="UTF-8", isatty=lambda: True)
        clean_env = {"TERM": "xterm-256color", "LANG": "en_US.UTF-8"}
        (Path(self.tmp.name) / "config.toml").write_text("plain_brand = true\n", encoding="utf-8")
        with mock.patch.dict(os.environ, clean_env, clear=True):
            plain_cfg = load_config(home=Path(self.tmp.name), allow_unsafe_fs=True)
            self.assertTrue(plain_cfg.plain_brand)
            self.assertFalse(Style.detect(utf8_tty, config=plain_cfg).wordmark)
            self.assertTrue(Style.detect(utf8_tty, config=self.cfg).wordmark)
            m = HostMetrics(
                16, 16.0, 20.0, 0.0, 64, 64.0, 32.0, 32.0, 0.0, 0.0, 0.0, "normal", "b1", True,
                mem_free_gib=16.0, mem_cache_gib=16.0, mem_slab_gib=4.0, mem_headroom_gib=32.0,
            )
            sampler = SimpleNamespace(sample=lambda interval_s=0.0: m)
            with mock.patch("dasteam.tui.top.shutil.get_terminal_size", return_value=os.terminal_size((140, 40))):
                frame = render_frame(
                    self.store, plain_cfg, sampler, topics=["team-t"],
                    style=Style(glyphs=True, color=True, wordmark=True),
                )
            self.assertTrue(frame.splitlines()[0].startswith("DasTeam top [container]"), frame.splitlines()[0])

    def test_style_detect_wordmark_switches(self) -> None:
        utf8_tty = SimpleNamespace(encoding="UTF-8", isatty=lambda: True)
        utf8_pipe = SimpleNamespace(encoding="UTF-8", isatty=lambda: False)
        clean_env = {"TERM": "xterm-256color", "LANG": "en_US.UTF-8"}
        with mock.patch.dict(os.environ, clean_env, clear=True):
            self.assertTrue(Style.detect(utf8_tty).wordmark)
            self.assertFalse(Style.detect(utf8_tty, plain=True).wordmark)
            self.assertFalse(Style.detect(utf8_pipe).wordmark)
        with mock.patch.dict(os.environ, {**clean_env, "DASTEAM_PLAIN_BRAND": "1"}, clear=True):
            self.assertFalse(Style.detect(utf8_tty).wordmark)
        with mock.patch.dict(os.environ, {**clean_env, "LC_ALL": "C"}, clear=True):
            self.assertFalse(Style.detect(utf8_tty).wordmark)
        with mock.patch.dict(os.environ, {**clean_env, "LC_CTYPE": "POSIX"}, clear=True):
            self.assertFalse(Style.detect(utf8_tty).wordmark)


class TestWebDashboardBranding(unittest.TestCase):
    def test_web_header_svg_wordmark_accessibility_and_ascii_metadata(self) -> None:
        html = WEB_PAGE.read_text(encoding="utf-8")
        self.assertIn("<title>dasteam</title>", html)
        self.assertIn('<meta name="apple-mobile-web-app-title" content="dasteam">', html)
        self.assertNotIn("@font-face", html)

        hdr_m = re.search(r"<header>(.*?)</header>", html, re.DOTALL)
        self.assertIsNotNone(hdr_m)
        assert hdr_m is not None
        header_html = hdr_m.group(1)
        self.assertNotIn(EXPECTED_WORDMARK, header_html, "web header must use SVG glyph outlines, not raw glyphs")

        h1_m = re.search(r"<h1\b[^>]*>(.*?)</h1>", header_html, re.DOTALL)
        self.assertIsNotNone(h1_m)
        assert h1_m is not None
        svg_m = re.search(r"<svg\b.*?</svg>", h1_m.group(1), re.DOTALL)
        self.assertIsNotNone(svg_m, "web header <h1> must contain an inline <svg> wordmark")
        assert svg_m is not None

        svg_root = _assert_pure_glyph_outline_svg(self, svg_m.group(0), label="web_page.html header <svg>")
        self.assertEqual(svg_root.attrib.get("role"), "img")
        self.assertEqual(svg_root.attrib.get("aria-label"), "DasTeam")
        self.assertEqual(svg_root.attrib.get("fill"), "currentColor")
        for p in svg_root.iter():
            if _local_tag(p.tag) == "path":
                self.assertNotIn("fill", p.attrib, "paths must inherit currentColor from <svg>")

        # Header h1 inherits text color, enlarged size, no faux-bold or decoration.
        m = re.search(r"^header h1 \{(.*?)\}", html, re.MULTILINE | re.DOTALL)
        self.assertIsNotNone(m)
        assert m is not None
        rule = m.group(1)
        self.assertIn("color: inherit", rule)
        self.assertIn("font-weight: 400", rule)
        for forbidden in ("underline", "gradient", "border"):
            self.assertNotIn(forbidden, rule)
        size_m = re.search(r"font-size:\s*(\d+(?:\.\d+)?)px", rule)
        self.assertIsNotNone(size_m)
        assert size_m is not None
        self.assertGreaterEqual(float(size_m.group(1)), 18.0)

        # PWA manifest stays ordinary ASCII letters.
        manifest = json.loads(web_mod._MANIFEST.decode("utf-8"))
        self.assertTrue(manifest["name"].isascii(), manifest)
        self.assertTrue(manifest["short_name"].isascii(), manifest)

        # No bundled font files in static/.
        if STATIC_DIR.is_dir():
            fonts = [p.name for p in STATIC_DIR.iterdir() if p.suffix.lower() in {".woff", ".woff2", ".ttf", ".otf"}]
            self.assertEqual(fonts, [])


if __name__ == "__main__":
    unittest.main()
