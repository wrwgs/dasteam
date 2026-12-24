# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Every dashboard palette keeps its required text and accent contrasts in both day and night modes."""

from __future__ import annotations

import re
import unittest
from collections.abc import Iterator
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
PALETTE_NAMES = ("default", "solarized", "nord", "contrast", "rose-pine", "dracula", "gruvbox", "everforest", "catppuccin", "tokyo-night")
ADOPTED_PAGE_VALUES = {
    "rose-pine": {
        "day": {"--text": "#575279", "--bg": "#faf4ed", "--selection": "#dfdad9", "--selection-text": "#575279"},
        "night": {"--text": "#e0def4", "--bg": "#191724", "--selection": "#403d52", "--selection-text": "#e0def4"},
    },
    "dracula": {
        "day": {"--text": "#1f1f1f", "--bg": "#fffbeb", "--selection": "#cfcfde", "--selection-text": "#1f1f1f"},
        "night": {"--text": "#f8f8f2", "--bg": "#282a36", "--selection": "#44475a", "--selection-text": "#f8f8f2"},
    },
    "gruvbox": {
        "day": {"--text": "#3c3836", "--bg": "#fbf1c7", "--selection": "#bdae93", "--selection-text": "#3c3836"},
        "night": {"--text": "#ebdbb2", "--bg": "#282828", "--selection": "#665c54", "--selection-text": "#ebdbb2"},
    },
    "everforest": {
        "day": {"--text": "#5c6a72", "--bg": "#fdf6e3", "--selection": "#eaedc8", "--selection-text": "#5c6a72"},
        "night": {"--text": "#d3c6aa", "--bg": "#2d353b", "--selection": "#543a48", "--selection-text": "#d3c6aa"},
    },
    "catppuccin": {
        "day": {"--text": "#4c4f69", "--bg": "#eff1f5", "--selection": "#dc8a78", "--selection-text": "#eff1f5"},
        "night": {"--text": "#cdd6f4", "--bg": "#1e1e2e", "--selection": "#f5e0dc", "--selection-text": "#1e1e2e"},
    },
    "tokyo-night": {
        "day": {"--text": "#3760bf", "--bg": "#e1e2e7", "--selection": "#b7c1e3", "--selection-text": "#3760bf"},
        "night": {"--text": "#c0caf5", "--bg": "#1a1b26", "--selection": "#283457", "--selection-text": "#c0caf5"},
    },
}
PALETTE_RE = re.compile(r':is\(:root, \.palette-scope\)\[data-palette="([^"]+)"\]\s*\{(.*?)^\}', re.MULTILINE | re.DOTALL)
COLOUR_RE = re.compile(r"(--[\w-]+):\s*light-dark\((#[0-9a-f]{6}),\s*(#[0-9a-f]{6})\);")
PANEL_RE = re.compile(r"--panel-day:\s*(#[0-9a-f]{6});\s*--panel-night:\s*(#[0-9a-f]{6});")
ROOT_RE = re.compile(r"^:root\s*\{(.*?)^\}", re.MULTILINE | re.DOTALL)
TERMINAL_RE = re.compile(
    r"--term:\s*light-dark\(\s*"
    r"color-mix\(in srgb,\s*var\((--[\w-]+)\)\s*calc\(100%\s*-\s*var\(--terminal-day\)\),\s*var\(--terminal-day-tint\)\),\s*"
    r"color-mix\(in srgb,\s*var\((--[\w-]+)\)\s*calc\(100%\s*-\s*var\(--terminal-night\)\),\s*var\(--terminal-night-tint\)\)\s*\);",
    re.DOTALL,
)


def mix(panel: str, target: str, depth: float) -> str:
    """The page's sRGB color-mix: depth percent from the base color toward the day/night target."""
    channels = [round(int(panel[i:i + 2], 16) * (1 - depth / 100) + int(target[i:i + 2], 16) * depth / 100)
                for i in (1, 3, 5)]
    return "#" + "".join(f"{channel:02x}" for channel in channels)


def palettes(terminal_day: float | None = None, terminal_night: float | None = None,
             terminal_day_tint: str | None = None,
             terminal_night_tint: str | None = None) -> dict[str, dict[str, dict[str, str]]]:
    """Resolve the page's root terminal variables before deriving each palette's terminal colour."""
    text = PAGE.read_text(encoding="utf-8")
    root = ROOT_RE.search(text)
    terminal = TERMINAL_RE.search(text)
    if not root or not terminal:
        raise AssertionError("the terminal color-mix must resolve its percentages and tints from root variables")
    root_values = dict(re.findall(r"(--[\w-]+):\s*([^;]+);", root.group(1)))
    day_base, night_base = terminal.groups()
    day_depth = float(root_values["--terminal-day"].removesuffix("%")) if terminal_day is None else terminal_day
    night_depth = float(root_values["--terminal-night"].removesuffix("%")) if terminal_night is None else terminal_night
    day_tint = terminal_day_tint or root_values["--terminal-day-tint"]
    night_tint = terminal_night_tint or root_values["--terminal-night-tint"]
    found = {}
    for match in PALETTE_RE.finditer(text):
        values = {"day": {"--terminal-tint": day_tint}, "night": {"--terminal-tint": night_tint}}
        for name, day, night in COLOUR_RE.findall(match.group(2)):
            values["day"][name] = day
            values["night"][name] = night
        panel = PANEL_RE.search(match.group(2))
        if panel:
            day, night = panel.groups()
            values["day"]["--panel-day"], values["night"]["--panel-night"] = day, night
            values["day"]["--panel"], values["night"]["--panel"] = day, night
            values["day"]["--term"] = mix(values["day"][day_base], day_tint, day_depth)
            values["night"]["--term"] = mix(values["night"][night_base], night_tint, night_depth)
        found[match.group(1)] = values
    return found


def contrast_ratio(one: str, two: str) -> float:
    """WCAG 2 relative-luminance contrast for two six-digit sRGB colours."""
    light, dark = sorted((luminance(one), luminance(two)), reverse=True)
    return (light + 0.05) / (dark + 0.05)


def luminance(colour: str) -> float:
    channels = [int(colour[i:i + 2], 16) / 255 for i in (1, 3, 5)]
    linear = [v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4 for v in channels]
    return 0.2126 * linear[0] + 0.7152 * linear[1] + 0.0722 * linear[2]


def contrast_cases() -> Iterator[tuple[str, str, float, float, float, float]]:
    for name, modes in palettes().items():
        for mode, colours in modes.items():
            yield (name, mode,
                   contrast_ratio(colours["--text"], colours["--bg"]),
                   contrast_ratio(colours["--text"], colours["--panel"]),
                   contrast_ratio(colours["--muted"], colours["--panel"]),
                   contrast_ratio(colours["--accent"], colours["--panel"]))


class TestWebPalettes(unittest.TestCase):
    def test_exactly_the_ten_named_palettes(self) -> None:
        self.assertEqual(tuple(palettes()), PALETTE_NAMES)
        self.assertEqual(PAGE.read_text(encoding="utf-8").count('<meta name="theme-color"'), 2)

    def test_adopted_page_values_are_exact(self) -> None:
        found = palettes()
        for name, modes in ADOPTED_PAGE_VALUES.items():
            for mode, expected in modes.items():
                with self.subTest(palette=name, mode=mode):
                    for variable, value in expected.items():
                        self.assertEqual(found[name][mode][variable], value, variable)

    def test_all_twenty_sets_meet_their_contrast_thresholds(self) -> None:
        for name, mode, text_bg, text_panel, muted_panel, accent_panel in contrast_cases():
            with self.subTest(palette=name, mode=mode):
                floor = 7.0 if name == "contrast" else 4.5
                self.assertGreaterEqual(text_bg, floor)
                self.assertGreaterEqual(text_panel, floor)
                self.assertGreaterEqual(muted_panel, floor)
                self.assertGreaterEqual(accent_panel, 3.0)

    def test_ordinary_text_floor_rejects_a_bad_pair(self) -> None:
        with self.assertRaises(AssertionError):
            self.assertGreaterEqual(contrast_ratio("#777777", "#ffffff"), 4.5)

    def test_default_terminal_background_is_the_palette_background(self) -> None:
        for name, modes in palettes().items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], colours["--bg"])
                    floor = 7.0 if name == "contrast" else 4.5
                    self.assertGreaterEqual(contrast_ratio(colours["--text"], colours["--term"]), floor)

    def test_explicit_terminal_tint_blends_the_palette_background(self) -> None:
        configured = palettes(terminal_day=37.5, terminal_night=12.5,
                              terminal_day_tint="#a1b2c3", terminal_night_tint="#123456")
        for name, modes in configured.items():
            for mode, colours in modes.items():
                depth = 37.5 if mode == "day" else 12.5
                tint = "#a1b2c3" if mode == "day" else "#123456"
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], mix(colours["--bg"], tint, depth))

    def test_full_terminal_depth_is_the_tint(self) -> None:
        for name, modes in palettes(terminal_day=100, terminal_night=100).items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], colours["--terminal-tint"])


if __name__ == "__main__":
    unittest.main()
