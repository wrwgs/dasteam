"""Every dashboard palette keeps its required text and accent contrasts in both day and night modes."""

from __future__ import annotations

import re
import unittest
from collections.abc import Iterator
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
PALETTE_NAMES = ("default", "solarized", "nord", "contrast")
PALETTE_RE = re.compile(r':is\(:root, \.palette-scope\)\[data-palette="([^"]+)"\]\s*\{(.*?)^\}', re.MULTILINE | re.DOTALL)
COLOUR_RE = re.compile(r"(--[\w-]+):\s*light-dark\((#[0-9a-f]{6}),\s*(#[0-9a-f]{6})\);")
PANEL_RE = re.compile(r"--panel-day:\s*(#[0-9a-f]{6});\s*--panel-night:\s*(#[0-9a-f]{6});")
ROOT_RE = re.compile(r"^:root\s*\{(.*?)^\}", re.MULTILINE | re.DOTALL)
TERMINAL_RE = re.compile(
    r"--term:\s*light-dark\(\s*"
    r"color-mix\(in srgb,\s*var\(--panel-day\)\s*calc\(100%\s*-\s*var\(--terminal-day\)\),\s*var\(--terminal-day-tint\)\),\s*"
    r"color-mix\(in srgb,\s*var\(--panel-night\)\s*calc\(100%\s*-\s*var\(--terminal-night\)\),\s*var\(--terminal-night-tint\)\)\s*\);",
    re.DOTALL,
)


def mix(panel: str, target: str, depth: float) -> str:
    """The page's sRGB color-mix: depth percent from the panel toward the day/night target."""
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
            values["day"]["--panel"], values["night"]["--panel"] = day, night
            values["day"]["--term"] = mix(day, day_tint, day_depth)
            values["night"]["--term"] = mix(night, night_tint, night_depth)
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
    def test_exactly_the_four_named_palettes(self) -> None:
        self.assertEqual(tuple(palettes()), PALETTE_NAMES)
        self.assertEqual(PAGE.read_text(encoding="utf-8").count('<meta name="theme-color"'), 2)

    def test_all_eight_sets_meet_their_contrast_thresholds(self) -> None:
        for name, mode, text_bg, text_panel, muted_panel, accent_panel in contrast_cases():
            with self.subTest(palette=name, mode=mode):
                floor = 7.0 if name == "contrast" else 4.5
                self.assertGreaterEqual(text_bg, floor)
                self.assertGreaterEqual(text_panel, floor)
                self.assertGreaterEqual(muted_panel, floor)
                self.assertGreaterEqual(accent_panel, 3.0)

    def test_a_terminal_mixes_between_its_panel_and_tint(self) -> None:
        for name, modes in palettes().items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    for i in (1, 3, 5):
                        panel = int(colours["--panel"][i:i + 2], 16)
                        tint = int(colours["--terminal-tint"][i:i + 2], 16)
                        term = int(colours["--term"][i:i + 2], 16)
                        if panel <= tint:
                            self.assertTrue(panel <= term <= tint)
                        else:
                            self.assertTrue(tint <= term <= panel)
                    floor = 7.0 if name == "contrast" else 4.5
                    self.assertGreaterEqual(contrast_ratio(colours["--text"], colours["--term"]), floor)

    def test_zero_terminal_depth_keeps_the_panel_colour(self) -> None:
        for name, modes in palettes(terminal_day=0, terminal_night=0).items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], colours["--panel"])

    def test_default_terminals_are_not_lighter_and_are_warmer_than_before(self) -> None:
        for name, modes in palettes().items():
            for mode, colours in modes.items():
                if name == "contrast" and mode == "night":
                    continue  # black cannot become warmer without becoming lighter
                with self.subTest(palette=name, mode=mode):
                    if mode == "day":
                        old = mix(colours["--panel"], "#ffffff", 50)
                    else:
                        old = mix(colours["--panel"], "#000000", 25)
                    new = colours["--term"]
                    self.assertLessEqual(luminance(new), luminance(old))
                    old_warmth = int(old[1:3], 16) - int(old[5:7], 16)
                    new_warmth = int(new[1:3], 16) - int(new[5:7], 16)
                    if mode == "night":
                        self.assertGreater(new_warmth, old_warmth)
                    else:
                        self.assertGreaterEqual(new_warmth, old_warmth)

    def test_full_terminal_depth_is_the_tint(self) -> None:
        for name, modes in palettes(terminal_day=100, terminal_night=100).items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], colours["--terminal-tint"])


if __name__ == "__main__":
    unittest.main()
