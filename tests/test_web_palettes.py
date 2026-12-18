"""Every dashboard palette keeps its required text and accent contrasts in both day and night modes."""

from __future__ import annotations

import re
import unittest
from collections.abc import Iterator
from pathlib import Path

PAGE = Path(__file__).resolve().parents[1] / "src/dasteam/tui/web_page.html"
PALETTE_NAMES = ("default", "solarized", "nord", "contrast")
PALETTE_RE = re.compile(r':root\[data-palette="([^"]+)"\]\s*\{(.*?)^\}', re.MULTILINE | re.DOTALL)
COLOUR_RE = re.compile(r"(--[\w-]+):\s*light-dark\((#[0-9a-f]{6}),\s*(#[0-9a-f]{6})\);")
PANEL_RE = re.compile(r"--panel-day:\s*(#[0-9a-f]{6});\s*--panel-night:\s*(#[0-9a-f]{6});")
TERMINAL_RE = re.compile(
    r"--term:\s*light-dark\(\s*"
    r"color-mix\(in srgb,\s*var\(--panel-day\)\s*calc\(100%\s*-\s*var\(--terminal-day\)\),\s*white\),\s*"
    r"color-mix\(in srgb,\s*var\(--panel-night\)\s*calc\(100%\s*-\s*var\(--terminal-night\)\),\s*black\)\s*\);",
    re.DOTALL,
)


def mix(panel: str, target: str, depth: float) -> str:
    """The page's sRGB color-mix: depth percent from the panel toward the day/night target."""
    channels = [round(int(panel[i:i + 2], 16) * (1 - depth / 100) + int(target[i:i + 2], 16) * depth / 100)
                for i in (1, 3, 5)]
    return "#" + "".join(f"{channel:02x}" for channel in channels)


def palettes(terminal_day: float = 50, terminal_night: float = 25) -> dict[str, dict[str, dict[str, str]]]:
    """The named day/night colours, including the terminal mix the page's root declaration derives."""
    text = PAGE.read_text(encoding="utf-8")
    has_terminal_mix = TERMINAL_RE.search(text) is not None
    found = {}
    for match in PALETTE_RE.finditer(text):
        values = {"day": {}, "night": {}}
        for name, day, night in COLOUR_RE.findall(match.group(2)):
            values["day"][name] = day
            values["night"][name] = night
        panel = PANEL_RE.search(match.group(2))
        if panel:
            day, night = panel.groups()
            values["day"]["--panel"], values["night"]["--panel"] = day, night
            if has_terminal_mix:
                values["day"]["--term"] = mix(day, "#ffffff", terminal_day)
                values["night"]["--term"] = mix(night, "#000000", terminal_night)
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

    def test_a_terminal_is_darker_by_night_and_brighter_by_day_than_its_panel(self) -> None:
        """The derived terminal background goes beyond the panel except at the contrast palette's extremes."""
        for name, modes in palettes().items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    term, panel = luminance(colours["--term"]), luminance(colours["--panel"])
                    extreme = (mode == "night" and panel < 0.001) or (mode == "day" and panel > 0.999)
                    if extreme:
                        self.assertEqual(colours["--term"], colours["--panel"])
                    elif mode == "night":
                        self.assertLess(term, panel)
                    else:
                        self.assertGreater(term, panel)
                    floor = 7.0 if name == "contrast" else 4.5
                    self.assertGreaterEqual(contrast_ratio(colours["--text"], colours["--term"]), floor)

    def test_zero_terminal_depth_keeps_the_panel_colour(self) -> None:
        for name, modes in palettes(terminal_day=0, terminal_night=0).items():
            for mode, colours in modes.items():
                with self.subTest(palette=name, mode=mode):
                    self.assertEqual(colours["--term"], colours["--panel"])

    def test_the_contrast_terminal_keeps_black_and_white(self) -> None:
        for depth in (0, 12.5, 50, 100):
            with self.subTest(depth=depth):
                modes = palettes(terminal_day=depth, terminal_night=depth)["contrast"]
                self.assertEqual(modes["day"]["--term"], modes["day"]["--panel"])
                self.assertEqual(modes["day"]["--term"], "#ffffff")
                self.assertEqual(modes["night"]["--term"], modes["night"]["--panel"])
                self.assertEqual(modes["night"]["--term"], "#000000")


if __name__ == "__main__":
    unittest.main()
