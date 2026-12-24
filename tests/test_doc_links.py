# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The documentation's relative links resolve: every link in docs/, skills/, README.md and
DESIGN.md to a file of the repository names one that exists, and every `#anchor` names a heading
of its page (GitHub's anchor rules), and a label that is a page name (`[queue.md](...)`) names the
page the link goes to. Links that leave the repository are not followed. The code
cites pages too: every `docs/<page>.md` in src/, tests/ and bin/ names a page that exists, and a
section it quotes (`docs/scheduling.md, "Placement"`) is one of that page's headings."""

from __future__ import annotations

import re
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LINK = re.compile(r"(?<!!)\[([^\]]*)\]\(([^)\s]+)\)")
PAGE_LABEL = re.compile(r"`?([\w./-]+\.md)`?")
# `docs/<page>.md`, optionally followed by `, "<section>"`; a section may wrap onto the next line
# of a comment (its `#` or `//` is then not part of the name).
CITE = re.compile(r'\bdocs/([\w-]+\.md)`?(?:,\s*"([^"]+)")?')


def pages() -> list[Path]:
    found = [ROOT / "README.md", ROOT / "DESIGN.md"]
    for top in ("docs", "skills"):
        found += sorted((ROOT / top).rglob("*.md"))
    return found


def headings(page: Path) -> list[str]:
    """The text of `page`'s headings, without markup."""
    out, fence = [], False
    for line in page.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("```"):
            fence = not fence
        elif not fence and (m := re.match(r"^#{1,6} (.*)$", line)):
            out.append(re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", m.group(1)).replace("`", "").strip())
    return out


def anchors(page: Path) -> set[str]:
    """The anchors of `page`'s headings, as GitHub makes them (with -1, -2 for repeats)."""
    out: set[str] = set()
    seen: dict[str, int] = {}
    fence = False
    for line in page.read_text(encoding="utf-8").splitlines():
        if line.lstrip().startswith("```"):
            fence = not fence
            continue
        m = None if fence else re.match(r"^#{1,6} (.*)$", line)
        if not m:
            continue
        text = re.sub(r"\[([^\]]*)\]\([^)]*\)", r"\1", m.group(1)).strip().lower()
        slug = re.sub(r"[^\w\- ]", "", text).replace(" ", "-")
        n = seen.get(slug, 0)
        seen[slug] = n + 1
        out.add(slug if n == 0 else f"{slug}-{n}")
    return out


def links(page: Path) -> list[tuple[int, str, str]]:
    out, fence = [], False
    for no, line in enumerate(page.read_text(encoding="utf-8").splitlines(), 1):
        if line.lstrip().startswith("```"):
            fence = not fence
            continue
        if not fence:
            out += [(no, m.group(1), m.group(2)) for m in LINK.finditer(line)]
    return out


def broken() -> list[str]:
    bad = []
    for page in pages():
        for no, label, target in links(page):
            if re.match(r"^[a-z][a-z0-9+.-]*:", target):  # http:, mailto:, ...: outside the repository
                continue
            path, _, anchor = target.partition("#")
            dest = (page.parent / path).resolve() if path else page
            where = f"{page.relative_to(ROOT)}:{no}: {target}"
            named = PAGE_LABEL.fullmatch(label)
            if named and Path(named.group(1)).name != dest.name:
                bad.append(f"{where}: labelled {label}, goes to {dest.name}")
            if not dest.exists():
                bad.append(f"{where}: no such file")
            elif anchor and dest.suffix == ".md" and anchor not in anchors(dest):
                bad.append(f"{where}: no such heading")
    return bad


def broken_citations() -> list[str]:
    bad = []
    for top in ("src", "tests", "bin"):
        for f in sorted((ROOT / top).rglob("*")):
            if not f.is_file() or f.suffix not in (".py", ".html", ".sh", ""):
                continue
            text = f.read_text(encoding="utf-8", errors="replace")
            for m in CITE.finditer(text):
                where = f"{f.relative_to(ROOT)}:{text.count(chr(10), 0, m.start()) + 1}"
                page = ROOT / "docs" / m.group(1)
                if not page.exists():
                    bad.append(f"{where}: docs/{m.group(1)}: no such page")
                elif m.group(2):
                    section = re.sub(r"\s*\n\s*(?:#|//)?\s*", " ", m.group(2)).replace("`", "").strip()
                    if section not in headings(page):
                        bad.append(f"{where}: docs/{m.group(1)}: no section {section!r}")
    return bad


class TestDocLinks(unittest.TestCase):
    def test_every_relative_link_and_anchor_resolves(self) -> None:
        self.assertEqual(broken(), [])

    def test_every_page_and_section_the_code_cites_exists(self) -> None:
        self.assertEqual(broken_citations(), [])


if __name__ == "__main__":
    for line in broken() + broken_citations():
        print(line)
