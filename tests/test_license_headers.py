# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Every tracked first-party source file carries the Apache-2.0 header, and NOTICE stays intact."""

from __future__ import annotations

import ast
import os
import re
import subprocess
import tomllib
import unittest
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]

HEADER_LINES = (
    "Copyright (c) 2026 Aptos Foundation",
    "SPDX-License-Identifier: Apache-2.0",
)

EXPECTED_NOTICE_HEAD = (
    "DasTeam\n"
    "Copyright (c) 2026 Aptos Foundation\n"
    "\n"
    "DasTeam was created at Aptos Labs (https://aptoslabs.com).\n"
    "\n"
    "Licensed under the Apache License, Version 2.0 (see LICENSE).\n"
)

NOTICE_THIRD_PARTY_HEADING = "\nThird-party software\n"

VENDORED_FILES = (
    "src/dasteam/tui/static/addon-fit.js",
    "src/dasteam/tui/static/addon-web-links.js",
    "src/dasteam/tui/static/highlight.js",
    "src/dasteam/tui/static/markdown-it.js",
    "src/dasteam/tui/static/purify.js",
    "src/dasteam/tui/static/xterm.css",
    "src/dasteam/tui/static/xterm.js",
)
_VENDORED_SET = frozenset(VENDORED_FILES)

HASH_EXTENSIONS = frozenset({".py", ".sh", ".yml", ".yaml", ".toml", ".conf"})
PYTHON_CODING_RE = re.compile(r"^[ \t\f]*#.*?coding[:=][ \t]*([-_.a-zA-Z0-9]+)")
DOCKER_DIRECTIVE_RE = re.compile(r"^#\s*[a-zA-Z0-9_-]+\s*=")
DOCTYPE_RE = re.compile(r"^\s*<!doctype\s+html\b[^>]*>\s*$", re.IGNORECASE)
XML_DECL_RE = re.compile(r"^\s*<\?xml\b[^?]*\?>\s*$")
BLOCK_COMMENT_RE = re.compile(r"^\s*/\*(.*?)\*/", re.DOTALL)
XML_COMMENT_RE = re.compile(r"^\s*<!--(.*?)-->", re.DOTALL)

_SKIP_DIRS = frozenset({".git", "__pycache__", ".pytest_cache", ".mypy_cache", ".venv", "venv"})


def tracked_files(root: Path = ROOT) -> list[str]:
    """Return tracked repository paths via `git ls-files`, falling back to a filesystem walk."""
    try:
        proc = subprocess.run(
            ["git", "-C", str(root), "ls-files"],
            capture_output=True,
            text=True,
            check=True,
        )
        files = [line for line in proc.stdout.splitlines() if line]
        if files:
            return files
    except (OSError, subprocess.SubprocessError):
        pass

    found: list[str] = []
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames if d not in _SKIP_DIRS and not d.endswith(".egg-info"))
        for name in sorted(filenames):
            rel = (Path(dirpath) / name).relative_to(root).as_posix()
            found.append(rel)
    return found


def source_kind(rel: str) -> str | None:
    """Return the checked header syntax kind for `rel`, or None if excluded."""
    if rel in _VENDORED_SET:
        return None
    p = Path(rel)
    ext = p.suffix.lower()
    if ext == ".py":
        return "py"
    if ext == ".sh":
        return "sh"
    if ext in {".yml", ".yaml"}:
        return "yml"
    if ext == ".toml":
        return "toml"
    if ext == ".conf":
        return "conf"
    if ext == ".html":
        return "html"
    if ext == ".svg":
        return "svg"
    if ext == ".js":
        return "js"
    if ext == ".css":
        return "css"
    if p.name == "Dockerfile":
        return "dockerfile"
    if not ext and p.parts and p.parts[0] in {"bin", "scripts"}:
        return "script"
    return None


def _is_python_script(rel: str, text: str) -> bool:
    if rel.endswith(".py"):
        return True
    first = text.splitlines()[0] if text else ""
    return first.startswith("#!") and "python" in first


def _check_hash_lines(lines: list[str], start: int, rel: str) -> list[str]:
    expected = [f"# {line}" for line in HEADER_LINES]
    actual = lines[start : start + len(expected)]
    if actual != expected:
        return [f"{rel}: expected hash license header at line {start + 1}, found {actual!r}"]
    return []


def _check_xml_comment_header(text: str, rel: str, *, after_doctype: bool = False) -> list[str]:
    lines = text.splitlines(keepends=True)
    idx = 0
    if after_doctype:
        if not lines or not DOCTYPE_RE.match(lines[0]):
            return [f"{rel}: HTML file must start with <!doctype html> on line 1"]
        idx = 1
    else:
        if lines and XML_DECL_RE.match(lines[0]):
            idx = 1
    rest = "".join(lines[idx:])
    m = XML_COMMENT_RE.match(rest)
    if not m:
        where = "immediately after <!doctype html>" if after_doctype else "at top of file"
        return [f"{rel}: expected XML/HTML comment license header {where}"]
    body = [line.strip() for line in m.group(1).splitlines() if line.strip()]
    if tuple(body) != HEADER_LINES:
        return [f"{rel}: comment license header lines mismatch: {body!r}"]
    return []


def _check_c_block_comment(text: str, rel: str) -> list[str]:
    m = BLOCK_COMMENT_RE.match(text)
    if not m:
        return [f"{rel}: expected /* ... */ license header at top of file"]
    body: list[str] = []
    for raw_line in m.group(1).splitlines():
        cleaned = raw_line.strip()
        if cleaned.startswith("*"):
            cleaned = cleaned[1:].strip()
        if cleaned:
            body.append(cleaned)
    if tuple(body) != HEADER_LINES:
        return [f"{rel}: block comment license header lines mismatch: {body!r}"]
    return []


def validate_source_header(rel: str, text: str, kind: str) -> list[str]:
    """Validate license header syntax and placement for one source file; return list of errors."""
    errors: list[str] = []
    lines = text.splitlines()

    if kind == "dockerfile":
        idx = 0
        while idx < len(lines) and DOCKER_DIRECTIVE_RE.match(lines[idx]):
            idx += 1
        # Any `# syntax=` directive must stay before the license header (never below it).
        for line_no, line in enumerate(lines[idx:], idx + 1):
            if line.lower().startswith("# syntax="):
                errors.append(f"{rel}:{line_no}: BuildKit directive must appear before license header")
        errors.extend(_check_hash_lines(lines, idx, rel))
        return errors

    if kind in {"py", "sh", "script", "yml", "toml", "conf"}:
        is_py = _is_python_script(rel, text)
        idx = 0
        if kind in {"py", "sh", "script"} and idx < len(lines) and lines[idx].startswith("#!"):
            idx += 1
        if is_py and idx < len(lines) and PYTHON_CODING_RE.match(lines[idx]):
            idx += 1
        for line_no, line in enumerate(lines[idx:], idx + 1):
            if line.startswith("#!"):
                errors.append(f"{rel}:{line_no}: shebang must be on line 1")
                break
        errors.extend(_check_hash_lines(lines, idx, rel))
        if is_py:
            try:
                tree = ast.parse(text, filename=rel)
            except SyntaxError as exc:
                errors.append(f"{rel}: failed to parse Python syntax: {exc}")
            else:
                header_end_line = idx + len(HEADER_LINES)
                if tree.body and tree.body[0].lineno <= header_end_line:
                    errors.append(
                        f"{rel}: Python statement/docstring on line {tree.body[0].lineno} "
                        f"must appear after license header (lines {idx + 1}-{header_end_line})"
                    )
        return errors

    if kind == "html":
        return _check_xml_comment_header(text, rel, after_doctype=True)

    if kind == "svg":
        errors.extend(_check_xml_comment_header(text, rel, after_doctype=False))
        try:
            ET.fromstring(text)
        except ET.ParseError as exc:
            errors.append(f"{rel}: invalid SVG XML: {exc}")
        return errors

    if kind == "js":
        idx = 1 if (lines and lines[0].startswith("#!")) else 0
        expected_slash = [f"// {line}" for line in HEADER_LINES]
        if lines[idx : idx + len(expected_slash)] == expected_slash:
            return []
        rest = "\n".join(lines[idx:])
        block_errors = _check_c_block_comment(rest, rel)
        if not block_errors:
            return []
        return [f"{rel}: expected // or /* ... */ Apache-2.0 license header at top of JS file"]

    if kind == "css":
        return _check_c_block_comment(text, rel)

    return [f"{rel}: unsupported source kind {kind!r}"]


class TestLicenseHeaders(unittest.TestCase):
    def test_all_tracked_source_files_have_valid_apache_header(self) -> None:
        files = tracked_files(ROOT)
        self.assertGreater(len(files), 0)
        checked = 0
        errors: list[str] = []
        for rel in files:
            kind = source_kind(rel)
            if kind is None:
                continue
            path = ROOT / rel
            self.assertTrue(path.is_file(), f"tracked file missing: {rel}")
            text = path.read_text(encoding="utf-8")
            errors.extend(validate_source_header(rel, text, kind))
            checked += 1
        self.assertGreater(checked, 300, "expected to check all tracked source files")
        self.assertEqual(errors, [], "\n".join(errors))

    def test_dockerfile_keeps_buildkit_syntax_directive_on_line_one(self) -> None:
        dockerfile = ROOT / "docker" / "Dockerfile"
        lines = dockerfile.read_text(encoding="utf-8").splitlines()
        self.assertEqual(lines[0], "# syntax=docker/dockerfile:1")

    def test_vendored_exclusions_exist_and_stay_explicit(self) -> None:
        tracked = set(tracked_files(ROOT))
        for rel in VENDORED_FILES:
            path = ROOT / rel
            self.assertTrue(path.is_file(), f"stale vendored exclusion (missing on disk): {rel}")
            self.assertIn(rel, tracked, f"stale vendored exclusion (not tracked): {rel}")
            self.assertIsNone(source_kind(rel))

    def test_notice_exists_with_exact_required_content(self) -> None:
        notice = ROOT / "NOTICE"
        self.assertTrue(notice.is_file(), "NOTICE must exist at repository root")
        text = notice.read_text(encoding="utf-8")
        self.assertTrue(text.startswith(EXPECTED_NOTICE_HEAD), "NOTICE must start with the Aptos Foundation notice")
        self.assertNotIn("Grieskamp", text)
        head, sep, third_party = text.partition(NOTICE_THIRD_PARTY_HEADING)
        self.assertEqual(head, EXPECTED_NOTICE_HEAD.rstrip("\n") + "\n", "the third-party section follows the notice")
        self.assertTrue(sep, "NOTICE must have the 'Third-party software' section")
        for name in ("xterm.js", "addon-fit", "addon-web-links", "markdown-it", "highlight.js", "DOMPurify"):
            self.assertIn(name, third_party, f"NOTICE third-party section must name {name}")
        for license_file in sorted((ROOT / "src/dasteam/tui/static").glob("LICENSE-*.txt")):
            self.assertIn(license_file.name, third_party, f"NOTICE must name {license_file.name}")

    def test_pyproject_toml_parses_and_keeps_license_expression_and_files(self) -> None:
        pyproject = ROOT / "pyproject.toml"
        data = tomllib.loads(pyproject.read_text(encoding="utf-8"))
        self.assertEqual(data["project"]["license"], "Apache-2.0")
        self.assertEqual(data["project"]["license-files"], ["LICENSE", "NOTICE"])

    def test_validator_rules_for_js_css_and_placement_edge_cases(self) -> None:
        js_slash = (
            "// Copyright (c) 2026 Aptos Foundation\n"
            "// SPDX-License-Identifier: Apache-2.0\n\n"
            "console.log(1);\n"
        )
        self.assertEqual(validate_source_header("app.js", js_slash, "js"), [])

        js_block = (
            "/*\n"
            " * Copyright (c) 2026 Aptos Foundation\n"
            " * SPDX-License-Identifier: Apache-2.0\n"
            " */\n"
            "console.log(1);\n"
        )
        self.assertEqual(validate_source_header("app.js", js_block, "js"), [])
        self.assertNotEqual(validate_source_header("app.js", "console.log(1);\n", "js"), [])

        css_block = (
            "/*\n"
            "Copyright (c) 2026 Aptos Foundation\n"
            "SPDX-License-Identifier: Apache-2.0\n"
            "*/\n"
            "body { color: inherit; }\n"
        )
        self.assertEqual(validate_source_header("style.css", css_block, "css"), [])
        self.assertNotEqual(validate_source_header("style.css", "body {}\n", "css"), [])

        py_with_shebang_and_coding = (
            "#!/usr/bin/env python3\n"
            "# -*- coding: utf-8 -*-\n"
            "# Copyright (c) 2026 Aptos Foundation\n"
            "# SPDX-License-Identifier: Apache-2.0\n\n"
            '"""Docstring preserved."""\n'
        )
        self.assertEqual(validate_source_header("tool.py", py_with_shebang_and_coding, "py"), [])
        self.assertEqual(ast.get_docstring(ast.parse(py_with_shebang_and_coding)), "Docstring preserved.")

        py_bad_docstring_before_header = (
            '"""Docstring before header."""\n'
            "# Copyright (c) 2026 Aptos Foundation\n"
            "# SPDX-License-Identifier: Apache-2.0\n"
        )
        self.assertNotEqual(validate_source_header("bad.py", py_bad_docstring_before_header, "py"), [])

        html_bad_before_doctype = (
            "<!--\n"
            "Copyright (c) 2026 Aptos Foundation\n"
            "SPDX-License-Identifier: Apache-2.0\n"
            "-->\n"
            "<!doctype html>\n<html></html>\n"
        )
        self.assertNotEqual(validate_source_header("bad.html", html_bad_before_doctype, "html"), [])

        svg_with_xml_decl = (
            '<?xml version="1.0" encoding="UTF-8"?>\n'
            "<!--\n"
            "Copyright (c) 2026 Aptos Foundation\n"
            "SPDX-License-Identifier: Apache-2.0\n"
            "-->\n"
            '<svg xmlns="http://www.w3.org/2000/svg"></svg>\n'
        )
        self.assertEqual(validate_source_header("icon.svg", svg_with_xml_decl, "svg"), [])

        py_old_three_line_header = (
            "# Copyright (c) 2026 Aptos Foundation\n"
            "# Copyright (c) 2026 Wolfgang Grieskamp\n"
            "# SPDX-License-Identifier: Apache-2.0\n"
        )
        self.assertNotEqual(validate_source_header("old.py", py_old_three_line_header, "py"), [])
        py_missing_spdx = "# Copyright (c) 2026 Aptos Foundation\n"
        self.assertNotEqual(validate_source_header("short.py", py_missing_spdx, "py"), [])
        css_old_three_line_header = (
            "/*\n"
            "Copyright (c) 2026 Aptos Foundation\n"
            "Copyright (c) 2026 Wolfgang Grieskamp\n"
            "SPDX-License-Identifier: Apache-2.0\n"
            "*/\n"
            "body {}\n"
        )
        self.assertNotEqual(validate_source_header("old.css", css_old_three_line_header, "css"), [])

        dockerfile_bad_directive = (
            "# Copyright (c) 2026 Aptos Foundation\n"
            "# SPDX-License-Identifier: Apache-2.0\n"
            "# syntax=docker/dockerfile:1\n"
            "FROM scratch\n"
        )
        self.assertNotEqual(
            validate_source_header("docker/Dockerfile", dockerfile_bad_directive, "dockerfile"), []
        )


if __name__ == "__main__":
    unittest.main()
