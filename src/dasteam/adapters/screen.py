# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""Classify the visible screen of a managed CLI pane on its host (docs/managed.md, "Pane watching").

Each CLI has a small declarative table of rules (`RECOGNISERS`) that inspects only the bottom lines
of the screen: `permission` (waiting for yes/no/allow), `limit` (out of tokens or usage limit, with
an optional reset time), or `login` (signed out). Anything no rule recognises returns `None` —
unknown terminal text never raises an alert by itself.

Every rule shipped in `RECOGNISERS` is backed by a recorded screen fixture under
`tests/fixtures/screens/` plus near-miss fixtures. Only one sanitized line (`LINE_MAX` characters,
control sequences removed) leaves the host.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

# The one dialog line published from a host: sanitized single line, cut to this length.
LINE_MAX = 120
# Optional reset time string when state == "limit".
RESET_MAX = 60
# Non-empty lines inspected from the bottom of the visible screen (after stripping trailing blanks).
BOTTOM_LINES = 16

_ANSI_OSC_RE = re.compile(r"\x1b\][^\x07\x1b]*(?:\x07|\x1b\\)")
_ANSI_CSI_RE = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")
_ANSI_ESC_RE = re.compile(r"\x1b[@-Z\\-_]")
_CTRL_WS_RE = re.compile(r"[\r\n\t]+")
_CTRL_OTHER_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")


@dataclass(frozen=True)
class ScreenState:
    """A recognised blocking state on a managed CLI pane."""

    state: str                   # "permission" | "limit" | "login"
    line: str                    # sanitized single-line question/message, <= LINE_MAX chars
    reset_at: str | None = None  # optional sanitized reset time when state == "limit"


@dataclass(frozen=True)
class ScreenRule:
    """One active-dialog rule anchored to the bottom lines of a CLI's visible screen."""

    state: str
    footer: re.Pattern[str]
    question: re.Pattern[str]
    require: re.Pattern[str] | None = None
    detail_re: re.Pattern[str] | None = None
    detail_after: re.Pattern[str] | None = None
    reset_re: re.Pattern[str] | None = None
    footer_lines: int = 2


def strip_ansi(text: str) -> str:
    """`text` without ANSI escape sequences; line breaks and everything else stay."""
    return _ANSI_ESC_RE.sub("", _ANSI_CSI_RE.sub("", _ANSI_OSC_RE.sub("", text)))


def sanitize_line(text: str, *, max_len: int = LINE_MAX) -> str:
    """Strip ANSI escape sequences and control characters, normalize whitespace, and cut to `max_len`."""
    s = strip_ansi(text)
    s = _CTRL_WS_RE.sub(" ", s)
    s = _CTRL_OTHER_RE.sub("", s)
    s = " ".join(s.split())
    return s[:max_len].rstrip()


# Every rule below is backed by a recorded screen fixture under tests/fixtures/screens/.
# Limit rules for CLIs without a recorded limit screen fixture are intentionally omitted until
# real fixtures exist; the bridge and monitor already handle `limit` (with optional `reset_at`).
RECOGNISERS: dict[str, tuple[ScreenRule, ...]] = {
    "agy": (
        # Command execution approval dialog (`agy_permission_command.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"(?:↑/↓ Navigate|esc to cancel)"),
            question=re.compile(r"Run this command\?"),
            require=re.compile(r"^[>❯›]\s*1\.\s*Yes\b"),
            detail_after=re.compile(r"^Requesting permission for:$"),
            footer_lines=2,
        ),
        # File access and other tool approval dialogs (`agy_permission_file_access.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"(?:↑/↓ Navigate|esc to cancel)"),
            question=re.compile(
                r"^(?:🔓\s*)?(?:Allow (?:access to this (?:file|URL)|creation of this file|calling this tool|"
                r"sandbox bypass for command execution)|Accept this file edit|Grant requested permission)\?$"
            ),
            require=re.compile(r"^[>❯›]\s*1\.\s*Yes\b"),
            detail_after=re.compile(r"^─{10,}$"),
            detail_re=re.compile(r"^(?:Read|Write|Edit|Create file|Delete file):\s+.+$"),
            footer_lines=2,
        ),
        # Workspace trust dialog (`agy_permission_trust.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"↑/↓ Navigate\s*·\s*enter Confirm"),
            question=re.compile(r"Do you trust the contents of this project\?"),
            require=re.compile(r"^[>❯›]\s*Yes,\s*I trust this folder\b"),
            footer_lines=2,
        ),
        # Signed-out login picker (`agy_login.txt`)
        ScreenRule(
            state="login",
            footer=re.compile(r"↑/↓ Navigate\s*·\s*enter Select"),
            question=re.compile(r"not signed in"),
            require=re.compile(r"^Select login method:$"),
            footer_lines=2,
        ),
    ),
    "claude": (
        # Tool permission dialog (`claude_permission_bash.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"esc to cancel"),
            question=re.compile(r"Do you want to (?:proceed|make this edit|create|allow|run)[^?]*\?"),
            require=re.compile(r"^[❯>›]\s*1\.\s*Yes\b"),
            detail_after=re.compile(r"^╌{10,}$"),
            footer_lines=2,
        ),
        # Workspace trust dialog (`claude_permission_trust.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"enter to confirm\s*·\s*esc to cancel"),
            question=re.compile(r"Trust this folder\?"),
            require=re.compile(r"Yes,\s*I trust this folder\b"),
            footer_lines=2,
        ),
        # Signed-out login method picker (`claude_login.txt`)
        ScreenRule(
            state="login",
            footer=re.compile(r"(?:Anthropic Console account|3rd-party platform)"),
            question=re.compile(r"^Select login method:$"),
            require=re.compile(r"Claude account with subscription"),
            footer_lines=3,
        ),
    ),
    "codex": (
        # Escalated command approval dialog (`codex_permission_command.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"Press enter to confirm or esc to cancel"),
            question=re.compile(r"Would you like to run the following command\?"),
            require=re.compile(r"^[›>❯]\s*1\.\s*Yes,\s*proceed\b"),
            detail_re=re.compile(r"^\$\s+(.+)$"),
            footer_lines=2,
        ),
        # Hooks review/trust prompt (`codex_permission_hooks.txt`)
        ScreenRule(
            state="permission",
            footer=re.compile(r"enter confirm\s*·\s*esc skip"),
            question=re.compile(r"^Hooks need review$"),
            require=re.compile(r"Trust all and continue"),
            footer_lines=2,
        ),
        # Signed-out login picker (`codex_login.txt`)
        ScreenRule(
            state="login",
            footer=re.compile(r"Press enter to continue"),
            question=re.compile(r"Choose how you want to use Codex\."),
            require=re.compile(r"Sign in with ChatGPT"),
            footer_lines=2,
        ),
    ),
    "grok": (
        # Signed-out login picker (`grok_login.txt`)
        ScreenRule(
            state="login",
            footer=re.compile(r"Select ↑/↓\s*\|\s*Continue Enter"),
            question=re.compile(r"^Choose a sign-in method$"),
            require=re.compile(r"Sign in with Grok"),
            footer_lines=2,
        ),
    ),
}


def _extract_detail(window: Sequence[str], q_idx: int, rule: ScreenRule) -> str:
    """Optional command/detail line associated with a matched dialog."""
    if rule.detail_after is not None:
        for i in range(q_idx - 1, -1, -1):
            if rule.detail_after.search(window[i]) and i + 1 < q_idx:
                cand = window[i + 1]
                if cand and not rule.detail_after.search(cand):
                    return cand
    if rule.detail_re is not None:
        for line in reversed(window):
            if m := rule.detail_re.search(line):
                return (m.group(1) if m.lastindex else m.group(0)).strip()
    return ""


def classify_screen(
    cli: str,
    text: str,
    *,
    rules: Mapping[str, Sequence[ScreenRule]] | None = None,
) -> ScreenState | None:
    """Classify the bottom lines of `text` for `cli`; None when no rule recognises an active dialog."""
    table = RECOGNISERS if rules is None else rules
    cli_rules = table.get((cli or "").strip().lower())
    if not cli_rules or not text:
        return None
    non_empty = [clean for raw in text.splitlines() if (clean := sanitize_line(raw, max_len=4096))]
    if not non_empty:
        return None
    window = non_empty[-BOTTOM_LINES:]
    for rule in cli_rules:
        footer_slice = window[-rule.footer_lines:]
        if not any(rule.footer.search(ln) for ln in footer_slice):
            continue
        if rule.require is not None and not any(rule.require.search(ln) for ln in window):
            continue
        q_idx = next((i for i in range(len(window) - 1, -1, -1) if rule.question.search(window[i])), None)
        if q_idx is None:
            continue
        q_line = window[q_idx]
        detail = _extract_detail(window, q_idx, rule)
        combined = f"{q_line} {detail}" if detail and detail not in q_line else q_line
        reset_at: str | None = None
        if rule.reset_re is not None:
            for ln in reversed(window):
                if rm := rule.reset_re.search(ln):
                    reset_at = sanitize_line(rm.group(1) if rm.lastindex else rm.group(0), max_len=RESET_MAX) or None
                    break
        return ScreenState(state=rule.state, line=sanitize_line(combined, max_len=LINE_MAX), reset_at=reset_at)
    return None


__all__ = ["BOTTOM_LINES", "LINE_MAX", "RECOGNISERS", "RESET_MAX", "ScreenRule", "ScreenState", "classify_screen", "sanitize_line"]
