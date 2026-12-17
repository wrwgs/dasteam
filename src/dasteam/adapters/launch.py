"""How each agent CLI is started in a managed member's session (`dasteam managed run`).

An adapter knows its CLI's command line for a first prompt and for resuming a conversation
(`launch_argv`), which of the ids a session row records its CLI resumes by (`resume_id`), and the
signal that asks it to exit as when its terminal closes (`exit_signal`).
"""

from __future__ import annotations

import signal
from dataclasses import dataclass
from typing import Any

from .base import SUPPORTED_CLIS


@dataclass(frozen=True)
class CliAdapter:
    cli: str
    executable: str
    model_flag: str
    # The resume command line before the id: `claude --resume <id>`, `codex resume <id>`.
    resume_prefix: tuple[str, ...]
    # Between the options and the first prompt (for a CLI that takes it as an option's value).
    prompt_flag: tuple[str, ...] = ()
    # Whether the resume id comes last (after the options), as a subcommand's argument.
    resume_id_last: bool = False
    # The session row field the CLI's conversation id is in, first choice first.
    resume_fields: tuple[str, ...] = ("session_id",)
    # A CLI exits cleanly when its terminal hangs up; `SIGTERM` follows after a grace period.
    exit_signal: int = signal.SIGHUP

    def launch_argv(
        self, prompt: str | None, resume_id: str | None, *, model: str | None = None, args: list[str] | tuple[str, ...] = (),
    ) -> list[str]:
        """The CLI's command line: resuming conversation `resume_id` (no first prompt: it continues
        where it was), else a fresh start with `prompt` as its first prompt."""
        opts = [*([self.model_flag, model] if model else []), *args]
        if resume_id:
            if self.resume_id_last:
                return [self.executable, *self.resume_prefix, *opts, resume_id]
            return [self.executable, *self.resume_prefix, resume_id, *opts]
        return [self.executable, *opts, *((*self.prompt_flag, prompt) if prompt else ())]

    def resume_id(self, session: dict[str, Any] | None) -> str | None:
        """The id this CLI resumes the conversation of session row `session` by."""
        if not session:
            return None
        for f in self.resume_fields:
            v = str(session.get(f) or "").strip()
            if v and not v.startswith("local-"):  # a session id `msg` made up, not the CLI's
                return v
        return None


ADAPTERS: dict[str, CliAdapter] = {
    "claude": CliAdapter("claude", "claude", "--model", ("--resume",)),
    "codex": CliAdapter("codex", "codex", "--model", ("resume",), resume_id_last=True,
                        resume_fields=("thread_id", "session_id")),
}
# The CLIs a managed team runs: those whose launch and resume lines have been verified. The others
# (agy, grok) get an adapter here once they are.
MANAGED_CLIS = tuple(ADAPTERS)
assert set(MANAGED_CLIS) <= set(SUPPORTED_CLIS)


def adapter(cli: str) -> CliAdapter:
    try:
        return ADAPTERS[cli]
    except KeyError:
        raise ValueError(f"no managed-team adapter for CLI {cli!r} (expected {'|'.join(MANAGED_CLIS)})") from None
