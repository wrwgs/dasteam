# Owner questions (`msg ask-owner`)

Only the architect and the manager ask the owner. Questions and replies render as safe Markdown on the dashboard (no raw HTML; images are not fetched, links stay links).

## Format

Lead with the decision asked, then short context bullets, options with consequences, and the default:

```markdown
**Decision:** Enable strict mode for `foo` on next release?

Context:
- Current soft mode hides 3 real regressions in nightly tests.
- Strict mode fails fast and takes ~1 day to fix remaining callers.

Options:
- **strict**: enable now; blocks release until 2 callers are updated.
- **soft**: keep warning-only; ships today, risk stays until next cycle.

Default: **strict** (recommended).
```

## Passing multi-line Markdown

`msg ask-owner` and `msg ask-owner --reply <id>` keep newlines and accept a file or stdin:

```bash
msg ask-owner --file /tmp/question.md --options strict,soft --task 42
msg ask-owner --options strict,soft - < /tmp/question.md
msg ask-owner --reply 123 --file /tmp/reply.md
```

## Paragraph limit

`msg ask-owner` and `msg ask-owner --reply` refuse any unbroken prose paragraph over **400 characters** (exit 64) so the owner never gets a wall of text. Short questions (`<= 400` chars), bullet lists, headings, tables, and fenced code blocks are allowed; put long details in a file and reference it.
