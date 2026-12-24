# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The model's status in plain words, for a user: the dashboard's Model card and header chip,
`queue predictor`, and `dasteam top` show the same panel, built here once from plain data.

Inputs: the predictor's info (`PredictorSwitch.info`, from the dispatcher's last tick), the
outcome log's scores (`outcomes.OutcomeScore`: per window and machine, and by hour), and the
trainer's status file (`train_status`). Nothing here reads a file.

The words: the high estimate "holds" for a run when its real value stayed at or below it; the
model's high estimate aims to hold for TARGET of the runs. A share near the target is good, one
far below it means jobs are often given too little, one far above it means too much is reserved
(capacity wasted): `verdict`.
"""

from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping, Sequence
from zoneinfo import ZoneInfo

TARGET = 0.90
OVER = 0.97  # at or above: the high estimate reserves more than needed
GOOD = 0.85
FAIR = 0.70
LEARNING_S = 900.0  # a status updated within this is "learning continuously"

ROWS = (("peak", "Peak memory"), ("cpu", "CPU"), ("rem", "Remaining time"))
WINDOW_NAMES = {"hour": "Last hour", "day": "Last day"}
VERDICT_WORDS = {"good": "on target", "fair": "a little low", "poor": "too low", "over": "over-reserves",
                 "none": "no runs"}
STATES = {
    "shadowing": ("SHADOWING", "The model predicts every job; the default estimator still decides."),
    "active": ("ACTIVE", "The model decides memory and time estimates."),
    "not-ready": ("NOT READY", "The model is set to decide, but its weights are not usable, so the default estimator decides."),
    "off": ("OFF", "The model is off; the default estimator decides."),
}
ACTIVE_HISTORY_MEMORY = "The model decides CPU and time estimates; history decides memory."


def verdict(share: float | None) -> str:
    """How well a high estimate holds: `over` at or above OVER (more reserved than needed),
    `good` from GOOD, `fair` from FAIR, `poor` below; `none` without runs."""
    if share is None:
        return "none"
    if share >= OVER:
        return "over"
    if share >= GOOD:
        return "good"
    if share >= FAIR:
        return "fair"
    return "poor"


def pct(share: float | None) -> str:
    return "–" if share is None else f"{100 * share:.0f}%"


def _trim(v: float) -> str:
    return f"{v:.1f}".rstrip("0").rstrip(".")


def fmt_duration(s: float) -> str:
    """12 s, 3.4 min, 1.2 h."""
    if s < 60:
        return f"{s:.0f} s"
    if s < 3600:
        return f"{_trim(s / 60)} min"
    return f"{_trim(s / 3600)} h"


def fmt_error(metric: str, v: float) -> str:
    """A typical error with its unit: 0.21 GiB, 0.30 cores, 12 s."""
    if metric == "peak":
        return f"{v:.2f} GiB" if v < 10 else f"{v:.1f} GiB"
    if metric == "cpu":
        return f"{v:.2f} cores"
    return fmt_duration(v)


def fmt_when(t: float | None, tz: str | None) -> str:
    """Dec 13 05:40 in the configured time zone (the local one without)."""
    if t is None:
        return "–"
    try:
        zone = ZoneInfo(tz) if tz else datetime.now().astimezone().tzinfo
    except Exception:
        zone = timezone.utc
    dt = datetime.fromtimestamp(t, tz=zone)
    return f"{dt:%b} {dt.day} {dt:%H:%M}"


def fmt_ago(s: float) -> str:
    """8 s ago, 4 min ago, 2.5 h ago, 3 days ago."""
    s = max(0.0, s)
    if s < 86400:
        return fmt_duration(s) + " ago"
    return f"{_trim(s / 86400)} days ago"


def reading(metric: str, model: Mapping[str, Any], default: Mapping[str, Any]) -> str:
    """One plain sentence for a row: which is closer (typical errors), and how the model's high
    estimate holds."""
    a, b = float(model["median"]), float(default["median"])
    if a <= 0 and b <= 0:
        closer = "Model and default are both exact"
    elif a <= 0 or b / a >= 1.15:
        closer = "Model is much closer than the default" if a <= 0 else f"Model is {_trim(b / a)}x closer than the default"
    elif b <= 0 or a / b >= 1.15:
        closer = "Default is much closer than the model" if b <= 0 else f"Default is {_trim(a / b)}x closer than the model"
    else:
        closer = "Model and default are about equally close"
    holds = {"good": "the model's high estimate holds about as often as intended",
             "fair": "the model's high estimate is exceeded a little too often",
             "poor": "the model's high estimate is exceeded too often",
             "over": "the model's high estimate is higher than needed",
             "none": "no runs"}[verdict(model.get("cov"))]
    return f"{closer}; {holds}."


def _cell(metric: str, c: Mapping[str, Any]) -> dict[str, Any]:
    v = verdict(c.get("cov"))
    return {"error": fmt_error(metric, float(c["median"])), "share": c.get("cov"), "pct": pct(c.get("cov")),
            "verdict": v, "word": VERDICT_WORDS[v]}


def table(group: Mapping[str, Any]) -> list[dict[str, Any]]:
    """The rows of one window's group (`outcomes.summarize`): per metric its label, the model's and
    the default's typical error and share with its verdict, and the plain reading."""
    return [{"key": k, "label": label, "model": _cell(k, group["model"][k]), "default": _cell(k, group["default"][k]),
             "reading": reading(k, group["model"][k], group["default"][k])} for k, label in ROWS]


def state(info: Mapping[str, Any] | None) -> str:
    """`active` while the model decides, `not-ready` while it is set to but has no usable weights,
    `shadowing` while it only predicts beside the default (valid weights, `predictor` default; its
    predictions go to the outcome log), `off` otherwise."""
    info = info or {}
    if info.get("predictor") == "model":
        return "active"
    if info.get("setting") == "model":
        return "not-ready"
    return "shadowing" if "steps" in info else "off"


def _excluded_text(exclude: Mapping[str, float | None], tz: str | None) -> str:
    return ", ".join(f"{m} entirely" if t is None else f"{m} before {fmt_when(t, tz)}" for m, t in sorted(exclude.items()))


def training(st: Mapping[str, Any] | None, now: float, tz: str | None) -> dict[str, Any] | None:
    """The training block from the trainer's status file: plain lines, runs per machine, the loss
    by hour (for a trend line); None without a status file."""
    if not st:
        return None
    runs = int(st.get("runs") or 0)
    last = st.get("last_step_at")
    learning = last is not None and now - float(last) <= LEARNING_S
    first = st.get("first_start")
    to = "now" if learning else fmt_when(st.get("last_start") or last, tz)
    window = f"from {fmt_when(first, tz)} to {to}" if first is not None else f"up to {to}"
    line = f"Trained on {runs:,} runs {window}"
    if st.get("exclude"):
        line += f"; {_excluded_text(st['exclude'], tz)} left out"
    lines = [line + "."]
    if last is not None:
        lines.append(f"Updated {fmt_ago(now - float(last))}" + (", learning continuously." if learning
                                                                   else "; no new runs learned since."))
    if st.get("half_life_h") is not None:
        lines.append(f"Recent runs count more: a run's weight halves every {_trim(float(st['half_life_h']))} h.")
    hours = {float(b[0]): (float(b[1]) / float(b[2]) if b[2] else None) for b in st.get("loss_hourly") or []}
    last_hour = int(now // 3600)
    loss = [hours.get(float((last_hour - 23 + i) * 3600)) for i in range(24)]
    by_machine = {str(k): int(v) for k, v in sorted((st.get("by_machine") or {}).items())}
    unrecorded = runs - sum(by_machine.values())
    if unrecorded > 0:  # online runs a recovered status counts without their machines
        by_machine["machine not recorded"] = unrecorded
    return {"lines": lines, "by_machine": by_machine, "excluded": dict(st.get("excluded") or {}),
            "loss": [None if v is None else round(v, 5) for v in loss], "learning": learning}


def panel(info: Mapping[str, Any] | None, summary: Mapping[str, Any] | None, hourly: Sequence[Mapping[str, Any]],
          status: Mapping[str, Any] | None, live_since: float | None, now: float, tz: str | None) -> dict[str, Any]:
    """The Model panel as plain data (see the module docstring)."""
    info = info or {}
    summary = summary or {}
    st = state(info)
    badge, sentence = STATES[st]
    if st == "active" and info.get("memory_predictor") == "history":
        sentence = ACTIVE_HISTORY_MEMORY
    elif st == "not-ready" and "steps" in info and info.get("reason"):
        sentence = f"The model is set to decide, but the default estimator decides ({info['reason']})."
    born = (status or {}).get("born")
    since = live_since if live_since is not None else born
    windows: dict[str, Any] = {}
    for w in ("hour", "day"):
        groups = summary.get(w) or {}
        if groups.get("all"):
            windows[w] = {"name": WINDOW_NAMES[w], "n": groups["all"]["n"],
                          "groups": [{"key": g, "name": "All machines" if g == "all" else g, "n": r["n"], "rows": table(r)}
                                     for g, r in groups.items()]}
    trend = {"t": [h["t"] for h in hourly], "n": [h["n"] for h in hourly],
             "rows": [{"key": k, "label": label,
                       "model": [None if h["model"] is None else h["model"][i] for h in hourly],
                       "default": [None if h["default"] is None else h["default"][i] for h in hourly]}
                      for i, (k, label) in enumerate(ROWS)]}
    chip = None
    win = next((w for w in ("hour", "day") if w in windows), None)
    if win is not None:
        rows = windows[win]["groups"][0]["rows"]
        shares = " · ".join(f"{name} {r['model']['pct']}" for name, r in zip(("peak", "CPU", "time"), rows))
        tag = "" if win == "hour" else " (day)"
        word = st.replace("-", " ")
        # The page's chip shows the state by its dot and names it in the hover title; the terminal has no dot,
        # so its line (`top_line`, `queue predictor`) keeps the word.
        chip = {"text": f"Model · {shares}{tag}", "terminal": f"Model · {word} · {shares}{tag}",
                "compact": "Model " + " · ".join(r["model"]["pct"].rstrip("%") for r in rows) + "%" + tag,
                "title": f"{word.capitalize()}: {sentence} Share of runs within the model's high estimate (target {pct(TARGET)}), "
                         f"{WINDOW_NAMES[win].lower()}: peak memory, CPU, remaining time. Click for the Model card.",
                "verdicts": [r["model"]["verdict"] for r in rows]}
    details = [["predictor setting", str(info.get("setting", "–"))], ["in force", str(info.get("predictor", "–"))]]
    if info.get("memory_predictor"):
        details.append(["memory predictor", str(info["memory_predictor"])])
    details.append(["machines", "one model per machine" if info.get("per_machine") else "one model for all machines"])
    if "steps" in info:
        details += [["weights steps", f"{int(info['steps']):,}"],
                    ["weights written", fmt_ago(now - float(info["written_at"]))]]
        if info.get("reason"):
            details.append(["not planning", str(info["reason"])])
    elif info.get("reason"):
        details.append(["weights", str(info["reason"])])
    if born is not None:
        details.append(["weights made", fmt_when(float(born), tz)])
    if status:
        if status.get("loss") is not None:
            details.append(["last training loss", f"{float(status['loss']):.4f}"])
        if status.get("excluded"):
            details.append(["runs left out", ", ".join(f"{m} {n:,}" for m, n in sorted(status["excluded"].items()))])
        if status.get("recovered"):
            details.append(["counts before the status file", f"recovered from the {status['recovered']}; "
                            "machines of online runs before then not recorded"
                            if status["recovered"] == "trainer log" else str(status["recovered"])])
    return {"state": st, "badge": badge, "sentence": sentence, "since": since,
            "since_text": f"Live since {fmt_when(since, tz)}" if since is not None else None,
            "target": TARGET, "windows": windows, "trend": trend, "training": training(status, now, tz), "chip": chip,
            "details": details}


def text_lines(p: Mapping[str, Any], *, window: str = "hour", machines: bool = False) -> list[str]:
    """The panel as text for a terminal (`queue predictor`): the state, one window's table (all
    machines, each machine with `machines`), the training lines."""
    out = [f"Model: {p['badge']}. {p['sentence']}" + (f" {p['since_text']}." if p.get("since_text") else "")]
    w = p["windows"].get(window) or next(iter(p["windows"].values()), None)
    if w is None:
        out.append("  Accuracy: no runs scored in the last day.")
    else:
        out.append(f"  {w['name']}, {w['n']:,} runs scored. High estimate holds: share of runs whose real value "
                   f"stayed at or below it (target {pct(p['target'])}).")
        for g in w["groups"] if machines else w["groups"][:1]:
            out.append(f"  {g['name']} ({g['n']:,} runs):")
            out.append(f"    {'':<15} {'Typical error':<25} High estimate holds")
            out.append(f"    {'':<15} {'model':<12} {'default':<12} {'model':<19} default")
            for r in g["rows"]:
                m, d = r["model"], r["default"]
                out.append(f"    {r['label']:<15} {m['error']:<12} {d['error']:<12} "
                           f"{m['pct'] + ' ' + m['word']:<19} {d['pct'] + ' ' + d['word']:<19}".rstrip())
            for r in g["rows"]:
                out.append(f"    {r['label']}: {r['reading']}")
    t = p.get("training")
    if t:
        out.append("  Training: " + " ".join(t["lines"]))
        if t["by_machine"]:
            out.append("    Runs per machine: " + ", ".join(f"{m} {n:,}" for m, n in t["by_machine"].items()))
    return out


def top_line(p: Mapping[str, Any]) -> str | None:
    """One line for `dasteam top`: the chip's terminal text (with the state word) and the runs scored; None without scores."""
    chip = p.get("chip")
    if not chip:
        return None
    w = p["windows"].get("hour") or p["windows"].get("day")
    return f"  {chip['terminal']} within the high estimate (target {pct(p['target'])}) · {w['n']:,} runs scored"
