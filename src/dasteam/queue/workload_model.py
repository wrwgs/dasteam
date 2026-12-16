"""Versioned predictor features for admitted workload metadata."""
from __future__ import annotations

import json
import math
from typing import Any, Iterator, Mapping, Sequence


VERSION = 1
NAMESPACE = "workload-v1"


def identity(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Use only admitted logical inputs. The model encodes input size separately."""
    workload = spec["workload"]
    tokens = [spec["key_workload"]]
    tokens.extend(_token("item", item) for item in workload["items"])
    tokens.extend(_token("category", [key, value])
                  for key, value in sorted(workload.get("categories", {}).items()))
    for key, value in sorted(workload.get("quantities", {}).items()):
        tokens.append(_token("quantity-present", key))
        tokens.append(_token("quantity-value", [key, math.log1p(value)]))
    return {"version": VERSION, "tokens": tokens,
            "key_exact": f"profile:{spec['profile']}|{spec['key_workload']}"}


def _token(kind: str, value: Any) -> str:
    return kind + ":" + json.dumps(value, ensure_ascii=True, separators=(",", ":"))


def token_terms(tokens: Sequence[str]) -> Iterator[tuple[str, float]]:
    """A named quantity scales its embedding by log1p(value)."""
    for token in tokens:
        if token.startswith("quantity-value:"):
            key, value = json.loads(token.removeprefix("quantity-value:"))
            yield _token("quantity-value", key), value
        else:
            yield token, 1.0
