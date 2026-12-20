"""The model's vocabulary: the tokens and the key the learned model knows a shard by.

One vocabulary for every shard (`shard_tokens`): a shard that carries an admitted workload tag
(`key_workload` and its `workload`, as its spec, its `start` event and its series line carry
them) is known by its workload tokens (`model_tokens`: the digest, its items, categories and
quantities), any other by `legacy:` and its normalized command tokens. Its key (`model_key`) is
its profile and workload digest when tagged, else its command key; its profile vector's name
comes from that key (`key_profile`). The dispatcher's rolls, the run records the trainer learns
from and the neighbours of both are derived by these functions, so training and prediction
agree by construction.
"""
from __future__ import annotations

import json
import math
from typing import Any, Iterator, Mapping, Sequence


VERSION = 3
NAMESPACE = "workload-v2-roll"
# The version of this vocabulary, which a run record names (`RunRecord.vocabulary`): a record
# stored before it, in another vocabulary, is not learned from.
VOCABULARY = 1
LEGACY_PREFIX = "legacy:"


def tagged(rec: Mapping[str, Any]) -> bool:
    """Whether a spec, `start` event or series line carries an admitted workload tag."""
    return bool(rec.get("key_workload")) and isinstance(rec.get("workload"), Mapping)


def shard_tokens(rec: Mapping[str, Any], command_tokens: Sequence[str]) -> list[str]:
    """The model tokens of a shard (`rec`: its spec, `start` event or series line; its normalized
    command tokens `command_tokens`): its workload tokens when tagged, else `legacy:` + each
    command token. A tag that does not give tokens is no tag."""
    if tagged(rec):
        try:
            return model_tokens(rec)
        except (KeyError, TypeError, ValueError):
            pass
    return [LEGACY_PREFIX + token for token in command_tokens]


def model_key(rec: Mapping[str, Any]) -> str:
    """The key the model knows a shard by: `<key_family>|<key_workload>` when tagged (its family
    is `profile:<profile>`, as a tag requires a profile), else its command key `key_exact`."""
    if tagged(rec):
        return f"{rec['key_family']}|{rec['key_workload']}"
    return str(rec["key_exact"])


def key_profile(key: str) -> str | None:
    """The declared profile a model key is scoped to (`profile:<name>|...`), or None: the text
    before the key's last `|`. A key carries one only when its shard declared it
    (`normalize_cmd_keys`); a key without one gives no profile vector, never one of its own."""
    if not key.startswith("profile:"):
        return None
    return key[len("profile:"):].rsplit("|", 1)[0] or None


def model_profile(rec: Mapping[str, Any]) -> str | None:
    """The profile the model takes for a shard: its model key's (`key_profile(model_key(rec))`)."""
    return key_profile(model_key(rec))


def model_tokens(spec: Mapping[str, Any]) -> list[str]:
    """Use only admitted logical inputs. The model encodes input size separately."""
    workload = spec["workload"]
    tokens = [spec["key_workload"]]
    tokens.extend(_token("item", item) for item in workload["items"])
    tokens.extend(_token("category", [key, value])
                  for key, value in sorted(workload.get("categories", {}).items()))
    for key, value in sorted(workload.get("quantities", {}).items()):
        tokens.append(_token("quantity-present", key))
        tokens.append(_token("quantity-value", [key, math.log1p(value)]))
    return tokens


def identity(spec: Mapping[str, Any]) -> dict[str, Any]:
    return {"version": VERSION, "tokens": model_tokens(spec),
            "key_exact": f"profile:{spec['profile']}|{spec['key_workload']}"}


def default_spec(spec: Mapping[str, Any]) -> dict[str, Any]:
    """Select canonical history for every model input, including the reservation's input cap.

    Admission and the effective kill cap use the original spec.
    """
    return {**spec, "key_exact": spec["key_workload"], "key_workload": None}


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
