# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The model's vocabulary: the tokens and the key the learned model knows a shard by.

One vocabulary for every shard (`shard_tokens`): a shard that carries an admitted workload tag
(`key_workload` and its `workload`, as its spec, its `start` event and its series line carry
them) is known by its workload tokens (`model_tokens`: the digest, its items, categories and
quantities), any other by `legacy:` and its normalized command tokens. Its key (`model_key`) is
its profile and workload digest when tagged, else its command key; its profile vector's name is
its declared profile, read from its family (`model_profile`), never parsed out of a key. The
dispatcher's rolls, the run records the trainer learns from and the neighbours of both are
derived by these functions, so training and prediction agree by construction.
"""
from __future__ import annotations

import json
import math
from typing import Any, Iterator, Mapping, Sequence


# The version of this vocabulary, which a run record names (`RunRecord.vocabulary`): a record
# stored before it, in another vocabulary, is not learned from.
VOCABULARY = 1
LEGACY_PREFIX = "legacy:"
PROFILE_PREFIX = "profile:"  # a declared profile's family: `profile:<name>`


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


def model_profile(rec: Mapping[str, Any]) -> str | None:
    """The declared profile of a shard (`rec`: its spec, `start` event or series line), or None:
    its `key_family` without the `profile:` prefix, which is exactly the family of a shard that
    declared one (`manifest.normalize_cmd_keys`). Read from the family, not parsed out of a key: a
    profile name and a command token may both hold `|`. A shard without one gives no profile
    vector, never one of its own."""
    family = rec.get("key_family")
    if not isinstance(family, str) or not family.startswith(PROFILE_PREFIX):
        return None
    return family[len(PROFILE_PREFIX):] or None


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
