# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The git checkout of a path, and the mapped-charge key when that cwd has none."""
from __future__ import annotations

import os
from pathlib import Path


def checkout_root(cwd: str | os.PathLike[str] | None,
                  cache: dict[str, str | None] | None = None) -> str | None:
    """Nearest checkout, folding Git submodules into their owner.

    A linked worktree has its own identity even when nested under its main
    checkout. Unknown or malformed gitfiles remain distinct, rather than
    merging unrelated trees. Cache is scoped by the caller (normally one tick).
    """
    if not cwd:
        return None
    key = os.fspath(cwd)
    if cache is not None and key in cache:
        return cache[key]
    path = Path(os.path.realpath(key))
    result = None
    if path.is_dir():
        for candidate in (path, *path.parents):
            marker = candidate / '.git'
            if marker.is_dir():
                result = str(candidate)
                break
            if marker.is_file():
                try:
                    content = marker.read_text(encoding='utf-8').strip()
                    gitdir = content.removeprefix('gitdir:').strip() if content.startswith('gitdir:') else ''
                    target = Path(os.path.realpath(candidate / gitdir)) if gitdir else None
                    is_submodule = False
                    if target is not None and target.is_dir():
                        for owner in candidate.parents:
                            owner_marker = owner / '.git'
                            if owner_marker.is_dir():
                                owner_git = owner_marker.resolve()
                            elif owner_marker.is_file():
                                owner_text = owner_marker.read_text(encoding='utf-8').strip()
                                if not owner_text.startswith('gitdir:'):
                                    continue
                                owner_git = (owner / owner_text[len('gitdir:'):].strip()).resolve()
                            else:
                                continue
                            # A linked worktree's gitdir is under
                            # common/worktrees/<name>, while its submodule
                            # gitdirs are under common/modules. Git records
                            # that common directory relative to the gitdir.
                            common_file = owner_git / 'commondir'
                            if common_file.is_file():
                                common_rel = common_file.read_text(encoding='utf-8').strip()
                                if not common_rel:
                                    continue
                                owner_common = (owner_git / common_rel).resolve()
                            else:
                                owner_common = owner_git
                            try:
                                relative = target.relative_to(owner_common / 'modules')
                            except ValueError:
                                continue
                            # A worktree of a submodule is still its own tree.
                            if 'worktrees' in relative.parts:
                                continue
                            is_submodule = True
                            break
                except (OSError, UnicodeError, ValueError):
                    is_submodule = False
                if not is_submodule:
                    result = str(candidate)
                    break
    if cache is not None:
        cache[key] = result
    return result


def charge_key(cwd: str | os.PathLike[str] | None,
               workspace: str | os.PathLike[str] | None,
               cache: dict[str, str | None] | None = None) -> tuple[str | None, str | None]:
    """The git checkout of `cwd`, and the key `mapped_tree_charge` uses.

    The charge key is that checkout (`checkout_root`) when `cwd` is inside
    one. Otherwise it is the job's workspace: one unit for every shard of
    the job whose cwd is outside a checkout. On a worker, where the job runs
    in its own checkout, the job id prefixes this key later
    (`scheduler.candidate_mapped`); this function does not. There is no second checkout walk. Both are None when `cwd` is
    outside a checkout and the job names no workspace, or that workspace
    is not a directory: no tree charge.

    The workspace path is resolved, so two spellings of one directory
    share a key. The checkout is still `checkout_root(cwd)`, never a walk
    from the workspace.
    """
    checkout = checkout_root(cwd, cache)
    if checkout is not None:
        return checkout, checkout
    if not workspace:
        return None, None
    path = Path(os.path.realpath(os.fspath(workspace)))
    if not path.is_dir():
        return None, None
    return None, str(path)
