# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The shared working-checkout identity handles nested Git layouts."""
import os
import tempfile
import unittest
from pathlib import Path

from dasteam.queue.checkout import checkout_root


class CheckoutIdentityTests(unittest.TestCase):
    def test_plain_worktree_submodule_and_outside(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(os.path.realpath(tmp))  # identities are real paths; macOS: /var links
            main = base / 'main'
            (main / '.git').mkdir(parents=True)
            plain = main / 'src'
            plain.mkdir()
            nested = main / '.worktrees' / 'dev'
            nested.mkdir(parents=True)
            (nested / '.git').write_text(f'gitdir: {main}/.git/worktrees/dev\n')
            (main / '.git' / 'modules' / 'mod').mkdir(parents=True)
            sub = main / 'vendor' / 'mod'
            sub.mkdir(parents=True)
            (sub / '.git').write_text(f'gitdir: {main}/.git/modules/mod\n')
            impostor = main / 'impostor'
            impostor.mkdir()
            (impostor / '.git').write_text('gitdir: /missing/modules/fake\n')
            malformed = main / 'unknown'
            malformed.mkdir()
            (malformed / '.git').write_text('invalid\n')
            self.assertEqual(checkout_root(plain), str(main))
            self.assertEqual(checkout_root(nested), str(nested))
            self.assertEqual(checkout_root(sub), str(main))
            self.assertEqual(checkout_root(malformed), str(malformed))
            self.assertEqual(checkout_root(impostor), str(impostor))
            self.assertIsNone(checkout_root(base))

    def test_submodule_of_linked_worktree_outside_main(self):
        with tempfile.TemporaryDirectory() as tmp:
            base = Path(os.path.realpath(tmp))  # identities are real paths; macOS: /var links
            main_git = base / 'main' / '.git'
            worktree_git = main_git / 'worktrees' / 'dev'
            worktree_git.mkdir(parents=True)
            (worktree_git / 'commondir').write_text('../..\n')
            sub_git = main_git / 'modules' / 'lib'
            sub_git.mkdir(parents=True)
            worktree = base / 'separate' / 'dev'
            sub = worktree / 'vendor' / 'lib'
            sub.mkdir(parents=True)
            (worktree / '.git').write_text(f'gitdir: {worktree_git}\n')
            (sub / '.git').write_text(f'gitdir: {sub_git}\n')
            self.assertEqual(checkout_root(worktree), str(worktree))
            self.assertEqual(checkout_root(sub), str(worktree))

    def test_linked_worktree_of_submodule_is_distinct(self):
        with tempfile.TemporaryDirectory() as tmp:
            main = Path(os.path.realpath(tmp)) / 'main'
            sub_git = main / '.git' / 'modules' / 'lib'
            worktree_git = sub_git / 'worktrees' / 'other'
            worktree_git.mkdir(parents=True)
            nested = main / 'nested'
            nested.mkdir()
            (nested / '.git').write_text(f'gitdir: {worktree_git}\n')
            self.assertEqual(checkout_root(nested), str(nested))
