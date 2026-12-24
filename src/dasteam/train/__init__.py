# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

"""The optional trainer of the queue's learned shard model (`queue train-serve`).

The only code of dasteam that imports PyTorch (extra `dasteam[train]`); the core never imports
this package. It takes online gradient steps as runs finish and writes the weights file
(`dasteam.queue.model_weights`), of which it is the one writer: one trainer per queue, by a
lock file in the state directory. Importing the package itself does not import PyTorch.
"""
