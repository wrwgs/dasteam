# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

# A login shell of `node` (`docker exec -it -u node <name> bash -l`) is ready for this workspace.
if [ "$(id -un)" = node ] && [ -f /work/env.sh ]; then
  . /work/env.sh
  cd /work || true
fi
