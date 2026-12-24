#!/bin/bash
# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

# Runs as root for the life of the container: cgroups, then the daemons and the managed team as `node`.
# Before create-docker-workspace has filled /work it only waits.
set -u

as_node() { setpriv --reuid=node --regid=node --init-groups env HOME=/home/node USER=node bash -lc "$1"; }

stop() {
  [ -f /work/env.sh ] && as_node 'dasteam down'
  exit 0
}
trap stop TERM INT

if [ -f /work/env.sh ]; then
  # Kernel-enforced memory limits; without writable cgroups the queue uses process groups.
  /work/dasteam/bin/dasteam-cgroup-setup node || true
  as_node 'dasteam up'
  # Nothing to restore until the owner has created a managed team.
  as_node 'dasteam managed list --json | jq -e "length > 0" >/dev/null && dasteam managed restore'
fi

sleep infinity &
wait
