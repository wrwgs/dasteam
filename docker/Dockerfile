# syntax=docker/dockerfile:1
# Copyright (c) 2026 Aptos Foundation
# Copyright (c) 2026 Wolfgang Grieskamp
# SPDX-License-Identifier: Apache-2.0

# The image of `scripts/create-docker-workspace` (docs/docker-workspace.md): the agent CLIs and what
# dasteam needs. The repositories, dasteam and its state live in volumes, not in the image.
# Everything runs as the base image's unprivileged user, `node`.
FROM node:24-trixie-slim

RUN --mount=type=cache,target=/var/lib/apt/lists --mount=type=cache,target=/var/cache/apt \
    apt-get update \
 && apt-get install -y --no-install-recommends \
      bash build-essential ca-certificates curl gh git jq less openssh-client procps python3 python3-venv \
      ripgrep sudo tmux unzip util-linux xz-utils zstd

RUN npm install --global --no-fund --no-audit @anthropic-ai/claude-code @openai/codex \
 && curl -fsSL https://antigravity.google/cli/install.sh | bash -s -- --dir /usr/local/bin

# The container is the boundary: inside it `node` may install what the repositories need.
RUN echo 'node ALL=(ALL) NOPASSWD:ALL' > /etc/sudoers.d/node \
 && install -d -o node -g node /work

COPY entrypoint.sh /usr/local/bin/workspace-entrypoint
COPY profile.sh /etc/profile.d/workspace.sh
RUN chmod 755 /usr/local/bin/workspace-entrypoint

# The CLIs are updated by building the image again.
ENV LANG=C.UTF-8 DISABLE_AUTOUPDATER=1
WORKDIR /work
CMD ["workspace-entrypoint"]
