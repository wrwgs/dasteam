# A workspace in Docker

One script creates a [single-machine workspace](workspace.md) that runs entirely inside a Docker
container: the agent CLIs, the daemons, the queue's jobs, your repositories and dasteam's state. On
macOS the container runs in Docker's Linux virtual machine. Each workspace is a container of its
own, so one computer can have several, each with its own managed team.

## Contents

- [Create it](#create-it)
- [Log in and start the team](#log-in-and-start-the-team)
- [Work with it](#work-with-it)
- [What is isolated](#what-is-isolated)
- [Update the CLIs or dasteam](#update-the-clis-or-dasteam)
- [Remove it](#remove-it)

## Create it

You need Docker Engine 28 or later on a cgroup v2 host, and `git` and Python 3.11 or later on your
computer. Run [`scripts/create-docker-workspace`](../scripts/create-docker-workspace) from a dasteam
checkout with a name and your repositories:

```bash
git clone https://github.com/aptos-labs/dasteam.git
dasteam/scripts/create-docker-workspace my-team OWNER/app OWNER/library --memory 24g
```

| Argument | Meaning |
|---|---|
| `NAME` | The container's name, in lowercase letters, digits and hyphens |
| `REPO...` | The repositories, given as for [`create-workspace`](workspace.md#create-it) |
| `--env NAME=VALUE` | A variable your repositories need; `{root}` in the value is `/work` |
| `--port PORT` | The dashboard's port on your computer, 8765 by default. Give each workspace its own |
| `--memory`, `--cpus` | The container's limits, such as `24g` and `8`. By default it may use all that Docker has |

The script builds the image from [`docker/`](../docker/Dockerfile), clones the repositories on your
computer with your own Git credentials, copies the clones in, and starts the daemons. No Git
credential is copied into the container, except one written into a repository's URL.

## Log in and start the team

Open a shell in the workspace:

```bash
docker exec -it -u node my-team bash -l
```

It starts in `/work` with the workspace's environment loaded. Log in to GitHub and to each CLI you
use. The logins are kept in the container's home volume:

```bash
gh auth login
claude
codex
agy
```

Install your repositories' toolchains there too: `sudo` needs no password. What you install under
`/work` or `/home/node` is kept. Packages installed with `sudo apt-get` last until the container is
created again, so add those you always need to `docker/Dockerfile`. If a toolchain adds a directory to
the search path, add it at the end of `/work/env.sh` and run `dasteam restart`.

Then create the team:

```bash
msg topic create my-team --desc "What the team works on"
dasteam managed create --team my-team
dasteam managed add Hermes --cli claude --role manager --cwd /work
dasteam managed attach Hermes
```

Detach with `Ctrl-b d`. [workspace.md](workspace.md#start-the-daemons-and-the-team) describes adding
more members, and [Other CLIs](workspace.md#other-clis) the approval Codex needs.

## Work with it

- **Dashboard:** `http://localhost:8765/`, or the port you chose, including the members' terminals. Only
  your own computer can reach it.
- **Stop and start:** `docker stop my-team` stops the daemons first and ends the agents' sessions.
  `docker start my-team` starts the daemons again and resumes a managed team's agents.
- **Status:** `docker logs my-team` shows the start; `dasteam status` in a shell shows the daemons.
- **Files:** the workspace is the volume `my-team-work`, not a directory on your computer. Use an
  editor that attaches to containers, or push and pull through GitHub.

## What is isolated

- Agents and queue jobs see only the container's files, not your computer's. They have root in the
  container through `sudo`.
- They have network access, and they can use every login you make in the container, GitHub's included.
- Claude Code's own sandbox is not turned on, because the container takes its place. The CLIs still
  ask for permissions as you configure them.
- With writable cgroups, the kernel enforces each job's memory limit
  ([scheduling.md](scheduling.md#containment)). `queue workers` shows `cgroup` when it does, and
  `posix` when the queue falls back to process groups.
- A container shares its kernel with Docker's host. It is a weaker boundary than a virtual machine of
  its own.

## Update the CLIs or dasteam

For dasteam, pull in `/work/dasteam`, then run `dasteam restart`.

The CLIs are part of the image. To update them, build it without the cache, then create the
container again on the same volumes. Give the last command the port and limits you chose at first:

```bash
docker build --no-cache --tag dasteam-workspace dasteam/docker
docker stop my-team
docker rm my-team
docker run --detach --init --name my-team --hostname my-team \
  --security-opt writable-cgroups=true --cgroupns private --stop-timeout 30 \
  --publish 127.0.0.1:8765:8765 \
  --volume my-team-work:/work --volume my-team-home:/home/node \
  dasteam-workspace
```

## Remove it

Push any work you want to keep. Then remove the container and its two volumes, which hold the
clones, dasteam's state and the CLIs' logins:

```bash
docker stop my-team
docker rm my-team
docker volume rm my-team-work my-team-home
```
