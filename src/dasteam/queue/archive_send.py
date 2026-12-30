# Copyright (c) 2026 Aptos Foundation
# SPDX-License-Identifier: Apache-2.0

"""Forced command of the workers' ssh key (dasteam archive transfer between build servers).

The key in authorized_keys is `restrict,command="dasteam-archive-send"`: it opens no shell and no
forwarding; the only thing it may run is the one command a fetching worker sends,

    env PYTHONPATH=<abs path> <abs python> -m dasteam.queue.archive send|serve --dir <abs dir> --key <hex>

(dasteam.queue.archive.source_command). Anything else is refused. The command is executed
without a shell, from the parsed arguments.
"""
import os
import re
import shlex
import sys


def refuse(why: str) -> "None":
    print(f"dasteam-archive-send: refused: {why}", file=sys.stderr)
    sys.exit(126)


def main() -> None:
    raw = os.environ.get("SSH_ORIGINAL_COMMAND", "")
    if not raw:
        refuse("no command (this key opens no shell)")
    try:
        argv = shlex.split(raw)
    except ValueError:
        refuse("unparsable command")
    if len(argv) != 10:
        refuse("not the archive send command")
    env, pythonpath, python, dash_m, module, action, dash_dir, adir, dash_key, key = argv
    if ((env, dash_m, module, dash_dir, dash_key) != ("env", "-m", "dasteam.queue.archive", "--dir", "--key")
            or action not in ("send", "serve")):
        refuse("not the archive send command")
    if not re.fullmatch(r"PYTHONPATH=/[A-Za-z0-9_./+-]+", pythonpath) or ".." in pythonpath.split("/"):
        refuse("PYTHONPATH is not an absolute path")
    if not re.fullmatch(r"/[A-Za-z0-9_./+-]*python3?(\.[0-9]+)?", python):
        refuse("the interpreter is not an absolute python path")
    if not re.fullmatch(r"/[A-Za-z0-9_./+-]+", adir) or ".." in adir.split("/"):
        refuse("--dir is not an absolute path")
    if not re.fullmatch(r"[0-9a-f]{16,64}", key):
        refuse("--key is not a hex key")
    os.execv("/usr/bin/env", [env, pythonpath, python, "-m", module, action, dash_dir, adir, dash_key, key])


if __name__ == "__main__":
    main()
