# Local mirrors for shards on remote workers (`dasteam mirror`)

A remote worker reads the workspace over a network filesystem, where every file open costs a
round trip. A shard whose tool opens thousands of build outputs found through a search path
(module or library directories in a path-list variable) pays that per process. `dasteam mirror`
replaces each network directory in such a variable by a local, read-only mirror on the worker's
own disk, then execs the tool:

```bash
dasteam mirror --env SEARCH_PATH [--env OTHER_PATH] -- <tool> <args...>
```

- Put it directly in front of the tool, after anything that sets the variable, e.g. in a
  project's test script: `<env-setter> dasteam mirror --env SEARCH_PATH -- <tool> "$file"`.
- The same script works everywhere: where `$DASTEAM_MIRROR_ROOT` is unset or empty (hosts with a
  local workspace) it changes nothing; entries on local filesystems are never replaced.
- Exit status, output and signals are the tool's own. If mirroring fails, the tool runs with the
  original value and one `dasteam mirror:` line goes to stderr: a shard never fails because of it.
- In a shard, a directory is checked against the workspace once per job and host (the first shard
  to need it, under a lock); the other shards of the job use that snapshot without touching the
  network filesystem. So a job must not change a mirrored directory after its first shard on a
  worker used it: build in an earlier job, or in shards the users depend on (`after`).
- Outside the queue every call checks the directory again (opens each file, copies none that are
  unchanged).
- A new directory whose files are hard links of files already mirrored on the worker copies none
  of them either.
- A file counts as unchanged while its inode, size and mtime are: the producer must change a file
  by replacing it (rename) or by writing it (new mtime), never by rewriting it in place at the
  same size and restoring its mtime (the same assumption as rsync and make).

Operator side: set `DASTEAM_MIRROR_ROOT` to a directory on the worker's local disk in the
environment of `queue worker`. Unused mirrors are removed after 24 hours, opportunistically;
`dasteam mirror --gc [--max-idle-hours H]` collects now.
