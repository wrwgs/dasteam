# Scratch report

`dasteam scratch` is the command (`report`, `plan`, `apply`, `gc`); `msg scratch` and
`dasteam tree gc` run the same code for one more release and name it.

`dasteam scratch report [--owner X] [--json] [--fresh [TREE,...]]` lists the scratch trees under
`[scratch] root` ([team.md](#scratch-trees)), one row per tree: owner, kind, sizes, age,
git state and a verdict. It removes, moves and renames nothing; git runs with
`--no-optional-locks`.

The report reads a snapshot (`$DASTEAM_HOME/scratch-snapshot.json`). `--fresh` walks every tree
first, `--fresh A,B` only those (the others keep their facts); without a snapshot the report asks
for `--fresh`. One walk runs at a time per home: a second exits 75 (run again). The verdicts are
decided at report time, with the owners' states and the in-use set as they are then; sizes and
git state are as of the walk. A walk runs on `--fresh` only.

## Scratch trees

With `[scratch] root = "~/work/scratch"` in `config.toml`, each directory there is a scratch tree owned by the agent it is named after: the name equals the owner's or starts with it followed by `-` or `.` (`Hector-parser`, a sub-agent's `Hector.fix-tests`). A tree that a queued or running job's manifest names is in use.

dasteam never deletes a tree; it makes ending without deciding impossible to miss. A sub-agent that finishes with trees left is held once by the SubagentStop hook and asked to remove them or name the kept ones in its report. `msg retire`, `msg leave --done` and a `[DONE]` status refuse while the agent owns trees not named in `--keep A,B` (or `--keep-all`). Trees whose owner ended 30 minutes ago are reported as `scratch_orphans` to whoever answers for them (a finished sub-agent's parent, a retired member's managers).

`dasteam scratch report` lists every tree with its sizes (what removing it alone frees, hardlink- and reflink-aware), its git state and a verdict (`in-use`, `unlanded-work`, `unknown`, `landed`, `build-output-only`); see [scratch.md](scratch.md).

## Classes

Inside a tree every entry is sorted by rule, never by a tree's or owner's name:

- **checkout**: a directory at depth ≤ 3 with `.git` (a file: `worktree`; a directory: `clone`),
  or one holding the marker of a configured identifier (below);
- **build output**: a directory holding a `CACHEDIR.TAG` with the standard signature (Cargo writes
  one into every target directory); or a directory named by `[[scratch.build]]` beside one of its
  sibling manifests: by default `.lake` beside `lakefile.toml`/`lakefile.lean`, `target` beside
  `Cargo.toml`, `node_modules` beside `package.json`, `__pycache__` anywhere. A `.lake` without a
  lakefile or a `target` without either marker is not build output;
- **metadata**: what an identifier names as its own;
- **sources**: the rest of a checkout (its `.git` included);
- **other**: everything else (logs, results, patches, notes, evidence).

A tree's kind: the kind of the checkout at its top, else `container` (checkouts inside), else
`plain`.

## Sizes

One `lstat` pass per tree, no `du`. `apparent` counts each link's allocated blocks. `frees>=` is
what removing the tree alone returns, a lower bound:

1. an inode counts only when all its links are inside the tree; otherwise (a build cache's link,
   another tree's) it survives the removal and its bytes are `linked elsewhere`;
2. of a counted inode's extents (FIEMAP, unprivileged, once per inode) only those not marked
   shared count; shared extents (`shared`, reflinked copies) are freed with their last referrer,
   which only btrfs `LOGICAL_INO` (`CAP_SYS_ADMIN`) can count: the report says so. A file without
   an extent map (a filesystem without FIEMAP) counts by the inode rule alone (`unmapped`).

Sums over trees are lower bounds of removing them together. `age` is the time since the newest
mtime of an age-counted non-build file. Build churn, files with more than one hard link, and files
under `.git/objects/pack` do not make a tree young: their timestamps can change when a sibling tree
or a shared Git object store is refreshed.

## Git state and landed

Per checkout: tracked changes, untracked files, ignored entries that are not build output by the
rule above, commits on `HEAD` (worktree) or on any local branch (clone) not reachable from a
remote-tracking ref, a stash (clone only), and the linked worktrees a clone hosts in other trees.
`HEAD` is **landed** when it is an ancestor of a remote's default branch
(`refs/remotes/<r>/HEAD`, so no branch name is built in); or it is the head of a merged pull
request of a GitHub remote (squash merges; one `gh pr list --state merged --limit 1000` per
repository per walk); or, for a clean checkout, its tree is the tree of a commit on the default
branch.

## Identifiers

dasteam knows no checkout tool. A checkout without `.git` (a copy) is recognised by a marker:

```toml
[[scratch.identifier]]
marker = ".seed/seed.json"
kind = "pair"
command = "/path/to/seed-tree identify --json {dir}"
```

`{dir}` is the directory holding the marker. The command answers JSON on stdout: a list of
sides, or `{"sides": [...], "metadata": [...]}`; each side `{"path", "commit", "exact", "landed",
"metadata"}`, paths relative to `{dir}` or absolute and inside it. A side is landed when it is
`exact` and `landed`; a side that is also a git checkout is decided by its git state. A failing
command or a malformed answer makes the directory `unlanded-work` with the reason. Without a
configured identifier such a directory is plain files (`unknown`).

## Verdicts

First match wins:

1. `in-use`: a queued or running job's manifest names a path in the tree, or a process of this
   host has its cwd or an open file under it;
2. `unlanded-work`: some checkout has any of the git findings above, a `HEAD` that is not landed,
   hosts worktrees of other trees, or an identified side that is not exactly a landed commit;
3. `unknown`: every checkout is landed and clean, but the tree holds other files (their count,
   bytes and largest paths are shown); only the owner decides;
4. `landed`: at least one checkout, all landed and clean, nothing else but build output and
   metadata;
5. `build-output-only`: no checkout, nothing but build output (and empty directories).

The owner state is a column: `active`, `ended` (retired, or a finished sub-agent), `left` (gone
to come back), `none` (named after no agent). The answerer is who answers for the tree: the owner
while active, else its parent while active, else `[scratch] answerer` (for trees whose owner
chain has ended). The report only shows it.

## Tier-1 plan and apply

`dasteam scratch plan --tier 1 [--owner X] [--min-age 24h] [--out plan.json] --as NAME` is the dry run.
It reads the snapshot's per-build-directory facts and writes a plan; it does not walk the trees
again or remove anything. Each planned item names its tree and directory, the matching build rule,
device and inode, apparent bytes, the exclusive-extent `frees >=` estimate, and the plan time. The
minimum age applies to the newest mtime **or ctime** anywhere in that directory (24 hours by
default). Here ctime is inode-change time, not creation time: it catches metadata and replacement
changes which an old or backdated mtime misses. Trees in use, younger directories, and directories
the caller may not clean are listed as excluded with their reasons. A snapshot without
per-directory facts needs `dasteam scratch report --fresh` first.

The walk also records every symlink and every `objects/info/alternates` entry with its resolved
target. Planning reuses those records across all snapshotted trees (including a partial refresh's
retained trees), with no extra walk. A resolved target in a planned build directory excludes it and
names the dependent; this includes a reference elsewhere in the same tree, but not one inside the
build directory itself. The plan reports the number of walked entries represented by the snapshot.
Because a new external reference changes that tree's metadata, not the build directory's mtime or
ctime, the age check is not a substitute for this dependency check.

The owner may plan and apply its own trees. For an ended owner, the answerer shown by the report
(the active parent, else `[scratch] answerer`) may do so; with no answerer configured, removal is
refused with a message naming that key. Other members' trees, including trees of other teams, are
listed but never planned. Apply requires the same explicit `--as NAME` that wrote the plan.

`dasteam scratch apply plan.json --as NAME` runs in the CLI process at idle CPU and I/O priority, one
directory at a time, and prints progress. Immediately before each removal it checks live that the
path is still inside its planned tree and is not a symlink, has the planned device and inode, still
matches a build rule, is old enough, is not in a tree used by a job or process, and has no open file
below it. One fresh, bounded `lstat`/`readlink` walk of the scratch root then rejects any symlink or
Git alternates dependent into that build directory, including one outside the directory in the same
tree; the skip names it and each result records the walked entry count. The walk covers
build directories too (one build may depend on another), ignores only references inside their own
build directory, and never follows a symlink object. Authorization and ownership are checked again
too. A failed check skips that item with a reason; there is no `--force`. An already absent item is
an idempotent skip.

Removal uses `O_NOFOLLOW` directory file descriptors, unlinks rather than follows symlinks, and
refuses to enter a directory on another device. Sources and non-build files stay. Every item is
appended as one JSON line to `$DASTEAM_HOME/logs/scratch-clean.jsonl`, with removed/skipped status,
reason and the plan's `frees >=` bytes for a completed removal. A skip reports zero bytes; a removal
interrupted by an I/O error is not presented as complete.

## Tier-2 plan and apply

`dasteam scratch plan --tier 2 [--owner X] [--min-age 24h] [--out plan.json] --as NAME` plans whole
trees whose verdict is `landed` or `build-output-only`. A clean tree with commits preserved on a
remote also qualifies even when its head is not on the default branch. A clean checkout whose
commits are preserved nowhere can qualify only with `[scratch] archive` configured outside the
scratch root: the plan then requires a verified Git bundle. Dirty or untracked entries, non-build
ignored files, stashes, other files, unknown commit state, in-use trees, foreign worktrees, and every
foreign dependent stay excluded. The same owner/answerer rule as tier 1 applies at plan and apply.

The plan records the tree's device/inode, each checkout's complete git state, preservation rule,
required archives, apparent bytes and `frees >=`. Age uses the report's shared semantics: hardlinks
and Git pack files are excluded at plan and during the live scan. The dependency records cover
symlinks, Git alternates, linked-worktree `.git` files and administrative `gitdir` files, and local
remote URLs in Git config (including the bundle from which another checkout was cloned). A reference
from another tree into any part of the planned tree blocks it; git's own `worktree list` also keeps a
repository hosting foreign worktrees unremovable.

Each checkout's facts carry the version of the code that recorded them (`CHECKOUT_FACTS_VERSION`).
The plan accepts only facts at the running code's version: a snapshot written by older code (for
instance one without `branch_tips`) excludes the tree with "checkout facts predate the running code",
and the next walk records those facts afresh instead of reusing them. A change to what a checkout
records bumps the version.

`dasteam scratch apply plan.json --as NAME` re-walks each candidate and refuses changed checkout heads or
other git state, a changed verdict, age or preservation rule, a replaced tree, an open file, in-use
state, or a new dependent. It compares the planned and the live checkouts on the facts preservation
rests on (`PRESERVATION_FACTS`: head, branch and branch tips, tracked, untracked and non-build ignored
entries, stash, unpushed commits, landed, merged pull request, foreign worktrees, kind, an
identifier's answer and sides, the facts' version), the same facts the eligibility rule may read and
no others; the walk's reuse key is not one of them, so a fetch in a shared repository between plan
and apply, which moves that key, does not skip the tree. Linked worktrees are removed only with `git worktree remove`, followed by
`git worktree prune`; the registered path is never recursively deleted as though it were a plain
directory. Branches are never deleted: a worktree's branch lives in its common git directory, often the
owner's own repository outside the scratch root, where it is tracked and where it keeps the commits,
so apply removes the worktree, prunes its entry and leaves the branch ref.

Preservation is decided per commit tip, never from HEAD alone, and by the same rule whatever the
tree's verdict. Every tip of a checkout (HEAD of a worktree, **every local branch** of a clone)
other than a HEAD that is landed or a merged pull request's head must be an ancestor of a remote
default branch, or be confirmed on a server. A clone whose HEAD is landed but which holds one
unpushed side branch is therefore not preserved: it needs a bundle of all its branches, or it stays
excluded. The verdict `landed` does not settle this, because its `unpushed == 0` reads the local
tracking refs: a landed clone whose side branch was deleted or force-pushed on the server since the
last fetch is checked like any other. A stash in a
clone excludes it (a bundle cannot hold it). The remote-tracking refs are not trusted for the
confirmation, because they go stale: at plan and again at apply, `git ls-remote` asks the server
whether it still has a branch at exactly the commit of a tracking ref that contains the tip. If the
server's branch is gone or has moved, or the server cannot be reached within `REMOTE_TIMEOUT_S` (no
prompts, no terminal), the commit is treated as preserved nowhere and needs a verified bundle.

For an unpreserved checkout, apply creates a self-contained bundle of all local branches of a clone (or the
worktree's head), clones it independently, runs `git bundle verify`, checks every expected ref and
restored object, and records the bundle hash and successful restore in `restore.json`. A corrupt or
mismatched existing bundle blocks removal. Reapplying the same plan can reuse a valid archive; an
already absent tree is an idempotent skip. Remaining directories, including clones and
build-output-only trees, use tier 1's dirfd/`O_NOFOLLOW`, one-device removal. Each result and its
verified archives are appended to the same JSONL log. **No removal starts before every required
bundle has passed its restore control.**

## Lake cache plan (read-only)

`dasteam scratch plan --cache DIR [--min-age 24h] [--limit 1000] [--out plan.json] --as NAME` writes a
per-host, reviewable census of one Lake cache. It changes neither the cache nor the existing
`cache_prune` callers, and there is **no cache apply command**: `dasteam scratch apply` accepts only the
tier-1 and tier-2 plan kinds above. The existing pruner is described in [workers.md](workers.md#the-checkouts-directory).

The planner opens every path component with `O_NOFOLLOW`, opens `artifacts/` relative to the cache
directory, requires both to be on one device, and scans only that directory's direct entries. A
regular file needs Lake's `16 lowercase hex digits plus optional extension` name, link count 1, and
both mtime and ctime at least the minimum age old. Atime is never read as use: it says nothing
reliable about disuse, and even mtime and ctime are only a conservative churn grace period. Nested
entries, `outputs/` mappings, directories, symlinks, linked files, young files, and files beyond the
plan limit are not candidates. Every one is listed in `excluded` with its reason; the limit selects
oldest `max(mtime, ctime)` first rather than silently widening into an unlimited plan.

Each planned record has its name, device, inode, link count, mtime, ctime, apparent bytes and
`st_blocks * 512` allocated bytes. Totals distinguish all eligible entries from those selected by
the limit, including zero-eligible runs. They are exact accounting totals for that scan, not a
promise of physical reclamation (shared extents need separate attribution), not a live-build
quiescence claim, and not an apply authorization. Repeating a dry run is idempotent.

## Cost

The walk is one `lstat` per entry and one FIEMAP per inode with blocks, so it is linear in the
entries of the trees walked. It reads no source contents; dependency records do read Git alternates,
linked-worktree metadata, and local remote URLs in Git config. Dependency records are part of that
same pass; planning and partial snapshot reuse add no walk.
A cache plan adds one `lstat` per direct entry of its single `artifacts/` directory and walks no other files.
A tier-2 plan or apply runs one `git ls-remote` per remote branch a remote-preserved checkout rests on,
and none for a checkout whose tips are all a landed HEAD or ancestors of a remote default branch.
Each apply adds one whole-root dependency walk for all of its candidates, linear in entries under
the root: it dominates an apply's time, whatever the number of candidates (over two minutes for one
tree on a root of 10.9M entries). Tier 2 also re-walks each candidate and clones every required bundle into a temporary
restore directory; those checks are linear in the candidate and preserved Git objects. Git runs `status` (which does not descend into ignored directories) and a few ref queries
per checkout; the git state and an
identifier's answer are reused from the previous snapshot while their keys are unchanged
(`HEAD`, the index's mtime, a digest of the repository's remote-tracking refs, and the newest
ctime of the checkout's non-build entries; for an identifier its marker's mtime and that ctime)
and they were recorded at the running code's facts version, so a repeated walk runs git and identifiers only for changed checkouts. Merged pull request
heads cost one `gh` call per GitHub repository per walk. The report itself reads the snapshot,
the job list and this host's `/proc`: no walk. Run whole-root walks at idle priority (`nice -n
19 ionice -c3`, or as a queue job).

## Not shown

- Exact freed bytes of shared extents, and the bytes a set of trees frees together (both need the
  referrers of shared extents);
- processes of other hosts (each host's process record in the store is not built yet): the
  in-use column covers job manifests and this host's processes;
- dependents outside the scratch root, including Git object directories reached only through a
  redirected `.git` file outside it. Git operations cover worktrees registered with the checkout,
  but cannot discover every external consumer of a repository or bundle. The live walk is a
  point-in-time guard, not a lock against a dependent created after its directory was visited, and
  worktree operations and the final unlink are not one atomic transaction;
- tier 3 (the answerer's disposition of remaining files) is a later increment.
