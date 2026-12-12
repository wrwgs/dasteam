# Validation trains

A train tests several members' changes together on one tree. Use trains when
changes arrive faster than each can be validated alone, or when they must be
shown to work in combination. What a train runs is the project's choice and is
described in the project skill; this page is the model and who decides.

## The model

- **One train tree.** The manager keeps one integration tree per line of work.
  A change *boards* by being applied to it as its own commits, in the order it
  was accepted.
- **Depart with what is ready.** A train departs when its tree is green on its
  own controls; it never waits for an item that is not ready. That item takes
  the next train. A train that keeps growing while it waits tests nothing.
- **A departure is one run on one tree.** Its report names the tree, what
  boarded, and the result against the reference the project names (usually the
  last published head): what was gained, and every lost result by name. A row
  from an earlier run of a tree since changed is not part of the report.
- **Results go back to the authors.** Each author gets what concerns their
  change: a loss or a red control goes to the author of the change that
  introduced it. Find that change by bisecting the train tree's commits;
  do not assign from the symptom.
- **New work is written against the train tree**, not against the older
  published head, once the tree differs from it in the files the work touches.
  Work in flight on an older base is transposed by its author.

## Who decides

- **Manager:** organizes the trains (the tree, the order, the operators, the
  board file), and decides boarding for changes that cannot move a result:
  test-only commits and diagnostic detail whose records are identical on a
  matched run, each with a reviewer's clear read.
- **Architect:** decides boarding for everything else (a production change, a
  lifted refusal, a changed class of result), having read the diff, and decides
  what a train's result means for publication. A train's report is evidence,
  not approval.
- **Authors:** resolve semantic conflicts between their change and the tree. An
  operator applies changes mechanically and stops at the first conflict that
  is not mechanical; a reviewer reads the resolution.
- **One owner per finding.** A red control or a bisect result is reported once,
  to whoever assigns work for that line; that person names one owner. Two
  people assigning the same finding produces two fixes or none.

## Holds

- A hold says what it forbids. "Held" normally forbids a departure that counts
  as qualification, and any publication from the tree. It does not forbid
  *measuring* on the tree: a labelled diagnostic run on a held tree is allowed
  and is often the fastest way to size a problem.
- A hold names the finding and its owner, and is lifted by whoever placed it.
- While a large change to a shared file is being transposed onto the tree,
  freeze boardings that touch that file and queue them; lift the freeze when
  the transposition is adopted.

## Keeping it moving

- Run composition and measurement with separate operators when one is the
  bottleneck (see "Queue rules for a train").
- Before assigning new work that will board, look at what is already waiting:
  if the tree is the bottleneck, free capacity goes to open ports and conflicts
  first.
- Give a fix that holds a train a deadline and a named fallback owner. If the
  precise fix does not converge, land the conservative one (the behaviour of
  the reference head) and make the improvement its own later change.

## Queue rules for a train

A train is a set of queue jobs on one tree.

- **Snapshot the tree per departure.** Jobs of one departure run against a
  fixed commit in their own scratch tree, never against a tree someone is still
  composing. The report names that commit.
- **Separate composing from measuring.** One operator applies changes and runs
  each step's own controls; another runs the departure's suites and prepares
  the tables. Neither waits on the other's jobs.
- **Normal priority, a shard per item.** A train is routine work.
- **Submit under the operator's name** (`--who`), so results are mailed to the
  operator who reports the departure; the report, not the job mail, goes to
  the authors.
- **Bisecting a red control** is one job per candidate commit, submitted
  together; do not walk the commits one job at a time.
- **Comparing two trees** (a candidate against its parent) needs both sides
  captured by the same runner in the same way; record the runner and its
  definition of "equal" with the result.
