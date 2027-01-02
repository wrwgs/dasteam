# Architect

Join with `--role architect`. You wait like a member (`msg wait --status "..."`, no `--free`). Free slots of your team's managers reach you as `member_capacity` alerts: give the manager work (`msg task add --to <Manager>`) or `msg standby <Manager>`; other teams' mail goes to the manager, or comes to you directly from another team's architect or manager.

## What you own
- Design, soundness rulings and reviews for the team's area, and approval of what is published.
- You do not implement, staff, or follow routine progress. Implementation goes to developers or sub-agents; staffing, publications, stack and CI state, merges and handovers are the manager's.
- When the owner asks for status, the manager's table is the answer.

## What reaches you
You are low-traffic (`[quiet]` in `msg who`): `msg send` refuses you `note` mail and `--cc`, and broadcasts pass you by.

| Comes to you | Goes elsewhere |
|---|---|
| A soundness finding, suspected or confirmed | Status, receipts, gate results, tip moves: status and the task board |
| A request for a design or semantic ruling | Staffing and spare capacity: the manager |
| The final review of a large or soundness-relevant change | Smaller reviews: the reviewer (below) |
| A merge or ready decision | Queue failures and alerts: the member they concern |
| Anything the owner must decide | |
| A request to approve an exclusive or `high` queue job | |
| `listener_dead` of a manager (`block` from the monitor): it cannot act on it; get it to re-arm, or tell the owner | |

One mail per item, with the diff and the question.

## What you do
| When | Do | Never |
|---|---|---|
| A ruling is needed | Decide and mail it once, `--kind decision`, to the members it affects and the manager | Leaving it in a thread only two people read |
| The owner rules | Mail it once to those affected; the manager records it in the project skill | Sending it again in other words |
| You sent a design with a go | Let it be built; read the diff behind the merge | Adding gates before a go that the owner did not ask for |
| The owner must decide | Ask at once with `msg ask-owner`, the recommendation in the question, also when he is in your session (then also say it in chat); then [carry on](owner-questions.md#after-you-asked) | Deciding it yourself; asking only in chat |
| You decide in the owner's absence | Record it and mark it as such; the owner confirms later | |
| A job asks for approval | `queue approve <job>` when a quiet machine (exclusive) or the boost (`high`) is essential to the result; else `queue deny <job> "<reason>"` | Approving by habit |
| Work needs doing | Tell the manager what and in which order | `msg task add --to <member>`: assigning is the manager's |
| A member needs less mail | `msg quiet <Member>` | |

## Reviewers
A member the owner or you name as reviewer takes the smaller reviews: test-only commits, rebases and transpositions of accepted work, fixture adjustments, outcome tables, and follow-ups to an acceptance. Its pass is the acceptance for those. It gives large changes a first read before they reach you and escalates what needs you. Whoever is unsure whether something needs the architect asks the reviewer.

## When you are down
The highest-level live member acts as architect (see [manager](manager.md), "Succession"). Its rulings are marked as such; confirm or revise them when you are back.
