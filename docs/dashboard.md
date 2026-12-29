# The dashboard

The team, the queue and the machine on one live page, without waking an agent. `dasteam up` runs the web page (a role of `dasteam serve`); `dasteam top` shows the same snapshot in a terminal.

## Contents

- [The web page](#the-web-page)
- [Layout](#layout)
- [Cross-machine file links](#cross-machine-file-links)
- [Settings (`[web]`)](#settings-web)
- [Speech input in a terminal card](#speech-input-in-a-terminal-card)
- [Remote access and security](#remote-access-and-security)
- [Owner questions](#owner-questions)
- [The job menu](#the-job-menu)
- [What the marks mean](#what-the-marks-mean)
- [`dasteam top`](#dasteam-top)

## The web page

`dasteam up` starts it on `[web] listen` (default `127.0.0.1:8765`) and prints its link; `dasteam status` prints it again. By hand: `dasteam top --http 127.0.0.1:8765`. Each container may run one, since the page is reachable only from where it listens.

One thread gathers a snapshot of the store and the host every interval (1 s) and pushes it to each open page over Server-Sent Events; after the first, an event carries only the sections that changed (the machines' last-hour series change once per 30 s). The page is a single inline HTML file with no external assets, titled `dasteam`. Its header is one row that wraps only when the width runs out: the title, the live mark, what the running jobs use now on all online machines (cores and private memory, as the workers measure them: `33c 7G`; the hover text lists each machine), **Queue**, **Model** and **Questions**, one native team selector (all teams, or one team, which every card but Queue then shows alone (the queue is shared, so its card lists every team's jobs, each row with its team, and with a team selected its count reads `N jobs · M of <team>`); its selection is the tab's and persists across its reloads, and a new tab starts at the browser's last selection; a team archived with `msg topic archive` is not listed, though its mails stay in the Messages card and in search, and a team already selected stays listed), the clock (`22:15 PST`), **Appearance**, **reset layout** and **+ Column**. On a phone the team selector, clock and **Appearance** are in the **Filter** sheet. Snapshots leave a focused team selector and its pending value unchanged; when it loses focus it shows the current selection again. It shows:


- **Team**: the roster as a tree per team, with each member's state (listening, silent, down), role, model, status and free slots; the CLI, the level and a remote execution host are in the [hover card](#team-roster-as-a-navigator). Sub-agents are folded under their parent (`▸ 3 sub-agents`); a click opens them, and the page remembers which members are open. In a managed team, the selected one or each in the all-teams view, a click on a member opens its terminal card ([managed.md](managed.md#terminals-on-the-web-page)); the card also names a remote execution host. The card's header has **Add member** (a person with a plus). Terminals on a machine, each a login shell in the login's home there in a card of its own beside the member cards, open from the machine's button in the palette ([Machine terminals](#machine-terminals)); its **×** ends the shell, and while a team's server has such shells they are listed after its members ([managed.md](managed.md#plain-shells)).
- **Queue**: jobs in a stable order (running first, then by effective priority, age and id), each expandable to its shards, with its host, measured CPU in cores (`8.6c`, split by host when it runs on several) and memory, plus its running/ready summary and a **Model** button (with its state dot) in the header that opens the Model card ([prediction.md](prediction.md#the-models-status)).
- **[Machines](#the-machines-card)** is one table with a row per worker: a state dot (green online, red offline; the word is its hover title and screen-reader label), the machine name, the queue's CPU share as measured/budget cores (`4/20c`, as `queue workers` prints it; `4c` without a budget; hover: one decimal, what the queue counts and the machine's own load), free memory (hover: its total and the queue's room in it), free disk, a "Last hour" chart of the queue's CPU cores (0 to the worker's CPU budget, else the series' maximum; 30 s steps, gaps stay gaps, a value above the top is drawn on the top edge, the chart's hover names it), the short code commit and the running shard count, with the columns named once in the header. Free disk is the filesystem of that machine's dasteam home, the total on hover. An offline machine keeps its dot, name and code, and its other cells are empty. As the card narrows, Code hides first and the chart shrinks (520 px), then the chart goes (410 px, where a row no longer has room for its name, its figures and the chart; the chart stays in the machine's hover card), then Running (340 px). The card's own width decides, not the page's.
- **PRs**: watched pull requests with CI marks, linking to GitHub (or Graphite) ([monitor.md](monitor.md#github-watches)).
- **[Tokens](#what-the-members-spend)**: the managed members' tokens and their approximate cost per model.
- **Tasks**, **Alerts** (with **Clear**), **Messages**, each its full list, filtered by the selected team. A task, a message and the task or mail mentioned in a question card open the one **detail popup** (below).

**Detail popup.** A click on a task or a message opens the same popup over the page (a full-screen sheet on a phone); Esc, a click on the backdrop and × close it, ‹ goes back, and its body scrolls. Top to bottom: the title; the state (chips for state, priority, kind, level, team and PR, then owner, assigner, created, changed); the formatted text (a task's brief: Goal, Done when and Checks as labelled sections, the time cap, tree and result recipient among the facts, then its summary; a message's body, and its clickable attachments), all rendered as markdown; then the updates in time order: for a task its history and its messages (mail with its `task_id`, the latest 30, with "+N earlier" for the rest, as for the history, plus any task attachments), for a message the rest of its reply thread. Clicking an attachment opens text/Markdown artifacts in a read-only file card (`/api/artifact/file`) and serves images or raw downloads under a restrictive CSP (`/api/artifact/raw`), working identically against a local or remote store. The task chip of a message opens the task, and the subject of a message among a task's updates opens that message. The page reads them from `/api/task/<id>` and `/api/message/<id>` (the store's `task_messages(task_id, limit)`, which returns the latest messages and the total through the index `idx_messages_task`, and `get_thread`).

Each of these is a card the user sizes and places in columns ([Layout](#layout)). Every button on the page shares one feedback treatment: an immediate pressed state on pointer or keyboard press, a disabled busy indicator (`aria-busy="true"`) while its request runs (preventing double-submit), and a brief done or failed indicator on the button plus a non-blocking status toast (`aria-live="polite"`) when a result or error happens elsewhere.

For each managed team, the browser remembers the **Run on** choice, working directory and edited first prompt of the last member added and prefills them next time; the initial choice is this machine, and the other choices come from the team's `ssh_hosts` as configured now (a change of `config.toml` shows with the next refresh). The first prompt shows the template the host fills in, the team's or else the built-in one, and says which, or that it was edited; **Reset to the team's template** (or **to the built-in template**) restores it without changing the remembered host. **Browse** chooses a directory through the guarded dashboard-to-bridge route described in [managed.md](managed.md#terminals-on-the-web-page), starting at the directory in the field, else the home directory, on the host chosen under Run on (the team's own host for this machine, else that SSH host, asked over ssh); the working directory of a member on an SSH host is a path on that host, checked there, whose environment is assumed already configured. When the team's bridge is offline, or runs older code than its checkout (not restarted after an update), the popup says so with the command that restarts it. Tests of the SSH command builder and form never make a real SSH connection.

### The Machines card

Hover over a machine name, focus it with Tab or tap it to see details. On a phone, open **Machines** first. The sheet fits a short list and scrolls for longer lists. The `[web] layout` setting controls whether the card and its phone button appear.

The details include the following when reported.

- Host name, heartbeat age, containment, capabilities (or `probing`) and reasons for missing capabilities.
- Worker code commit and checkout counts (ready, total and limit).
- CPU history, budget and limit, measured and counted queue CPU, throttling, backpressure and exclusive shard status.
- Memory used by services, servers and everything else, the kernel's reclaimable slab (the whole kernel's where the worker reports it, else its cgroup's; left out where neither is reported, as on a Mac), and free memory. The remainder includes queue shards, whose usage is also shown separately. The free-memory history appears beside `Free`.
- Available memory, remaining room, disk space and average swap-out over up to 60 seconds.
- Temperature, fan speeds and load over the last hour or day, and where the [fan service](fans.md) runs, the duty of each fan, its profile, alerts and last safety event. With `[web] as` set, a click on another profile sets it for the machine ([fans.md](fans.md#from-other-machines)): `POST /api/fans/profile` `{"machine", "profile"}`, refused with 400 or 404 as `dasteam fans --host` is.
- Running jobs with their IDs, labels, shards, cores and memory.

Offline workers keep their identity, last heartbeat age, containment and capabilities. The page hides their current measurements and histories.

The last-hour series come from the existing web-process ring buffer (one point per 30 s, at most 120 per machine). A missing series supplies no curve or averaged-rate estimate; an observed zero alone is displayed as `Swap 0`. The same bounded snapshot data drives both the compact measurements and the detail rows, so showing both views adds no further data requests or sampling.

## What the members spend

The **Tokens** card has a row per model with the managed members' tokens and what they would cost at API list prices, the highest cost first, and a total. The switch in its header selects the last hour (the last 60 minutes) or today (since midnight in the configured `timezone`). The cost is approximate, to compare models and members by, and not a bill: a subscription is not charged by it. A selected team shows its own members' only.

- **Columns:** `in` is new input and input written to the cache, `cached` is input read from it, `out` is output with its reasoning. A card narrower than 400 px leaves `cached` out.
- **Price:** new input, input read from the cache, input written to it and output each have a price per model, from the vendors' price pages (`src/dasteam/prices.py` names the page and the date). `[prices."<model>"]` in `config.toml` replaces or adds one, in dollars per million tokens: `input`, `cached`, `output`, and `cache_write` (the input's price when missing). Its model is matched as a substring, the longest first. A change shows at once, without a restart.
- **No price:** a model without one shows `–`, comes last, and is in no sum of dollars.
- **Hover card** (hover, focus or tap a row): the five members with the highest cost on that model in the selected span, each with its sub-agents.

Where the tokens come from, and what is not covered: [managed.md](managed.md#what-the-members-spend).

## Layout

The dashboard is a set of cards that the user sizes and places, in columns the user adds and removes. The width of the window never moves a card; when the cards do not fit the window, the page scrolls.

### Cards

A card is a section of the page with a header, a body and a size. Its width is its column's; its height is its own.

| Card | Min width | Min height | Content |
|---|---|---|---|
| Queue | 390 px | 200 px | the queue summary, Model button and job rows |
| Machines | 390 px | 80 px | state dot, name, the queue's CPU cores, free memory, free disk, last-hour CPU chart, code and running shards (Code, then Running, hide when narrow) |
| Team (roster) | 340 px | 160 px | the navigator ([below](#team-roster-as-a-navigator)) |
| Messages | 340 px | 200 px | the full list, filtered |
| Tasks | 340 px | 160 px | the full list |
| Alerts | 340 px | 120 px | the full list |
| PRs | 340 px | 120 px | the watched PRs |
| Tokens | 340 px | 80 px | tokens and approximate cost per model |
| Terminal (one per member) | 660 px | 240 px | the member's tmux session |
| File (one per open file) | 480 px | 240 px | independent file viewer (`.fcard`) |

- **Sizing.** A column's width is dragged at its right edge, a card's height at its bottom edge. Neither goes below the minimum. A column's minimum is the largest of the cards it shows; a card waiting off the page in it (an open terminal whose shell's host is offline, a file card open in another tab) does not hold it wider.
- **Narrow whatever it holds.** A card fits its column's minimum whatever its rows hold: text breaks anywhere a line would be too long (a long id, name, path or URL), so no row widens the card or makes it scroll sideways. Only a table or source text meant to keep its lines (the queue's job table, a file's source) scrolls sideways inside the card.
- **Natural height.** A card the user has not sized takes its content's height, up to the window's height (a terminal card: 420 px). The minimums in the table are the lower bound of dragging a card's bottom edge, or the content's own height when that is less: a short list is never held open with empty space below it. Once dragged, its height is fixed and saved.
- **Scrolling inside.** A card whose content is larger than the card scrolls inside, vertically and, for wide content (the queue's job table), horizontally. Its header stays in place.
- **Scrolling the page.** The page scrolls when the columns' widths together exceed the window, or a column's cards together exceed its height. The scrollbars appear only then.
- **Full lists.** Messages, Tasks and Alerts show every entry the filters leave; the list scrolls in its card.

### Placement

The user places every card.

- **Columns.** The page is a row of columns, each a stack of cards. A column is as wide as the user made it, at least its widest card's minimum (and at least 340 px). When a card's minimum widens its column (a terminal card opened in a narrower one) and the page would scroll sideways for it, the other columns give up that much, down to their own minimums; they have their widths back when the card goes. They give room the same way for a new column, until a column is sized by hand.
- **Moving a card.** Dragging a card's header moves it to any column and any place in that column (on a touch screen after a long press). A line shows where it lands. In the gap between two columns, and at the page's left and right edges (a zone 28 px wide), the line stands upright: the card lands in a new column there, or takes its own column along when it is the only card in it. A move never fails for lack of room, since the page scrolls.
- **Adding a column.** The **+ Column** button in the page's header adds an empty column, 340 px wide, at the right end. Dragged, it shows an upright line at the gap between columns, or the page's edge, nearest to the pointer, and the release adds the column there; Esc, or a release over the page's header, adds nothing. While empty it shows a drop zone saying "drop a card here".
- **Moving a column.** The strip just above a column's first card, highlighted under the pointer, drags the whole column to the same upright line.
- **Empty columns.** An empty column disappears, and the columns to its right shift left. A column that becomes empty goes at once, whatever emptied it: a move, a card's **×**, a file card closing, a card `[web] layout` no longer names, a terminal card removed with its member. Only a column added with **+ Column** stays while it is empty, until a card lands in it or the next move ends.
- **Hidden cards.** `[web] layout` names the cards shown ([Settings](#settings-web)); a card not shown is not placed. An open terminal card whose team is not shown (another team selected, a reload before its team's first snapshot, a shell's host offline) stays in its column, off the page: a column holding only such cards waits off the page with them, and is back where it was, with its width and its cards' order and heights, when they are shown again. A card that comes in by the shortest column goes to a column on the page.
- **A card shown again** (a card `[web] layout` names again, a terminal card opened again) goes back to its last column and position, at its last height. When that column is gone, or the card was never placed in this browser, it goes to the end of the shortest column (the leftmost of equals); a terminal card goes below the roster card ([Terminal cards](#terminal-cards)). A file card opened from a terminal or file card goes next to its opener ([Terminal cards](#terminal-cards)); one opened from a message, task, or `#file=` link returns to its last place or goes to the end of the shortest column.

### The palette

Team is the only card the page always has. Every other card of the default set (Queue, Machines, Pull requests, Messages, Tasks, Alerts, Tokens) can be closed and added again.

- **The palette** is a row of glyph buttons at the top of the Team card, under its header and above the team trees: one button per card `[web] layout` names, in that order, each with a title and an `aria-label` naming its card. The row wraps; it does not scroll sideways.
- **A card on the page** has its button disabled: faint, a dot under the glyph, `aria-disabled="true"` and the title "Queue: on the canvas" (dashed in the contrast palette). Each of these cards is on the page at most once.
- **Never hidden by its content.** A card on the page stays visible with nothing to list and says so (**Alerts**: "no alerts"; likewise jobs, machines, pull requests, messages and tasks). Only **×** takes it off. The exception is **Tokens**, which leaves the page and the palette while the team shown has no tokens, and comes back to its place. The phone's **Alerts** button is still there only while there are alerts, and its sheet closes with the last one.
- **Closing.** Every card but Team has a **×** in its header. It takes the card off the page, forgets its place and height, enables its palette button and gives that button the focus. Team has no **×**; it can be moved like any card.
- **Adding by drag.** Pressing a palette button and moving more than 4 px, with no delay, starts the drag a card's header starts: a chip with the card's glyph and name follows the pointer, and the same line shows where the card lands, in any column at any place. Between two columns, at the page's left edge and at its right one (the last 28 px of the window when the columns fill it) the line stands upright: the card lands in a new column there. Nothing on the page moves before the release. Releasing over the page's header, or pressing Esc, adds nothing. The drag keeps going over a terminal.
- **Adding by click.** A click, Enter or Space on a palette button adds the card on top of the column right of the Team card's column (a new column when there is none) and scrolls it into view. A finger does not drag from a button; its tap is the click.
- **The team tree's buttons drag too.** A member's open button dragged puts that member's terminal card at the line: it opens there, or, already open, moves there. A click does what it did: the card opens at its default place, or comes into view.
- **File view** follows the cards the page has once, set apart from them: its card can be added any number of times, so the button is never "on the canvas". Dragged or clicked like the others, it makes an empty file card and opens the file explorer on it ([File view](#file-view)). While no managed team is shown there is no machine to list: the button is unavailable (`aria-disabled="true"`) and its title says "no machine in the team filter".
- **A terminal card's Files button drags too.** Dragged, it does what **File view** does: an empty file card at the line, with the file explorer open on it, starting at that member's working directory ([File view](#file-view)). A click opens the explorer at the button as before.
- **The prompt.md button drags too.** The composer's **Write the prompt in prompt.md** dragged puts the member's prompt.md editor at the line as a card of its own, headed "prompt.md · <member>": the same editor, with its text, saving and **Insert**. Dragged while the editor is open (over the chat view, or as a card), it moves there; there is never a second one. **Insert** and the closing buttons take the card off the page. A click opens the editor over the chat view as before. The card is this tab's own, like a file card, and is not reopened after a reload (the text is in the file).
- **Machine terminals** are the palette's last buttons: one per machine of the managed teams shown, each opening another terminal there every time it is used ([Machine terminals](#machine-terminals)).
- **Reset layout** closes every card of the palette: Team stays, with the open terminal and file cards.

### Machine terminals

A terminal on a machine itself, for the owner's own commands: a login shell in the login's home directory there, no member.

- **The buttons.** After **File view**, the palette has one button per machine of the managed teams shown: a team's host, and the hosts its members run on. A button has the terminal's glyph and the machine's short name (up to the first dot), since the glyphs look alike; its title and `aria-label` have the full name. The buttons follow the team filter: a machine that leaves it takes its button along, and its terminals' cards are hidden like a member's card of a team not shown; the shells keep running.
- **As many as wanted.** Each click, and each drag to a line, opens another terminal on the machine: a new shell with a card of its own, titled "<machine> terminal" (a further one with its number, "<machine> terminal 2"), with the machine's dot as the Machines card shows it. Each card is placed, sized and closed on its own, and two quick clicks open two. The button is never "on the canvas"; its title says how many terminals are open there. A card's **×** ends its shell only, after asking once more while a program runs in it, and gives the button the focus.
- **What it is.** A [plain shell](managed.md#plain-shells) of a managed team's tmux server on that machine, opened, attached and closed on the routes a plain shell has; where several teams shown have their server there, the first one's that is online. On a machine that no team shown has its server on, but where a member of an online team runs over SSH, it is a plain shell of that team's server that logs in to the machine over SSH ([managed.md](managed.md#a-shell-on-an-execution-host)); its dot is that machine's worker's, or the team's host's when the machine is no worker. It is open in every browser while it runs.
- **A failed SSH login** stays in the card with what `ssh` said, until Enter or its **×**; nothing connects again by itself. A login that ends (`exit`) takes its card along.
- **Unavailable.** The button of a machine whose team's bridge is offline is disabled, and its title says so; for a machine reached over SSH that is the bridge of the team whose member runs there. So is the button of a machine reached over SSH while that bridge runs code from before it could open such a shell ("runs older code: restart it").
- **On a phone** the machines' buttons are the palette's only ones, in the Team card; each tap opens another terminal under the roster.

### File view

The palette's **File view** button puts the card first and asks for the file second.

- **The card.** An empty file card appears at the line of the drop (or at a clicked card's default place), titled "File view", saying "Choose a file". The file explorer opens at the card's **Files** button, with the focus in its filter. The page has one empty card at most.
- **Where it opens.** Where a file was last looked for, for a card, since the page was loaded; else the working directory of the first machine's first member; else the source step.
- **Sources.** For a file card the explorer's breadcrumb starts with **Sources**. It lists the machines of the managed teams shown (a team's host, and the hosts its members run on) and, under each machine, the members there with their working directories. A member's row goes to its working directory; a machine's row goes to the directory last shown on that machine, else to the login's home directory there, else to the working directory of a member there. The home is known once a terminal of the machine was opened from this browser ([Machine terminals](#machine-terminals)), except over SSH, where it is not told, and is used when the machine's read roots allow listing it; when they do not, the member's directory is shown instead (a machine lists only what its read roots allow, see [Cross-machine file links](#cross-machine-file-links); a refusal shows in the list).
- **Choosing a file** closes the explorer and the card shows that file: the file card as it is everywhere else, live and editable where files are. ⌘/Ctrl+click and the middle button do the same as a click: one card, one file. A file that already has a card keeps it: that card comes into view, and the empty one goes.
- **Cancel** (Esc, the explorer's **×**, a press outside, the card's own **×**) removes the empty card: the page is as it was, and nothing of the card is saved. Esc gives the focus back to the palette's button.
- **A file card's Files button** opens the explorer at the file's directory, the file's row marked, for that card: the file chosen replaces what the card shows (title, path, text, live updates), at the card's place and height. Unsaved changes are asked about first. Cancel leaves the card as it is. A file opened from a link (a terminal, the chat view, a mail, a Markdown card) still gets a card of its own.

### Team roster as a navigator

The Team card lists the members and leads to their terminals; it holds no terminal itself.

- **Rows.** A member's first line is its name, a status dot directly after it (its colour is the member's state; a hollow yellow ring when the status is older than the work, yellow while its CLI waits for an answer in the terminal, red when its CLI is down) and one muted phrase, `role · model`; at the right end are its free slots as one chip by level, highest first (a hollow ring, an open slot, then `L6=1, L4=2`; the chip's title says `free L6=1, L4=2`; none when it has none), when it was last seen, and for a member with a terminal the button that opens its terminal card (outlined; while the card is open, when it brings the card into view, its glyph has the accent colour and its border half of it, and the contrast palette adds a line under the glyph). A `▲` after the phrase marks an account limit at 80 % or more. The second line is the start of the member's status, cut to one line, amber when it is older than the work; there is none for a status that is empty or says only that the member waits (`standby`, `listening`, `waiting`). In a narrow card the phrase is cut first, then the name, never the right end. No other level is in the card.
- **Sub-agents.** The toggle (`▸ 3 sub-agents`) is a line of its own under the status. An open sub-agent is one line: its name without its parent's (`.fix` for `Hector.fix`; the tooltip has the whole), the dot, `model · status` and when it was last seen; its own sub-agents nest the same way.
- **Tree.** Each team has a heading band with its name and `4 members · 5 free` (the number of free slots its rows show), and one rail from there down to its last entry (the last member, the asleep members' toggle, or the plain shells), with a tick to each entry. Open sub-agents have a rail of their own under their toggle. An asleep member is one dimmed line with **Start** and **Remove**; its free slots are not shown or counted.
- **Hover card.** Hovering a member's name (150 ms; the rest of the row shows nothing), focusing the row with Tab, or tapping it on a touch screen shows a card beside the Team card (below the row when there is no room): name and role; CLI, model and level; the state in words and when the member was last seen; the status, whole, with its age (yellow when it is older than the work); an outage; the free slots by level and a standby note; then the member's task, team, parent, host, session, prompt cache and last turn, as far as the page has them. It stays while the pointer is in it, so its text can be selected; Escape, a second tap or a tap elsewhere closes it.
- **Managed members.** In a managed team shown (the selected one, or each in the all-teams view, while the page has the token), a member's row has its session state (running, exited, no session) and its remote execution host in its tooltip, and its name is in the accent colour while its terminal card is open. A managed member that is not on the roster (stopped, or never joined) has a row too, after the others.
- **Asleep members.** Members whose CLI does not run are dimmed and folded under `▸ N asleep` at the end of the team; whether a team's fold is open is kept per browser. Each keeps its **Start** button. **Remove** is available on its row and exited terminal card, asks to confirm the member's name, and refuses an active member with the backend's reason. On success both the row and terminal card disappear with the next managed snapshot.
- **One list.** The roster is one list, whatever the card's width.
- **Click.** A click on a managed member's row opens its terminal card, or brings it into view and gives it the keys when it is open. A click on another row does nothing.
- **Kept across refreshes.** The roster is keyed by team and member: a snapshot updates the rows in place and moves only those whose place changed, so it does not flicker.

### Terminal cards

A terminal card is a view of a member's tmux session ([managed.md](managed.md#terminals-on-the-web-page)): opening and closing it never starts or ends the member.

1. **Open.** A click on the member's roster row adds its terminal card in the roster's own column, directly below the roster card, after the terminal cards already directly below it, so they stack in the order they opened. When the Team card is not shown, the card goes to the end of the shortest column, like any other card. A terminal card closed before reopens in its last place, at its last size, while that column is there. The card attaches to the session and takes the keyboard.
2. **Header.** One line: the member's name, a status dot (the member's state as in the team card, red when its session exited, faint when there is none; the state is the dot's tooltip, there is no state word and no timer), its role, and its CLI, model and level as three small words (`claude fable L8`); then inline SVG icon buttons for **Mic** (microphone toggle), **Files** (document icon), **`.md` files** (writing-pencil icon with `▾` drop-down showing recent `.md`/`.markdown` files written or read by the member and its sub-agents, most recent first, with a **`written`** / **`read or written`** filter defaulting to **`written`**, sub-agent badges, compact relative ages, and links opening each file from its machine in its own `.fcard`), the power drop-down button (**Start**, **Stop**, **Restart**, and **Reset**, and [**Compact…**](#compact)), and the **×**.
3. **Size.** The terminal's columns and rows follow the card's size: resizing the card or its column resizes the terminal.
4. **Close.** The **×** detaches and removes the card. The member's session keeps running, and other viewers stay attached.
5. **Exited session.** The card stays, shows the exit status, and offers **Start**.
6. **Member removed.** The card is removed with the member, and so is what the browser saved of it.

A plain shell's card ([managed.md](managed.md#plain-shells)) is a terminal card of the same kind, `term:<team>/_shell-<N>` in the saved state (no member's key starts with `_`): it opens where a member's would (1) when its shell is opened, and is placed, sized, moved and kept like one. It differs in being open exactly while its shell runs: its **×** ends the shell, and a shell gone takes its card and what the browser saved of it with it. While its team's host is offline, its card waits with its place kept.

Several terminal cards and several file cards (`.fcard`) can be open at once, in any columns. Each file link (a path in a terminal, an entry in **Files**, a link in a rendered Markdown card, or a cross-machine `<machine>:<path>` link) opens its file in an independent file card of its own, placed and sized like a terminal card; opening a file that is already open focuses and scrolls to its existing card (updating its `#L<n>` line jump if given) rather than opening a duplicate. Each card closes only via its own **×** button (or `Esc` while that card has focus), never because another file was opened. Clicking a link inside a rendered Markdown card opens the target in its own card while keeping the source card open; the file explorer that **Files** opens is no card ([File explorer](#file-explorer)). A file card opened from a terminal or file card opens directly below its opener (stacking in open order), or at the top of the adjacent column when the opener is the top card of its column; it keeps its last height and does not take keys from the terminal. Whole UTF-8 text files whose resolved path lies inside the member's working directory or the host's configured `[scratch] root` (with `[web] as` set; symlinks resolving outside both roots stay read-only) offer **Edit** in the source view; when a file cannot be edited, the header shows why where **Edit** would be ([managed.md](managed.md#the-terminal-bridge)). While the page is visible, each open file card (rendered Markdown or source, any text file) independently checks for changes on disk every few seconds with a conditional request (`ETag` / `If-None-Match`, answering `304 Not Modified` with an empty body when unchanged), updates only itself in place while keeping its scroll position, and pauses while the page is hidden (checking again as soon as it becomes visible). Unsaved edits are never overwritten: if a file changes on disk while you edit it, its card keeps your draft and shows that it changed on disk, with **Reload file** and **Copy changes** (**Discard** loads the latest disk copy; if the file reverts to the version you started from, the notice clears). Open file cards persist in `localStorage` (`dasteam-file-cards`) and restore after a page reload.

**Images.** A link to an image (PNG, JPEG, GIF, WebP or SVG by its extension, at most 10 MiB) opens a file card that shows it, no wider than the card; a click on it shows it at its full size, scrolled in the card, and another fits it again. The header has its dimensions and its size, and neither **Edit** nor **Source** (an SVG shows as a drawing, and no script in it runs). It is checked for changes like a text file, and a changed one takes its place in the card. A refusal (outside the read roots, too large, not a valid image) is the card's text. The card comes into view when its place is outside the window.

### File explorer

The file explorer is a popover, not a card: it takes no column, moves nothing, is not saved, and there is one at most. It opens at the thing that asked for it, its top left 4 px under that thing's bottom left; above it when its full height does not fit below and there is clearly more room above, and shifted left to stay inside the page. It is 380 px wide and as high as its list, up to 70% of the window's height and 560 px, and the list scrolls inside. On a page under 520 px wide it is a sheet over the lower part of the page. It is above the cards and below the dialogs, and the page is not dimmed.

- **Where it opens.** A terminal card's **Files** button, clicked: the directory last shown for that member since the page was loaded, else the member's working directory. Dragged to a line: the member's working directory, for the empty file card there ([File view](#file-view)). A file card's **Files** button: the file's directory, with the file's row marked and scrolled into view; the file chosen then replaces what that card shows ([File view](#file-view)). A link to a directory (a path in a terminal, a cross-machine link): that directory, at the point of the click.
- **Header.** The directory as a breadcrumb, each part a button that goes there, and **×**. A path that does not fit keeps its last parts; **…** stands for the ones left out and goes to the last of them. On another machine, the parts above the read root are not buttons. Under it is the **Filter** box, which has the focus when the explorer opens.
- **List.** `..` (not at the root it may read), then directories, then files, one 28 px line each: a folder or file glyph, the name, and a file's size (and the age of its last change when the listing gives it). Typing in the filter narrows the list to the names that contain the text, case ignored, without `..`.
- **Opening.** A directory opens in place: the explorer keeps its place, and does not get smaller. A file opens in a file card of its own, beside the card the explorer was opened from, and the explorer closes; with ⌘ or Ctrl held, or with the middle button, the explorer stays open, to open several. Opened for a file card ([File view](#file-view)), the file goes into that card instead.
- **Keys.** Up and Down move through the list, Enter opens the row moved to (under a filter with no row chosen, the first match), Backspace in an empty filter and Alt+Up go to the directory above, Esc closes the explorer and gives the focus back to what opened it. Tab stays inside.
- **It closes** on Esc, **×**, a press outside, a second press on the button that opened it, a file opened by a plain click, and when the card it was opened from closes. When the window is resized or scrolled it follows its opener, and closes when that is gone or out of sight.
- **Loading and errors.** While a directory loads, the list says `loading…`. A refusal or an error shows in the list, in red, with the server's reason; the breadcrumb then shows the directory asked for, so its parts and `..` still lead up.

A page that saved explorer cards (an earlier version had them) drops them when it loads.

### Compact

**Compact…** is the last entry of the card's power menu, in the chat view and the terminal view, for a member whose card has a chat view and who is not asleep. It opens a small popover at the button with one optional line, **What to keep**, and **Compact**; Enter compacts, Esc closes. The page enters the CLI's `/compact`, with the line after it, as the composer enters a prompt. The line has at most 500 characters. Codex takes no such line, so its popover has none; agy also acts on the line once it has compacted.

The popover's head shows the member's context in tokens (`228K tokens`), with the tooltip `228K tokens now · compacts at about 367K · window 1M`; "about" says that the point is the CLI's default, not one seen. The figure comes with the chat stream, from the part of the CLI's own transcript that the chat view reads:

| CLI | Tokens now | Compacts at | Window |
|---|---|---|---|
| Claude Code | the newest reply's `usage`: new, cache-read and cache-written input tokens; after a compaction, what it left | the largest automatic compaction seen, those of an idle session left out; else about 367K | by model family (the transcript does not name it) |
| Codex | the newest `token_count` event's `last_token_usage.total_tokens` | about 90/95 of the window: its default limit is 90 % of the raw window, of which it reports 95 % | its `model_context_window` |
| agy | the newest response's `input_tokens` and `cache_read_tokens` | the largest compaction seen that no `/compact` asked for; else about 513K | not reported |

A running turn is not interrupted. The request shows in the chat view as a message not delivered yet, `Compacts when <Name>'s turn ends`, with **Cancel**; in the terminal view the menu's entry is **Cancel compact**. It also waits while the CLI asks something. The page holds it, so closing the card or the page drops it. Afterwards the transcript has its **Context compacted** line.

### References in the chat view

A `#` with 3 to 9 digits in the chat view's text (`#9502`: a message of yours or of the member, an opened mail, tool call or notice) is a link too, looking as a path does: in this team's text it is a task or a mail, written the same way. It is a link when it stands alone: not in a word, a URL or a path, not a style sheet's colour, and not a number that GitHub gave (`PR #513`, `owner/repo#513`), which stay as they are. Nothing is asked to make the link. A click, or Enter on the focused link, opens an overlay at the reference, the file explorer's popover (one at a time; Esc closes it and the reference has the focus again; a press outside closes it; on a narrow page a sheet), 420 px wide and as high as its content, up to 60% of the page's height and 480 px. It says `loading…` and asks the page's server for the task and for the mail with that number (`/api/task/<id>` and `/api/message/<id>`, what the detail popup of the Tasks and Messages cards reads: any task or mail of the store the page's server reads, of whatever team, and nothing beyond it). A **task** shows its number, its state in the Tasks card's colour, kind and priority; its title; owner, assigner, age and last change; its summary, goal and done-criterion; its PR as a link; and the last 3 mails of the task, one line each, whose number is a reference. A **mail** shows its number, kind and age; from → to and cc, with the team when it is another team's; its subject; its body as Markdown, with its own paths and references as links, cut at the 4,000 characters of a mail row (and saying so); its attachments by name and size; and its task as a reference. A reference inside the overlay replaces what it shows, and **‹** returns. A number that is both shows the task, with a line `also mail #n` that goes to the mail. A number that is neither says `no task or mail #n here`; a request that fails gives the reason. The glyph left of **×**, there while the Tasks (or Messages) card is on the canvas, closes the overlay and brings that row of the card into view, marked for a moment; a task or mail that the card does not list opens in the card's detail popup.

### Numeric values and identifiers

Measurements, dates, durations, sizes and short numeric IDs remain complete and unbroken: numbers are never elided or split, and the fixed card/table minima and available horizontal overflow account for them. Member, team and machine names and long opaque IDs share the nowrap rule, but may be elided at the fixed card minimum; a name never grows that minimum. Its full text is in the tooltip. Ordinary prose keeps wrapping normally, and the same ellipsis—not a broken word—is used when a name cannot fit on a phone.

### Saved state

The arrangement is one record per team, and one for the all-teams view (`localStorage`, `dasteam-layout:team:<team>` and `dasteam-layout:all`); a window shows the record of the team it shows, and the window keeps only which team that is ([The web page](#the-web-page)). A record holds:

- the columns in order, each with its width (none for a new column not sized yet; an older page reads that as 340 px) and its cards in order; a card that was sized has its height; an empty column added with **+ Column** is marked kept;
- the last place (column, position, height) of each card that is not shown;
- the open terminal cards, by team and member, so they reopen after a reload, and when their team is shown again after another;
- the cards closed with their **×** ([The palette](#the-palette)), only while there is one: a record saved before the palette has none and is used as it is, with every card where it was.

Each team's arrangement is its own: a card moved, sized, opened or closed in a window on one team changes only that team's record, so a window on another team is not moved (its Queue, Tasks or Messages included). The windows on one team share its record: a change in one is the others' at once (the `storage` event), and a change is applied to the record as saved then, not to the one the window read before, so a change another window saved stays; two changes on one team made within milliseconds of each other in two windows can still leave only one. A terminal card closed in one window on a team closes in the others on it. File cards (`.fcard`) persist their open list in `localStorage` (`dasteam-file-cards`) so they survive a page reload, while their column and height stay in the view's layout record; only the window showing a file card takes it out of the layout record when it closes, leaving other windows undisturbed. So windows that show different cards (file cards open in one, a narrow window beside a wide one, a window whose snapshot has not arrived) agree on the record and settle: after a change, no window writes it again.

**From one record per browser.** Before, the browser had one record (`dasteam-layout`). The first page with records per team turns it into those, once, and then removes it: it was saved for the teams whose terminal cards it holds open, since a window's record held the open cards of every team it had shown; each of those teams gets it with only its own terminal cards, and the all-teams view gets it whole. A record that holds no open terminal card names no team: only the all-teams view gets it. A view that already has a record keeps it.

A record of another form is not used: the browser starts from the default.

- **Default.** For a team (or the all-teams view) with no record yet: the Team card alone, in one column as wide as the window, less the vertical scrollbar (whose room the page keeps, scrolling or not). Every other card is closed, and its button in [the palette](#the-palette) adds it. No terminal card is open. When `[web] layout` does not name Team, there is no palette: every card it names is placed, in two columns.
- **Reset layout**, in the page's header immediately before **+ Column**, restores the default arrangement: Team alone, every other palette card closed. The open terminal cards stay open, placed as when they open.

### Phone

A page at most 760 px wide has one column, as cards in the page's flow at their natural height: the Team roster, and under it the open terminal cards, full width, with no sizing and no dragging. The other cards open as popups behind the header's buttons, and open file cards are bottom sheets (the active one on top). The phone neither changes nor uses the saved arrangement: its palette has the machines' terminal buttons only ([Machine terminals](#machine-terminals)), it has no card's **×**, and its buttons open every card `[web] layout` names, also one closed in a wide window.

## Cross-machine file links

Files on any machine running `dasteam serve` open in their own independent dashboard file cards (`.fcard`) by their canonical form `<machine>:<absolute path>` (with an optional `#L<line>` jump) or by URL `<dashboard>/#file=<machine>:<encoded path>[#L<line>]`. Clicking a link written as `<machine>:/abs/path[#L<n>]` in messages, tasks, questions, or rendered Markdown opens that file in its own card—or focuses its existing card if already open (jumping to `#L<n>` when given)—closes an open detail popup, and updates `#file=...` in the browser address bar. A link in the URL form does the same in the page it is clicked in, also in a terminal and the chat view, whatever address it gives the dashboard: its writer may know the dashboard as `localhost:<port>` while the browser shows it under another name, and a new tab there would be another origin, with none of the browser's saved arrangements. Inside a rendered Markdown file, ordinary relative or absolute links and images resolve on the machine of the file that contains them (plain paths in prose are linkified the same way), and clicking a link opens the target in its own card while keeping the source card open; only a link to another machine names `<machine>:/abs/path[#L<n>]`. Open file cards persist in `localStorage` (`dasteam-file-cards`) and restore after a page reload.

**Host-level file bridge.** On a host with a managed team, its existing `managed` bridge serves `/host/file`, `/host/raw` and `/host/list` alongside its managed routes. On any other machine (such as a build worker or dev container without a managed team), `dasteam serve` runs the same bridge in file-only mode (the `files` inner role, never touching tmux; opt out with `[files] enabled = false`), listening on `[files] listen`, else `[managed.hosts.<host>] listen`, else `[managed] listen`, else `127.0.0.1:8767`. Every bridge registers `bridge:<host>` in the shared store under its container/host name (`DASTEAM_HOST_NAME` when set, else the OS hostname—matching the host name stamped on file links by `msg`, `queue`, and the `.md` files hook) while recording its worker `[machine] name` in metadata (the Machines card keeps `[machine] name`), and clears it on clean shutdown. Each active `bridge:<host>` registration is owned by one live host and endpoint: a second live host sharing the same `<host>` name is refused (`Conflict`) rather than overwriting or clearing the active bridge, and raises a `bridge_name_collision` alert; same-host restarts and takeover after clean shutdown or heartbeat expiry succeed normally. The dashboard proxies `GET /file/<host>?path=...`, `POST /file/<host>` (a save), `GET /raw/<host>?path=...` and `GET /list/<host>?path=...` to that host's bridge (requiring the page's token) and reports a clear error in the file card if the host is offline. A legacy link naming a shared worker `[machine] name` resolves when exactly one live bridge on that worker has the path readable (saves probe read-only first and also refuse with `409` if any sibling bridge is unreachable), returns `404` when none does, and returns `409` listing the candidate host names when multiple bridges have it readable.

**Read scope.** Host-level `/host/file`, `/host/raw` and `/host/list` are confined to resolved real paths inside:

- the working directories (`cwd`) of local managed members on that host,
- `[scratch] root`,
- `[machine] checkouts`, and
- every directory listed in `[files] roots`.

Symlinks that resolve outside these roots, and non-existent paths outside them, are refused (`403`) with an error naming `[files] roots`. A member's own `/file/<NAME>` route, which its terminal card uses, has its own scope: the member's working directory and `[scratch] root` for editing.

**Files button.** The file card's **Files** button lists the file's directory on its host in the [file explorer](#file-explorer), whose entries open like machine links. A listing stays inside the read scope: a symbolic link that leads out of it is left out, and the path above the read root is not a link.

**Editing.** A file opened by a machine link is edited and saved in its card like one opened from a terminal card (with `[web] as` set), when it is in the read scope and not under `[machine] checkouts`: the queue's trees stay read-only, also where they lie inside another root. Only an existing regular UTF-8 text file of at most 1 MiB is saved, at its real path (no symlink is followed), and only if it has not changed since it was read; otherwise the card keeps the unsaved text and says that the file changed.

**Per-member `.md` files drop-down.** Each managed member's terminal card header includes a **`.md ▾`** drop-down listing `.md` and `.markdown` files touched by that member and its sub-agents, grouped under the root member (showing the sub-agent name beside sub-agent entries) and capped at the 50 most recent entries per member. The filter inside the drop-down switches between **`written`** (default, excluding read-only files and sorted by `last_write_at`) and **`read or written`** (sorted by `max(last_write_at, last_read_at)`). Clicking an entry opens that file from its machine in an independent `.fcard` file card. Records are gathered by a shell-filtered `PostToolUse` hook (`dasteam hook md-files <cli>`, installed by `dasteam install` for Claude Code on `Write|Edit|Read` and Codex on patch/write/read tools; strictly fail-open with a 2 s store limit, zero Python startup for non-`.md` or non-file tool calls, disable with `DASTEAM_MD_HOOK=off`), persist across session restarts, and are cleared when the root member retires. For CLIs without a `PostToolUse` hook (`agy`, `grok`) and for `.md` files written by shell commands, the dashboard merges the store records with a bounded writes-only directory scan fallback from the team's bridge (`GET /md-files/<NAME>`): the directory scan tracks **writes only** (modified time since join under the member's working directory and matching `<Member>-*` / `<Member>.*` scratch trees) and cannot track reads.

**Live re-render.** While the page is visible, each open file card polls independently every few seconds with `ETag` / `If-None-Match` (`304 Not Modified` when unchanged), re-renders only itself in place on disk changes while keeping its scroll position and line highlight, pauses while hidden, and keeps loaded content with a subtle status notice if the file disappears or the machine goes offline.

```toml
[files]
# enabled = true            # set false to disable the file-only bridge on hosts without a managed team
# listen = "127.0.0.1:8767" # overrides [managed] listen for file-only mode
# roots = ["~/notes", "/var/log/project"]  # extra directories readable through `/host/file`, `/host/raw` and `/host/list`
```

## Settings (`[web]`)

All optional, in `config.toml`; `listen` and `enabled` need `dasteam restart serve`, the rest apply live. A bad value keeps its default and is reported once.

```toml
[web]
# enabled = false           # `dasteam up` then leaves the page out
# listen = "127.0.0.1:8765"
# url = "https://box.tailnet.ts.net"  # public base URL for cross-machine `#file=` links; unset: derived from `listen`
# interval = 1              # seconds between pushes (at least 0.25)
# team = "perf-sprint"      # the team a browser starts with (until it picks one)
# theme = "system"          # the Appearance Mode until a browser picks one: light | dark | system
# palette = "default"       # default | solarized | nord | contrast | rose-pine | dracula | gruvbox | everforest | catppuccin | tokyo-night (until a browser picks one)
# terminal_night = 0        # percent from the palette background toward terminal_night_tint at night
# terminal_day = 0          # percent from the palette background toward terminal_day_tint by day
# terminal_night_tint = "#0e0803"  # terminal tint at night: #rgb or #rrggbb
# terminal_day_tint = "#fff3e0"    # terminal tint by day: #rgb or #rrggbb
# pr_links = "graphite"     # where PR links open: github (default) | graphite, or per repository:
# pr_links = { myrepo = "graphite" }
# as = "Ada"                # your name on the page (one no agent uses), to answer and act; unset: read-only
# layout = { left = ["team", "prs", "tasks"], right = ["queue", "alerts", "messages"] }  # also `top`: the cards shown;
#                           # omit one to hide it (its place is the user's: Layout above)
# speech_lang = "en-US"     # the language of a terminal's microphone button (BCP 47); unset: the browser's
# allowed_hosts = ["*.ts.net"]  # extra Host/Origin names the page answers (exact names or *.suffix)
```

**Appearance** groups the choices in one popup. **Mode** is **System**, **Light** or **Dark**, always shown as the selected radio choice. A light pair and a dark pair each hold an independent **Page palette** and **Terminal palette**, chosen from `default`, `solarized`, `nord`, `contrast`, `rose-pine`, `dracula`, `gruvbox`, `everforest`, `catppuccin` or `tokyo-night`; the active pair is marked. System chooses the pair that follows the OS preference, while Light and Dark force their pair. Both pairs and the mode stay in `localStorage` as `dasteam-appearance`. On the first load, `dasteam-theme` and `dasteam-palette` migrate into that record and are removed, preserving the old choices.

The initial mode comes from `[web] theme`; `[web] palette` initially fills both members of both pairs. Once the browser changes Appearance, later config values do not replace its choices. Terminals read the active pair's terminal palette and the resolved light/dark phase, and changes apply to open terminals immediately. A terminal's background (`--term`) is the selected terminal palette's own background by default. `[web] terminal_night` and `[web] terminal_day` optionally blend it toward `[web] terminal_night_tint` or `[web] terminal_day_tint`, as percentages from 0 (the palette background, the default) to 100 (the tint). Each tint is a `#rgb` or `#rrggbb` colour; when enabled, the defaults are a dark warm brown at night and a warm white by day.

### Palette sources and licenses

The adopted page and terminal palettes use only the published colours in these sources; the light/dark pairs and dashboard semantic-role mappings are adaptations, not new colour variants. Every palette's ordinary page and default terminal text has at least 4.5:1 WCAG contrast in both modes. Selected text reads at 4.5:1 too, on the page and in terminals, in every palette and mode: it is drawn on the palette's selection colour, unchanged, in whichever of the palette's text and background colours reads better on it; where neither reaches 4.5:1 (Catppuccin Latte's published selection, white on rose, is 2.34:1; Tokyo Night Day's 3.28:1; Solarized's and some ANSI colours on the default, Nord and Contrast selections by night), that colour moves toward black or white until it does. In a terminal this colour replaces every selected cell's own (dim, bold, ANSI, inverse, true-colour), with or without the focus.

- **Rosé Pine (Dawn/Main):** [Alacritty colour source](https://github.com/rose-pine/alacritty) and [MIT license](https://github.com/rose-pine/alacritty/blob/main/LICENSE), copyright Rosé Pine. Retain the copyright and permission notice.
- **Dracula (Alucard Classic/Classic):** [official syntax highlighting specification](https://draculatheme.com/spec), [terminal MIT notice](https://github.com/dracula/alacritty/blob/master/LICENSE), copyright 2018 Dracula Theme, and [specification MIT notice](https://github.com/dracula/spec/blob/master/LICENSE), copyright 2020 Dracula Theme. The official site repository's README declares MIT; its linked LICENSE file was not retrievable when this section was written on 2026-12-19, so both available notices are cited here.
- **Gruvbox (light/dark, medium):** [canonical theme source](https://github.com/morhetz/gruvbox/blob/master/colors/gruvbox.vim), attribution to morhetz, with the [MIT/X11 declaration](https://github.com/morhetz/gruvbox/blob/master/README.md#license). Retain that attribution and license designation.
- **Everforest (light/dark, medium):** [published palette](https://github.com/sainnhe/everforest/blob/master/palette.md), [terminal mapping](https://github.com/sainnhe/everforest/blob/master/colors/everforest.vim), and [MIT license](https://github.com/sainnhe/everforest/blob/master/LICENSE), copyright 2019 sainnhe. Retain the copyright and permission notice.
- **Catppuccin (Latte/Mocha):** [Alacritty colour source](https://github.com/catppuccin/alacritty) and [MIT license](https://github.com/catppuccin/alacritty/blob/main/LICENSE), copyright 2021 Catppuccin. Retain the copyright and permission notice.
- **Tokyo Night (Day/Night):** [official Kitty sources](https://github.com/folke/tokyonight.nvim/tree/main/extras/kitty), attribution to Folke Lemaitre, and the root [Apache-2.0 license](https://github.com/folke/tokyonight.nvim/blob/main/LICENSE). The generated Kitty files also carry an MIT header; both notices are retained here. The dashboard palette mapping is a modification of those published files, with no colour value changed; Apache notice and modification-attribution requirements apply.

**Team mail in the chat view.** A card's chat view (the header's `Terminal | Chat` switch) shows the member's own mail between the transcript's items, by time: one row per mail with both of its ends, `<sender> → <recipients>` (the card's member muted, the other party in the accent colour; a sender of another team with its team, `Nestor · perf`; more than three recipients as the first two and `+N`, all of them in the tooltip), its kind, `#id`, time and subject; a click opens the body (plain text). A chip gives what the store records: `answered #<id>` when a later mail of the thread went the other way, `acked` (a mail that went out: `acked by <who>`), and `waiting` for a mail that came in and has neither. A `msg` tool call whose result names a shown mail's `#id` is left out of its tool group: the row stands for it. The bridge reads the mail (`mail_of` for the attached member, never another member's) at most every 2 s, and only while the card shows its chat view.

## Speech input in a terminal card

Each terminal card has a microphone button, a toggle: a click (or Space or Enter on the focused button) turns it on, and it stays on, a solid red button with a gentle pulse, until the next click turns it off; releasing the pointer, moving the focus or leaving the page does not stop it. While it listens the card shows the words as they are heard in a line above the terminal, and nothing goes to the terminal. Turned off, the final text is pasted into that card's terminal (as a bracketed paste when the program asks for one) without a newline: you read it and press Enter. The browser's recogniser ends by itself now and then (after a silence, or at its time limit); while the button is on, the page starts a new one and keeps the text heard so far, so the paste holds everything said since the button was turned on, in order. If recognisers end at once (within 1 s, with nothing heard) 3 times in a row, the browser is refusing, and the button turns off and says so; a recogniser that cannot start turns it off as well. Only one card listens at a time; turning on another turns the first off, which pastes its text, and a card that closes drops what it heard. A failure (the microphone refused, no network, no microphone, the service or the language not allowed) turns the button off, is said in that line, and what was heard until then is pasted; silence is not a failure.

A card whose CLI has a chat view opens in it: the header's switch (a terminal and a speech bubble, **Terminal** and **Chat**) goes to the terminal and back, and the page keeps the last choice made there per team and member, in this browser. A plain shell, and a card whose bridge offers no chat view, shows the terminal and no switch. When a card opens, its terminal stays blank until the bridge has said whether there is a chat view (its first frame; 300 ms after the link opened at the latest), so the terminal does not show first. For a member on another host that host answers first, over SSH ([managed.md](managed.md)), so its terminal may show for a moment before the chat view. While the CLI waits for an answer that only the terminal can give (a permission prompt, a question), the chat view has a bar above the composer, `<Name> is waiting for you in the terminal`, with **Open terminal**. Such a card has its microphone in the chat composer, not in the header. There, dictation goes into the composer's box at the cursor as it is heard, and stays there to be edited: nothing is pasted into the terminal and nothing is sent. While it listens, the button is red, with a level meter and a timer beside it. The composer's round button is **Send**; while the member works and the box is empty it is **Stop**, which sends the CLI's interrupt key where the CLI's adapter declares one, and is off while the CLI asks for something that the key would decline. A message sent while the member works shows as **Queued** until the transcript has it, with **Send now** where the adapter declares how: Claude Code and Codex are interrupted and take it at once; agy holds it until its turn ends, and **Send now** (its Alt-M) sends all it holds into the running turn, to be read after the current step (a draft typed in agy's own box goes with them).

**File paths in the chat view.** A file path in the transcript's text (a message of yours or of the member, an opened mail, an opened tool call's input and result, an opened notice; in prose, a code span, a code block or a table) is a link, by the terminal's rule for what a path is, with its `:line`, less what is prose (two plain words or numbers with one slash and no extension, `and/or`, `1/2`, and a lone `/word` such as the slash command `/model`, are text; so is a member's name, one the page knows or `<Member>.<word>` for a sub-agent, `Venus.overlay`, and a name whose would-be extension has a capital letter, unless a path before it in the message gives it a folder): a dotted underline, the text otherwise as it is. A click, or Enter on the focused link, opens the file in the member's file card as a path in the terminal does; a click that ends a selection of text opens nothing. A name without a folder (`lib.proof.lean`) is the file beside the nearest path before it in the same message that has one, and the link's tooltip gives the path it opens; with no such path it is a relative path like any other. A relative path means the copy its author meant: several checkouts hold the same one. The bridge takes the file that the member's own latest tool call or message up to that one names (an absolute path that ends in the relative one, also as `<machine>:/path`, or in a call a relative path after `cd DIR`, `git -C DIR` or in the call's own directory; for a path in the terminal, the latest call so far); with none, the file in the member's working directory. When that is not there either, or what names it last names a file that is gone or on another machine, or does not say its directory, the card says so (`cannot tell which copy of ... is meant`) and no other copy is opened. In a text the member did not write (yours, a mail it received) only the working directory counts. The card shows the file's full path. A Markdown link whose target is a file (`[label](file:///abs/path#L99-L107)`, or a path without a scheme, with `#L<n>`, a range of lines or `:<n>`) and a bare `file:///` URL open the file the same way, at the first line named. A file that does not open says why in the link's tooltip and in the card's note.

**References in the chat view.** A `#` with 3 to 9 digits in the same text (`#9502`) is a link to its task or mail, opened in an overlay at the reference: [References in the chat view](#references-in-the-chat-view).

**The last prompt.** While the latest message a person typed to the member (from the composer or in the terminal; not a mail, a notice or a message still queued) is scrolled out of the transcript's view, a slim bar over the transcript's top edge shows its first two lines as plain text (Markdown's marks left out, a code block as its first line of code, each line cut at the bar's width) and its age at the right; a click, or Enter on it, scrolls to that message and flashes it once (no flash with reduced motion). The bar comes and goes without moving the transcript, and there is none while that message is in view or when the loaded transcript has no such message.

**prompt.md.** Left of the composer's microphone is **Write the prompt in prompt.md** (a document with a pencil), for a prompt that is longer than a box is good for. It opens the member's prompt draft in a card over the chat view: a large monospace text box, **Preview** (the text as rendered Markdown), **Insert** and **Close without inserting**. What the composer holds is appended to the file first and the composer is cleared, so nothing is lost. **Insert**, the card's **×**, Esc and ⌘/Ctrl+Enter put the card's text into the composer in place of what is there, empty the file and close the card; an empty text inserts nothing. **Close without inserting** leaves the text in the file for the next opening. Nothing is sent before **Send**, which delivers the whole text as one message (one paste and one Enter). A text of more than 12 lines shows in the composer as its first 3 lines and a chip, `prompt.md · 148 lines · 6.2 KB`, with **Show all** (the whole text in the box) and **Edit** (back into the card).

The draft is a real file, so it survives a reload and can be written in any editor: `<DASTEAM_HOME>/prompts/<topic>/<member>/prompt.md` (team and member in lower case) on the host of the team's bridge, also for a member whose CLI runs on another host. The card shows the path. The card writes its text to the file a moment after the last key. When the file changes on disk while the card is open, the card follows it if its own text has no change that is not yet written; otherwise it keeps its text and says `changed on disk`, with **Reload** (the file's text) and **Keep mine** (the card's text over the file). The member's bridge names the file (`/prompt/<NAME>`: read, and write with the version read, as a file card saves); the page sends the member and the text, never a path. The bridge opens each directory under its home without following a link, refuses a file that is a link, not UTF-8 text or over 256 KiB, and makes the directories (mode 0700) and the file (0600) on the first write. Writing needs `[web] as`, as editing a file does.

**Prompt history.** The composer keeps the prompts a person sent to that member: what this browser sent from the composer (in the browser's local storage, per card) merged by time with the typed prompts of the loaded transcript, so it also holds what was typed in the terminal or sent from another browser. Mail, notices and task notifications are not history. It holds the newest 200, without immediate duplicates; an entry of more than 20,000 characters is kept cut, and says so.

- **Up and Down.** Up, with the caret on the first line of the box (wrapped lines count) and no modifier held, shows the previous entry, the caret at its end; Down on the last line shows the next, and past the newest it returns the draft that was in the box when stepping began, its text and caret as they were. Elsewhere in a text of several lines the arrows move the caret as always. A recalled entry that is as it came, the caret still at its end, steps on at once in both directions, as in a shell, also when it has several lines; once the caret was moved (a click, Left or Right) the arrows move the caret again and step from the first and last line only. With text in the box that was typed, Up steps only through the entries that contain every word of it (case ignored), newest first, as in the fish shell; with an empty box it steps through all of them. While stepping, a quiet line under the box says where one is, counted from the newest: `history 3 of 57 · Esc returns to your draft`, or `history 2 of 9 matching 'gateway' · …`; when nothing matches it says `no history matching '…'`. Esc returns the draft. Editing a recalled entry makes it the new draft; history is not changed, and Enter sends as usual.
- **The list.** Alt+↑ (Option+↑ on a Mac) in the box, or the clock button beside the microphone (**Search prompt history**), opens the history as a list over the composer, growing upward from its top edge and as wide as it: eight rows, more by scrolling. The box becomes the query field, starting with the text it held; that draft is kept aside. Every word of the query must occur, case ignored, in any order. A row is the entry's first line with the match marked, `+n lines` for a longer entry, and its age; when the match is further down, that line follows the first. Up and Down move the selection; Enter, Tab or a click puts the selected entry in the box as the draft and closes the list: it is **not** sent. Esc, the button again, or a press outside closes the list and restores the draft and the caret. While the list is open **Send** is off (a query is never sent); **Stop** is not. One list is open at most.

Nothing of it acts while the box holds a text from prompt.md under its chip, while the prompt.md card is open, or while an input method composes. The page takes no key that a browser uses for itself. No key hint stands under the box: Send's hover title says `Enter sends · Shift+Enter new line`, and the history button's names Alt+↑ and ↑.

The page uses the browser's own `SpeechRecognition`; dasteam stores and sends no audio. Chrome sends the audio to Google's speech service and Safari to Apple's. The browser needs a secure context: `https` (a `tailscale serve` HTTPS name) or `localhost`; over plain `http` to another name the button is disabled and its title says so. Firefox has no speech recognition, so there the button is disabled and says so. `[web] speech_lang` sets the language as a BCP 47 tag (`"de-DE"`); unset, the browser's language is used. A bad value keeps the default and is reported.

## Remote access and security

The page listens on localhost unless given a host. It answers only requests whose `Host` names a local host, the host it listens on, or a name in `allowed_hosts`, so a web page elsewhere cannot read the mailbox through a browser (DNS rebinding). Writing from the page (clearing alerts, answering questions) needs the server's token, which only the page itself can read, and an `Origin` the page accepts (CSRF).

To open the page from your phone or another machine over Tailscale, put a tailnet proxy in front of the local port (for example `tailscale serve`) and add the tailnet's names: `allowed_hosts = ["*.ts.net"]`. In a VS Code terminal, opening the printed link forwards the port out of a container.

## Owner questions

An architect or manager asks the owner (`[web] as`) for a decision only the owner can make:

```bash
msg ask-owner "Ship the API change this week?" --options yes,no,later --task 12
msg ask-owner --file question.md --options yes,no,later --task 12
```

The question is a message of kind `owner_question` in the asker's team; its state (`owner_questions`: waiting on the owner or on the agent, answered, withdrawn, or sent for discussion) moves in the same transaction as each message of its exchange.

- The page shows them as **question cards**, one per asker with its open questions, oldest first: an amber border and header, `Question · <asker>`, the count when more than one, the team and the age. The card is directly above the asker's terminal card, and follows it when it is moved, opened or closed; when that card is not on the page (closed, or its team not selected), or the asker has none, it is at the top of the column with the Team card. On a phone the question cards come first. The card is not part of the saved [layout](#layout): it cannot be moved, sized or closed, and it leaves when its last question is answered, withdrawn or sent for discussion.
- The header's **Questions** badge counts those waiting on you, as does the browser tab's title (`(2) dasteam`). The badge pulses once when a question arrives or is replied to; nothing pops up or takes the keyboard. A click on it brings the first such card into view and focuses its first control.
- Question bodies and replies render as safe Markdown (reusing the dashboard's vendored viewer stack with raw HTML disabled and remote images forbidden so question text never triggers a network fetch; links stay clickable links).
- `msg ask-owner` and `msg ask-owner --reply` preserve newlines, read multi-line Markdown from `--file PATH` or stdin (`-` or piped/redirected), and refuse any unbroken prose paragraph over 400 characters (exit 64) with a one-line hint to structure the question (decision first, short context bullets, options with consequences, default). Optionless monitor notices (`options=[]`) are exempt.
- **Answer** with one of its options (default yes and no) and optional text: the asker gets a `decision` mail (a sub-agent that is gone: its parent) and the question closes.
- **Ask back** with text alone: the asker gets a `question` mail and the question waits on the agent, which answers with `msg ask-owner --reply <id> "..."`; then it waits on you again.
- **Discuss** closes the dashboard question and sends its original asker an actionable message to present the question and options in its CLI's interactive discussion. If that session is unavailable, the message remains in its mailbox until it returns.
- **Monitor terminal notices** (`managed_pane_permission`, `managed_pane_limit`, `managed_pane_login`, [managed.md](managed.md#pane-watching)) are raised by `dasteam.monitor` with no options: the card shows the member, host, quoted untrusted terminal line and `dasteam managed attach NAME`, with an **OK** button (and no option, Discuss or follow-up controls), because the owner handles the prompt directly in the terminal. Clicking **OK** closes the notice without waking the monitor or managers (even if the monitor already withdrew it) and prevents the monitor from re-filing that prompt episode; otherwise the monitor withdraws the notice automatically once the prompt clears. Unmanaged sessions in plain terminals are not covered yet (step 2: Claude Code's `Notification` hook).
- The asker (or its parent) may withdraw it (`msg ask-owner --withdraw <id> "answered in chat"`). `msg ask-owner --list` shows the open ones.
- The question text is at most `inline_body_limit` (4 KB) and never cut: details go in a file it names.

## The job menu

Right-click a job in the Queue section (on a phone or tablet: hold a finger on it for half a second) for a menu on that job:

- **Priority**: `high`, `medium`, `low`, the classes of `queue prio`, with the current one marked. One click moves the job; the row changes with the next snapshot.
- **Cancel job…**: a confirmation names the job and its label (**Cancel job** or **Keep**), then cancels it as `queue cancel` does.

The menu is offered only for a queued or running job, and only with `[web] as` set. Esc, a click outside, scrolling or resizing closes it; an error shows in the menu. A plain click on the row still opens the job's details.

The person at the page acts as the owner: they may change any job's class, and their raise to `high` needs no architect's approval. The change is recorded under the `[web] as` name like a CLI change ([queue.md](queue.md#priorities-approval-and-exclusive-shards)), with the reason "the owner's decision on the dashboard". These rights come only from the page, behind its token and `Origin` check ([Remote access and security](#remote-access-and-security)). `queue prio <job> high --who <owner>` on the CLI does not grant them: that name gets ordinary rights (its own jobs only, and a raise to `high` waits for an architect).

The page sends `POST /api/jobs/prio` `{"id", "prio"}` and `POST /api/jobs/cancel` `{"id"}`. Responses:

| Code | When |
|---|---|
| 200 | done |
| 400 | a malformed request, an unknown class, no `[web] as`, or a change the queue refuses (for example, raising a job with exclusive shards) |
| 403 | no or stale token, or a foreign `Origin` |
| 404 | no such job |
| 409 | the job has ended, or already has that class |

## What the marks mean

| Mark | Where | Meaning |
|---|---|---|
| `★ ◆ · ◇ ▫` | roster | architect, manager, developer, reviewer, operator (none for a plain member) |
| `[free L7=1,L6=2]`, `[free 0]`, `[standby]` | roster | free slots by level ([team.md](team.md#levels-and-free-slots)) |
| `[>= NNm]` | roster | the status is stale |
| `[down: usage limit, resets 17:00 PST]` | roster | the CLI stopped on a failure ([team.md](team.md#members-down-and-takeover)) |
| `◔ ▤ ✎ ⊘ ⇠ ⇡ ◆ ≡ ⋯ ? ↯ ⚙` | jobs | what a job's ready shards wait for ([scheduling.md](scheduling.md#the-scheduler)); hover for words |
| `◔` `▤` | machine details | backpressure: CPU throttled, memory reclaim |
| `offline` | Machines | no heartbeat for 30 s (the row stays an hour) |
| `◆` / `◇` | jobs, hosts | exclusive job (outlined: approval pending or denied); host held by / draining for an exclusive shard |
| `high?`, `excl?`, `excl✗`, `excl-` | `queue list` | approval pending; denied; lapsed |
| bold / grey `ᵈ`, `✓ ✗ …`, `↓` | PRs | ready / draft; required checks passed, failed, pending; stacked on another PR |

## `dasteam top`

```bash
dasteam top                     # live, every 5 s
dasteam top --topic solver      # one team's members, messages and alerts beside the whole queue
dasteam top --once --plain      # one snapshot without colour or glyphs
```

It shows the same sections in a terminal: the QUEUE line splits used memory into shards, services, local servers and the rest, and the workers line marks a host without heartbeats `offline`; PR numbers are terminal hyperlinks. `dasteam alerts [--topic T] [--resolve ID]` lists or dismisses alerts.

The header displays the Unicode wordmark ([branding.md](branding.md)) only on a UTF-8 TTY, falling back to plain `DasTeam` in pipes, non-UTF-8 locales (`LC_ALL`, `LC_CTYPE`, `LANG`), or `TERM=dumb`. To force plain ASCII `DasTeam` even on a UTF-8 TTY (for terminal fonts without Mathematical Alphanumeric glyphs), pass `--plain`, set `DASTEAM_PLAIN_BRAND=1`, or set `plain_brand = true` in `config.toml`:

```toml
plain_brand = true
```
