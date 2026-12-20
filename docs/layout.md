# Dashboard layout

The dashboard is a set of cards that the user sizes and places, in columns the user adds and removes. The width of the window never moves a card; when the cards do not fit the window, the page scrolls.

## Cards

A card is a section of the page with a header, a body and a size. Its width is its column's; its height is its own.

| Card | Min width | Min height | Content |
|---|---|---|---|
| Queue | 520 px | 200 px | jobs, workers, the predictor line |
| Team (roster) | 340 px | 160 px | the navigator ([below](#team-roster-as-a-navigator)) |
| Messages | 340 px | 200 px | the full list, filtered |
| Tasks | 340 px | 160 px | the full list |
| Alerts | 340 px | 120 px | the full list |
| PRs | 340 px | 120 px | the watched PRs |
| Terminal (one per member) | 660 px | 240 px | the member's tmux session |
| File | 480 px | 240 px | the file viewer |

- **Sizing.** A column's width is dragged at its right edge, a card's height at its bottom edge. Neither goes below the minimum.
- **Natural height.** A card the user has not sized takes its content's height, up to the window's height (a terminal card: 420 px). The minimums in the table are the lower bound of dragging a card's bottom edge, or the content's own height when that is less: a short list is never held open with empty space below it. Once dragged, its height is fixed and saved.
- **Scrolling inside.** A card whose content is larger than the card scrolls inside, vertically and, for wide content (the queue's job table), horizontally. Its header stays in place.
- **Scrolling the page.** The page scrolls when the columns' widths together exceed the window, or a column's cards together exceed its height. The scrollbars appear only then.
- **Full lists.** Messages, Tasks and Alerts show every entry the filters leave; the list scrolls in its card.

## Placement

The user places every card.

- **Columns.** The page is a row of columns, each a stack of cards. A column is as wide as the user made it, at least its widest card's minimum (and at least 340 px).
- **Moving a card.** Dragging a card's header moves it to any column and any place in that column (on a touch screen after a long press). A line shows where it lands. A move never fails for lack of room, since the page scrolls.
- **Adding a column.** The **+ Column** button in the page's header adds an empty column, 340 px wide, at the right end. While empty it shows a drop zone saying "drop a card here".
- **Empty columns.** An empty column disappears, and the columns to its right shift left. A column that becomes empty goes at once, whatever emptied it: a move, a card's **×**, the file card closing, a card `[web] layout` no longer names, a terminal card removed with its member. Only a column added with **+ Column** stays while it is empty, until a card lands in it or the next move ends.
- **Hidden cards.** `[web] layout` names the cards shown ([dashboard.md](dashboard.md#settings-web)); a card not shown is not placed. An open terminal card whose team is not shown (another team selected, a reload before its team's first snapshot, a shell's host offline) stays in its column, off the page: a column holding only such cards waits off the page with them, and is back where it was, with its width and its cards' order and heights, when they are shown again. A card that comes in by the shortest column goes to a column on the page.
- **A card shown again** (a card `[web] layout` names again, a terminal card opened again) goes back to its last column and position, at its last height. When that column is gone, or the card was never placed in this browser, it goes to the end of the shortest column (the leftmost of equals); a terminal card goes below the roster card ([Terminal cards](#terminal-cards)). The file card goes next to the terminal card it was opened from ([Terminal cards](#terminal-cards)).

## Team roster as a navigator

The Team card lists the members and leads to their terminals; it holds no terminal itself.

- **Rows.** One row per member: name, role, CLI and model, last seen, status. Sub-agents fold under their parent.
- **Managed members.** In a managed team shown (the selected one, or each in the all-teams view, while the page has the token), a member's row also shows its session state (running, exited, no session) and a terminal mark, filled while its terminal card is open. A managed member that is not on the roster (stopped, or never joined) has a row too, after the others.
- **Asleep members.** Members whose CLI does not run are dimmed and folded under `▸ N asleep` at the end of the team; whether a team's fold is open is kept per browser. Each keeps its **Start** button. **Remove** is available on its row and exited terminal card, asks to confirm the member's name, and refuses an active member with the backend's reason. On success both the row and terminal card disappear with the next managed snapshot.
- **One list.** The roster is one list, whatever the card's width.
- **Click.** A click on a managed member's row opens its terminal card, or brings it into view and gives it the keys when it is open. A click on another row does nothing.
- **Kept across refreshes.** The roster is keyed by team and member: a snapshot updates the rows in place and moves only those whose place changed, so it does not flicker.

## Terminal cards

A terminal card is a view of a member's tmux session ([managed.md](managed.md#terminals-on-the-web-page)): opening and closing it never starts or ends the member.

1. **Open.** A click on the member's roster row adds its terminal card in the roster's own column, directly below the roster card, after the terminal cards already directly below it, so they stack in the order they opened. When the Team card is not shown, the card goes to the end of the shortest column, like any other card. A terminal card closed before reopens in its last place, at its last size, while that column is there. The card attaches to the session and takes the keyboard.
2. **Header.** The member's name and session state, its last activity, **Files**, the lifecycle buttons (**Start**, **Stop**, **Restart**, with **fresh**, and **Reset**), and the **×**.
3. **Size.** The terminal's columns and rows follow the card's size: resizing the card or its column resizes the terminal.
4. **Close.** The **×** detaches and removes the card. The member's session keeps running, and other viewers stay attached.
5. **Exited session.** The card stays, shows the exit status, and offers **Start**.
6. **Member removed.** The card is removed with the member, and so is what the browser saved of it.

A plain shell's card ([managed.md](managed.md#plain-shells)) is a terminal card of the same kind, `term:<team>/_shell-<N>` in the saved state (no member's key starts with `_`): it opens where a member's would (1) when its shell is opened, and is placed, sized, moved and kept like one. It differs in being open exactly while its shell runs: its **×** ends the shell, and a shell gone takes its card and what the browser saved of it with it. While its team's host is offline, its card waits with its place kept.

Several terminal cards can be open at once, in any columns. The file viewer that **Files** or a path in a terminal opens is the file card, sized and moved like the others; it does not take the keys from the terminal it was opened from. It opens directly below that terminal card, in its column; when the terminal card is the top card of its column, at the top of the column to its right (to its left when that column is the rightmost; directly below it when it is the only column). It keeps its last height. While it is open it stays where it is: a link in it, or a file opened from another terminal card, shows there.

## Saved state

The whole arrangement is one record per browser (`localStorage`, `dasteam-layout`):

- the columns in order, each with its width and its cards in order; a card that was sized has its height; an empty column added with **+ Column** is marked kept;
- the last place (column, position, height) of each card that is not shown;
- the open terminal cards, by team and member, so they reopen after a reload, and when their team is shown again after another.

The record is the browser's, shared by its tabs: a change in one tab is the others' at once (the `storage` event), so a tab never saves the record it loaded over a newer one, and a terminal card closed in one tab closes in the others. The file card is the tab's own: its place is in the record, but only the tab that shows it takes it out (when it closes, or opens anew next to its opener); the other tabs leave it in place, off their pages. So tabs that show different cards (a file card open in one, a narrow tab beside a wide one, a tab whose snapshot has not arrived) agree on the record and settle: after a change, no tab writes it again. The selected team is the tab's ([dashboard.md](dashboard.md)).

A record of another form (an older page's) is not used: the browser starts from the default.

- **Default.** For a new browser: two columns sharing the window's width to the pixel, less the vertical scrollbar (whose room the page keeps, scrolling or not), so the page does not scroll sideways unless a card's minimum width needs more (the Queue's 520 px, a terminal's 660 px); the first with Team, Queue and PRs, the second with Messages, Tasks and Alerts, less the cards `[web] layout` does not name. No terminal card is open.
- **Reset layout**, in the page's header immediately before **+ Column**, restores the default arrangement; the open terminal cards stay open, placed as when they open.

## Phone

A page at most 760 px wide has one column, as cards in the page's flow at their natural height: the Team roster, and under it the open terminal cards, full width, with no sizing and no dragging. The other cards open as popups behind the header's buttons, and the file card is a bottom sheet. The phone neither changes nor uses the saved arrangement.

## Implementation

- **The model.** Functions of the record in the page, each returning a new record: `layoutDefault`, `layoutReconcile` (the cards shown: those not shown leave, keeping their places, `layoutHide`; those shown come in, `layoutShow`), `layoutMove`, `layoutTidy` (the empty columns, applied by each function that can empty one), `layoutAddColumn`, `layoutSizeColumn`, `layoutSizeCard`, `layoutOpen`, `layoutForget`, `layoutReset`, `layoutLoad`, and `layoutPhone` for a phone's column; the minimum sizes are `CARD_MIN`. Node tests drive them (`tests/test_layout.py`), and the keyed roster with its terminal cards (`tests/test_terminal_cards.py`).
- **Applying.** `layoutUpdate` brings the record to the cards shown, saves it when it changed, and `applyLayout` places the cards: a card keeps its node and moves only when its column or its place in it changed (the longest run already in order stays: `layoutOrder`, which the keyed roster uses for its rows too), so an open terminal keeps its connection and scrollback. A card not shown waits in a hidden area. A Node test drives it with a small DOM.
- **Dragging.** Sizing and moving use pointer events; a long press on touch takes the job menu's `LONG_PRESS_MS` and `PRESS_SLOP_PX`, and while a card is dragged the finger does not scroll the page. Each change is saved when the pointer is let go.

## Not in this design

- Arrangements kept on the server or shared between browsers.
- Moving cards when the window's width changes.
