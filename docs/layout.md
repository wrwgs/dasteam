# Dashboard layout

Status: implemented (owner request, 12-17; dasteam #152). The page had a fixed layout: the Terminals section across the top, then two columns at 60/40 filled from `[web] layout`, one column below 980 px, and popups on a phone. This design replaces the fixed columns with a layout computed from the page's width. The user can resize its columns and move its sections, and the page remembers both per column count. The same page then works on a wide monitor, a laptop and a phone. The Terminals section has since become part of the Team section (owner, 12-17).

## Model

- **Sections.** Team, Queue, PRs, Tasks, Alerts and Messages, plus the file panel while it is open. Each has a **minimum width**: the file panel 480 px, Queue 520 px, and the others 340 px. Each also has a **weight**, a fixed estimate of its usual height (Queue 3, Team 2, Messages 2, the others 1). The weight balances the columns without measuring them, so the layout depends on the width alone.
- **Team with terminals.** While the selected team is managed, the Team section carries its members' terminals ([docs/managed.md](managed.md#terminals-on-the-web-page)). Its minimum is then 660 px (80 terminal columns and the row's frame) and its weight 5 (the terminals' 3 and its own 2), and it is shown even when `[web] layout` leaves it out.
- **Columns.** The page has `n` columns, each with a width fraction. The fractions of the `n` columns sum to 1, and no column is narrower than the widest minimum among its sections.
- **Arrangement.** For each `n`, the arrangement is the ordered list of sections in each column, together with the columns' fractions.

## The column count

`n` is the user's column count while it fits, else the largest count for which the page's arrangement for `n` fits the page's width at its columns' minimum widths, gaps included. The arrangement is the saved one, else the automatic one below.

- **The user's count** (owner, 12-17) is the number of columns of the user's saved arrangement, a spanning column counting its span. While that arrangement fits the width it is taken, even when the width would allow more columns; the user adds a column by a drop at the right edge (below). Its saved arrangement is taken first, with or without the Team span as it was saved; when it does not fit, the user's count with another arrangement that fits.
- **Narrower.** When the user's count does not fit, the page plans the largest smaller count that fits, as without it, with that count's own saved arrangement; the user's count and arrangement are kept and come back when the width allows them.
- **No choice.** Without a saved choice, the count is the width's, as above. Sections that are hidden take no column. A page at most 760 px wide keeps today's phone mode: one column, with sections as popups behind the header's buttons.

The layout is recomputed when the page's width changes, and applied only when the result differs: a different `n`, or columns that no longer fit. While the same sections are shown, with the same minimums and weights, the automatic arrangement applied stays as long as its `n` does and it fits, so a change of width alone moves sections only then. A change in a section's height never moves anything; the width is the window's, so a scrollbar that appears does not count. A section keeps its DOM node when it moves, so an open terminal keeps its connection, its scrollback and its focus.

## The automatic arrangement

For each `n`, in this order:

1. Team with terminals takes the first column.
2. Each other section goes, in the configured order (`[web] layout`, below), to the column with the least total weight that is wide enough for it: with the section in it, the columns still fit the page's width at their minimums. Ties go to the leftmost column. When no column is wide enough, the section goes to the lightest one, and the arrangement does not fit.
3. The fractions give each column its minimum width, and the rest of the page's width is shared in proportion to the columns' weights.

On a wide page, this puts the Queue to the right of the terminals. On a page with room for two columns, it gives the layout of today.

## The Team span

On a wide page the Team section with terminals spans two adjacent columns, and its members are in two member columns, so twice as many terminals are in view.

- **When.** A section may have a **span** (Team with terminals: 2). Spanning, its minimum is that many of its own and the gaps between them (2 × 660 + 14 px), and it counts as that many columns in `n`. The plan first looks for a count at which the arrangement fits with the section spanning, and with no other section in its column; only when none fits does it plan without the span, as before. So Team spans exactly when two member columns fit in what is left of the page beside the other sections in one column (with the Queue shown: from 1900 px), and keeps spanning on any wider page; the other sections fill the remaining columns as before. Width only: nothing is measured.
- **Arrangements.** A saved arrangement for `n` is used with the span when it has one column fewer than `n` (the spanning column stands for two), without it when it has `n`. A drop that would put another section into the spanning column is refused, and the line says so.
- **Member columns.** Inside Team, each top-level roster entry is in one member column, whole: its sub-agents, its terminal and its Start button stay in its row. By default the entries alternate in team order (the first left, the second right, ...). Dragging an entry's line to the other member column moves it there; the choice is kept per browser (`localStorage`, `dasteam-roster-cols`, by team and member) and applies whenever the team spans again.
- **Asleep members.** Each member column folds its own asleep members at its end, under its own `▸ N asleep` toggle; the toggles open and close together, as the team's one choice ([docs/managed.md](managed.md#terminals-on-the-web-page)). A member's column does not depend on whether it is asleep, so falling asleep or waking moves nobody to the other column.
- **Stability.** A member column is never rebalanced by height. A refresh keeps every node of the roster (keyed rendering: `setChildren`, `layoutOrder`); a member whose terminal is open keeps the member column it had, even when a new member changes the alternation, and takes its own column when its terminal closes. Only a change of the span (the page's width) or the user's drag moves an open terminal, as a section move does, keeping its node.
- **Narrow pages.** Below the span's width, one member column as before; the phone layout is unchanged.

## The file panel

The open file panel (at least 480 px) is the last column: the page narrows beside it, and the sections are laid out in the rest of the width, so a terminal stays visible and usable while a file is shown. When the rest is narrower than one column's minimum, it is one column below its minimum rather than hidden behind the panel. Its resize handle sets its width (kept per browser), and the layout follows it. On a phone it stays a bottom sheet.

## User changes

- **Resizing.** A handle between two columns moves the boundary between them, within both columns' minimum widths. A double-click on the handle returns those two columns to the automatic fractions.
- **Moving a section.** A section's header is a drag handle. Dropping it in another column, or between two sections, moves it there; a line shows where it will land. A drop that would leave a column narrower than the section's minimum width is refused, and the line says so. On a touch screen, a long press on the header starts the drag.
- **Removing a column.** A column that a drop leaves empty is removed at the drop: the columns to its right shift left, keeping their widths' fractions, and the result is saved for the new count, which becomes the user's.
- **Adding a column.** While a section is dragged and it fits in one more column at the right (with its own column removed when it leaves it empty), a zone appears at the right edge of the columns; dropping it there appends a column with it, saved for the new count, which becomes the user's. When one more column does not fit the width, there is no zone.
- **Remembered.** Each change saves the arrangement for its `n` in the browser (`localStorage`, `dasteam-layout`, keyed by `n`), and the user's count (`dasteam-layout-count`): a change at the user's count, a change that removes or adds a column, or the first change sets it to the change's `n`; a change made at a smaller count the width forced keeps it. The page uses a saved arrangement whenever it has `n` columns again, so a laptop narrower than the user's count keeps its own arrangement beside the user's. A section the saved arrangement lacks (a new section) is added as in the automatic arrangement, and a section it holds that is not shown is left out; a saved arrangement that then leaves a column empty is not used. **Reset layout**, in the filter row beside the theme button and shown while the current `n` has a saved arrangement, removes it; when it is the user's count's, the user's count goes too, and the width's count applies.

## Settings

`[web] layout` keeps its meaning and becomes the default of the arrangement for two columns (when both columns have sections):

- `left` and `right` are the two columns' sections;
- `top` sections go first in the first column;
- a section listed in neither is hidden, as now.

The lists in order (`top`, `left`, `right`) are also the configured order of step 2, for every `n`. The setting stays optional: its default is `left = ["team", "prs", "tasks"]`, `right = ["queue", "alerts", "messages"]`, so the order is Team, PRs, Tasks, Queue, Alerts, Messages.

## Implementation

- **`layoutPlan(width, sections, saved)`**, a pure function in the page, returns `n`, each column's sections and width, and where the file panel goes. It takes the page's width, the shown sections with their minimum widths and weights (Team with terminals marked `first`; the open file panel with its width), and the arrangements by `n` (the saved ones, `[web] layout`'s for two columns, and the one applied, as above). A Node test drives it, as the other page tests do: the column count across widths, the automatic arrangement, saved arrangements and their repair, and the file panel's column.
- **`applyLayout(plan)`** builds the column elements of `main` (one per plan column; a spanning column is one element) and moves sections into them, and gives the Team section's span to the roster (`rosterSpan`). It moves only the sections whose column or position changed (within a column, the longest run already in order stays: `layoutOrder`, which the keyed roster uses for its rows too). A column's width is its `flex` grow, so the columns keep their proportions while the browser's width differs from the plan's by a scrollbar. A Node test drives it with a small DOM.
- **Resize and drag** use pointer events, as the file panel's resize handle does, and save through one function (`layoutSave`), which also keeps the user's count. A drop's arrangement is `layoutResult` (empty columns removed, its count and why it cannot be), the new column's zone `layoutZone`; `layoutPlan` takes the user's count as its fourth argument. A Node test drives the drops on a small DOM. A long press on touch takes the job menu's `LONG_PRESS_MS` and `PRESS_SLOP_PX`; while a section is dragged, the finger does not scroll the page.
- **Recomputation** runs from a `ResizeObserver` on the page, at most once per animation frame, and also when a section is shown or hidden.

## Cost

Computing the plan is linear in sections times columns, and it runs once per change of the page's width. A plan equal to the one applied moves nothing.

## Not in this design

- Moving sections when their height changes (owner, 12-17: width only for now).
- Arrangements kept on the server or shared between browsers.
- More member columns than two, or member columns for a Team section without terminals.
