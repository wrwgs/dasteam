# Dashboard layout

Status: design (owner request, 12-17). The page today has a fixed layout: the Terminals section across the top, then two columns at 60/40 filled from `[web] layout`, one column below 980 px, and popups on a phone. This design replaces the fixed columns with a layout computed from the page's width. The user can resize its columns and move its sections, and the page remembers both per column count. The same page then works on a wide monitor, a laptop and a phone.

## Model

- **Sections.** Terminals, Team, Queue, PRs, Tasks, Alerts and Messages, plus the file panel while it is open. Each has a **minimum width**: Terminals 660 px (80 terminal columns and the card's frame), the file panel 480 px, Queue 520 px, and the others 340 px. Each also has a **weight**, a fixed estimate of its usual height (Terminals 3, Queue 3, Team 2, Messages 2, the others 1). The weight balances the columns without measuring them, so the layout depends on the width alone.
- **Columns.** The page has `n` columns, each with a width fraction. The fractions of the `n` columns sum to 1, and no column is narrower than the widest minimum among its sections.
- **Arrangement.** For each `n`, the arrangement is the ordered list of sections in each column, together with the columns' fractions.

## The column count

`n` is the largest count for which the page's arrangement for `n` fits the page's width at its columns' minimum widths, gaps included. The arrangement is the saved one, else the automatic one below. Sections that are hidden, such as Terminals when the selected team is not managed, take no column. A page at most 760 px wide keeps today's phone mode: one column, with sections as popups behind the header's buttons.

The layout is recomputed when the page's width changes, and applied only when the result differs: a different `n`, or columns that no longer fit. A change in a section's height never moves anything. A section keeps its DOM node when it moves, so an open terminal keeps its connection, its scrollback and its focus.

## The automatic arrangement

For each `n`, in this order:

1. Terminals, when shown, takes the first column.
2. Each other section goes, in the configured order (`[web] layout`, below), to the column with the least total weight that is wide enough for it. Ties go to the leftmost column.
3. The fractions give each column its minimum width, and the rest of the page's width is shared in proportion to the columns' weights.

On a wide page, this puts the Queue to the right of the Terminals. On a page with room for two columns, it gives the layout of today.

## The file panel

When the page has room for one column more than its sections need, at the panel's minimum width, the open file panel is the last column: it takes space from the other columns instead of covering them. Otherwise it overlays the right edge, as it does now. Its resize handle sets its fraction in either case.

## User changes

- **Resizing.** A handle between two columns moves the boundary between them, within both columns' minimum widths. A double-click on the handle returns those two columns to the automatic fractions.
- **Moving a section.** A section's header is a drag handle. Dropping it in another column, or between two sections, moves it there; a line shows where it will land. A drop that would leave a column narrower than the section's minimum width is refused, and the line says so. On a touch screen, a long press on the header starts the drag.
- **Remembered.** Each change saves the arrangement for the current `n` in the browser (`localStorage`, `dasteam-layout`, keyed by `n`). The page uses a saved arrangement whenever it has `n` columns again, so a large monitor, a laptop and a phone each keep their own. A section the saved arrangement lacks (a new section, or Terminals for a newly managed team) is added as in the automatic arrangement. **Reset layout**, in the header's menu, removes the saved arrangement for the current `n`.

## Settings

`[web] layout` keeps its meaning and becomes the default of the arrangement for two columns:

- `left` and `right` are the two columns' sections;
- `top` sections go first in the first column;
- a section listed in neither is hidden, as now.

The order of the lists is also the configured order of step 2, for every `n`. The setting stays optional: without it, the order is Team, Queue, PRs, Tasks, Alerts, Messages.

## Implementation

- **`layoutPlan(width, sections, saved)`**, a pure function in the page, returns `n` and each column's sections and width. It takes the page's width, the shown sections with their minimum widths and weights, and the saved arrangements. A Node test drives it, as the other page tests do: the column count across widths, the automatic arrangement, saved arrangements and their repair, and the file panel's column.
- **`applyLayout(plan)`** builds the column elements of `main` and moves sections into them. It moves only the sections whose column or position changed.
- **Resize and drag** use pointer events, as the file panel's resize handle does, and save through one function.
- **Recomputation** runs from a `ResizeObserver` on the page, at most once per animation frame, and also when a section is shown or hidden.

## Cost

Computing the plan is linear in sections times columns, and it runs once per change of the page's width. A plan equal to the one applied moves nothing.

## Not in this design

- Moving sections when their height changes (owner, 12-17: width only for now).
- Arrangements kept on the server or shared between browsers.
- Several Terminals columns, for example one card per column on a very wide page.
