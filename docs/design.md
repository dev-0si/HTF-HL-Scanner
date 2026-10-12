# HTF High/Low Scanner --- Design Specification

**Document:** `design.md`\
**Project:** HTF Scanner Project\
**Phase:** 5.10 --- Design Integration\
**Status:** Design decisions through Q90 locked\
**Purpose:** Authoritative UI/UX specification for implementation\
**Theme:** Dark-first, with global light-theme support\
**Primary dark theme:** `#0B1F3A`

------------------------------------------------------------------------

## 1. Document Status and Scope

This document consolidates the UI/UX decisions locked during the HTF
Scanner design process.

It covers:

-   Global application shell
-   Navigation
-   Header and system status
-   Theme handling
-   HTF scanner layout
-   Timeframe controls
-   Filters
-   Scanner results table
-   Ranking and sorting
-   Realtime event behavior
-   Event/cluster details
-   Event detail drawer
-   Chart integration
-   Liquidity, OI and turnover presentation
-   Data-quality states
-   Loading, empty and error states
-   Responsive/mobile behavior
-   Accessibility
-   Performance expectations
-   Component/data mapping
-   Implementation guidance

### Locked-decision rule

Decisions recorded as locked must not be reopened unless a later
technical constraint creates a genuine implementation conflict or makes
the decision materially impossible.

This document is a design integration document. It does not replace the
locked technical/product decisions from Parts 5.1--5.8.

------------------------------------------------------------------------

# 2. Product Design Principles

## 2.1 Beginner-friendly flexibility

The interface should be easy to understand without preventing advanced
users from accessing useful information.

Use:

-   sensible defaults
-   progressive disclosure
-   clear labels
-   compact advanced controls
-   expandable technical information
-   persistent user preferences where appropriate

Avoid:

-   unnecessary configuration before first use
-   jargon without context
-   oversized dashboard cards
-   hidden critical system states
-   visually overwhelming controls

## 2.2 Scanner-first experience

The HTF scanner answers:

> **What is happening now?**

The primary experience is therefore the live scanner, not a generic
analytics dashboard.

## 2.3 Clear hierarchy

The interface should communicate information in this order:

1.  What market is affected?
2.  What event occurred?
3.  Which timeframe?
4.  Where is price relative to the HTF level?
5.  Is the market sufficiently liquid / active?
6.  Is the data current and healthy?
7.  What additional technical information is available?

## 2.4 Realtime without visual noise

Realtime updates should feel immediate but calm.

Use:

-   subtle temporary highlighting
-   temporary `NEW` indicators
-   stable ranking positions
-   clear connection/data-quality status

Do not use:

-   flashing rows
-   aggressive animations
-   automatic scrolling
-   constant table reshuffling

## 2.5 Authority separation

The scanner/backend remains authoritative for:

-   scanner calculations
-   event generation
-   ranking
-   liquidity metrics
-   OI
-   turnover
-   clustering
-   event lifecycle
-   data quality
-   provider health

The frontend is responsible for presentation, interaction and local
display filtering.

------------------------------------------------------------------------

# 3. Application Architecture

The HTF Scanner is one page/tool within a larger multi-page application.

The shared application shell is persistent across routes.

Current navigation structure:

1.  Home
2.  Charts
3.  Tools
4.  Events

The **Tools** item does not have a dedicated landing page.

Clicking **Tools** opens a small floating submenu containing the three
scanner tools.

Global settings are accessed through the far-right gear and are not a
sidebar page.

A main Home page is the post-sign-in destination.

------------------------------------------------------------------------

# 4. Global Application Shell

## 4.1 Sidebar

The sidebar is on the left.

### Expanded state

Show:

-   small application logo
-   application name
-   navigation icons
-   navigation text

### Collapsed state

Show:

-   icons only

The explicit behavior is:

> **Text normally, icon only when collapsed.**

Recommended width:

-   approximately 220--240px expanded

The sidebar should have:

-   a visually distinct background shade
-   minimal border/divider
-   collapse arrow on the sidebar edge

The collapse state should be remembered.

## 4.2 Sidebar branding

Use:

-   small logo
-   application name

Branding should be compact and not dominate the scanner.

## 4.3 Navigation order

The locked primary order is:

**Home → Charts → Tools → Events**

Sidebar labels should be names only; do not add descriptions under the
labels.

## 4.4 Active navigation state

The active page should use:

-   subtle background highlight
-   subtle left-side accent

Avoid excessive glow or animation.

## 4.5 Tools submenu

Tools opens a small floating submenu beside the Tools item.

If the sidebar is collapsed:

-   clicking Tools opens the floating submenu immediately
-   do not require the sidebar to expand first

The submenu contains the three scanner tools.

## 4.6 Sidebar footer

Include:

**Help / Documentation**

No Settings item is placed in the sidebar.

## 4.7 Mobile navigation

On mobile:

-   sidebar becomes a slide-out navigation drawer
-   retain the same navigation hierarchy
-   avoid duplicating navigation in the main content area

------------------------------------------------------------------------

# 5. Global Header

## 5.1 Header dimensions

Recommended standard height:

-   approximately 64--72px

The header remains fixed while the page content scrolls.

Use a subtle divider below the header.

## 5.2 Header title

Display:

-   page name
-   short contextual description

Example:

**HTF High/Low Scanner**\
Forex + Crypto Perpetuals

## 5.3 Home header

Home may use the same standard header with a contextual welcome message.

## 5.4 UTC clock

The UTC clock is always visible in the global header.

Position:

-   far right
-   near global settings

## 5.5 Realtime connection status

Realtime connection status is **not** displayed globally on every page.

It is displayed only on scanner pages.

Scanner status may include:

-   LIVE
-   RECONNECTING
-   OFFLINE

Other pages show the UTC clock but do not need scanner connection
status.

## 5.6 Header controls

Header controls are contextual.

Simple page controls may appear in the header.

Detailed scanner controls remain inside the scanner page.

------------------------------------------------------------------------

# 6. Global Settings

## 6.1 Access

Settings are global and accessed through a gear icon in the
far-right/global settings area.

There is no user/account control in the application shell.

## 6.2 Settings drawer

Clicking the gear opens a right-side settings drawer.

Recommended width:

-   approximately 360--400px

Close behavior:

-   outside click
-   Escape key

Simple settings apply immediately.

Complex settings may use explicit:

-   Save
-   Apply

controls.

## 6.3 Theme

The application supports dark and light themes.

The selected dark theme foundation is:

**`#0B1F3A`**

The actual application uses **one theme toggle button only**.

Do not place separate visible "Dark" and "Light" labels around the
toggle.

Theme comparison labels may be used in design/mockup documentation only.

Theme switching should use a short transition:

-   approximately 150--250ms

The theme setting is global and applies across every page.

------------------------------------------------------------------------

# 7. Content Layout

Use a hybrid content-width strategy.

Use full width when the information benefits from horizontal space,
especially:

-   scanner tables
-   charts
-   event analysis

Use constrained width where it improves readability, especially:

-   explanatory text
-   settings content
-   instructional states

Visual density should be:

**Balanced**

The scanner should fit substantial information without becoming visually
cramped.

------------------------------------------------------------------------

# 8. HTF Scanner Page

## 8.1 Primary structure

The scanner opening layout is:

1.  Compact summary
2.  Main control/filter area
3.  Active filter chips
4.  Results table
5.  Event detail drawer when selected

The scanner should not resemble a generic KPI dashboard.

## 8.2 Compact summary

Summary metrics are small and compact.

Example:

-   Active Events: 27
-   Clusters: 6
-   Markets: 1,842

Avoid large dashboard cards that consume excessive vertical space.

The summary provides orientation, not analysis.

------------------------------------------------------------------------

# 9. Timeframe Controls

Supported HTFs are exactly:

-   1Y
-   6M
-   3M
-   M
-   W
-   D
-   4H

Provide individual buttons plus:

**All**

Final control set:

**All / 1Y / 6M / 3M / M / W / D / 4H**

## 9.1 Default

First-use default:

**All**

After the user changes the timeframe:

-   remember the user's last selection

------------------------------------------------------------------------

# 10. Scanner Controls

## 10.1 Symbol search

Provide a symbol search field.

Placeholder example:

`Search symbol...`

## 10.2 Market type

Use tabs:

-   All
-   Forex
-   Crypto

## 10.3 Event type

Use buttons:

-   All
-   High
-   Low

## 10.4 Ranking

Provide a sort/ranking control.

Default ranking:

**Scanner relevance**

Column sorting is also supported.

## 10.5 Result count

Result count is always visible.

Examples:

-   `27 events`
-   `Showing 1–10 of 27 events`

## 10.6 Manual refresh/reconciliation

Provide a small manual refresh/reconciliation button.

This is not normal polling.

Normal realtime operation uses WebSocket delivery with REST used for
initial state/reconciliation as defined by the technical architecture.

## 10.7 More Filters

Show the most important filters by default.

Additional controls are placed behind:

**More Filters**

When expanded:

-   expand downward within the page
-   do not navigate away
-   do not replace the scanner

## 10.8 Active filter chips

Active filters are displayed as compact chips.

Examples:

-   `Crypto ×`
-   `OI > $500K ×`
-   `Turnover > $1M ×`

The user can remove filters directly from their chips.

## 10.9 Clear Filters

Show **Clear Filters** whenever filters are active.

Filters persist according to the existing application state/preferences
architecture.

------------------------------------------------------------------------

# 11. Scanner Results Table

## 11.1 Desktop

Desktop uses a table layout.

The table should be information-rich while remaining easy to scan.

## 11.2 Locked column order

The main table order is:

1.  Symbol
2.  Event
3.  Timeframe
4.  Price / Level
5.  Distance
6.  Liquidity
7.  OI
8.  Turnover
9.  Age
10. Status

## 11.3 Symbol presentation

Show:

-   symbol
-   small market badge

Example:

`BTCUSDT  [Crypto]`

## 11.4 Event presentation

Use:

-   event icon
-   event text

Example:

`↑ High Break`

or

`↓ Low Break`

Do not rely on color alone to distinguish event types.

## 11.5 Timeframe presentation

Show both:

-   compact abbreviation
-   human-readable name

Example:

`D · Daily`

## 11.6 HTF level

Display:

-   HTF level price
-   directional visual indicator
-   HIGH/LOW label

Example:

`$67,530  (HIGH)`

The directional indicator should be subtle and should not be the sole
semantic signal.

## 11.7 Price

Show:

-   current price
-   distance from HTF level

The primary table distance metric is percentage.

Example:

`$68,432` `+1.24%`

## 11.8 Distance

Show percentage distance from the HTF level.

Absolute distance may be exposed in the event drawer.

## 11.9 Liquidity, OI and Turnover

All important market-quality metrics remain available in the main
desktop table.

They should be compact.

On smaller screens these metrics may be condensed.

## 11.10 Number formatting

Use compact number notation:

-   `1.28B`
-   `532M`
-   `421K`

Exact values can be shown in the event drawer or tooltip/detail
presentation.

## 11.11 Event age

Show relative age:

-   `12s`
-   `4m`
-   `2h`

The age should be updated periodically rather than every second.

Recommended behavior:

-   approximately 10--30 second update cadence where appropriate

The exact event timestamp is available in the drawer.

## 11.12 Status

Use:

-   status dot
-   status text

Examples:

-   green dot + `Active`
-   warning dot + `Stale`
-   reconnecting state
-   disconnected state

Status should not depend on text color alone.

------------------------------------------------------------------------

# 12. Table Sorting

Sorting supports:

**Ascending → Descending → Default**

The third state returns to:

**Scanner relevance**

This prevents users from becoming trapped in a manually sorted state.

------------------------------------------------------------------------

# 13. Row Interaction

## 13.1 Row click

The entire row is clickable.

Clicking anywhere on the row opens the event detail drawer.

## 13.2 Hover

Desktop row hover uses:

-   subtle highlight

Avoid strong hover effects.

## 13.3 Selected row

When an event drawer is open:

-   keep the originating row in a subtle selected state

This preserves the relationship between the table and drawer.

## 13.4 Column visibility

Provide a:

**Columns**

control.

Users may choose which optional columns are visible.

Column visibility should not remove the core scanner identity/context
required to understand a result.

------------------------------------------------------------------------

# 14. Realtime Event Behavior

## 14.1 New events

When a new event arrives:

-   show a subtle temporary visual highlight
-   optionally show a temporary `NEW` indicator

Do not flash the row.

## 14.2 Ranking stability

New events remain in their calculated scanner ranking position.

They do not automatically jump to the top simply because they are new.

This avoids disrupting the user's current scan position.

## 14.3 NEW indicator

The `NEW` indicator is temporary.

It disappears after a short period.

It should not remain permanently until the user opens the event.

## 14.4 No automatic scrolling

Realtime updates should not automatically move the user's viewport.

------------------------------------------------------------------------

# 15. Clusters

Clusters use expandable rows.

A cluster row should communicate:

-   that multiple related events are grouped
-   approximate event count
-   timeframe context where applicable
-   current cluster status

Expanding a cluster reveals the related events.

The expanded content should reuse existing scanner row/event components
where practical.

------------------------------------------------------------------------

# 16. Event Detail Drawer

## 16.1 Desktop

Clicking an event opens a right-side drawer.

Target width:

**approximately 400px**

The scanner remains visible behind the drawer.

## 16.2 Mobile

On mobile the drawer can become:

-   full-screen

This avoids trying to fit a 400px desktop panel into a narrow viewport.

## 16.3 Drawer hierarchy

The drawer prioritizes:

1.  Event identity
2.  Human-readable summary
3.  Current event/status context
4.  Chart
5.  Event information
6.  Technical details
7.  Navigation/actions

## 16.4 Drawer header

Header shows:

-   symbol
-   market badge
-   event type
-   timeframe
-   temporary NEW indicator where applicable

Example:

`BTCUSDT  [Crypto]` `HIGH · D`

Then a short event summary:

`Daily High detected near $67,530`

## 16.5 Human-readable explanation

Provide a short plain-English explanation.

The explanation should answer:

-   what happened
-   why it matters at a high level

Do not produce a large wall of technical text.

## 16.6 Technical details

Technical information is inside a collapsible:

**Technical Details**

section.

It should not dominate the initial drawer view.

## 16.7 Event metadata

Expose:

-   event timestamp
-   last update timestamp

Full lifecycle information may be available through technical details if
required by the underlying event model.

## 16.8 Drawer navigation

Provide:

-   Previous
-   Next

Also support keyboard arrow navigation where practical.

The navigation should operate over the current scanner result set/order.

## 16.9 Drawer actions

Keep MVP actions focused.

Primary useful actions include:

-   View Chart
-   Open Full Analysis, if/when the full-analysis route exists

Avoid adding unnecessary symbol/account actions to the MVP drawer.

------------------------------------------------------------------------

# 17. Event Chart

## 17.1 Placement

Place the chart below the human-readable explanation.

The user should first understand the event before interpreting the
chart.

## 17.2 Initial timeframe

The chart initially uses the timeframe that generated the event.

Example:

A Daily event opens initially on the Daily chart.

## 17.3 Interaction

Support:

-   zoom
-   pan
-   crosshair

Do not attempt to reproduce a complete TradingView-style interface
inside the scanner drawer.

## 17.4 HTF level visualization

The detected HTF level is shown on the chart.

Use:

-   horizontal level marker
-   event annotation

The chart should make the relationship between the event and HTF price
level visually clear.

------------------------------------------------------------------------

# 18. Event Information Section

The drawer should expose the key event/market values in a compact
information section.

Typical fields include:

-   HTF Level
-   Current Price
-   Distance to Level
-   Liquidity
-   Open Interest
-   Turnover

The presentation should be label/value based and easy to scan.

------------------------------------------------------------------------

# 19. Data Quality

The application uses these data-quality states:

-   FRESH
-   STALE
-   RECOVERING
-   DISCONNECTED
-   INVALID

## 19.1 Fresh

Display:

-   normal scanner state
-   clear healthy status

## 19.2 Stale

Stale data must never silently appear current.

When stale:

-   show a prominent warning
-   visually distinguish affected results
-   communicate that the displayed values may not represent the current
    market

## 19.3 Recovering

Communicate that the system is attempting to restore current data.

The scanner may remain visible if useful, but freshness must be clear.

## 19.4 Disconnected

Communicate the loss of realtime connectivity.

Provide a recovery action where appropriate.

## 19.5 Invalid

Invalid data must not be presented as trustworthy current scanner
output.

The UI should explain that the data cannot currently be relied upon.

------------------------------------------------------------------------

# 20. System and Provider Health

Provider health and system health need UI treatment.

The scanner must communicate meaningful degradation instead of silently
failing.

The visual system should distinguish:

-   normal realtime operation
-   degraded/recovering operation
-   disconnected operation
-   invalid/unusable data

Health indicators should be concise and contextual.

------------------------------------------------------------------------

# 21. Loading State

Loading uses skeletons that match the actual scanner layout.

Do not replace the scanner with a generic spinner-only screen.

Skeletons should represent:

-   summary metrics
-   filters
-   table rows
-   key columns

This preserves layout stability and reduces perceived latency.

------------------------------------------------------------------------

# 22. Empty State

When no results match the current filters:

Explain:

-   no events currently match the selected criteria

Provide a clear recovery action:

**Clear Filters**

Where appropriate, suggest broadening the timeframe or filters.

Do not imply that the scanner itself is broken.

------------------------------------------------------------------------

# 23. Error State

The error state should explain the problem in plain language.

Example concept:

`Scanner temporarily unavailable.`

Provide a recovery action:

**Retry**

If the issue is specifically realtime connectivity, communicate that the
scanner is reconnecting.

------------------------------------------------------------------------

# 24. Responsive Design

## 24.1 Desktop-first

Desktop is the primary design target.

The full information-rich scanner table is optimized for desktop widths.

## 24.2 Mobile

Mobile uses a simplified presentation.

Do not redesign the entire scanner into a fundamentally different
product.

Instead:

-   preserve the same hierarchy
-   simplify secondary controls
-   move secondary filters into Filters
-   condense market metrics
-   use cards/simplified rows where a full table becomes impractical
-   allow the event drawer to become full-screen

## 24.3 Mobile controls

Primary controls remain easy to access.

Secondary controls move into a:

**Filters**

interface.

## 24.4 Mobile navigation

Use a slide-out navigation drawer.

------------------------------------------------------------------------

# 25. Accessibility

The UI should be usable without relying on color alone.

Use combinations of:

-   text
-   icons
-   labels
-   status indicators
-   shape/position

Interactive elements require clear focus states.

Keyboard support should include:

-   sidebar navigation
-   filter controls
-   table row selection
-   drawer close with Escape
-   Previous/Next event navigation
-   expandable cluster rows
-   expandable Technical Details
-   theme/settings controls

Hover should never be the only way to discover information.

Buttons and controls should have accessible names.

------------------------------------------------------------------------

# 26. Animation and Motion

Use motion sparingly.

Appropriate motion:

-   theme transition: approximately 150--250ms
-   drawer open/close
-   temporary NEW/highlight transition
-   filter expansion

Avoid:

-   flashing
-   pulsing critical indicators unnecessarily
-   constant row movement
-   automatic scrolling
-   large animated dashboard effects

Realtime should feel fast because data is current, not because the
interface is constantly moving.

------------------------------------------------------------------------

# 27. Performance and Perceived Latency

The UI should support the product requirement of near-zero perceived
latency.

Key principles:

-   render initial scanner state quickly
-   use skeletons that preserve layout
-   use WebSocket realtime updates
-   use REST for initial state and reconciliation
-   avoid normal frontend polling
-   filter active data locally where appropriate
-   update only affected rows/components where practical
-   avoid expensive full-table rerenders for each event
-   keep animations short and lightweight
-   preserve table scroll position during realtime updates

The backend remains authoritative for scanner state and calculations.

------------------------------------------------------------------------

# 28. Frontend/Backend Responsibility Mapping

  UI area                        Primary source/authority
  ------------------------------ --------------------------------
  Scanner calculations           Backend
  Event generation               Backend
  Event lifecycle                Backend
  Ranking/relevance              Backend
  Liquidity                      Backend
  Open Interest                  Backend
  Turnover                       Backend
  Clustering                     Backend
  Data quality                   Backend
  Provider health                Backend/system
  Realtime delivery              WebSocket
  Initial/reconciliation state   REST
  Active UI filters              Frontend
  Table presentation             Frontend
  Column visibility              Frontend preference/state
  Drawer state                   Frontend
  Theme                          Global frontend setting
  Sidebar collapsed state        Persistent frontend preference

------------------------------------------------------------------------

# 29. Reusable UI Components

Recommended reusable component families:

### Shell

-   `AppShell`
-   `Sidebar`
-   `SidebarNavItem`
-   `ToolsSubmenu`
-   `GlobalHeader`
-   `GlobalSettingsDrawer`
-   `ThemeToggle`
-   `UtcClock`

### Scanner

-   `ScannerSummary`
-   `ScannerToolbar`
-   `MarketTabs`
-   `EventTypeControl`
-   `TimeframeControl`
-   `FilterPanel`
-   `FilterChip`
-   `RankingControl`
-   `ColumnVisibilityControl`
-   `ManualRefreshButton`
-   `DataQualityIndicator`

### Results

-   `ScannerTable`
-   `ScannerRow`
-   `ClusterRow`
-   `EventTypeIndicator`
-   `TimeframeDisplay`
-   `MarketBadge`
-   `MarketMetrics`
-   `StatusIndicator`
-   `EventAge`

### Event detail

-   `EventDrawer`
-   `EventHeader`
-   `EventSummary`
-   `EventChart`
-   `EventInformation`
-   `TechnicalDetails`
-   `EventNavigation`

### States

-   `ScannerSkeleton`
-   `ScannerEmptyState`
-   `ScannerErrorState`
-   `ConnectionState`
-   `DataQualityBanner`

------------------------------------------------------------------------

# 30. Visual Language

## 30.1 Dark theme

Primary dark foundation:

**`#0B1F3A`**

The overall appearance should be:

-   professional
-   calm
-   technical
-   readable
-   modern
-   high information density without clutter

Use layered navy/charcoal surfaces for hierarchy.

## 30.2 Semantic accents

Use restrained semantic accents for:

-   positive/active states
-   warnings
-   errors
-   selected states
-   interactive controls

Do not make the interface dependent on color alone.

## 30.3 Typography

Prioritize:

-   high readability
-   clear numeric alignment
-   strong hierarchy
-   compact table labels

Numerical data should use consistent formatting and alignment.

------------------------------------------------------------------------

# 31. Final Scanner Interaction Flow

A typical user flow is:

1.  Sign in.
2.  Land on Home.
3.  Open Tools.
4.  Select the HTF High/Low Scanner.
5.  Scanner loads with **All** timeframe selected on first use.
6.  Compact summary shows current scanner context.
7.  User searches a symbol or selects Forex/Crypto.
8.  User optionally selects an event type.
9.  User selects a timeframe.
10. User optionally expands More Filters.
11. Active filters appear as chips.
12. Results update without requiring page reload.
13. New realtime events receive a subtle temporary NEW/highlight state.
14. Existing ranking position remains stable.
15. User clicks an entire row.
16. Event drawer opens while scanner remains visible.
17. Drawer shows symbol/event/timeframe and a plain-English summary.
18. Chart shows the event timeframe and HTF level.
19. User can inspect event information and Technical Details.
20. User can move Previous/Next through scanner results.
21. User closes the drawer and returns to the same scanner context.

------------------------------------------------------------------------

# 32. Locked Design Decisions Through Q90

The following decisions are explicitly locked.

### Global shell

-   Left sidebar
-   Expanded sidebar shows text + icons
-   Collapsed sidebar shows icons only
-   Sidebar approximately 220--240px
-   Sidebar collapse arrow on edge
-   Sidebar state remembered
-   Compact logo + application name
-   Navigation order: Home → Charts → Tools → Events
-   Active page uses background + subtle left accent
-   Tools opens floating submenu
-   Collapsed Tools opens submenu without expanding sidebar
-   Help/Documentation in sidebar footer
-   No Settings item in sidebar
-   No user/account control in shell
-   Mobile uses slide-out navigation

### Header

-   Approximately 64--72px
-   Fixed while scrolling
-   Subtle divider
-   Page name + short description
-   Contextual Home welcome
-   UTC clock always visible
-   Scanner connection status only on scanner pages
-   Contextual page controls

### Settings/theme

-   Global gear at far right
-   Right-side settings drawer approximately 360--400px
-   Outside-click/Escape close
-   Immediate simple settings; Save/Apply where needed
-   Dark foundation `#0B1F3A`
-   One unlabeled theme toggle in actual application
-   Theme globally accessible from any page
-   150--250ms theme transition

### Scanner

-   Focus on "what is happening now"
-   Compact summary, not oversized dashboard cards
-   Default timeframe: All
-   Remember changed timeframe
-   Exact HTFs: 1Y, 6M, 3M, M, W, D, 4H
-   Individual timeframe buttons + All
-   Symbol search
-   All/Forex/Crypto tabs
-   All/High/Low event controls
-   Scanner relevance as default ranking
-   Result count always visible
-   Manual refresh/reconciliation button
-   Important filters visible; More Filters expands downward
-   Active filter chips
-   Clear Filters whenever active
-   Filters persist
-   Desktop table
-   Mobile simplified/card presentation

### Table

-   Symbol + market badge
-   Event icon + text
-   Timeframe abbreviation + full name
-   HTF level + directional indicator + HIGH/LOW
-   Current price + percentage distance
-   Liquidity/OI/Turnover available in main desktop table
-   Metrics condensed on smaller screens
-   Compact number notation
-   Relative event age
-   Periodic age updates
-   Status dot + text
-   Column order: Symbol → Event → Timeframe → Price/Level → Distance →
    Liquidity → OI → Turnover → Age → Status
-   Sorting: ascending → descending → default
-   Entire row clickable
-   Subtle hover
-   Subtle selected state
-   Columns control

### Realtime

-   Subtle temporary new-event highlight
-   Temporary NEW indicator
-   No flashing
-   New events retain calculated ranking position
-   No automatic scrolling

### Clusters

-   Expandable rows

### Event drawer

-   Right-side drawer
-   Approximately 400px desktop width
-   Full-screen option on mobile
-   Symbol + event + timeframe in header
-   Human-readable summary first
-   Short explanation
-   Chart below explanation
-   Technical Details collapsible
-   Event timestamp + last update timestamp
-   Previous/Next navigation
-   Keyboard navigation where practical
-   Focused MVP actions

### Chart

-   Opens on event timeframe
-   Zoom, pan, crosshair
-   HTF horizontal level marker
-   Event annotation
-   Not a full TradingView-style charting replacement

### Data quality

-   FRESH
-   STALE
-   RECOVERING
-   DISCONNECTED
-   INVALID
-   Stale data is never silently presented as current
-   Affected results are visibly distinguished
-   System/provider health is surfaced

### States

-   Skeleton loading matching scanner layout
-   Helpful empty state + Clear Filters
-   Plain-language error + Retry
-   Reconnecting state when appropriate

### Responsive

-   Desktop primary
-   Mobile simplified rather than completely redesigned
-   Secondary controls move into Filters
-   Drawer becomes full-screen on mobile

------------------------------------------------------------------------

# 33. Implementation Notes

The implementation should preserve the separation between:

-   application shell
-   scanner state
-   backend-authoritative scanner data
-   realtime transport
-   presentation state
-   global settings

The shared application shell should remain persistent across routes so
that:

-   sidebar state is preserved
-   theme is global
-   settings are global
-   navigation remains consistent
-   scanner navigation does not cause unnecessary shell reinitialization

The scanner should be implemented as a focused product surface rather
than a generic dashboard template.

The existing visual design direction remains the foundation. The
generated mockup accompanying this document is a visual reference for
the locked decisions; it does not override this textual specification.

------------------------------------------------------------------------

# 34. Design Reference

A high-fidelity visual mockup should accompany this document as a
separate image asset.

Recommended filename:

`htf-scanner-design-mockup.png`

The mockup should demonstrate:

-   dark theme
-   global shell
-   scanner controls
-   compact summary
-   full scanner table
-   event drawer
-   chart
-   mobile layout
-   loading state
-   empty state
-   error state
-   reusable control language

------------------------------------------------------------------------

# 35. Completion Status

**Phase 5.10 design integration is ready to move into implementation
planning after final project-level review.**

The decisions through **Q90** are incorporated and treated as locked.

No additional design questions are required before creating the first
implementation-oriented version of the scanner UI.
