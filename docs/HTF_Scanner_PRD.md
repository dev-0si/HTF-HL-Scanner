# HTF High/Low Scanner --- Complete Tool #1 PRD

**Document:** `HTF_Scanner_Tool1_PRD.md`\
**Part:** 5.9 --- Complete Tool #1 PRD\
**Status:** IMPLEMENTATION-READY / LOCKED\
**Project:** HTF Scanner Project\
**Tool:** Tool #1 --- HTF High/Low Scanner\
**Design integration:** Incorporated from finalized `design.md`
decisions through Q90\
**Coding status:** NOT STARTED

------------------------------------------------------------------------

## 1. Purpose

This document is the consolidated implementation-ready Product
Requirements Document for Tool #1 --- the HTF High/Low Scanner.

It consolidates the finalized decisions from:

-   Part 5.1 --- MEXC Liquidity
-   Part 5.2 --- MEXC Futures API / WebSocket Market Data
-   Part 5.3 --- REST vs WebSocket / Historical / Live Data
-   Part 5.4 --- Provider Health & Failover
-   Part 5.5 --- Backend / Collector Hosting
-   Part 5.6 --- Database
-   Part 5.7 --- Frontend
-   Part 5.8 --- Deployment
-   Finalized design integration from `design.md`

The purpose of this document is to provide a single source for
implementation and developer handoff.

### 1.1 Consolidation rule

Obsolete alternatives from the earlier design process are removed from
this document.

The implementation must follow the final decisions here rather than
earlier exploratory alternatives.

A decision marked **LOCKED** must not be reopened unless implementation
exposes a genuine technical incompatibility or a new verified technical
fact makes it impossible.

------------------------------------------------------------------------

# 2. Product Definition

## 2.1 Tool purpose

The HTF High/Low Scanner identifies live price crossings of the most
recently completed higher-timeframe candle's High and Low reference
levels.

It monitors the defined HTF universe and turns valid crossings into
persistent scanner events.

The scanner is designed to answer:

> **What is happening now?**

## 2.2 Core event model

There are four final event outcomes:

1.  HIGH BREAK
2.  HIGH SWEEP
3.  LOW BREAK
4.  LOW SWEEP

An event begins when price crosses a reference level.

The final classification is determined by where the HTF candle closes
relative to that level.

## 2.3 Market universe

### Forex

The finalized project universe supports:

-   maximum 40 Forex-side instruments
-   Gold and selected indices may be included in this Forex-side
    universe

### Crypto

The scanner supports:

-   MEXC Futures perpetual instruments subject to the availability checks
    below
-   discovered dynamically rather than from a permanently hard-coded
    symbol list

MEXC instrument availability requires active status, public API availability,
and a non-null MEXC symbol. These are availability checks, not qualification
rules. Instrument qualification uses only user-entered thresholds in Section
7.

The scanner must use normalized instrument identities rather than
relying only on exchange symbol strings.

------------------------------------------------------------------------

# 3. HTF Timeframes

The scanner supports exactly these seven canonical HTFs:

  Identifier   Meaning
  ------------ --------------
  `1Y`         Yearly
  `6M`         Six months
  `3M`         Three months
  `M`          Monthly
  `W`          Weekly
  `D`          Daily
  `4H`         Four-hour

## 3.1 Calendar-period rule

`1Y`, `6M`, and `3M` are calendar periods.

They are not rolling periods.

## 3.2 Reference candle

For each instrument and timeframe:

-   the most recently completed HTF candle becomes the new reference
    candle
-   this occurs regardless of whether that completed candle broke the
    previous candle's level
-   the reference High and reference Low are derived from that completed
    candle

------------------------------------------------------------------------

# 4. Event Detection

## 4.1 HIGH BREAK

A HIGH BREAK occurs when:

1.  price crosses above the previous HTF High
2.  the HTF candle subsequently closes above that High

## 4.2 HIGH SWEEP

A HIGH SWEEP occurs when:

1.  price crosses above the previous HTF High
2.  the HTF candle subsequently closes below that High

## 4.3 LOW BREAK

A LOW BREAK occurs when:

1.  price crosses below the previous HTF Low
2.  the HTF candle subsequently closes below that Low

## 4.4 LOW SWEEP

A LOW SWEEP occurs when:

1.  price crosses below the previous HTF Low
2.  the HTF candle subsequently closes above that Low

------------------------------------------------------------------------

# 5. Live Event Lifecycle

## 5.1 Immediate crossing

Live price crossing is detected immediately.

The scanner does not wait for a lower-timeframe candle close to detect
the crossing.

A cross is defined as a live price tick moving across the reference
level.

There is:

-   no lower-timeframe candle-close requirement
-   no penetration threshold

## 5.2 Completed event display

The Event column displays outcomes recorded after a candle completes. Live
crossings remain internal until close; the table does not display a pending
outcome.

## 5.3 Resolution

At HTF candle close:

-   crossing above a High + close above = HIGH BREAK
-   crossing above a High + close below = HIGH SWEEP
-   crossing below a Low + close below = LOW BREAK
-   crossing below a Low + close above = LOW SWEEP

## 5.4 Persistence

The first valid cross creates one active event.

Repeated recrosses do not create duplicate events.

An event remains active until the relevant HTF candle closes.

High and Low events are independent.

One HTF candle can therefore produce both a High event and a Low event.

## 5.5 Event history

Events are chronological records.

Previous events are never overwritten.

Historical events remain available for event-history functionality.

Liquidity changes do not delete historical events.

Liquidity qualification/status is a separate layer from event identity.

## 5.6 Initial metric values and event trends

Each event stores initial Open Interest, Turnover, and Liquidity values, with a
noted-at time for each value. Capture the live Open Interest and Turnover values
when the event is created. A later Scan never replaces these initial values.
Keep them fixed until the event expires; a new event receives a new baseline.

At event creation, snapshot the user's Liquidity threshold as a labeled
placeholder: **threshold (no live depth yet)**. Its noted-at time is the event
creation time. Show a dash in the scan-table Liquidity cell, with no arrow or
percentage, until live depth arrives. When depth first arrives during the event,
replace the placeholder with that first live depth value as the fixed baseline
and note its arrival time. Never reset that live baseline. If depth never
arrives before expiry, keep the labeled threshold placeholder in the drawer and
the dash in the cell. Ignore depth that arrives after expiry.

The trend comparison point is always the event's initial value. Do not use a
rolling value or a 5-minute window for this comparison. Update the displayed
trend live as current metric data changes.

The initial-value trend feature does not change the 100-symbol live depth cap.
How to refresh Liquidity for symbols outside that cap remains an open question.

------------------------------------------------------------------------

# 6. Cluster Model

Clusters are 2 or more previous-completed-candle HTF High/Low levels from the
same instrument, with price within the user-defined radar threshold, subject
to level-to-level tolerance. They only tell the user that HTF levels are ahead; they
communicate nothing else and are not tied to live cross events.

Cluster formation uses connected proximity/chain logic:

-   an item may join a cluster when it is within the configured
    tolerance of at least one cluster member
-   connected or overlapping groups consolidate into one cluster

Only areas within the user-adjustable radar distance threshold are shown;
all other areas are hidden. Distance is measured from current price to the
nearest level in the area, or is zero when price is inside the area range.

Clusters are computed live in memory with no database writes. If no usable
price is available, there is no cluster. When a new HTF level forms at
candle close, it replaces the old level and the cluster is recomputed. A
cluster is retained across new candle closes while price stays within the
threshold. Price-quality states (`FRESH`, `STALE`, `RECOVERING`,
`DISCONNECTED`, `INVALID`) do not gate clusters; cluster evaluation reads
only price proximity to 2 or more levels.

Emit `CLUSTER_REMOVED` with the cluster id when a cluster disappears.
`/scanner/state` returns the current live clusters. Radar settings (distance
threshold, mode, and preset) persist across restarts, preferably in the
existing `scanner_settings` table.

## 6.1 UI behavior

The existing “Clusters” metric in `CompactSummary.tsx` shows the live cluster
count. Place the radar settings dropdown in `GlobalSettingsDrawer`; do not add
a cluster tab.

------------------------------------------------------------------------

# 7. Liquidity Filters

## 7.1 Terminology

The scanner must use these meanings consistently:

-   **Volume** = contracts
-   **Turnover** = monetary trading value
-   **Open Interest** = outstanding contracts / appropriate normalized
    monetary equivalent where required

Raw contract volume must never be presented as a dollar liquidity value.

## 7.2 Primary liquidity metric

24h Turnover is the primary monetary liquidity metric.

MEXC fields:

-   `volume24` = 24h contract volume
-   `amount24` = 24h turnover
-   `holdVol` = exchange-reported holdings / OI input

## 7.3 Liquidity Filter

The user must provide a Liquidity threshold `L` before scanning. Liquidity is
the top-10 order-book depth amount: bid depth plus ask depth, in USD. Any
positive numeric threshold is allowed.

## 7.4 User Turnover filter

The user must provide a Turnover threshold `T` before scanning. Turnover is
monetary trading value. Any positive numeric threshold is allowed.

## 7.5 User OI filter

The user must provide an Open Interest threshold `O` before scanning. Any
positive numeric threshold is allowed.

The exact monetary OI conversion must respect each instrument's contract
specification.

The raw exchange field and source must remain auditable.

## 7.6 Qualification rule and threshold storage

All three thresholds—Liquidity `L`, Open Interest `O`, and Turnover `T`—are
required before a scan can run. An instrument qualifies when at least one
threshold is met:

`Liquidity >= L OR Open Interest >= O OR Turnover >= T`

The OR qualification rule uses the user's Liquidity, Open Interest, and
Turnover thresholds. There are no default or pre-filled threshold values, no
safety filter, and no other qualification rules. Presets such as `$500K+` are
available only when explicitly selected by the user; no preset is selected on
load. The server-side database setting row starts empty. The UI writes the
threshold values to that setting, and both the scan and UI use those same
values.

If any threshold is blank, block the scan and show **Set all three thresholds
to scan**.

## 7.7 Liquidity refresh

Liquidity qualification/ranking uses current market information.

The established project requirement is a 5-minute refresh cadence for
qualification/ranking data.

The implementation may use the finalized realtime market-data
architecture to maintain current values rather than introducing ordinary
frontend polling.

## 7.8 Ranking

Default liquidity ranking:

**Highest Turnover**

Liquidity qualification must remain separate from event identity.

An existing event must not be deleted merely because its market later
becomes less liquid.

------------------------------------------------------------------------

# 8. MEXC Market-Data Architecture

## 8.1 Primary provider

**MEXC Futures is the primary market-data provider.**

## 8.2 Fallback provider

**Binance is the secondary resilience/fallback provider.**

Binance may only be used where:

-   the instrument is reliably equivalent
-   the requested field has a valid equivalent

MEXC-specific order-book liquidity must never be replaced with Binance
liquidity and presented as if it were MEXC liquidity.

Every fallback value must carry explicit source metadata such as:

`BINANCE_FALLBACK`

## 8.3 MEXC contract discovery

Discover all eligible public MEXC Futures contracts.

Primary discovery endpoint:

``` text
GET /api/v1/contract/detail
```

Discovery captures, at minimum:

-   exchange symbol
-   base asset
-   quote/settlement asset
-   contract size
-   contract type
-   perpetual/expiry characteristics
-   status/availability
-   public API availability
-   metadata required for normalization

The universe is refreshed periodically.

## 8.4 Normalized instrument identity

The application must use an internal normalized instrument identity.

Do not rely on string equality.

Example:

``` text
MEXC:    BTC_USDT
Binance: BTCUSDT
```

Mapping is permitted only after validating:

-   underlying asset
-   quote/settlement asset
-   contract type
-   perpetual/expiry characteristics
-   instrument status

If no reliable equivalent exists, Binance fallback is not permitted for
that instrument.

------------------------------------------------------------------------

# 9. MEXC REST

Required REST capabilities:

1.  contract discovery
2.  historical candle retrieval
3.  initial order-book snapshot
4.  order-book recovery
5.  recovery/reconciliation
6.  exceptional ticker/supporting data access

Relevant MEXC Futures endpoints include:

``` text
GET /api/v1/contract/detail
GET /api/v1/contract/ticker
GET /api/v1/contract/depth/{symbol}
GET /api/v1/contract/depth_commits/{symbol}/{limit}
```

Public market-data access does not require a MEXC API key.

Trading endpoints are excluded.

------------------------------------------------------------------------

# 10. MEXC WebSocket

## 10.1 Global ticker

Use MEXC global ticker stream:

``` text
sub.tickers
```

This is the first-stage feed for the MEXC Futures universe.

## 10.2 Two-stage market-data strategy

``` text
All eligible MEXC Futures
        ↓
Global ticker
        ↓
Pre-filter
        ↓
Interesting symbols
        ↓
Depth WebSocket
        ↓
Detailed liquidity analysis
```

Detailed order books are not maintained for every contract by default.

## 10.3 Depth

Use:

**10 levels**

Depth subscriptions are dynamic.

A symbol qualifies:

``` text
QUALIFIES → SUBSCRIBE DEPTH
```

A symbol no longer qualifies:

``` text
NO LONGER QUALIFIES → UNSUBSCRIBE DEPTH
```

The implementation therefore requires a subscription manager.

## 10.4 Depth capacity

Default:

**100 depth-qualified symbols**

This is configurable.

If more symbols qualify than available depth capacity:

-   rank candidates using the finalized combined activity + liquidity
    capacity rule
-   subscribe the highest-priority candidates within capacity

## 10.5 Local order book

The application maintains local order-book state.

It must validate incremental sequence/continuity where supported.

A broken or untrusted local book becomes:

-   stale/invalid
-   unavailable for current liquidity decisions

It must never be treated as current.

## 10.6 Depth recovery

Recovery uses:

``` text
REST snapshot
    ↓
validate
    ↓
repair local book
    ↓
resume incremental updates
```

Controlled retries are required.

No synthetic order-book state is fabricated.

## 10.7 Depth freshness

Default depth freshness threshold:

**5 seconds**

This is configurable.

------------------------------------------------------------------------

# 11. Historical and Live Candle Architecture

## 11.1 Historical source

Primary:

**MEXC REST**

Fallback:

**Binance REST**

## 11.2 Initial backfill

Use adaptive backfill.

Beginner-friendly default:

**approximately 500 candles per required timeframe**

Only the history required for current calculations should be requested
initially.

Expand history when a calculation requires more context.

## 11.3 Startup boundary

Startup sequence:

``` text
Discover required timeframes
        ↓
MEXC REST historical candles
        ↓
Backfill through latest completed candle
        ↓
Initialize reference/indicator state
        ↓
Maintain MEXC WebSocket
        ↓
Receive current forming candle
        ↓
Normal live operation
```

The REST backfill normally ends at the latest completed candle.

WebSocket owns the current forming candle.

## 11.4 Live price

WebSocket is the normal live-price source.

REST is not used for normal live polling.

REST remains available for:

-   initialization
-   reconciliation
-   recovery
-   verification
-   exceptional data-quality situations

## 11.5 Live candle

Use MEXC K-line WebSocket data for live candle maintenance.

Do not initially reconstruct candles from trades.

Trade/deal streaming remains optional.

## 11.6 Candle boundary

Use exchange candle timing plus local validation.

The application validates:

-   timeframe membership
-   timestamp boundaries
-   transition correctness
-   duplicate prevention

## 11.7 Reference initialization

Reference levels and required calculation state must be initialized from
historical candles before normal live scanner operation.

If insufficient valid history exists:

-   the dependent calculation remains unavailable
-   no fabricated values are created

------------------------------------------------------------------------

# 12. Timeframe State Isolation

Each required timeframe maintains independent:

-   candle state
-   historical backfill
-   current forming candle
-   completed candles
-   reference levels
-   calculation state
-   freshness state
-   recovery state

A failure in one timeframe must not automatically invalidate healthy
timeframes.

Example:

``` text
D     HEALTHY
W     HEALTHY
4H    STALE
M     HEALTHY
```

Only the affected timeframe becomes stale/recovering/unavailable.

------------------------------------------------------------------------

# 13. Recovery and Reconciliation

## 13.1 WebSocket recovery

When a stream fails:

``` text
Disconnect
   ↓
STALE / RECOVERING
   ↓
Reconnect
   ↓
REST reconciliation
   ↓
Compare local vs authoritative state
   ↓
Repair missing/incorrect data
   ↓
Resume WebSocket
   ↓
FRESH
```

The system must not reconnect and blindly continue from potentially
incorrect local state.

## 13.2 Missing candles

Timestamp gaps must be detected.

If a candle is missing:

1.  detect the gap
2.  retrieve the missing candle through REST
3.  validate it
4.  insert it
5.  recalculate affected dependent state

Never fabricate a missing candle.

## 13.3 Closed candles

Closed candles are normally immutable.

Controlled correction is allowed if authoritative REST reconciliation
proves an exchange-side discrepancy.

Any corrected candle requires recalculation of dependent state.

------------------------------------------------------------------------

# 14. Provider Health and Failover

## 14.1 Health model

Use component-based health plus overall provider status.

Example:

``` text
MEXC
 ├─ REST       HEALTHY
 ├─ Price WS   HEALTHY
 ├─ 1Y K-line  HEALTHY
 ├─ 6M K-line  HEALTHY
 ├─ 3M K-line  HEALTHY
 ├─ M K-line   HEALTHY
 ├─ W K-line   HEALTHY
 ├─ D K-line   HEALTHY
 └─ 4H K-line  HEALTHY
```

## 14.2 Health checks

Monitor:

### Connectivity

-   WebSocket connection
-   REST availability
-   reconnect status

### Freshness

-   time since last usable event
-   expected event frequency
-   stale thresholds

### Data validity

-   malformed events
-   invalid timestamps
-   invalid candle structure
-   unusable updates

### Candle continuity

-   missing candles
-   timestamp gaps
-   unexpected timeframe transitions

### REST

-   response success/failure
-   reconciliation success/failure

### Operational

-   reconnect frequency
-   repeated stream failures
-   provider errors

## 14.3 Health states

Use:

  State           Meaning
  --------------- -------------------------------------------------
  `HEALTHY`       Current, valid operation
  `DEGRADED`      Usable but quality/performance has deteriorated
  `STALE`         No sufficiently fresh usable data
  `RECOVERING`    Reconnection/reconciliation underway
  `UNAVAILABLE`   No usable data currently available

`STALE`, `RECOVERING`, and `UNAVAILABLE` must never be silently treated
as fresh.

## 14.4 Stale detection

Use:

``` text
stale_after =
max(
    minimum_timeout,
    expected_update_interval × multiplier
)
```

The minimum timeout and multiplier are configurable.

## 14.5 Functional disconnect

A component is functionally disconnected when:

-   its WebSocket closes
-   no usable events arrive beyond the stale threshold
-   repeated invalid events prevent usable state
-   an unrecoverable stream error occurs

A technically connected socket is not automatically healthy.

## 14.6 Failover trigger

MEXC is the default primary exchange.

A manual switch (POST /api/v1/scanner/primary-exchange, persisted in scanner_settings, kept across restarts) lets the user change the primary exchange to BINANCE or back to MEXC. The primary is not fixed to MEXC. The manual switch is separate from the automatic failover, which stays in place. The manual switch changes live data and newly produced candles only; stored history is not rewritten or re-fetched (PRD 13.3, closed candles immutable). Candles produced while BINANCE is primary carry the new source value BINANCE; BINANCE_FALLBACK stays reserved for automatic failover values.

Automatic failover goes to the other exchange: with MEXC primary it fails over to Binance, with BINANCE primary it falls back to MEXC. The primary stays in place during partial failures. Failover activates only when:

> **All scanner-required K-line streams of the current primary exchange are unavailable.**

A single timeframe failure does not trigger global failover. Return to the original primary happens after a confirmation period (for example 60 s) plus a passed REST reconcile and continuity.

Gap repair fetches missing candles from the current primary exchange only (MEXC or BINANCE, per the manual switch). The automatic failover never fills history holes: no cross-exchange filling, and BINANCE_FALLBACK is not used for repaired history. Repaired candles carry their real source (MEXC or BINANCE). Candles already stored are not replaced (PRD 13.3). Gaps the primary cannot return are recorded as unrecoverable with limited retries; if the primary is switched later, a gap can be retried against the new primary.

### Decision 3 and PRD 14.6 (addendum)

Amendment (2026-10-12, 5.9.2b decision 5): Binance WebSocket (K-lines, price, depth) is no longer out of scope. It is built in phase 5.9W, after 5.9 and before forex 5.10. Until then the Binance live source is a stub and BINANCE as primary is test-only.

## 14.7 Partial MEXC failure

Example:

``` text
1Y HEALTHY
6M HEALTHY
3M HEALTHY
M  HEALTHY
W  HEALTHY
D  STALE
4H HEALTHY
```

Result:

-   remain on MEXC
-   affected timeframe becomes stale/recovering
-   healthy timeframes continue

## 14.8 Binance pre-failover

Before activating Binance fallback:

-   verify Binance health
-   verify equivalent instruments
-   verify required fields
-   preserve explicit source metadata

If Binance is not healthy enough:

-   do not pretend fallback succeeded
-   safely degrade/unavailable the affected functionality

## 14.9 Return to MEXC

When MEXC recovers:

1.  confirm MEXC health
2.  reconcile REST state
3.  synchronize candles/current state
4.  resume MEXC as primary
5.  remove fallback status only after confirmed continuity

## 14.10 Anti-flapping

Failover and recovery use hysteresis/confirmation.

Do not switch providers repeatedly on transient signals.

------------------------------------------------------------------------

# 15. Source and Data-Quality Rules

Every normalized market-data object should preserve source metadata.

Important source states include:

-   `MEXC`
-   `BINANCE_FALLBACK`

The data-quality layer normalizes:

-   freshness
-   recovery state
-   disconnect state
-   invalid state
-   source precedence

A last-known value existing in memory does not make it fresh.

------------------------------------------------------------------------

# 16. Duplicate Prevention

## 16.1 Candle identity

Canonical candle identity:

``` text
instrument_id + timeframe + candle_open_time
```

## 16.2 Event identity

The event model must prevent repeated crosses of the same reference
level from generating duplicate active events.

Repeated recrosses before HTF close remain part of the existing event
lifecycle.

## 16.3 Cross-exchange duplicates

Provider switching must not create two logically identical active
candles/events.

The normalized identity is authoritative.

## 16.4 Provider session identity

Provider sessions should be identifiable so that late or duplicated
messages can be rejected safely.

------------------------------------------------------------------------

# 17. Backend Architecture

## 17.1 Technology

Locked:

**Python + FastAPI**

Baseline:

-   Python 3.x
-   FastAPI
-   Uvicorn
-   async HTTP/WebSocket libraries
-   application scheduler
-   PostgreSQL database client/ORM
-   structured logging

Exact package versions are pinned during implementation.

## 17.2 Persistent compute

The collector requires persistent compute because it maintains:

-   WebSocket connections
-   market state
-   candle state
-   provider health
-   recovery state
-   failover state
-   scanner state

Serverless execution is not the collector architecture.

## 17.3 MVP service layout

One persistent server initially hosts logical services:

``` text
Persistent VPS / OCI
│
├── Collector
│   ├── MEXC manager
│   └── Binance manager
│
├── Scanner/API
│
├── Scheduler
│
└── systemd supervision
```

The services remain logically separated even when co-located.

## 17.4 WebSocket task isolation

Independent async tasks isolate:

-   provider connections
-   required timeframe streams
-   recovery operations

A failure in one task must not unnecessarily terminate unrelated
streams.

## 17.5 Scheduler

Use an application scheduler for scheduled work such as:

-   contract-universe refresh
-   liquidity qualification refresh
-   maintenance
-   controlled reconciliation jobs

Do not introduce unnecessary external orchestration for the MVP.

## 17.6 API

FastAPI provides:

### REST

-   initial scanner state
-   reconciliation
-   historical/event queries
-   health/status information
-   manual refresh/reconciliation actions where appropriate

### WebSocket

-   realtime scanner events
-   cluster updates
-   provider status
-   data-quality changes
-   system status changes

## 17.7 API authentication

Initial API baseline:

**API key**

The design remains future-authentication-ready.

Market-data exchange credentials are separate from application API
authentication.

## 17.8 Collector singleton

Only one active collector instance is permitted unless explicit
ownership/partitioning exists.

Use a single-instance lock/protection mechanism.

Collector duplication is forbidden.

------------------------------------------------------------------------

# 18. Database Architecture

## 18.1 Database standard

**PostgreSQL**

## 18.2 Initial provider

**Neon Free PostgreSQL**

The application must rely on standard PostgreSQL capabilities rather
than provider-specific features.

## 18.3 Provider portability

The database layer must remain portable to:

-   Supabase PostgreSQL
-   self-hosted PostgreSQL
-   larger managed PostgreSQL

Use a repository/persistence abstraction.

## 18.4 Core data domains

The database contains relational domains for:

-   instruments
-   candles
-   active events
-   event history
-   event clusters
-   cluster members
-   liquidity snapshots/history
-   provider health
-   data quality

## 18.5 Historical candles

Required candle data includes:

-   instrument identity
-   timeframe
-   candle open time
-   OHLC
-   completion state
-   source/metadata where needed

Candle identity:

``` text
instrument + timeframe + candle_open_time
```

Use database-enforced uniqueness.

## 18.6 Active events

Store current active scanner events.

## 18.7 Event history

Store chronological historical events without overwriting previous
events.

## 18.8 Clusters

Store clusters separately from events.

Use relational cluster/member relationships.

## 18.9 Liquidity/OI history

Persist useful liquidity and OI snapshots/history in a dedicated domain.

## 18.10 Provider/data-quality history

Persist important provider health and recovery state.

## 18.11 Raw WebSocket messages

Do not permanently retain raw WebSocket messages by default.

Raw data may be retained temporarily for diagnostics when explicitly
required, subject to bounded storage.

## 18.12 Indexing

Use targeted composite indexes for:

-   candle retrieval
-   event history
-   active event queries
-   cluster membership
-   liquidity queries
-   timeframe/instrument lookups

## 18.13 Retention

Retention is configurable.

High-value event/history data is retained longer than lower-value
operational data.

## 18.14 Database failure

If PostgreSQL becomes temporarily unavailable:

1.  collector maintains safe in-memory state where possible
2.  database becomes degraded/unavailable
3.  writes use bounded retry/backoff
4.  critical unsaved state is tracked
5.  memory growth is bounded
6.  persistence resumes when the database returns
7.  reconciliation verifies required state

Live market-data collection must not blindly crash because of a
non-critical historical write failure.

Critical persistence failures must be surfaced through health
monitoring.

## 18.15 D1

Cloudflare D1 is **not** the primary database.

Do not introduce D1 into the core scanner persistence architecture.

------------------------------------------------------------------------

# 19. Frontend Architecture

## 19.1 Technology

Locked:

-   Next.js
-   TypeScript
-   React
-   Zustand
-   Tailwind CSS
-   TradingView Lightweight Charts

Backend communication:

-   FastAPI REST
-   FastAPI WebSocket

## 19.2 Browser boundary

The browser must never connect directly to MEXC or Binance.

Architecture:

``` text
Collector
   ↓
Scanner
   ↓
FastAPI
   ↓
WebSocket
   ↓
Next.js
   ↓
Zustand
   ↓
UI
```

## 19.3 Initial load

1.  Browser loads application.
2.  REST requests current authoritative state.
3.  Zustand initializes.
4.  WebSocket connects.
5.  Incremental updates take over.

## 19.4 Realtime events

Initial normalized frontend event types:

-   `EVENT_CREATED`
-   `EVENT_UPDATED`
-   `EVENT_REMOVED`
-   `CLUSTER_CREATED`
-   `CLUSTER_UPDATED`
-   `PROVIDER_STATUS_CHANGED`
-   `DATA_QUALITY_CHANGED`
-   `SYSTEM_STATUS_CHANGED`

## 19.5 Frontend authority boundary

Backend owns:

-   event detection
-   scanner calculations
-   liquidity qualification
-   OI qualification
-   clustering
-   event lifecycle
-   provider health
-   data quality
-   authoritative scanner state

Frontend owns:

-   presentation
-   local active-state filtering
-   UI state
-   selection
-   expansion/collapse
-   theme/settings
-   connection presentation
-   user interaction

The frontend is not a second scanner.

------------------------------------------------------------------------

# 20. Application Shell

## 20.1 Navigation

Primary order:

1.  Home
2.  Charts
3.  Tools
4.  Events

## 20.2 Tools

Tools has no landing page.

Clicking Tools opens a floating submenu containing the three scanner
tools.

If the sidebar is collapsed:

-   clicking Tools opens the floating submenu immediately
-   the sidebar does not first need to expand

## 20.3 Sidebar

Desktop:

-   left sidebar
-   approximately 220--240px expanded
-   text + icons when expanded
-   icons only when collapsed
-   collapse arrow on edge
-   state remembered

Branding:

-   compact logo
-   application name

Active page:

-   subtle background
-   subtle left accent

Footer:

-   Help / Documentation

No Settings item.

No user/account control in the shell.

## 20.4 Mobile navigation

Mobile uses a slide-out navigation drawer.

------------------------------------------------------------------------

# 21. Global Header and Settings

## 21.1 Header

Recommended height:

-   approximately 64--72px

Properties:

-   fixed while scrolling
-   subtle divider
-   page name
-   short description

## 21.2 UTC

UTC clock is always visible near the far-right settings area.

## 21.3 Scanner connection state

Connection status is shown on scanner pages only.

Possible labels:

-   LIVE
-   RECONNECTING
-   OFFLINE

Other pages show UTC but do not need scanner connection status.

## 21.4 Settings

Global settings are accessed through a gear at the far right.

The gear opens a right-side drawer approximately 360--400px wide.

Close by:

-   outside click
-   Escape

Simple settings apply immediately.

Complex settings may use Save/Apply.

## 21.5 Theme

The dark foundation is:

``` text
#0B1F3A
```

The actual app uses one unlabeled theme toggle button.

Do not display separate Dark/Light labels around the toggle.

Theme is global and available from any page.

Theme transition:

-   approximately 150--250ms

------------------------------------------------------------------------

# 22. Scanner UI

## 22.1 Primary layout

The scanner opens with:

1.  compact summary
2.  main controls/filter area
3.  active filter chips
4.  results table
5.  event detail drawer when selected

Avoid a generic KPI dashboard.

## 22.2 Compact summary

Small summary values may include:

-   Active Events
-   Clusters
-   Markets

Do not use oversized dashboard cards.

## 22.3 Main controls

Provide:

-   symbol search
-   Market Type: All / Forex / Crypto
-   Event Type: All / High / Low
-   HTF: All / 1Y / 6M / 3M / M / W / D / 4H
-   ranking/sort control
-   More Filters
-   result count
-   manual refresh/reconciliation
-   data-quality indicator

## 22.4 Default timeframe

First-use default:

**All**

After user changes it:

-   remember the last selection

## 22.5 Filters

Primary visible filters should remain simple.

Additional controls appear under:

**More Filters**

The panel expands downward within the page.

The Scan button occupies this row.


For loaded active data, filtering is primarily client-side.

## 22.6 Scan

Selecting **Scan** requests one scan for each tracked instrument and each
timeframe: 4H, D, W, M, 3M, 6M, and 1Y.

Before scanning, apply the Section 7 user-threshold qualification rule. If all
three thresholds are blank, block the scan and show **Set at least one
threshold to scan**.

For each instrument and timeframe, use the latest completed stored candle.
That completed candle becomes the reference candle.

Scan an instrument on every timeframe for which a completed reference candle
exists. Skip a timeframe whose reference candle is missing; do not count the
missing reference as a scan failure. Scan the instrument on its other
available timeframes. When a missing reference becomes available, the next
scan picks up that instrument/timeframe automatically.

Measure Age from the time price crossed either reference level.

Display elapsed Age using floored values: seconds below 60 seconds, minutes
below 60 minutes, hours below 24 hours, and days otherwise. Append `ago`
(for example, `41s ago`, `4m ago`, `5h ago`, and `7d ago`).

Scan is separate from Reconcile. It does not replace or stop the always-on
collector.

Only one scan may run at a time. Disable the Scan button while a scan is
running. Do not retry automatically.

While a scan is running, show a spinner and the label **Scanning…** on the
disabled Scan button. Place the event counter immediately after the Scan
button.

After a successful scan, hide the result line after 10 seconds. Clear it when
a new scan starts. Keep errors visible until the next scan.

Show eight shimmering skeleton rows while initial table data is loading and
while a scan is running. During a scan, dim existing rows beneath the skeleton.

Return a per-pair result summary with the number scanned, events found, and
failed. Continue scanning after a pair fails and report the failure. If all
pairs fail, report an error status.

------------------------------------------------------------------------

# 23. Scanner Table

## 23.1 Desktop

Desktop uses an information-rich table.

Final column order:

1.  # (row number, no sorting)
2.  Symbol
3.  Event
4.  Timeframe
5.  Price / Level
6.  Distance
7.  Liquidity
8.  OI
9.  Turnover
10. Age
11. Status

The row number is narrow, right-aligned, and counts the currently displayed
filtered and sorted rows from 1 to N.

## 23.2 Symbol

Show:

-   symbol
-   small market badge

## 23.3 Event

Show the latest event for each instrument and timeframe using text as well as
an icon. A live cross displays `High Crossed` or `Low Crossed` until the HTF
candle closes. If both sides cross in one candle, display the most recently
detected cross. At close, display `High Break`, `High Sweep`, `Low Break`, or
`Low Sweep` according to the close relative to the crossed level. Keep that
outcome visible until the next cross for the same instrument and timeframe.

Use the previous completed candle's High or Low as the reference level. Include
all seven canonical timeframes: 4H, D, W, M, 3M, 6M, and 1Y. Status shows
`Above` or `Below` from the live price relative to the reference level while
the event is active, then from the closing price after resolution. Age is
measured from the cross detection time, including after the outcome is final.

## 23.4 Timeframe

Show both abbreviation and full name.

Example:

`D · Daily`

## 23.5 Price / Level

Show:

-   current price
-   HTF level
-   directional indicator
-   HIGH/LOW label

## 23.6 Distance

Primary display:

-   percentage distance from HTF level

Example:

`+1.24%`

Absolute distance is available in the drawer.

## 23.7 Liquidity / OI / Turnover

Each Liquidity, OI, and Turnover cell shows only a direction arrow and the
percentage change from that event's initial value, updated live. Do not show
initial or current metric values in these cells. Use a dash with no arrow or
percentage for Liquidity until live depth first arrives during the event; that
first live value becomes its fixed baseline.

Keep metric sorting on the existing column sort interaction. Exact initial and
current values, with their noted-at times, are available in the event drawer.

## 23.8 Age

Display relative age:

-   `12s`
-   `4m`
-   `2h`

For a completed candle, show elapsed time since completion (for example, `2h ago`).

Update periodically, not every second.

## 23.9 Status

Show:

-   status dot
-   text

Show `Completed` for each row.

Do not rely on color alone.

------------------------------------------------------------------------

# 24. Table Interaction

## 24.1 Sorting

Cycle:

``` text
Ascending
    ↓
Descending
    ↓
Default / Scanner Relevance
```

## 24.2 Row click

The entire row is clickable.

## 24.3 Hover

Use a subtle row highlight.

## 24.4 Selected row

When a drawer is open:

-   keep the originating row subtly selected

## 24.5 Columns

Provide a Columns control.

Users may choose optional visible columns.

Core context should remain understandable.

------------------------------------------------------------------------

# 25. Realtime UI Behavior

## 25.1 New events

When a new event arrives:

-   subtle temporary highlight
-   temporary NEW indicator

No flashing.

## 25.2 Ranking

New events remain in calculated scanner ranking position.

Do not automatically move them to the top.

## 25.3 Scrolling

Never automatically scroll the user's table position because of a
realtime update.

------------------------------------------------------------------------

# 26. Event Detail Drawer

## 26.1 Desktop

Right-side drawer:

**approximately 400px**

The scanner remains visible behind it.

## 26.2 Mobile

The drawer may become full-screen.

## 26.3 Header

Show:

-   symbol
-   market badge
-   event type
-   timeframe
-   NEW indicator where applicable

Example:

``` text
BTCUSDT  [Crypto]
HIGH · D · Daily
```

## 26.4 Human-readable summary

The drawer prioritizes a short plain-English explanation.

Example:

`Daily High detected near $67,530.`

The explanation should answer what happened without overwhelming the
user.

## 26.5 Chart

Chart appears below the explanation.

The initial chart timeframe is the event timeframe.

Show:

-   HTF horizontal level
-   event annotation

Support:

-   zoom
-   pan
-   crosshair

Charts are loaded on demand.

Do not build a complete TradingView-style charting platform inside the
drawer.

## 26.6 Technical Details

Use a collapsible:

**Technical Details**

section.

Possible information:

-   trigger price
-   current price
-   reference High
-   reference Low
-   turnover
-   OI
-   depth/liquidity
-   event timestamp
-   last update
-   event status
-   cluster membership
-   active provider
-   timeframe health
-   freshness
-   recovery/degraded state

For each of Liquidity, OI, and Turnover, show the initial value, current value,
and noted-at time of the initial value. Until depth first arrives during the
event, show the Liquidity initial value as **threshold (no live depth yet)**,
noted at event creation. When live depth arrives, replace that placeholder with
the first live depth baseline and its arrival time. If it never arrives before
expiry, keep the placeholder. Ignore depth that arrives after expiry.

Show increases with a green arrow and decreases with a red arrow. Show a grey
arrow when the absolute percentage change is less than 0.5%. If the initial
value is zero, show a dash instead of a percentage. For an expired event, freeze
the last value observed before expiry as the current value and label it **at
expiry**.

Store noted-at times in UTC. Display them in the viewer's local time as
`YYYY-MM-DD HH:mm` with a timezone label.

## 26.7 Initial metric trend open questions

-   What should happen if OI or Turnover is unavailable when an event is
    created?
-   How should current values and trends behave when a live metric becomes
    missing or stale?

## 26.8 Navigation

Provide:

-   Previous
-   Next

Keyboard arrow navigation should be supported where practical.

## 26.8 Actions

Keep MVP actions focused.

Do not add unnecessary account/symbol actions.

------------------------------------------------------------------------

# 27. Loading, Empty and Error States

## 27.1 Loading

Use skeletons matching the actual scanner:

-   summary
-   controls
-   table rows
-   key metrics

Avoid a generic spinner-only screen.

## 27.2 Empty

Explain:

`No events currently match the selected criteria.`

Provide:

**Clear Filters**

Where useful, suggest broadening filters/timeframe.

## 27.3 Error

Use plain language.

Example:

`Scanner temporarily unavailable.`

Provide:

**Retry**

If the issue is connection-related, communicate reconnecting state.

------------------------------------------------------------------------

# 28. Data Quality UI

Frontend-visible data quality states:

-   `FRESH`
-   `STALE`
-   `RECOVERING`
-   `DISCONNECTED`
-   `INVALID`

The backend provider health model additionally uses:

-   `HEALTHY`
-   `DEGRADED`
-   `STALE`
-   `RECOVERING`
-   `UNAVAILABLE`

The UI must never silently display stale data as current.

Affected results must be visibly distinguished.

------------------------------------------------------------------------

# 29. Responsive Behavior

## 29.1 Desktop

Desktop is the primary target.

The full table is optimized for information density.

## 29.2 Mobile

Mobile retains the same product hierarchy.

It may:

-   simplify table rows into cards
-   condense metrics
-   move secondary controls into Filters
-   simplify secondary metadata
-   make the event drawer full-screen

Do not create a completely separate scanner product for mobile.

------------------------------------------------------------------------

# 30. Performance Requirements

Performance is a product requirement.

The target is:

> **Near-zero perceived latency after an authoritative backend scanner
> update reaches the frontend.**

The critical path is:

``` text
MEXC / Binance
      ↓
Collector
      ↓
Scanner
      ↓
FastAPI
      ↓
Persistent WebSocket
      ↓
Next.js
      ↓
Incremental UI update
```

Frontend requirements:

-   WebSocket for realtime
-   REST for initial state/reconciliation
-   no normal realtime polling
-   compact normalized payloads
-   incremental state updates
-   avoid unnecessary rerenders
-   local filtering of loaded active data
-   lazy-load charts/details
-   virtualize large lists if required
-   lightweight frontend calculations
-   persistent WebSocket
-   fast reconnect
-   state reconciliation after disconnect
-   preserve table position during realtime updates

------------------------------------------------------------------------

# 31. Security Boundaries

The scanner is market-data only.

It does not require:

-   trading permissions
-   account permissions
-   withdrawal permissions

MEXC public market-data endpoints do not require a trading API key.

If application credentials exist:

-   keep them isolated from exchange public-data connectors
-   store secrets through environment/secret configuration
-   never expose secrets to the browser

------------------------------------------------------------------------

# 32. Deployment Architecture

## 32.1 Production topology

``` text
                         INTERNET
                            │
                            ▼
                    ┌────────────────┐
                    │   CLOUDFLARE   │
                    │ DNS / HTTPS    │
                    │ Edge / WAF     │
                    │ WS Proxy       │
                    └───────┬────────┘
                            │
                 ┌──────────┴──────────┐
                 ▼                     ▼
             Next.js                FastAPI
             Frontend                  │
                                  ┌────┴─────┐
                                  ▼          ▼
                              Collector   Scheduler
                                  │
                              ┌───┴───┐
                              ▼       ▼
                            MEXC    Binance
                           Primary  Fallback

                                  │
                                  ▼
                           Neon PostgreSQL
```

## 32.2 Compute

MVP:

-   persistent VPS
-   Linux/Ubuntu
-   preferred free compute target: OCI Ampere A1
-   target up to 2 OCPU / 12 GB ARM64 allocation where available

The compute layer remains portable.

## 32.3 Cloudflare

Cloudflare is the permanent public edge.

It provides:

-   DNS
-   HTTPS/TLS
-   edge protection
-   client WebSocket proxying

Cloudflare does not proxy exchange market-data WebSockets.

Exchange connections remain:

``` text
Collector → MEXC/Binance
```

Client WebSocket path:

``` text
Browser → Cloudflare → FastAPI
```

## 32.4 Process supervision

Use:

**systemd**

for automatic restart/recovery.

## 32.5 Containers

Docker-ready architecture is preferred.

Docker is not mandatory for the MVP.

Do not introduce Kubernetes or unnecessary orchestration.

## 32.6 Deployment

Initial release approach:

-   Git-based deployment
-   centralized configuration
-   environment/secret-based secrets
-   observable health and logs

------------------------------------------------------------------------

# 33. Monitoring

Minimum monitoring:

-   structured logs
-   health endpoints
-   provider health
-   WebSocket health
-   REST health
-   database health
-   system resource health
-   reconnect frequency
-   recovery failures
-   critical persistence failures

Health endpoints are required.

Monitoring must surface degraded conditions rather than allowing silent
failure.

------------------------------------------------------------------------

# 34. Scaling Strategy

## Stage 1 --- MVP

Use one persistent server.

Co-locate:

-   collector
-   scanner
-   FastAPI
-   scheduler

Use Neon PostgreSQL.

## Stage 2 --- Increased load

Scale:

-   API
-   processing
-   database

independently where required.

## Stage 3 --- Larger system

Introduce additional services/processes only when actual load requires
them.

## Critical collector rule

Do not horizontally duplicate collectors without explicit ownership or
partitioning.

------------------------------------------------------------------------

# 35. Configuration Philosophy

The product is beginner-friendly by default but configurable for
advanced users.

Use:

-   sensible defaults
-   presets
-   Custom controls
-   centralized configuration
-   advanced overrides where appropriate

Avoid forcing users to understand technical infrastructure.

------------------------------------------------------------------------

# 36. Canonical Default Configuration

The following are primary MVP behaviors.

  Parameter                             Behavior
  ------------------------------------- ------------------------------------------
  Qualification                         Liquidity >= L OR OI >= O OR Turnover >= T
  Threshold values                      User-entered only; start blank; no pre-fill
  Blank thresholds                      Ignored
  All thresholds blank                  Block scan and show “Set at least one threshold to scan”
  Threshold storage                     Server-side database setting shared by UI and scan
  Default table sort                    Scanner Relevance
  Liquidity qualification refresh       5 minutes
  Depth levels                          10
  Max depth symbols                     100
  Depth freshness                       5 seconds
  MEXC ping interval                    20 seconds
  Historical backfill                   \~500 candles/timeframe
  Historical source                     MEXC REST
  Historical fallback                   Binance REST
  Live price                            WebSocket
  Live candles                          MEXC K-line WebSocket
  Binance fallback                      Enabled
  Failover trigger                      All required MEXC TF streams unavailable
  API                                   FastAPI REST + WebSocket
  Frontend                              Next.js + TypeScript
  State                                 Zustand
  Styling                               Tailwind CSS
  Charts                                Lightweight Charts
  Database                              PostgreSQL
  Initial DB provider                   Neon
  Process supervision                   systemd
  Public edge                           Cloudflare
  Primary compute target                OCI Ampere A1
  Initial scanner timeframe selection   All
  Theme                                 Dark-first
  Dark theme foundation                 `#0B1F3A`

Operational freshness/recovery thresholds remain configurable under the
centralized health configuration.

------------------------------------------------------------------------

# 37. Frontend Component Architecture

Recommended component hierarchy:

## Shell

-   `AppShell`
-   `Sidebar`
-   `SidebarNavItem`
-   `ToolsSubmenu`
-   `GlobalHeader`
-   `GlobalSettingsDrawer`
-   `ThemeToggle`
-   `UtcClock`

## Scanner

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

## Results

-   `ScannerTable`
-   `ScannerRow`
-   `ClusterRow`
-   `EventTypeIndicator`
-   `TimeframeDisplay`
-   `MarketBadge`
-   `MarketMetrics`
-   `StatusIndicator`
-   `EventAge`

## Event detail

-   `EventDrawer`
-   `EventHeader`
-   `EventSummary`
-   `EventChart`
-   `EventInformation`
-   `TechnicalDetails`
-   `EventNavigation`

## States

-   `ScannerSkeleton`
-   `ScannerEmptyState`
-   `ScannerErrorState`
-   `ConnectionState`
-   `DataQualityBanner`

------------------------------------------------------------------------

# 38. Data-to-Component Mapping

  Backend/normalized data   UI destination
  ------------------------- --------------------------
  instrument                Symbol + market badge
  event type                Event icon + text
  HTF                       Timeframe display
  reference High/Low        Price/Level
  current price             Price
  distance                  Distance
  turnover                  Turnover
  OI                        OI
  depth/liquidity           Liquidity
  event timestamp           Age / drawer metadata
  event status              Status
  cluster                   Cluster row/relationship
  provider                  Data-quality/details
  timeframe health          Status/details
  data quality              Quality indicator/banner
  scanner ranking           Ordering/sort
  event lifecycle           Drawer/details
  realtime event type       Incremental UI update

------------------------------------------------------------------------

# 39. API Contract Requirements

The exact endpoint naming may be finalized during implementation, but
the API must provide the following logical capabilities.

## REST

### Initial scanner state

Must provide:

-   current active events
-   clusters
-   scanner status
-   provider/data-quality status
-   current configuration-relevant metadata

### Reconciliation

Must provide:

-   authoritative current scanner state
-   state required after WebSocket reconnect
-   recovery/reconciliation information where required

### Event history

Must support:

-   historical event retrieval
-   filtering
-   pagination/querying as required by the Events page

### Health

Must expose appropriate:

-   API health
-   provider health
-   database health
-   scanner/system health

## WebSocket

Must support incremental delivery of:

-   event creation
-   event update
-   event removal
-   cluster creation/update
-   provider status changes
-   data-quality changes
-   system status changes

The backend remains authoritative.

------------------------------------------------------------------------

# 40. Scanner State Requirements

The backend scanner state must be capable of representing:

-   instrument identity
-   market type
-   HTF
-   reference High
-   reference Low
-   current price
-   crossing state
-   event type
-   event lifecycle state
-   detection timestamp
-   last update timestamp
-   liquidity qualification
-   turnover
-   OI
-   depth/liquidity where available
-   cluster membership
-   ranking/relevance
-   source/provider
-   timeframe health
-   data quality

The frontend should receive normalized data rather than
exchange-specific structures whenever practical.

------------------------------------------------------------------------

# 41. Acceptance Criteria

Tool #1 is implementation-complete when all of the following are true.

## Market universe

-   [ ] Eligible MEXC Futures contracts are dynamically discovered.
-   [ ] Instrument identity is normalized.
-   [ ] Forex-side maximum of 40 instruments is respected.
-   [ ] Gold/selected indices can participate in the Forex-side
    universe.
-   [ ] Ineligible/unavailable contracts are excluded.

## HTF

-   [ ] Exactly 1Y, 6M, 3M, M, W, D, 4H are supported.
-   [ ] 1Y/6M/3M use calendar periods.
-   [ ] Most recently completed HTF candle becomes the reference.
-   [ ] Reference update occurs regardless of whether the prior candle
    broke its reference.

## Events

-   [ ] High crossing is detected immediately.
-   [ ] Low crossing is detected immediately.
-   [ ] No lower-timeframe close is required for crossing.
-   [ ] No penetration threshold is required.
-   [ ] Live events remain pending until HTF close.
-   [ ] Break/Sweep classification is correct.
-   [ ] Repeated recrosses do not duplicate an event.
-   [ ] High and Low events are independent.
-   [ ] One HTF candle can generate both.
-   [ ] Historical events are preserved.

## Liquidity

-   [ ] Volume is represented as contracts.
-   [ ] Turnover is represented as monetary value.
-   [ ] OI uses the normalized OI abstraction.
-   [ ] Qualification uses only user-entered Liquidity, OI, and Turnover thresholds with OR logic; blank thresholds are ignored.
-   [ ] Threshold inputs have no pre-filled values; any positive numeric value is allowed.
-   [ ] If all thresholds are blank, block Scan and show “Set at least one threshold to scan”.
-   [ ] Thresholds are stored server-side and shared by the scan and UI.
-   [ ] Missing timeframe references are skipped without failure; available timeframe pairs still scan.
-   [ ] Liquidity changes do not delete events.
-   [ ] Highest Turnover is the default liquidity ranking.

## Market data

-   [ ] MEXC is primary.
-   [ ] Binance is fallback.
-   [ ] MEXC ticker is used for first-stage universe activity.
-   [ ] Depth is dynamically subscribed.
-   [ ] Depth uses 10 levels.
-   [ ] Depth capacity defaults to 100.
-   [ ] Broken order books become stale/invalid.
-   [ ] REST recovery is implemented.
-   [ ] No synthetic market data is fabricated.
-   [ ] Public market-data connector requires no trading key.

## Historical/live

-   [ ] MEXC REST initializes history.
-   [ ] Approximately 500 candles/timeframe is the default starting
    point.
-   [ ] Historical backfill ends at the latest completed candle.
-   [ ] WebSocket owns the current forming candle.
-   [ ] MEXC K-line WebSocket maintains live candles.
-   [ ] Missing candles are REST-recovered.
-   [ ] Closed candle discrepancies can be corrected through
    reconciliation.
-   [ ] Duplicate candle identity is enforced.

## Failover

-   [ ] Timeframes are independently healthy/unhealthy.
-   [ ] Partial MEXC failures do not cause global failover.
-   [ ] Binance activates only when all required MEXC timeframe streams
    are unavailable.
-   [ ] Binance equivalent instruments are validated.
-   [ ] Binance fallback source is explicit.
-   [ ] Binance liquidity never masquerades as MEXC liquidity.
-   [ ] MEXC recovery requires health confirmation and reconciliation.
-   [ ] Provider switching does not duplicate events/candles.
-   [ ] Anti-flapping/hysteresis is implemented.

## Backend

-   [ ] Python + FastAPI is used.
-   [ ] Collector is persistent.
-   [ ] WebSocket tasks are independently managed.
-   [ ] Scheduler is application-based.
-   [ ] API is REST + WebSocket.
-   [ ] Collector singleton protection exists.
-   [ ] systemd supervises processes.

## Database

-   [ ] PostgreSQL is the database standard.
-   [ ] Neon is the initial provider.
-   [ ] Candle uniqueness is enforced.
-   [ ] Active events are stored.
-   [ ] Event history is stored.
-   [ ] Clusters and members are stored relationally.
-   [ ] Liquidity/OI history is stored.
-   [ ] Provider/data-quality state is persisted as required.
-   [ ] Raw WebSocket messages are not permanently stored by default.
-   [ ] Targeted indexes are implemented.
-   [ ] Database failure uses bounded retry/reconciliation.

## Frontend

-   [ ] Next.js + TypeScript + React is used.
-   [ ] Zustand manages frontend state.
-   [ ] Tailwind CSS is used.
-   [ ] Lightweight Charts is used for event charts.
-   [ ] Browser does not connect directly to exchanges.
-   [ ] Initial state comes from REST.
-   [ ] Realtime state comes from WebSocket.
-   [ ] Loaded active-state filters operate locally.
-   [ ] Event/cluster expansion works.
-   [ ] Mobile simplified interface works.
-   [ ] Near-zero perceived latency objective is preserved.

## UI

-   [ ] Existing UI design remains the visual foundation.
-   [ ] Current shell/navigation decisions are implemented.
-   [ ] Theme toggle is globally accessible.
-   [ ] Dark foundation is `#0B1F3A`.
-   [ ] Scanner opens with compact summary + controls + results.
-   [ ] Exact timeframe controls are present.
-   [ ] Result count is always visible.
-   [ ] Table column order is correct.
-   [ ] Entire rows are clickable.
-   [ ] Event drawer is approximately 400px on desktop.
-   [ ] Drawer becomes full-screen on mobile where needed.
-   [ ] New events receive subtle temporary indication.
-   [ ] New events do not jump ranking position.
-   [ ] Stale data is visibly distinguished.
-   [ ] Loading/empty/error states are implemented.
-   [ ] Column visibility control is implemented.

------------------------------------------------------------------------

# 42. Non-Goals / Explicit Exclusions

The following are not part of Tool #1 MVP:

-   order placement
-   trading execution
-   account management
-   withdrawal management
-   exchange trading permissions
-   direct browser-to-exchange connections
-   custom full trading-platform charting
-   Kubernetes
-   unnecessary microservices
-   permanent raw WebSocket message storage
-   replacing PostgreSQL with D1
-   treating Binance liquidity as MEXC liquidity
-   fabricating missing candles
-   duplicate event generation from repeated recrosses
-   a separate generic dashboard replacing the existing UI foundation

Future scanner tools are outside this PRD.

------------------------------------------------------------------------

# 43. Future Expansion Boundaries

Tool #2 and Tool #3 are not part of this implementation.

Future tools may eventually feed a broader confluence engine:

``` text
Market Data
    ↓
Data Engine
    ↓
HTF High/Low Scanner
    ↓
Completed Engulfing Scanner
    ↓
4 Stochastics Scanner
    ↓
Signal Database
    ↓
Confluence Engine
    ↓
Web Dashboard
```

Tool #1 must therefore preserve clean normalized interfaces and data
ownership boundaries without prematurely implementing future tools.

------------------------------------------------------------------------

# 44. Implementation Order

Recommended implementation sequence:

1.  Repository/project structure
2.  Configuration system
3.  PostgreSQL schema and migrations
4.  Normalized instrument model
5.  MEXC REST connector
6.  MEXC WebSocket connector
7.  Ticker ingestion
8.  K-line ingestion
9.  Depth subscription manager
10. Local order-book maintenance/recovery
11. Data-quality layer
12. Provider-health layer
13. Binance fallback connector
14. Historical backfill/reconciliation
15. HTF reference engine
16. Live cross detector
17. Event lifecycle engine
18. Cluster engine
19. Liquidity qualification
20. Ranking
21. Persistence
22. FastAPI REST
23. FastAPI WebSocket
24. Next.js shell
25. Zustand state
26. Scanner UI
27. Event drawer
28. Charts
29. Realtime UI transitions
30. Responsive/mobile implementation
31. Health/monitoring integration
32. End-to-end recovery testing
33. Performance testing
34. Deployment
35. Acceptance-test pass

Coding should begin only after this consolidated PRD is accepted as the
implementation baseline.

------------------------------------------------------------------------

# 45. Final Locked Architecture Summary

``` text
                         INTERNET
                            │
                            ▼
                    ┌────────────────┐
                    │   CLOUDFLARE   │
                    │ DNS / HTTPS    │
                    │ Edge / WS      │
                    └───────┬────────┘
                            │
                 ┌──────────┴──────────┐
                 ▼                     ▼
             Next.js                FastAPI
             Frontend                  │
                 │                ┌────┴────┐
                 │                ▼         ▼
                 │            Collector  Scheduler
                 │                │
                 │            ┌───┴───┐
                 │            ▼       ▼
                 │          MEXC    Binance
                 │         PRIMARY  FALLBACK
                 │
                 ▼
             Zustand
                 │
                 ▼
                 UI

FastAPI / Collector / Scanner
            │
            ▼
     Neon PostgreSQL
```

------------------------------------------------------------------------

# 46. Final Locked Decisions Register

## Product

-   Tool #1 is the HTF High/Low Scanner.
-   Primary purpose is identifying what is happening now.
-   Four outcomes: HIGH BREAK, HIGH SWEEP, LOW BREAK, LOW SWEEP.
-   Live crossing is immediate.
-   HTF close determines final classification.
-   Repeated recrosses do not duplicate active events.
-   Events persist historically.
-   Liquidity status is separate from event identity.

## HTF

-   Exact timeframes: 1Y, 6M, 3M, M, W, D, 4H.
-   1Y/6M/3M are calendar periods.
-   Most recently completed HTF candle becomes reference.

## Liquidity

-   Turnover is primary monetary liquidity metric.
-   Volume means contracts.
-   Liquidity filter is configurable.
-   Qualification uses user-entered Liquidity, OI, and Turnover thresholds with OR logic; blank values are ignored.
-   Thresholds are stored server-side, start blank, and are shared by the UI and scan.
-   An all-blank threshold set blocks Scan with “Set at least one threshold to scan”.
-   Missing timeframe references are skipped, not failed, and are picked up on a later scan.
-   Highest Turnover is default liquidity ranking.
-   Liquidity refresh requirement is 5 minutes.

## Providers

-   MEXC primary.
-   Binance fallback.
-   MEXC-specific liquidity cannot be replaced by Binance liquidity.
-   All required MEXC timeframe streams must be unavailable before
    global Binance failover.
-   Partial timeframe failure stays on MEXC.
-   Source metadata is mandatory.

## Market data

-   MEXC global ticker is first-stage feed.
-   Depth is second-stage and dynamic.
-   Depth levels = 10.
-   Depth symbol capacity = 100 default.
-   Depth freshness = 5 seconds default.
-   MEXC K-line WebSocket maintains live candles.
-   REST initializes/reconciles/recoveries.
-   Approximately 500 historical candles/timeframe is default starting
    backfill.
-   Missing data is recovered, never fabricated.

## Backend

-   Python + FastAPI.
-   Persistent VPS.
-   OCI A1 preferred free target.
-   Collector/API/scanner/scheduler co-located initially.
-   systemd supervision.
-   Application scheduler.
-   Singleton collector.
-   REST + WebSocket API.
-   API key baseline.
-   Progressive scaling.

## Database

-   PostgreSQL standard.
-   Neon initial provider.
-   Provider-portable repository abstraction.
-   Historical candles.
-   Active events.
-   Event history.
-   Clusters/member relationships.
-   Liquidity/OI history.
-   Provider/data-quality persistence.
-   No permanent raw WebSocket storage by default.
-   D1 not primary.

## Frontend

-   Next.js.
-   TypeScript.
-   React.
-   Zustand.
-   Tailwind CSS.
-   Lightweight Charts.
-   WebSocket-first realtime.
-   REST initial/reconciliation.
-   Client-side loaded-state filtering.
-   No direct browser exchange connections.
-   Desktop-first.
-   Responsive mobile.

## Design

-   Existing UI remains visual foundation.
-   Dark foundation `#0B1F3A`.
-   Global unlabeled theme toggle.
-   Global far-right settings gear.
-   No user/account control in shell.
-   Left collapsible sidebar.
-   Navigation: Home → Charts → Tools → Events.
-   Tools opens floating scanner submenu.
-   UTC clock always visible.
-   Scanner connection status only on scanner pages.
-   Compact summary.
-   Exact timeframe controls.
-   Table-first desktop scanner.
-   Entire row clickable.
-   400px event drawer.
-   Full-screen drawer on mobile where required.
-   Subtle realtime highlighting.
-   Temporary NEW indicator.
-   Stable ranking position.
-   Column visibility control.
-   Clear stale-data indication.
-   Loading/empty/error states.

------------------------------------------------------------------------

# 47. Completion Status

**PART 5.9 --- COMPLETE TOOL #1 PRD**

The infrastructure and design decisions have been consolidated into one
implementation-ready document.

Obsolete alternatives have been removed from the operative requirements.

This document is intended to be the primary implementation/handoff
specification for Tool #1.

**Coding status remains: NOT STARTED until the user explicitly
authorizes implementation.**
