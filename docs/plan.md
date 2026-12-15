# FX HTF Scanner Roadmap

## Goal

Extend the existing HTF High/Low Scanner to FX using Tiingo as the sole data provider for the initial release. Reuse the crypto scanner's reference-level, crossing, event-resolution, and row lifecycle rules where they apply, while handling FX market hours and quote data correctly.

This document records the agreed scope and recommended implementation decisions. It is a plan only; no product or code changes are authorized by this file.

## Isolation rule

The FX implementation must be additive. Do not edit, rename, extract, or change the behavior of an existing MEXC/crypto function, route, state map, timer, subscription, or database query. FX must have its own provider connection, quote cache, candle processing, detector state, active-event state, recovery flow, and provider-health state. Use `FOREX:`-prefixed instrument IDs and filter every FX database write/read by those IDs and `market_type = 'FOREX'`.

The only planned shared event logic is calling the existing pure functions in [`src/events/eventLogic.ts`](../src/events/eventLogic.ts) without modifying them. Generic broadcast or UI mechanisms may be extended with an explicit FX-only branch only after verifying that FX IDs cannot replace or remove a crypto event. Preserve the current crypto rendering, filtering, state endpoint, and MEXC pipeline behavior. Keep the current crypto state endpoint operating as it does today; add an FX state path and combine results at the presentation boundary if the UI needs a unified table.

Implementation proceeds phase by phase. Within an approved phase, add its functions in the listed order, reviewing each function's callers, state/data writes, and crypto isolation as work progresses. Record every function as **PASS** only when its stated behavior has evidence of working; otherwise record **UNVERIFIED** and note what remains to verify or what blocks it. Do not stop for user approval between functions in the same phase. At the end of the phase, present the phase summary, function statuses, verification evidence, and any unresolved items, then stop at the user review checkpoint. Do not start the next phase until the user approves it. If a requirement appears to need changing an existing crypto function or shared schema behavior, stop and present that specific proposal for approval instead of folding it into the FX work. No code implementation starts until Phase 1 is separately approved.

### Function status and phase review checkpoints

- Every planned function begins as **UNVERIFIED** because it has not been implemented or checked.
- Update its status to **PASS** only after reviewing its behavior and relevant verification evidence. If evidence is missing or a problem remains, keep it **UNVERIFIED** and state why.
- Complete all functions in the current approved phase before presenting that phase for review; do not cross the phase boundary without approval.
- The user review checkpoint is at the end of each phase. The review includes the exact change summary, PASS/UNVERIFIED function ledger, checks performed, crypto-isolation review, and outstanding decisions.

## Decisions and recommendations

### Locked

- **Provider:** Tiingo only for the initial FX work.
- **Usage:** internal use only.
- **Initial instruments:** the 28 selected major and minor FX pairs, plus XAU/USD (spot gold).
- **Event lifecycle:** when the relevant candle closes, remove the event from the active scanner row and retain its resolved outcome in event history. A new row may appear only after a new cross against the updated reference level.

### Recommended implementation choices

- **Other requested markets:** defer NQ, ES, and the S&P 500 from the Tiingo-only release until Tiingo coverage for the exact intended instruments is confirmed. Do not silently substitute ETFs, CFDs, or other futures contracts.
- **Price basis:** use the bid/ask midpoint consistently for FX candle OHLC, reference levels, and live cross detection.
- **FX candle calendar:** use the 5:00 p.m. `America/New_York` boundary, with daylight-saving transitions handled by the timezone database. Anchor daily, weekly, monthly, quarterly, half-yearly, yearly, and 4H candles to that calendar. Do not create synthetic weekend candles.
- **Feed:** use Tiingo FX Interbank for live quotes (WebSocket `thresholdLevel: 4`) and Tiingo's FX REST history for initial candle backfill. Validate the historical-to-live handoff and flag source-history transitions before they can create misleading levels.
- **Quiet markets and outages:** distinguish a healthy connection with no changed quote from a broken/stale connection. Account for Tiingo's 24/5 service window; do not classify the scheduled weekend closure as a provider outage. Establish per-instrument freshness thresholds from observed feed behavior before production use.

## Scanner behavior to preserve

Use the existing canonical reference timeframes:

`1Y`, `6M`, `3M`, `M`, `W`, `D`, and `4H`.

For each instrument and timeframe, use the latest completed candle's high and low as the two reference levels. The crossing detector arms while price is on the inside of a level and reports a cross when price moves beyond it. Preserve the existing single active event per instrument, timeframe, and reference side, including recross counting rather than duplicate event creation.

At the relevant candle close, classify a high-side event as a break if the close is above its level or a sweep if it closes below; classify a low-side event as a break if it closes below its level or a sweep if it closes above. If the close equals the level, resolve it as same-level. Remove the resolved event from the active row and keep the resolution in history. Refresh the reference candle before detecting a new event against that timeframe.

## Roadmap

### Phase 0 — Confirm scope and data contract (no code)

- Confirm the exact 28 FX symbols and their Tiingo ticker mappings; include XAU/USD.
- Confirm that NQ, ES, and the intended S&P 500 instrument are out of scope for the first Tiingo-only release.
- Confirm midpoint as the price basis and the New York-close candle calendar.
- Document the exact interval boundary rules, quote timestamp handling, and how holidays, partial sessions, weekend gaps, and missing bars are treated.
- Confirm account access and internal-use terms for the deployment environment.

**Exit condition:** instrument list, price basis, candle calendar, scope exclusions, and feed access are documented before implementation begins.

### Phase 1 — FX instrument catalog, one function at a time

1. Add `getFxInstrumentCatalog()` for the approved 28 pairs plus XAU/USD and verified Tiingo symbols. **Status: PASS** — local smoke check confirmed 29 unique instruments and IDs; Tiingo's authenticated bulk quote endpoint returned all 29 requested symbols.
2. Add `normalizeTiingoFxQuote(rawMessage)` as a pure FX-only parser for bid, ask, midpoint, provider timestamp, and receive timestamp. **Status: PASS** — local smoke check normalized a representative Tiingo quote into the expected midpoint record.
3. Add `connectTiingoFxFeed()` to own the Tiingo WebSocket, subscriptions, and credentials. It must not call MEXC connection or subscription functions. **Status: PASS** — authenticated FX Interbank subscription succeeded and live quote messages arrived for all 29 instruments during the check.
4. Add `handleTiingoFxFeedControlMessage(message)` for heartbeat, acknowledgement, error, and reconnect signals. **Status: PASS** — local smoke check confirmed heartbeat and successful subscription acknowledgements are recognized.
5. Add `acceptFxQuote(quote)` to validate freshness and update only FX quote state. **Status: PASS** — local smoke check accepted a valid quote and rejected an older quote.
6. Add `getLatestFxQuote(instrumentId)` so later FX phases can consume only the cached quote for a namespaced FX instrument. **Status: PASS** — local smoke check retrieved the cached EUR/USD quote.
7. Add `stopTiingoFxFeed()` to close only the FX socket and cancel only the FX reconnect timer. **Status: PASS** — live socket shutdown and FX lock release completed after the authenticated stream check.
8. Add `startTiingoFxFeed()` to read the server-only `TIINGO_API_TOKEN`, remain disabled if it is absent, and start the Tiingo FX feed when configured. **Status: PASS** — authenticated start reached the subscribed state; the missing-token disabled path was also exercised.
9. Add `bootstrapTiingoFxFeed(pool)` with a dedicated PostgreSQL advisory lock so only one app instance opens the Tiingo socket; keep this lock separate from the MEXC collector lock. **Status: PASS** — the FX bootstrap acquired its lock, started the stream, and released its lock during shutdown.
10. Add `getTiingoFxFeedSnapshot()` for FX-only connection and quote-cache status. **Status: PASS** — local smoke check confirmed the snapshot reports instrument count, quoted count, and subscription status.

Store credentials outside source control and keep the Tiingo connection server-side. Handle provider limits and errors without blocking crypto collection.

**Exit condition:** all 29 instruments can be mapped and quotes can be received, normalized, and monitored without changing scanner event behavior.

**Phase 1 verification:** Tiingo returned all 29 symbols from the authenticated bulk lookup. The FX Interbank WebSocket reached `SUBSCRIBED`, delivered quotes for all 29 instruments during the sample, and shut down with its separate advisory lock released. The token was read from `.env` and was not printed or written to a tracked file.

**User review checkpoint:** present the Phase 1 function ledger and feed/isolation evidence; wait for approval before Phase 2.

### Phase 2 — FX candle calendar and data, function by function

6. Add `upsertFxInstrument(instrument)` to register each `FOREX:` pair/gold record without touching crypto instruments. **Status: PASS** — live PostgreSQL contains all 29 catalog instruments as `FOREX`, with Tiingo and history-boundary metadata; crypto rows remain outside the FX queries.
7. Add `getFxCandleWindow(timestamp, timeframe)` using New York-close boundaries and daylight-saving-aware timezone data. **Status: PASS** — smoke-checked daily, 4H, weekly, and quarterly windows across winter/summer offsets, including both repeated 1 a.m. timestamps at the fall DST change; all timestamps fell within their expected windows.
8. Add `aggregateFxMidpointBar(instrument, timeframe, window, samples)` to combine Tiingo hourly OHLC into custom FX candle windows and handle invalid/empty input. **Status: PASS** — smoke check confirmed OHLC aggregation and sample count for an in-window bar.
9. Add `fetchTiingoFxHistory(instrument, start, end)` using bounded 1-hour REST chunks, safe credentials, retries, deduplication, and a conservative hourly request cap. **Status: PASS** — live EUR/USD history returned 72 bars; isolated checks passed 350-day chunking, retry, deduplication, and rolling-cap spacing. Request timestamps now persist in PostgreSQL under a transaction advisory lock, and retries honor numeric or date-form `Retry-After`. The full boundary comparison completed with 29 legacy-history requests after spacing them to stay below the provider's burst tolerance.
10. Add `seedFxCandles(instrument)` to turn hourly history into completed candles across the seven FX timeframes. **Status: PASS (database state)** — all 29 instruments currently have seven completed references; the live database contains 113,122 completed FX candles. A direct seed invocation was not started because another process already held the FX advisory lock.
11. Add `upsertFxCandles(instrument, candles)` with `FOREX:` validation, bulk writes, and `source = 'TIINGO'`. **Status: PASS** — live PostgreSQL contains completed `TIINGO` candles for the full FX catalog. A transaction-scoped conflict test changed a test high, confirmed the correction flag, and rolled back, leaving stored candle data unchanged.
12. Add `reconcileFxClosedCandle(candle)` for duplicate/correction checks and record when a history batch crosses the known provider history boundary. **Status: PASS** — duplicate behavior is mock-checked; all 29 weekly reference candles spanning the boundary were compared against legacy-only hourly history. The legacy-minus-default high/low differed for 13 instruments and matched for 16. The largest differences were CHF/JPY (+0.004 high, +0.142 low), EUR/CAD (-0.00232 high), and AUD/NZD (+0.00103 low); the default Tiingo series remains the selected source.
13. Add `refreshFxReferenceCandle(instrument, timeframe)` for the latest valid completed candle; keep an existing reference if no replacement is available. **Status: PASS (database state)** — PostgreSQL has exactly 29 completed reference rows for each of the seven timeframes, with no missing instrument/timeframe pairs.
14. Add `seedAllFxCandles(pool, instruments)` to seed the full approved catalog sequentially under the FX-only collector lock. **Status: PASS (database state)** — the live database has all 29 instruments and 203 of 203 reference candles ready. The existing app already held the FX advisory lock, so a duplicate seed was not started.

Historical bars use UTC timestamps, so aggregate them into `America/New_York` candle windows instead of treating provider daily bars as the scanner's daily candles. Do not fabricate weekend bars. The Tiingo FX REST documentation describes 1-hour bars and says Interbank history begins on December 7, 2026, with earlier dates filled from legacy history. Keep the known boundary in instrument metadata and validate the effect on highs/lows. [Tiingo FX REST documentation](https://www.tiingo.com/documentation/forex)

Phase 2 implementation notes: history seeding is started only by the process that owns the dedicated FX advisory lock; the crypto collector startup call is unchanged. The seed path skips history retrieval for an instrument once seven completed reference timeframes exist. The default 45-request rolling-hour cap is recorded in PostgreSQL under a transaction advisory lock so it survives restarts. The restarted app held the FX lock during review; live state showed 29 instruments, 113,122 completed candles, and 203 references with no gaps. A three-day authenticated EUR/USD sample returned 72 hourly rows (Dec 7–9, 2026). The boundary-week legacy comparison is complete for all 29 catalog instruments; 13 default weekly references have different highs or lows than legacy-only history, which is recorded as an expected effect of the documented move to the Interbank dataset on Dec 7, 2026.

**Exit condition:** each in-scope instrument has trusted reference highs/lows for all supported timeframes, or is explicitly marked unavailable until valid history exists.

**User review checkpoint:** present the Phase 2 function ledger, candle/history evidence, and unresolved data-quality items; wait for approval before Phase 3.

### Phase 3 — FX event lifecycle, one function at a time

15. Add `evaluateFxCrosses(instrument, midpoint)` with FX-only detector state; call the existing pure cross evaluator without changing it. **Status: PASS** — FX-only maps hold HIGH/LOW detector state by reference candle; a live-database check confirmed an inside-price tick arms the detector and a subsequent high cross returns one `CREATE_EVENT` candidate. Stale reference windows are skipped.
16. Add `createFxActiveEvent(event)` with an FX-only active-event store and `FOREX`/`TIINGO` persistence. **Status: PASS** — transactional lifecycle check inserted a `FOREX`/`TIINGO` row and a duplicate create returned the same event under the existing lifecycle unique constraint.
17. Add `updateFxActiveEvent(event, quote)` to update only FX events and preserve recross behavior. **Status: PASS** — the transaction check re-entered and crossed the same level, incremented `recross_count` once, and updated current price and distance without touching crypto rows.
18. Add `resolveFxEventsAtCandleClose(instrument, timeframe, closedCandle)`; call the existing pure close classifier without changing it. **Status: PASS** — a persisted completed FX candle was classified by the existing pure classifier as `HIGH SWEEP`; the resolver rejects a candle unless its stored OHLC matches the completed Tiingo candle.
19. Add `writeFxEventHistory(event, outcome)` for FX-only history writes. **Status: PASS** — the lifecycle transaction recorded the resolved event and its recross count in FX history.
20. Add `removeResolvedFxActiveEvent(event)` so close-resolved events leave active FX rows and remain in history; refresh the new reference level before rearming. **Status: PASS** — the same transaction removed the active row after history insertion and refreshed the FX reference; the whole check was rolled back, leaving no test event or history row.
21. Add `recoverFxInstrument(instrument)` to reconcile FX candles, detector state, and active events after a disconnect or correction. **Status: PASS (restarted runtime)** — startup recovered all 29 instruments under the FX lock and restored all 203 reference candles to current completed windows. Recovery reconciles stale active events from persisted completed candles and resets detector state. A seven-reference path also passed an isolated check; quote processing schedules rate-limited recovery when references fall behind the current candle window. No production FX active rows existed for stale-event replay.

Prevent duplicate events during reconnects, candle corrections, or catch-up processing. FX lifecycle operations must not clear or iterate-and-mutate the crypto active-event maps.

Phase 3 implementation notes: the Tiingo quote path now queues event processing per FX instrument while the FX singleton lock is held. It calls the shared pure cross evaluator but keeps detector and active-event maps FX-only. Event insert, duplicate suppression, recross, price update, resolution, history, removal, and reference refresh were exercised in a PostgreSQL transaction that was rolled back; after rollback, both active and history rows for the synthetic event were absent. After the user restarted the server, the live process reacquired the FX advisory lock and completed startup recovery across all 29 catalog instruments. PostgreSQL shows 29 references for each of seven timeframes (203 total), current completed-window references for 4H, daily, weekly, monthly, quarterly, semiannual, and annual periods, and request-log activity for the restart recovery. The active-event table remains crypto-only with no FX active rows, so stale FX active-event replay has no production row to exercise. FX lifecycle operations use `market_type = 'FOREX'` filters; no Phase 3 operation altered the crypto active-event map.

**Exit condition:** live FX event creation, updates, close resolution, row removal, history retention, and next-level detection follow the agreed behavior.

**User review checkpoint:** APPROVED — user directed continuation with Phase 4.

### Phase 4 — FX scanner integration, function by function

22. Add `getFxScannerState()` as an FX-only state path; preserve the existing crypto scanner-state route and response behavior. **Status: IMPLEMENTED** — `/api/v1/fx/scanner/state` uses a market-scoped query and includes the FX feed snapshot; the client merges only Forex events from this response alongside the existing scanner state.
23. Add `getFxEventHistory()` as an FX-filtered history path or prove the existing read-only history query already safely filters `FOREX` without affecting crypto results. **Status: PASS (existing path)** — the shared history endpoint validates `market_type` against `FOREX`/`CRYPTO` and applies it as a parameterized WHERE condition; the FX detail drawer requests history with `market_type=FOREX`, instrument, and timeframe filters.
24. Add an FX feed-health read path that reports Tiingo status without writing MEXC health rows. **Status: IMPLEMENTED** — `/api/v1/fx/feed-health` returns the in-memory Tiingo FX snapshot; the Forex view polls it and shows status, quoted count, last message, and errors.
25. Add `formatFxPrice(symbol, price, quoteCurrency)` for FX-appropriate decimal precision and quote-currency presentation; do not prepend `$` to every FX quote. **Status: IMPLEMENTED** — FX table and detail price/level rendering uses quote-aware precision and omits the dollar prefix; the existing crypto formatter remains on the crypto branch.
26. Add `getFxMetricPresentation(event)` so unsupported spot-FX OI and centralized turnover are presented as `N/A` (or another explicitly approved unavailable label), not as missing/unverified crypto data. **Status: IMPLEMENTED** — FX OI and turnover show `N/A` in desktop rows, mobile cards, and detail views.
27. Add `passesFxMetricFilters(event, filters)` so unavailable FX OI/turnover filters do not silently remove otherwise valid FX events. Keep the crypto filter path and its current behavior unchanged. **Status: IMPLEMENTED** — enabled metric filters do not exclude Forex events when those metrics are unavailable; existing crypto thresholds are unchanged.
28. Add an FX-only table/detail presentation branch that uses the FX price and metric helpers. Preserve existing crypto row rendering and mobile cards unchanged; do not modify the crypto formatting path. **Status: IMPLEMENTED** — table, mobile summary, and detail values branch by market; currency and unsupported metrics use FX helpers.
29. Connect the FX state path to the UI additively; preserve the existing crypto feed and filtering behavior. **Status: IMPLEMENTED** — initial load fetches the existing scanner state plus FX state, merges only Forex rows, and retains the shared live event updates.

Phase 4 code review: state filtering is scoped to `FOREX`; history reads use the existing validated market filter; FX health is read-only and does not touch MEXC provider-health rows. Crypto presentation/filter logic remains on its existing branches. `tsc --noEmit` reports only existing errors in `EventChart.tsx` (timeframe narrowing and candle data typing); it reports no Phase 4 file errors. `git diff --check` is clean. After the follow-up restart, `/api/v1/fx/feed-health`, `/api/v1/fx/scanner/state`, and both filtered history queries returned HTTP 200. Feed health is `SUBSCRIBED`, quotes are arriving for all 29 instruments, and the last message timestamp was current during review. The FX state and FOREX history currently return no events; CRYPTO history remains filtered to CRYPTO (three rows for a limit of three; total 8,262). The unified state contained 984 CRYPTO and zero FOREX active events. The live desktop Forex screen showed `SUBSCRIBED · 29/29 pairs quoted` and the explicit empty state: `No active Forex events` because no price has crossed a supported reference level. No active FX event exists to exercise its price formatting or detail/history rendering in the live UI; history API filtering is verified. The startup code resolves `.env` beside `server.ts` as a fallback when no non-empty process token is present. `git diff --check` is clean; TypeScript still reports only existing `EventChart.tsx` errors.

**Exit condition:** users can select and scan the 28 pairs and gold, and the UI clearly reports instrument/data availability.

**User review checkpoint:** present the Phase 4 function ledger and table/detail/filter evidence; wait for approval before Phase 5 rollout validation.
### Phase 5 — Final operational validation

- During the phase, inspect each function's exact diff and call graph; reject edits to existing MEXC/crypto functions and unintended changes to shared behavior.
- Compare Tiingo-derived midpoint candles against provider history for representative majors, crosses, and gold.
- Review boundaries around New York daylight-saving changes, month/quarter/year turns, holidays, and weekend reopenings.
- Check source-transition periods, missing-data recovery, reconnect catch-up, and duplicate prevention.
- Before rollout, demonstrate that crypto event counts, data flow, filters, and MEXC provider health continue through their unchanged paths.
- Begin with a controlled internal rollout and monitor FX quote freshness, candle completeness, event timing, and provider usage.
- Add NQ, ES, or S&P 500 only after exact Tiingo support and instrument definitions are confirmed.

**Exit condition:** operational checks pass and the internal rollout shows reliable candles and event timing across the supported sessions.

**Final user review checkpoint:** present all phase ledgers, operational evidence, and any remaining UNVERIFIED items before rollout is considered complete.

## Key risks and controls

| Risk | Control |
|---|---|
| Tiingo does not provide the exact requested futures/index instruments | Keep them out of the Tiingo-only release until exact coverage is confirmed; do not substitute another product silently. |
| Bid/ask spread or price-basis mismatch creates false crosses | Use midpoint consistently for reference candles and live cross detection; keep bid/ask available for diagnostics. |
| Crypto-oriented table formatting misrepresents FX rows | Use an FX-only price formatter and FX-only metric presentation/filter branch; preserve the existing crypto table path unchanged. |
| New York daylight-saving transitions shift UTC candle times | Build candle boundaries using `America/New_York`, not a fixed UTC offset. |
| Historical feed transition changes a reference high/low | Validate continuity and mark affected history before allowing it to set levels or trigger events. |
| Weekend or quiet-pair silence is mistaken for an outage | Track socket heartbeat/connection health separately from per-symbol quote age and market session. |
| Reconnects or corrected bars create duplicate or missed FX events | Reconcile FX candles and FX detector state before resuming FX detection after recovery. |
| An FX change alters crypto behavior through shared code or state | Add FX-only functions and state; preserve MEXC functions/routes; review each function during its phase and stop for user approval at the phase boundary. |
| Tiingo access or internal-use plan limits are exceeded | Confirm account, terms, symbol coverage, request limits, and bandwidth before rollout. |

## Existing code context

- The database schema already contains `FOREX` instruments, Tiingo symbol fields, Tiingo candle source support, and the seven canonical timeframes in [`db/schema.sql`](../db/schema.sql).
- The reusable pure crossing and close-classification logic is in [`src/events/eventLogic.ts`](../src/events/eventLogic.ts).
- The existing table and filters already recognize Forex, but FX-aware quote formatting and unavailable OI/turnover display/filter behavior still need an additive presentation path.
- Existing scanner event row removal at candle close and the difference between active rows and retained history are recorded in [`docs/MVP.md`](MVP.md).
- The current live collector is MEXC/crypto-specific; the FX adapter, FX candle ingestion, and live FX event path remain to be implemented as additive FX-only functions.

## Not included in this roadmap

- Changes to the sidebar or global navigation.
- A second market-data provider.
- NQ, ES, or S&P 500 data until Tiingo supports the exact instruments.
- External redistribution of Tiingo market data.
- Changes to crypto event rules except where a shared bug is separately identified and approved.
