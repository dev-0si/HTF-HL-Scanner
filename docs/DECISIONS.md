# docs/DECISIONS.md

Keep Vite + React (adapted build); deployment comes later.
Distance column remains percentage distance from current price to the reference level; unchanged.
Theme toggle button removed by owner request; its header spot is reserved for a future Alerts button. Change nothing else.
Backend runs on Node (Express + ws + pg) because AI Studio can't run Python; revisit at deployment
Scope is USDT-quoted perpetuals only (USDT.P). Other quotes are excluded for now. The allowed quote list is a single setting in server.ts
MEXC PRICE_WS starting values (OUR CHOICE, not PRD): 15s stale threshold, exponential reconnect backoff 1s to 30s max, and UNAVAILABLE after 5 consecutive reconnect failures. Bulk REST /api/v1/contract/ticker is fetched on startup and before each 5-minute liquidity snapshot to populate holdVol when push.tickers omits it.
Collector singleton lock lifecycle starting values (OUR CHOICE, not PRD): retry pg_try_advisory_lock(104729) every 2s for up to 60s (fast-retry window) and then every 10s indefinitely in the background until acquired, run SELECT 1 keepalive on collectorLockClient every 30s, set PRICE_WS and DEPTH_WS to UNAVAILABLE on startup before lock acquisition and whenever the collector stops, and automatically re-acquire the lock and restart the collector if collectorLockClient errors or closes. Supports optional DATABASE_URL_DIRECT (non-pooled) for the lock client, falling back to an in-memory derived direct URL (removing -pooler from DATABASE_URL hostname), plus a 200-event in-memory collector log ring buffer exposed at temporary route GET /api/v1/_test/collector-log.
MEXC DEPTH_WS and REST book recovery starting values (OUR CHOICE, not PRD): 5s stream stale threshold, exponential reconnect backoff 1s to 30s max (UNAVAILABLE after 5 consecutive reconnect failures), and REST depth recovery rate-limited to max 2 concurrent workers, minimum 250ms spacing between requests (4 requests/second, safely under MEXC's 10 requests/2s limit for GET /api/v1/contract/depth/{symbol}), 5s per-symbol recovery cooldown, and up to 3 controlled retries per recovery.

## 5.8.1 Cluster scope decisions (revised 2026-10-11, replaces the earlier event-based version)

Definition: a cluster only tells the user that 2 or more HTF levels are ahead within the configured thresholds. It communicates nothing else. A single level is never a cluster. Clusters are not tied to live cross events.

1. Members: only the previous closed candle's High and Low per timeframe, at most 14 levels per instrument (7 timeframes x HIGH and LOW). A member is identified by instrument, timeframe and side, never by price.
2. Instruments: clusters form within the same instrument only, never across instruments.
3. Sides and timeframes: all timeframes (4H, D, W, M, 3M, 6M, 1Y). HIGH and LOW may mix, including on the same timeframe, if within tolerance.
4. Same price: two levels at exactly the same price (for example D Low and 4H Low) count as 2 members and form a cluster, because a distance of 0 is within any tolerance.
5. Minimum size: 2 members. Fewer than 2 means no cluster.
6. Two thresholds, set separately for crypto and forex:
   - Level-to-level tolerance: how close levels must be to each other.
   - Radar distance: how close the area must be to current price. Only areas within this user-adjustable radar settings threshold are shown; all others are hidden.
7. Measurement modes, one active mode per market, applied to both thresholds:
   - Crypto: % of price or fixed price.
   - Forex: % of price or pips. Pip size defaults to 0.0001, JPY pairs 0.01, Gold 0.10. Pip size is a per-instrument config value.
8. Presets (TEST VALUES ONLY, not based on data, to be tuned on live data; forex and Gold finalized at 5.10a):
   - Crypto %, level tolerance Tight / Standard / Wide: 0.15 / 0.25 / 0.50. Distance from price: 1 / 2 / 4.
   - Forex %, level tolerance: 0.03 / 0.05 / 0.10. Distance from price: 0.25 / 0.5 / 1.
   - Forex pips, level tolerance: 3 / 5 / 10. Distance from price: 25 / 50 / 100.
   - Crypto fixed price: custom value only, no presets (one value cannot fit both BTC and low-priced coins). A per-instrument value would be needed.
9. Status: ACTIVE only. No price means no cluster; a usable price is any available price, regardless of quality state. Price-quality states (FRESH, STALE, RECOVERING, DISCONNECTED, INVALID) do not gate clusters; cluster evaluation reads only price proximity to 2 or more levels.
10. A cluster is 2 or more previous-completed-candle HTF High/Low levels with price within the user-defined radar threshold. A cluster is retained across new candle closes while price stays within the threshold. When a new HTF level forms at candle close, it replaces the old level and the cluster is recomputed.
11. Recompute triggers: throttled price ticks (reusing the existing broadcast throttle) and each HTF candle close.
12. Grouping logic: connected chain logic (a level joins if within tolerance of at least one member; connected groups merge into one cluster).
13. Distance from current price: measured to the nearest level in the area (0 if price is inside the area's range).
14. Storage: clusters are computed live in memory with no database writes. event_clusters and cluster_members stay unused. A migration is likely not needed for cluster data.
15. API: emit CLUSTER_REMOVED with the cluster id when a cluster disappears; /scanner/state returns the current live clusters. Reuse of CLUSTER_CREATED / CLUSTER_UPDATED remains open.
16. Settings: persist the radar distance threshold, measurement mode, and preset across restarts, preferably by extending scanner_settings.
17. UI: put the settings dropdown in GlobalSettingsDrawer; add no cluster tab; wire the existing Clusters metric in CompactSummary.tsx to the live cluster count.

Open / UNVERIFIED:
- Whether previous-candle levels per timeframe are available in memory (to be checked read-only in 5.8.2).
- Other price-quality values besides FRESH remain open pending discovery.
- All preset values and Gold pip size are test values.

## 5.9.1 Reconciliation decisions (2026-10-11)

1. POST /api/v1/scanner/reconcile starts a background REST gap check and repair
   (tracked pairs only, one run at a time, cooldown about 60 s, honest result
   counts, never fabricates candles) and returns the current snapshot immediately.
   Authentication on the route is still to be checked. Button wiring belongs to 5.8U.

2. Gap repair triggers: after a K-line component recovers (STALE/RECOVERING to
   HEALTHY, that timeframe's tracked pairs only), at startup (existing check), and
   via manual reconcile. No new timer. Only validated REST candles are inserted.
   Unfillable gaps are recorded as unrecoverable with limited retries. M is repaired
   first, then 3M/6M/1Y are rebuilt. The reference-level cache is refreshed after
   repair. A read-only listing of the 53 stored gaps runs before any repair.
   Closed-candle correction (PRD 13.3) is left out of 5.9.

3. Binance failover state machine is built in 5.9: failover only when all required
   MEXC K-line streams are unavailable; pre-checks on Binance health and equivalence
   (is_binance_fallback_eligible); provider_health is_fallback_active; source
   BINANCE_FALLBACK on every fallback value; return to MEXC after a confirmation
   period (for example 60 s) plus a passed REST reconcile and continuity. No Binance
   WebSocket yet: closed candles come from Binance REST, and the live forming candle
   is marked STALE or DEGRADED. A temporary test switch simulates a MEXC outage and
   is removed in 5.11.

4. (REWORDED 2026-10-11, replaces the locked version; approval pending)
   Gap repair fetches missing candles only from the current primary exchange
   (MEXC or Binance, per the manual switch). The automatic failover never
   fills history holes: no cross-exchange filling, and BINANCE_FALLBACK is not
   used for repaired history. Repaired candles carry their real source (MEXC
   or BINANCE). Candles already stored are not replaced (PRD 13.3). Gaps the
   primary cannot return are recorded as unrecoverable with limited retries.
   If the primary is switched later, a gap can be retried against the new
   primary.

## 5.9.1 Primary exchange switch (approved 2026-10-11)

5. A manual switch lets the user change the primary exchange (MEXC or Binance);
   the primary is not fixed to MEXC. The manual switch is separate from the
   automatic failover, which stays in place.

6. Automatic failover goes to the other exchange: with MEXC primary it fails
   over to Binance, with Binance primary it falls back to MEXC.

7. The manual switch changes live data and newly produced candles only. Stored
   history is not rewritten or re-fetched (PRD 13.3, closed candles immutable).

8. Candles produced while Binance is primary use a new source value, BINANCE,
   added through a migration of the candles source CHECK (db/schema.sql:54-55).
   BINANCE_FALLBACK stays reserved for automatic failover values, so a
   BINANCE_FALLBACK row count still shows whether failover ever ran.

9. PRD 14.6 (MEXC fixed as primary) needs a matching update.

## 5.9.2b DECISIONS (locked in chat 2026-10-12; phase 5.9.2b itself not locked)

1. Manual primary (MEXC or BINANCE) is persisted in table scanner_settings (one row) and kept across restarts.
2. Switch endpoint POST /api/v1/scanner/primary-exchange, body {"primary":..., "confirm":true}. 400 if confirm is not true or primary is invalid. 409 if state is not PRIMARY_OK or a gap run is in flight. Same primary = no change. Response {"primary","previous","testOnly":true}. Takes effect immediately on live data (stub only until 5.9W). Resets gap retry counters (repair_attempt_count 0, UNRECOVERABLE to OPEN). One auth hook point; auth deferred.
3. Binance live source is STUBBED in 5.9 (logs only, no Binance REST or WebSocket). BINANCE is test-only until 5.9W, then the flag is removed. Gap repair with BINANCE primary returns "skipped: Binance repair not available yet" (no MEXC fetch). Amended by decision 5.
4. Failover state machine: PRIMARY_OK, FALLBACK_PENDING (30 s test value), FALLBACK_ACTIVE, RETURN_PENDING (60 s + REST reconcile + continuity). Entry: all required K-line streams of the primary are UNAVAILABLE (required set: 4H, D, W, M; 3M, 6M, 1Y are derived from M). The state machine is evaluated by one collector-level 1 s timer, started after singleton lock acquisition and cleared only on collector shutdown, independent of the K-line WebSocket, plus on health updates. If pre-checks fail after 30 s: stay in FALLBACK_PENDING, re-check on that 1 s loop and on health updates (no state-specific retry timer), log "fallback blocked" once per reason. Manual switch only in PRIMARY_OK. Binance primary falling back to MEXC keeps source MEXC. State is NOT persisted: restart resets to PRIMARY_OK (clears is_fallback_active, one log line); the saved primary is kept.
5. New phase 5.9W (Binance WebSocket: K-lines, price, depth, same health states and labels) after 5.9 and before forex 5.10. Amends decision 3 ("no Binance WebSocket yet").
6. is_primary_active on MEXC provider_health rows follows the primary (FALSE while Binance is primary); is_fallback_active follows the state machine.

## RULE R-5.9.X: INCOMPLETE AND NEW-LISTING SYMBOLS (STRICT)

A symbol is judged only on the candles it actually has, in the database and on MEXC REST. Never create, estimate, backfill, or fabricate candles or gaps for history that does not exist.
A timeframe with no closed candle in the database and none on REST is SKIPPED for that symbol (new listing or incomplete history). A skip is never a failure and never blocks RETURN_PENDING.
A pair for which MEXC REST answers "Contract does not exist" is SKIPPED for all timeframes. A skip is never a failure.
A symbol with no complete W or M candle is evaluated only on the timeframes where it has data (for example 4H and D).
Block the return (rest_no_closed_candles) only if the database has closed candles for that pair and timeframe but REST returns none, and the REST error is not "Contract does not exist".
Pre-listing history is never a gap: do not write OPEN or UNRECOVERABLE gap rows for periods before the first candle the symbol ever had.
Log each skip once: "return check skipped: <reason> <pair>:<tf>". The PRIMARY_OK log shows counts of checked, skipped by reason, and failed.
This rule overrides any earlier rule that conflicts with it. If code and this rule disagree, report it as UNVERIFIED and do not change the rule.

## 5.9W Binance WebSocket (LOCKED 2026-10-14)

10. Streams are opened only for instruments that have a binance_symbol and
    fallback eligibility (instruments.is_binance_fallback_eligible); instruments
    without them are UNAVAILABLE while BINANCE is primary.

11. Depth uses the partial book stream with 10 levels; a REST snapshot is taken
    on every (re)connect.

12. The subscribe pacer is kept; Binance pacing is about 5 subscribes per
    second (test value; the limit is 10 incoming messages per second per
    connection). Stream cap 200 per connection as a config constant (Binance
    doc conflict on 1024 unresolved: re-check once with a live subscribe test
    in 5.9W.2). Symbols are split across sockets when over the cap. A planned
    reconnect before the 24 h connection limit.

13. Reconnect policy is identical to MEXC: exponential backoff 1s to 30s,
    UNAVAILABLE after 5 consecutive failures.

14. Required streams are 4H, D, W, M; 3M, 6M, 1Y are derived from M. The
    required set follows the current primary.

15. provider_health rows are written for BINANCE; the hardcoded MEXC updates
    (component health, is_fallback_active, is_primary_active) follow the current
    primary.

16. Base URL wss://fstream.binance.com with routed paths; depth streams on
    /public; kline and price streams on /market; unrouted URLs are not used
    (legacy decommissioned 2026-04-23). Source: official Binance USD-M
    Futures WebSocket docs.

17. Live candle source is BINANCE under manual primary; BINANCE_FALLBACK is
    used only on automatic failover.

18. Test hooks (testOnly flag, outage switch, backdate anchor) stay until 5.11.
19. Binance depth uses the 10-level partial book stream at 500 ms, stored as
    a config constant (`<symbol>@depth10@500ms`). The official USD-M Futures
    connector documents 500 ms as an allowed update speed.
20. Simulated Binance depth handling: each frame replaces the stored top-10
    book (no diff-merge); `pu !== previous u` is a gap and triggers a REST
    snapshot. No frame for 5 update intervals (2.5 s) marks depth DEGRADED and
    reconnects; each connect takes a REST snapshot. Three failed resync tries
    mark depth UNAVAILABLE and enter the existing reconnect/backoff path. The
    stale multiplier, resync try limit, and REST snapshot limit are config
    constants. On a connection's first frame, with no previous `u`, accept it
    as a baseline and set `previous u` to its `u`; UNVERIFIED against Binance
    recovery guidance. Live replace semantics are parked; mock-only validation.

21. Simulated 5.9W.2e provider health: BINANCE uses the same 10 component keys
    and timeframe values as MEXC: REST, PRICE_WS, DEPTH_WS, KLINE_4H, KLINE_D,
    KLINE_W, KLINE_M, KLINE_3M, KLINE_6M, KLINE_1Y. Derived 3M/6M/1Y rows
    follow KLINE_M. REST covers kline close confirmation and depth snapshots.
    Rows are created on first activation; default OFF writes and creates no
    rows. Use only HEALTHY, DEGRADED, and UNAVAILABLE. Write only on state
    transitions or reconnect_count changes. Stale means DEGRADED; five socket
    failures or three failed depth resyncs mean UNAVAILABLE; recovery means
    HEALTHY. Feed reconnect_count, error_reason, and last_usable_event_at from
    manager/runner state. Leave is_primary_active/is_fallback_active at schema
    defaults until 5.9W.2f; no schema change or live primary/failover wiring.
    UNVERIFIED: provider_session_id population; reconnect-count aggregation
    across multiple sockets; REST-row state arbitration across kline confirms
    and depth snapshots; the row target for the three-failed-resync trigger.

22. Replace System Safety with an enabled Liquidity filter based
    on top-10 order-book depth amount (bid plus ask, USD). Default threshold is
    $500K; use the Turnover presets ($500K+, $1M+, $5M+, $10M+, $50M+, $100M+,
    Custom). Treat missing depth as $0 when comparing thresholds, matching the
    Turnover null rule. Liquidity, Turnover, and OI are independent filters,
    each with its own enable toggle and threshold; no combined filter logic is
    presented.

23. Scanner Age display follows the implemented floored tiers: seconds below
    60 seconds, minutes below 60 minutes, hours below 24 hours, otherwise days;
    append `ago` (for example, `41s ago`, `4m ago`, `5h ago`, `7d ago`).

24. A successful Scan result line hides after 10 seconds. A new scan clears the
    line immediately; errors remain visible until the next scan.

25. Show eight shimmering skeleton rows during initial table loading and scans;
    dim existing rows beneath the skeleton while a scan runs.

26. Place the event counter immediately after the Scan button.

27. Remove unused scanner-store code: active filter chips had no UI consumer
    (repo grep found `ActiveFilterChipItem` only in `src/types/scanner.ts` and
    `src/store/useScannerStore.ts`; `activeChips` and `computeActiveChips`
    matches were confined to the store), `sortLiquidity` had no call site,
    and reducer hop / EVENT_UPDATED diagnostics only wrote to the console.

28. Age uses `detected_at` (local detection time; PRD:1593 says “cross
    detection time”). Desktop ScannerTable.tsx:367 and mobile
    ScannerTable.tsx:528 both use `evt.timestamp`. The PRD does not define
    exact exchange tick time; deferred.

29. Instrument qualification uses only user-entered thresholds:
    Liquidity >= L OR Open Interest >= O OR Turnover >= T.

30. Blank thresholds do not participate in the OR qualification formula. All
    three thresholds must be supplied before Scan can run. Any positive numeric
    threshold is allowed.

31. [Superseded by 47] Remove the safety filter and all other qualification
    rules. Active status, public API availability, and a non-null MEXC symbol
    are availability checks only.

32. Do not use default or pre-filled threshold values. Presets such as `$500K+`
    remain available as explicit user selections; no preset is selected on
    load.

33. [Superseded by 47] If all three thresholds are blank, block Scan and show
    “Set at least one threshold to scan”.

34. Store thresholds in a server-side database setting written by the UI and
    used by both the UI and scan. The setting row starts empty.

35. Scan an instrument on each timeframe with a completed reference candle.
    Skip missing W/3M/6M/1Y references, do not count them as failures, and pick
    them up automatically once those references exist.

36. Each event stores initial Open Interest, Turnover, and Liquidity values,
    with a noted-at time for each metric.

37. Capture initial Open Interest and Turnover when the event is created. A
    later Scan never replaces any initial value; values stay fixed until event
    expiry, and a new event receives a new baseline.

38. [Superseded by 49] If Liquidity is unavailable at event creation, capture
    it the first time depth data arrives during the event. Show a dash until
    then and keep the dash if depth data never arrives.

39. Each scan-table metric cell shows only a direction arrow and live percentage
    change versus the event's initial value; do not show initial or current
    values in the cell.

40. The event drawer shows initial and current Liquidity, Open Interest, and
    Turnover values, plus the noted-at time for each initial value.

41. Initial-value trends compare only against the event's initial value. Do not
    use a rolling or 5-minute comparison window.

42. Keep the live depth cap at 100 symbols for this feature. Liquidity refresh
    for symbols outside the cap remains an open question, not a decision.

43. Show an up arrow in green and a down arrow in red. Show a grey arrow when
    the absolute percentage change is less than 0.5%.

44. If an initial metric value is zero, show a dash instead of a percentage.

45. [Superseded by 49] Ignore Liquidity depth data that arrives after an event
    expires; keep the Liquidity dash.

46. [Superseded by 51] Keep the remaining initial-metric trend questions open:
    unavailable OI or Turnover at event creation, missing or stale live
    metrics, noted-at time format/timezone, and expired-event current values.

47. All three user thresholds—Liquidity `L`, Open Interest `O`, and Turnover
    `T`—are required before Scan can run. If any is blank, block Scan and show
    “Set all three thresholds to scan”. Qualification remains Liquidity >= L
    OR Open Interest >= O OR Turnover >= T. There is no safety filter or other
    qualification rule. Active status, public API availability, and a
    non-null MEXC symbol are availability checks only. This supersedes decisions
    31 and 33.

48. Presets such as `$500K+` remain user-selected options. Do not pre-fill any
    threshold or select a preset on load. This clarifies decision 32.

49. At event creation, snapshot the user's Liquidity threshold as the labeled
    placeholder “threshold (no live depth yet)”, noted at creation time. The
    scan-table cell shows a dash with no arrow or percentage until depth arrives.
    The first live depth value during the event replaces the placeholder as the
    fixed Liquidity baseline, noted at arrival time, and never resets. If depth
    does not arrive before expiry, keep the labeled placeholder in the drawer
    and the dash in the cell. Ignore depth arriving after expiry. This
    supersedes decisions 38 and 45.

50. Store noted-at times in UTC and display them in the viewer's local time as
    `YYYY-MM-DD HH:mm` with a timezone label. For expired events, show the last
    value observed before expiry as current, frozen and labeled “at expiry”.

51. Keep open only these questions: (a) OI or Turnover unavailable at event
    creation; (b) a live metric missing or stale. Noted-at time format/timezone
    and expired-event current-value behavior are settled by decision 50. This
    supersedes decision 46.
