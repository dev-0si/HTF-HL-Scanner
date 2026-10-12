Keep Vite + React (adapted build); deployment comes later.
Theme toggle button removed by owner request; its header spot is reserved for a future Alerts button. Change nothing else.
Backend runs on Node (Express + ws + pg) because AI Studio can’t run Python; revisit at deployment
Scope is USDT-quoted perpetuals only (USDT.P). Other quotes are excluded for now. The allowed quote list is a single setting in server.ts
MEXC PRICE_WS starting values (OUR CHOICE, not PRD): 15s stale threshold, exponential reconnect backoff 1s to 30s max, and UNAVAILABLE after 5 consecutive reconnect failures. Bulk REST /api/v1/contract/ticker is fetched on startup and before each 5-minute liquidity snapshot to populate holdVol when push.tickers omits it.
Collector singleton lock lifecycle starting values (OUR CHOICE, not PRD): retry pg_try_advisory_lock(104729) every 2s for up to 60s (fast-retry window) and then every 10s indefinitely in the background until acquired, run SELECT 1 keepalive on collectorLockClient every 30s, set PRICE_WS and DEPTH_WS to UNAVAILABLE on startup before lock acquisition and whenever the collector stops, and automatically re-acquire the lock and restart the collector if collectorLockClient errors or closes. Supports optional DATABASE_URL_DIRECT (non-pooled) for the lock client, falling back to an in-memory derived direct URL (removing -pooler from DATABASE_URL hostname), plus a 200-event in-memory collector log ring buffer exposed at temporary route GET /api/v1/_test/collector-log.
MEXC DEPTH_WS and REST book recovery starting values (OUR CHOICE, not PRD): 5s stream stale threshold, exponential reconnect backoff 1s to 30s max (UNAVAILABLE after 5 consecutive reconnect failures), and REST depth recovery rate-limited to max 2 concurrent workers, minimum 250ms spacing between requests (4 requests/second, safely under MEXC's 10 requests/2s limit for GET /api/v1/contract/depth/{symbol}), 5s per-symbol recovery cooldown, and up to 3 controlled retries per recovery.

## 5.8.1 Cluster scope decisions (revised 2026-10-11, replaces the earlier event-based version)

Definition: a cluster is a reference-area view for the user. It is 2 or more HTF previous-candle levels that sit within tolerance of each other and close to current price. A single level is never a cluster. Clusters are not tied to live cross events. This supersedes the event-based wording in PRD section 6 (the PRD needs a matching update).

1. Members: only the previous closed candle's High and Low per timeframe, at most 14 levels per instrument (7 timeframes x HIGH and LOW). A member is identified by instrument, timeframe and side, never by price.
2. Instruments: clusters form within the same instrument only, never across instruments.
3. Sides and timeframes: all timeframes (4H, D, W, M, 3M, 6M, 1Y). HIGH and LOW may mix, including on the same timeframe, if within tolerance. Mixed timeframes are shown on the dashboard.
4. Same price: two levels at exactly the same price (for example D Low and 4H Low) count as 2 members and form a cluster, because a distance of 0 is within any tolerance.
5. Minimum size: 2 members. Fewer than 2 means no cluster.
6. Two thresholds, set separately for crypto and forex:
   - Level-to-level tolerance: how close levels must be to each other.
   - Distance from current price: how close the area must be to current price.
7. Measurement modes, one active mode per market, applied to both thresholds:
   - Crypto: % of price or fixed price.
   - Forex: % of price or pips. Pip size defaults to 0.0001, JPY pairs 0.01, Gold 0.10. Pip size is a per-instrument config value.
8. Presets (TEST VALUES ONLY, not based on data, to be tuned on live data; forex and Gold finalized at 5.10a):
   - Crypto %, level tolerance Tight / Standard / Wide: 0.15 / 0.25 / 0.50. Distance from price: 1 / 2 / 4.
   - Forex %, level tolerance: 0.03 / 0.05 / 0.10. Distance from price: 0.25 / 0.5 / 1.
   - Forex pips, level tolerance: 3 / 5 / 10. Distance from price: 25 / 50 / 100.
   - Crypto fixed price: custom value only, no presets (one value cannot fit both BTC and low-priced coins). A per-instrument value would be needed.
9. Status, only two values:
   - ACTIVE: 2 or more levels within level tolerance, area within the distance threshold of current price, price data fresh.
   - STALE: the instrument's price data is stale (existing 15 s price threshold, test value).
   - There is no RESOLVED status. A cluster disappears when it stops meeting the rules (price moved away, a new candle closed and levels changed, or levels drifted apart).
10. Recompute triggers: throttled price ticks (reusing the existing broadcast throttle) and each HTF candle close.
11. Grouping logic: connected chain logic from PRD section 6 (a level joins if within tolerance of at least one member; connected groups merge into one cluster). Not re-confirmed by the user for the new definition.
12. Distance from current price: measured to the nearest level in the area (0 if price is inside the area's range).
13. Storage: clusters are computed live in memory with no database writes. event_clusters and cluster_members stay unused. A migration is likely not needed.

Open / UNVERIFIED:
- Whether previous-candle levels per timeframe are available in memory (to be checked read-only in 5.8.2).
- PRD section 6 still describes event-based clusters and needs a matching update.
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

   ## 5.9.1 Primary exchange switch (approved 2026-10-11, not locked)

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

RESPONSE RULES (apply to every prompt)
1. Do only the listed tasks. Do not remove, rewrite or "improve" existing checks or code outside the scope. If something outside the scope blocks you, report it as UNVERIFIED and stop.
2. Reply only in the FINAL REPLY FORMAT. Do not repeat the prompt, do not list your actions, do not paste whole files.
3. Show only changed or relevant lines, each with file:line.
4. provider_health: show ONE count line by state (e.g. "10 rows: 10 HEALTHY") unless the prompt changed health code, then show the changed rows only.
5. Cap each raw output at about 15 lines, then write "(+N more)". Show full output only if a check failed.
6. EVIDENCE RULE: every claim needs raw output with file:line, otherwise write UNVERIFIED with the reason. Write "UNVERIFIED: none" only if every item has raw output.
7. Do not run extra tests, probes or restarts that the prompt did not ask for. Never run two copies of the app.
8. Keep the final reply as short as the format allows.

AGENT WORKFLOW (applies to every prompt, every agent)
1. Read this file and the files named in the prompt before coding. Do only the task in SCOPE, one small chunk at a time.
2. Do not fix, refactor or add anything outside SCOPE. If you find a problem, report it and propose the fix (file:line, max 5 lines); do not apply it.
3. Test only what proves the change. Show raw output (max 15 lines per item, "(+N more)") and file:line for every change.
4. Mark anything you did not run or show as UNVERIFIED. Never write "UNVERIFIED: none" unless every item has raw evidence.
5. If a test fails or a step is blocked: STOP and report. Do not retry with a different approach.
6. When the task is done: STOP. Send the FINAL REPLY FORMAT from the prompt and wait. Do not start the next task, do not lock or mark any phase done. The user confirms through the chat assistant.
7. Do not restart the server, change data, or touch test routes unless the prompt says so.

## 5.9.2b DECISIONS (locked in chat 2026-10-12; phase 5.9.2b itself not locked)
1. Manual primary (MEXC or BINANCE) is persisted in table scanner_settings (one row) and kept across restarts.
2. Switch endpoint POST /api/v1/scanner/primary-exchange, body {"primary":..., "confirm":true}. 400 if confirm is not true or primary is invalid. 409 if state is not PRIMARY_OK or a gap run is in flight. Same primary = no change. Response {"primary","previous","testOnly":true}. Takes effect immediately on live data (stub only until 5.9W). Resets gap retry counters (repair_attempt_count 0, UNRECOVERABLE to OPEN). One auth hook point; auth deferred.
3. Binance live source is STUBBED in 5.9 (logs only, no Binance REST or WebSocket). BINANCE is test-only until 5.9W, then the flag is removed. Gap repair with BINANCE primary returns "skipped: Binance repair not available yet" (no MEXC fetch). Amended by decision 5.
4. Failover state machine: PRIMARY_OK, FALLBACK_PENDING (30 s test value), FALLBACK_ACTIVE, RETURN_PENDING (60 s + REST reconcile + continuity). Entry: all required K-line streams of the primary are UNAVAILABLE (required set: 4H, D, W, M; 3M, 6M, 1Y are derived from M). The state machine is evaluated by one collector-level 1 s timer, started after singleton lock acquisition and cleared only on collector shutdown, independent of the K-line WebSocket, plus on health updates. If pre-checks fail after 30 s: stay in FALLBACK_PENDING, re-check on that 1 s loop and on health updates (no state-specific retry timer), log "fallback blocked" once per reason. Manual switch only in PRIMARY_OK. Binance primary falling back to MEXC keeps source MEXC. State is NOT persisted: restart resets to PRIMARY_OK (clears is_fallback_active, one log line); the saved primary is kept.
5. New phase 5.9W (Binance WebSocket: K-lines, price, depth, same health states and labels) after 5.9 and before forex 5.10. Amends decision 3 ("no Binance WebSocket yet").
6. is_primary_active on MEXC provider_health rows follows the primary (FALSE while Binance is primary); is_fallback_active follows the state machine.

RULE R-5.9.X: INCOMPLETE AND NEW-LISTING SYMBOLS (STRICT)
A symbol is judged only on the candles it actually has, in the database and on MEXC REST. Never create, estimate, backfill, or fabricate candles or gaps for history that does not exist.
A timeframe with no closed candle in the database and none on REST is SKIPPED for that symbol (new listing or incomplete history). A skip is never a failure and never blocks RETURN_PENDING.
A pair for which MEXC REST answers "Contract does not exist" is SKIPPED for all timeframes. A skip is never a failure.
A symbol with no complete W or M candle is evaluated only on the timeframes where it has data (for example 4H and D).
Block the return (rest_no_closed_candles) only if the database has closed candles for that pair and timeframe but REST returns none, and the REST error is not "Contract does not exist".
Pre-listing history is never a gap: do not write OPEN or UNRECOVERABLE gap rows for periods before the first candle the symbol ever had.
Log each skip once: "return check skipped: <reason> <pair>:<tf>". The PRIMARY_OK log shows counts of checked, skipped by reason, and failed.
This rule overrides any earlier rule that conflicts with it. If code and this rule disagree, report it as UNVERIFIED and do not change the rule.