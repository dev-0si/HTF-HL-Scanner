# HTF Scanner: Roadmap to Complete Step 5

Updated: Wed 14 Oct 2026
Rules: the user locks each phase after reviewing raw evidence (file:line, otherwise UNVERIFIED). Update this file after each phase is tested and validated. Global agent rules: docs/rules.md. Decisions: docs/DECISIONS.md.

## Status

- [x] 5.1 to 5.5 LOCKED (per earlier handoffs)
- [x] 5.6 LOCKED: live K-line WebSocket (4H/D/W/M plus 3M/6M/1Y rollup)
- [x] 5.7 LOCKED 2026-10-11: event resolution (self-test 7/7, 0 misclassified in 482 event_history rows)
- [ ] 5.8 Cluster engine (ACTIVE next after 5.9W.3.5 investigation)
- [ ] 5.8U UI wiring and cluster settings control (ACTIVE with 5.8)
- [x] 5.9 Reconciliation and Binance failover (LOCKED 2026-10-14)
- [ ] 5.9W Binance WebSocket (K-lines, price, depth; same health states and labels) (NEW, after 5.9, before 5.10a)
- [ ] 5.10a Forex seeding and backfill
- [ ] 5.10b Tiingo poll and Twelve Data fallback
- [ ] 5.11 Cleanup and Phase 5 final review

---

## 5.8 Cluster engine

Definition: a cluster is 2 or more previous-closed-candle HTF High/Low levels from the same instrument, within level-to-level tolerance and radar distance of current price. It only tells the user that HTF levels are ahead; nothing else. Computed live in memory, no database writes.

ACTIVE next after 5.9W.3.5 investigation. Decisions recorded:
- [x] Visibility: only areas within the user-adjustable radar distance threshold are shown; all others are hidden.
- [x] Cluster definition: 2 or more previous-completed-candle HTF High/Low levels, with price within the user-defined radar threshold.
- [x] Retain clusters across new candle closes while price stays within the threshold.
- [x] Price-quality states (FRESH, STALE, RECOVERING, DISCONNECTED, INVALID) do not gate clusters; evaluation reads only price proximity to 2 or more levels.
- [x] No price means no cluster; a usable price is any available price, regardless of quality state.
- [x] Emit CLUSTER_REMOVED with cluster id; /scanner/state returns current live clusters.
- [x] Persist radar threshold, mode, and preset across restarts, preferably by extending scanner_settings (db/schema.sql:390-395; currently primary_exchange only).
- [x] Settings dropdown in GlobalSettingsDrawer; no cluster tab; existing CompactSummary.tsx Clusters metric shows the live count.
- [ ] Open: price-quality values other than FRESH.
- [ ] Then 5.8.3 engine prompt

- [x] 5.8.0 Read-only discovery (done 2026-10-11: PRD section 6, schema, and write paths printed raw)
- [x] 5.8.1 Scope decisions (REVISED and LOCKED 2026-10-11; replaces the earlier event-based version)
  - [x] Members: previous closed candle High and Low per timeframe (max 14 levels per instrument), identified by instrument, timeframe and side
  - [x] Same instrument only; all timeframes; HIGH and LOW may mix (including same price, e.g. D Low and 4H Low)
  - [x] Minimum 2 members
  - [x] Two thresholds per market: level-to-level tolerance and distance from current price
  - [x] Modes: crypto % or fixed price, forex % or pips (one active mode per market); Gold pip size 0.10
  - [x] Presets Tight/Standard/Wide (test values only)
  - [x] Status: ACTIVE only; no usable price means no cluster; area disappears when rules stop being met
  - [x] Recompute on throttled price ticks and each HTF candle close
  - [x] Distance from price measured to the nearest level in the area (0 if price inside the range)
  - [x] Cluster data computed live in memory, with no cluster-data persistence; radar settings persist in scanner_settings
  - [x] DECISIONS.md and PRD section 6 record distance to nearest level (0 inside area) and live in-memory computation without DB writes.
- [x] 5.8.2 Read-only discovery (DONE and LOCKED 2026-10-11: Q-5.8.2-DISCOVERY-B1 and C1 received)
  - [x] Previous-candle levels available in memory for all 7 timeframes (referenceCandlesCache, server.ts:5619); no callback at candle close, so recompute runs on the existing 1 s interval
  - [x] No cluster-data migration needed (event_clusters and cluster_members stay unused)
  - [x] Instrument scope approved: tracked instruments (178) with a live ticker price only
  - [x] Mode/preset: fixed server settings object for the engine, user-changeable later through 5.8U
  - [x] CLUSTER_REMOVED with cluster id; /scanner/state returns current live clusters
- [ ] 5.8.3 Engine implementation (live computation, chain grouping, thresholds, modes, presets; no usable price means no cluster; replace prior HTF level and recompute at candle close; no change to 5.6 or 5.7 behavior)
- [ ] 5.8.4 API and broadcast (CLUSTER_REMOVED with cluster id; /scanner/state returns current live clusters; review raw JSON; reuse of CLUSTER_CREATED / CLUSTER_UPDATED names remains open)
- [ ] 5.8.5 Testing (boundary at tolerance, same-price levels, 2-member minimum, chain merge, price moves away, candle close replaces prior level and recomputes, no usable price, restart rebuild, persisted per-market modes and presets)
- [ ] 5.8.6 Review and lock
- [ ] Open: whether to reuse CLUSTER_CREATED / CLUSTER_UPDATED names in server.ts:18-19.

## 5.8U UI wiring and cluster settings control (runs right after 5.8)

Why: discovery Q-5.8.2-DISCOVERY-C1 showed the UI runs on mock data only (INITIAL_MOCK_EVENTS), with no fetch or WebSocket in src/. No cluster tab is added; the existing CompactSummary.tsx Clusters metric will show the live count.

- [ ] 5.8U.0 Read-only discovery of the UI-to-server contract (state endpoint shape, WebSocket message shapes, types)
- [x] 5.8U.1 Scope decisions
  - [x] Connect cluster count to live data.
  - [x] No new cluster tab; use existing Clusters metric.
  - [x] Settings dropdown in GlobalSettingsDrawer.
  - [x] Persist threshold, mode, and preset across restarts, preferably by extending scanner_settings.
- Migration required: extend scanner_settings (db/schema.sql:390-395) with radar settings (threshold, mode, preset).
- [ ] 5.8U.2 Backend: cluster settings endpoint (GET and POST, validation, authentication check OPEN)
- [ ] 5.8U.3 UI: server connection replacing mock data; existing Clusters metric shows live count; settings dropdown in GlobalSettingsDrawer (market, mode, preset, custom values)
- [ ] 5.8U.4 Testing (change a setting and see clusters update within about a second; restart persistence; no usable price means no cluster)
- [ ] 5.8U.5 Review and lock
- [ ] Wire the Reconcile button to POST /api/v1/scanner/reconcile (currently a local 400 ms timer)

## 5.9 Reconciliation and Binance failover (LOCKED 2026-10-14)

- [x] 5.9.0 Read-only discovery (DONE 2026-10-11, Q-5.9.0-DISCOVERY-A1)
  - Findings: POST /scanner/reconcile only read the DB (server.ts:8256-8259); UI Reconcile button is a local 400 ms timer; Binance fallback was per-REST-fetch only and never ran live (0 BINANCE_FALLBACK rows); no reconnect reconciliation, failover state or hysteresis found; DB gaps in D 2, W 26, M 12, 3M 6, 6M 5, 1Y 2 pairs (cause UNVERIFIED), none in 4H
- [x] 5.9.1 Scope decisions (LOCKED, decisions 1-9 in docs/DECISIONS.md)
  - [x] Gap repair rules, Binance failover and return rules, POST /scanner/reconcile behavior
  - [x] Gap repair uses the current primary exchange only (decision 4); manual primary switch and automatic failover to the other exchange (decisions 5-9)
  - [x] Write decisions into docs/DECISIONS.md
  - [x] Read-only listing of the 53 stored candle gaps before any repair (DONE 2026-10-11: Q-5.9.1-GAPLIST-A1 received, 60 gaps in 53 pairs)
  - [x] Update PRD 14.6 (MEXC fixed as primary) to match decisions 5-9 (DONE 2026-10-14)
- [x] 5.9.2 Implementation (all five subphases LOCKED)
  - [x] 5.9.2a-1 Migration (LOCKED)
  - [x] 5.9.2a-2 Gap repair engine (LOCKED 2026-10-11; uses DB snapshot list, trackedCount 183)
  - [x] 5.9.2a-3 Triggers (LOCKED 2026-10-11; caveat: 4H simulation had 0 eligible gaps, detection-side timeframe limit UNVERIFIED)
  - [x] 5.9.2b Failover state machine, DB-persisted manual primary, POST /scanner/primary-exchange (LOCKED, Handoff #13)
  - [x] 5.9.2c Outage test switch (LOCKED, Handoff #13; remove in 5.11)
- [x] 5.9.3 Testing (including the Binance fallback, never tested live before)
  - [x] Test A, timing only (LOCKED)
  - [x] Q-5.9.3-C and C2 superseded by C3-C5 (were blocked by AMZNSTOCK_USDT W no closed candle and SNDKSTOCK_USDT W "Contract does not exist")
  - [x] Q-5.9.3-C3: apply R-5.9.X to the return check; Test 2 auto-recovered to PRIMARY_OK on the 1 s loop (DONE)
  - [x] Q-5.9.3-C4 (DONE)
  - [x] Q-5.9.3-C5 and C5-S LOCKED 2026-10-14: fallback anchor kept from first FALLBACK_ACTIVE entry until PRIMARY_OK; simulated tests via backdateAnchorMs (test-only, remove in 5.11)
  - [x] Q-5.9.3-C6: kline-backfill enqueue DB timeout handling LOCKED 2026-10-14 (per-candidate backfill_enqueue_db_timeout log on simulated ETIMEDOUT, no crash, re-enqueue after the switch is off)
  - [x] Q-5.9.3-D LOCKED 2026-10-14: forming candle marked DEGRADED in FALLBACK_ACTIVE and cleared on PRIMARY_OK; one Binance stub line on FALLBACK_ACTIVE entry
  - [x] Q-5.9.3-E LOCKED 2026-10-14: return-check budget max(120 s, in-scope REST calls x 1.5 s) counted before the run starts (in_scope_rest_calls=1086, budget_ms=1629000), single in-flight guard logs return_check_already_running, RETURN_CHECK_TIMEOUT only on the scaled budget
  - Parked (from 5.9.3 testing, not blockers):
    - [ ] Derived 3M/6M/1Y forming candles have no DEGRADED marker (only direct 4H/D/W/M in-memory forming candles)
    - [ ] RETURN_PENDING -> FALLBACK_ACTIVE (ABORT_RETURN) path with a reconcile run in flight not exercised
    - [ ] return_check_already_running guard not seen live (code path server.ts:996-1006, no trigger occurred)
    - [ ] RETURN_BLOCKED retry path (10 s cooldown retry after a failed reconcile) not exercised
- [x] 5.9.4 Review and lock (LOCKED 2026-10-14)

## 5.9W Binance WebSocket (new, after 5.9, before 5.10a)

Goal: real Binance live data (K-lines, price, depth) with the same health states and labels as MEXC. Replaces the 5.9 Binance stub; the BINANCE test-only flag (testOnly:true) is removed here. Gap repair with BINANCE primary becomes available here.
- [x] 5.9W.0 Read-only discovery (DONE 2026-10-14)
- [x] 5.9W.1 Scope decisions (LOCKED 2026-10-14: decisions 10-18 in docs/DECISIONS.md, all locked)
- [ ] 5.9W.2 Implementation
  - [ ] 5.9W.2a Binance connection manager skeleton, no streams (IN PROGRESS 2026-10-14)
  - [ ] 5.9W.2b Kline streams on /market
  - [ ] 5.9W.2c Price streams on /market
  - [ ] 5.9W.2d Depth streams on /public + REST snapshot on (re)connect; 10-level partial book at 500 ms; replace book per frame, resync on `pu !== previous u`; stale after 5 intervals => DEGRADED + reconnect; 3 failed resyncs => UNAVAILABLE/backoff. Stale multiplier, retry limit, REST limit are constants. First frame seeds `u` without comparison (UNVERIFIED); live replace semantics parked.
  - [ ] 5.9W.2e BINANCE provider_health rows (decision 21): same 10 MEXC component keys/timeframes; derived 3M/6M/1Y follow M; REST covers kline close confirmation + depth snapshots. Create on first activation; default OFF writes/creates nothing. HEALTHY / DEGRADED / UNAVAILABLE; stale => DEGRADED; 5 socket failures or 3 failed depth resyncs => UNAVAILABLE; recovery => HEALTHY. Feed reconnect_count, error_reason, last_usable_event_at from manager/runner; write on state transitions or counter changes. Primary/fallback flags remain schema defaults until 2f; no schema change. UNVERIFIED: provider_session_id population, multi-socket reconnect-count aggregation, REST-state arbitration, and row target for 3 failed resyncs. No live primary/failover wiring (2f).
  - [ ] 5.9W.2g Stream-cap live test (re-check the 1024 vs 200 Binance doc conflict with a real subscribe test)
  - [ ] 5.9W.2f Replace the Binance stub and wire primary/failover behavior (decision 17)
    - [x] 5.9W.2f.1 Runner activation, source resolvers, and BINANCE provider_health flags — LOCKED (simulated pass), commit fcac39c
      - Parked: 2a T1 and 2c T5 pacing flakes; one silent depth stream reconnects the shared connection after 2.5 s (designed, unproven live); real Binance behavior; DB-backed 2e; production host reach to Binance.
    - [x] 5.9W.2f.2 Price updates to inMemoryTickers and Binance candle upserts — LOCKED (simulated pass), commit 14fde84
      - OI decision a (null OI fails OI route, Binance can qualify by turnover); candle upsert is same-source-only. candles.source exists in db/schema.sql (VARCHAR(32) NOT NULL, no default); no separate migration found.
    - [x] 5.9W.2f.3 Primary-aware gap repair — LOCKED; commits c5d2468, 8a8a9d8, f8677f8
      - Binance primary repairs only BINANCE-bordered gaps with BINANCE source; fallback and unowned gaps stay untouched; MEXC repair behavior remains unchanged.
      - Backfill runs only on MEXC primary, never fetches Binance fallback, skips first-push catch-up under Binance primary/fallback, uses same-source-only upserts, and emits derived candles only for uniform MEXC/BINANCE bases (fallback label retained).
    - [x] 5.9W.2f.4 Verification — LOCKED; commit da5a538 (tsc 0, 10 mocks PASS, 5 DB checks PASS, POST_ROLLBACK_ROWS 0)
      - Mock tests: binance_activation_mock_test_59w2f1.ts, binance_backfill_rules_mock_test_59w2f3b.ts, binance_depth_mock_test_59w2d.ts, binance_forming_label_mock_test_59w2f3c.ts, binance_gap_repair_mock_test_59w2f3.ts, binance_health_mock_test_59w2e.ts, binance_kline_mock_test_59w2b.ts, binance_price_mock_test_59w2c.ts, binance_ticker_candle_mock_test_59w2f2.ts, binance_ws_mock_test_59w2a.ts.
      - DB checks: check_backfill_rules.ts, check_candles_source.ts, check_gap_repair_rule.ts, check_gaps_constraints.ts, check_upsert_rule.ts.
      - UNVERIFIED: live Binance behavior; production-host reach to Binance; hardcoded "MEXC" at src/components/EventDetailDrawer.tsx:381; decision 21 provider_health questions (provider_session_id population, multi-socket reconnect-count aggregation, REST-state arbitration, and row target for three failed depth resyncs); Binance stream-cap live test (decision 12).
- [ ] 5.9W.3 Testing
  - [x] 5.9W.3.1 Audit 11 excluded check_*.ts scripts, then add safe scripts to runner — DONE/LOCKED
    - Audit reviewed: Codex grep output seen by user; raw spot-check confirmed; 3 DB count scripts added as INFO-only; 8 REST scripts stay out as manual diagnostics.
  - [ ] 5.9W.3.2 DEFERRED (live DB-backed; simulated tests only for now)
  - [x] 5.9W.3.3 Test ABORT_RETURN and RETURN_BLOCKED — DONE/LOCKED
    - RETURN_BLOCKED runtime VERIFIED (collector log seq 169, test_forced_continuity_failure); ABORT_RETURN runtime VERIFIED (collector log seq 201, stream failed again within 60s)
    - returnCheckBackground.ts extraction verified; direct-module runtime test PASS via tsc + node (T1-T5); T3 tests the caller cooldown boundary with a fake clock
  - [x] 5.9W.3.4 Fix 2a T1 and 2c T5 pacing flakes — DONE/LOCKED (2a T1 20/20 PASS with exact [5,5,2]; interval 1ms and cap 10 mutations each T1 FAIL 3/3; binanceWs.ts diff empty; 2c health assertion set aside)
  - [ ] 5.9W.3.5 Investigate why 46 candle_gaps are UNRECOVERABLE (investigation only)
  - [ ] 5.9W.3.7 Spot-check Codex-reported findings (last)
- [ ] 5.9W.4 Review and lock
  - [ ] Resolve decision 21 health questions: provider_session_id population, multi-socket reconnect-count aggregation, REST-state arbitration, and row target for three failed depth resyncs.

## 5.10a Forex seeding and backfill

- [ ] 5.10a.0 Read-only discovery
- [ ] 5.10a.1 Seed 28 pairs plus Gold
- [ ] 5.10a.2 Backfill candles
- [ ] 5.10a.3 Verify (row counts, spot-check candles)
- [ ] 5.10a.4 Review and lock (also finalize forex and Gold cluster presets and Gold pip size)

## 5.10b Tiingo 5-minute poll and Twelve Data fallback

- [ ] 5.10b.0 Read-only discovery
- [ ] 5.10b.1 Tiingo 5-minute poll
- [ ] 5.10b.2 Twelve Data fallback
- [ ] 5.10b.3 Testing (including forex 3M/6M/1Y, which depends on Tiingo monthly candles)
- [ ] 5.10b.4 Review and lock

## 5.11 Cleanup and Phase 5 final review

- [ ] Remove all temporary /api/v1/_test/* routes (including GET /api/v1/_test/collector-log)
- [ ] Remove the outage test switch (5.9.2c)
- [ ] Remove backup server.ts.bak-predup
- [ ] Re-run full self-test and health check (9 health rows, lock, row counts)
- [ ] Summary of evidence and open risks
- [ ] User locks Phase 5

---

## Workflow (locked 2026-10-13)

- [x] docs/rules.md created (global agent rules: RESPONSE RULES and AGENT WORKFLOW merged); removed from docs/DECISIONS.md
- [x] Prompt template: LABEL, "Follow docs/rules.md.", READ (named sections only), TASK bullets, one-line EVIDENCE RULE, FINAL REPLY FORMAT bullets

## Open items (decide when to handle)

- [ ] Update PRD section 6 (event-based clusters) and PRD 14.6 (MEXC fixed as primary) to match DECISIONS.md
- [ ] Kilo Code usage limit not yet known (ask user)
- [ ] VERIFY4 items (settings row after BINANCE switch, restart persistence, gap retry reset, how PENDING was forced for the 409 test, is_binance_fallback_eligible definition, whether KLINE_3M/6M/1Y are real WebSocket streams): status UNVERIFIED, confirm whether still needed
- [ ] Add FATAL "DATABASE_URL is not set" message and DATABASE_SELECTED startup log (edit prompt ready)
- [ ] Unexplained resolved_at timing at the 00:00 UTC close (UNVERIFIED)
- [ ] suppressedBy1sLimit undercount in flushThrottledEventBroadcasts (minor)
- [ ] Verify 5.6 weekly close: Mon 12 Oct 00:00 UTC (01:00 Lagos) (date passed; result not recorded)
- [ ] Verify 5.6 monthly close and 3M rollover: 1 Nov
- [ ] Neon compute usage: check billing, decide how to reduce before going live
- [ ] Neon password rotation after migration (suggested, not decided)
- [ ] Optional docs/MOVE_CHECKLIST.md (offered, not decided)
- [ ] Handoff #4 and #5 items (depth freshness after restart, FLOKI stale test value, Handoff #2 loose ends)
- [ ] Test values to finalize: cluster presets (all), Gold pip size 0.10, depth stale 5 s, price stale 15 s, K-line stale 30 s per interval and 60 s per symbol, FALLBACK_PENDING 30 s, RETURN_PENDING 60 s
- [ ] Crypto fixed-price mode needs a per-instrument value (no presets)
- [ ] Production: always-on host with a direct (non-pooled) connection for the advisory lock
- [ ] Auth on POST /scanner/reconcile and POST /scanner/primary-exchange (deferred; one hook point)
