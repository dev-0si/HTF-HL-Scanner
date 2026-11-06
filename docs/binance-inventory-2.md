# Binance and failover code inventory

Search: `rg -n -i --no-ignore --hidden` for `binance|primary_exchange|failover|fallback`, excluding `node_modules/`, `dist/`, `.git/`, and `docs/`.

Total matches: 557

check_backfill_rules.ts:265 |     await seedCandle(backfillTf, case1Time, 10, 'BINANCE');
check_backfill_rules.ts:268 |     reportCase(1, case1.rows[0]?.source === 'BINANCE' && Number(case1.rows[0]?.open_price) === 10, case1.rows);
check_backfill_rules.ts:278 |     await runDerivedUpsert(case3Time, 60, 'BINANCE');
check_backfill_rules.ts:292 |     await seedCandle(backfillTf, skippedTime, 100, 'BINANCE');
check_gaps_constraints.ts:31 |     const binanceColumns = await pool.query(
check_gaps_constraints.ts:36 |          AND column_name ILIKE '%binance%'
check_gaps_constraints.ts:39 |     console.log(`INSTRUMENT_BINANCE_COLS ${JSON.stringify(binanceColumns.rows)}`);
check_gap_repair_rule.ts:156 |       { n: 1, offsetHours: 4, before: 'BINANCE', after: 'BINANCE', price: 10 },
check_gap_repair_rule.ts:157 |       { n: 2, offsetHours: 16, before: 'MEXC', after: 'BINANCE', price: 20 },
check_gap_repair_rule.ts:158 |       { n: 3, offsetHours: 28, before: 'BINANCE', after: null, price: 30 },
check_gap_repair_rule.ts:159 |       { n: 4, offsetHours: 40, before: 'BINANCE', after: 'BINANCE', price: 40 },
check_gap_repair_rule.ts:170 |       const selected = borders?.before_source === 'BINANCE' && borders?.after_source === 'BINANCE';
check_gap_repair_rule.ts:173 |         const insertResult = await insertCandle(gapOpen, testCase.price + 5, 'BINANCE');
check_gap_repair_rule.ts:180 |           'BINANCE fully repaired: inserted 1/1 candles',
check_gap_repair_rule.ts:182 |           'BINANCE',
check_gap_repair_rule.ts:191 |         ? selected && insertReturnedRows === 1 && candle?.source === 'BINANCE'
check_gap_repair_rule.ts:192 |           && gap?.status === 'REPAIRED' && gap?.repair_source === 'BINANCE'
check_gap_repair_rule.ts:193 |           && gap?.last_attempt_exchange === 'BINANCE'
check_q593_eligibility.ts:7 |     `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
check_q593_eligibility.ts:9 |   console.log('binance fallback eligible active instruments:', elig.rows[0].count);
check_upsert_rule.ts:83 |       { n: 1, initialSource: 'MEXC', nextSource: 'BINANCE', original: 10, next: 20, timeOffset: 0 },
check_upsert_rule.ts:84 |       { n: 2, initialSource: 'BINANCE', nextSource: 'BINANCE_FALLBACK', original: 30, next: 40, timeOffset: 14400 },
check_upsert_rule.ts:85 |       { n: 3, initialSource: 'BINANCE', nextSource: 'BINANCE', original: 50, next: 60, timeOffset: 28800 },
db/schema.sql:18 |     binance_symbol VARCHAR(64),            -- Validated fallback symbol if equivalent exists (e.g., 'BTCUSDT')
db/schema.sql:30 |     is_binance_fallback_eligible BOOLEAN NOT NULL DEFAULT FALSE,
db/schema.sql:55 |         CHECK (source IN ('MEXC', 'BINANCE', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:107 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:169 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:241 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA'))
db/schema.sql:250 |         CHECK (provider IN ('MEXC', 'BINANCE', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:270 |     is_fallback_active BOOLEAN NOT NULL DEFAULT FALSE,
db/schema.sql:291 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:382 |         CHECK (last_attempt_exchange IS NULL OR last_attempt_exchange IN ('MEXC', 'BINANCE')),
db/schema.sql:386 |         CHECK (repair_source IS NULL OR repair_source IN ('MEXC', 'BINANCE')),
db/schema.sql:404 |     primary_exchange VARCHAR(16) NOT NULL DEFAULT 'MEXC'
db/schema.sql:405 |         CHECK (primary_exchange IN ('MEXC', 'BINANCE')),
failover_return_mock_test_59w3.ts:33 | const reducer = slice('export function evaluateFailoverStateMachineStep', 'async function evaluateReturnPendingRestReconcile');
failover_return_mock_test_59w3.ts:35 | const evaluator = slice('async function evaluateRealFailoverStateMachine', 'function runFailoverStateMachineSelftest');
failover_return_mock_test_59w3.ts:38 |   assert.match(reducer, /case 'RETURN_PENDING':[\s\S]*?if \(anyNotHealthy\)[\s\S]*?nextState: 'FALLBACK_ACTIVE'[\s\S]*?action: 'ABORT_RETURN'/);
failover_return_runtime_test_59w3.ts:27 |     getFallbackActiveEnteredAtMs: () => 500,
gapRepairPolicy.ts:1 | export type GapRepairPrimary = 'MEXC' | 'BINANCE';
gapRepairPolicy.ts:2 | export type GapRepairActiveSource = 'BINANCE' | 'BINANCE_FALLBACK' | null;
gapRepairPolicy.ts:3 | export type GapRepairCandleSource = 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | string | null;
gapRepairPolicy.ts:9 |   return primary === 'MEXC' && activeSource !== 'BINANCE_FALLBACK' ? 'MEXC' : null;
gapRepairPolicy.ts:13 |   sources: readonly ('MEXC' | 'BINANCE' | 'BINANCE_FALLBACK')[],
gapRepairPolicy.ts:14 | ): 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | null {
gapRepairPolicy.ts:16 |   if (sources.includes('BINANCE_FALLBACK')) return 'BINANCE_FALLBACK';
gapRepairPolicy.ts:18 |   const hasBinance = sources.includes('BINANCE');
gapRepairPolicy.ts:19 |   if (hasMexc && hasBinance) return null;
gapRepairPolicy.ts:20 |   return hasBinance ? 'BINANCE' : 'MEXC';
gapRepairPolicy.ts:24 |   sources: readonly ('MEXC' | 'BINANCE' | 'BINANCE_FALLBACK')[],
gapRepairPolicy.ts:25 | ): 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | 'MIXED' | null {
gapRepairPolicy.ts:27 |   if (sources.includes('BINANCE_FALLBACK')) return 'BINANCE_FALLBACK';
gapRepairPolicy.ts:29 |   const hasBinance = sources.includes('BINANCE');
gapRepairPolicy.ts:30 |   if (hasMexc && hasBinance) return 'MIXED';
gapRepairPolicy.ts:31 |   return hasBinance ? 'BINANCE' : 'MEXC';
gapRepairPolicy.ts:38 |   return activeSource === 'BINANCE_FALLBACK' ? null : primary;
gapRepairPolicy.ts:41 | export function binanceGapHasBinanceBorders(
gapRepairPolicy.ts:45 |   return beforeSource === 'BINANCE' && afterSource === 'BINANCE';
gapRepairPolicy.ts:51 |   binanceSymbol: string | null,
gapRepairPolicy.ts:58 |   return Boolean(binanceSymbol) && binanceGapHasBinanceBorders(beforeSource, afterSource);
get_selftest.ts:2 | const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-selftest', method: 'GET' }, (res) => {
get_selftest.ts:8 |       console.log('Failover selftest:', JSON.stringify(parsed, null, 2));
returnCheckBackground.ts:27 |   countInScopeRestCalls: (fallbackSinceMs: number) => number;
returnCheckBackground.ts:33 |   getFallbackActiveEnteredAtMs: () => number | null;
returnCheckBackground.ts:59 |     const fallbackSinceMs = deps.getFallbackActiveEnteredAtMs() ?? returnEnteredAtMs;
returnCheckBackground.ts:60 |     const inScopeRestCalls = deps.countInScopeRestCalls(fallbackSinceMs);
returnCheckBackground.ts:86 |             deps.log(`[Failover] ${blockedLog}`, 'RETURN_BLOCKED', blockedLog, 'warn');
returnCheckBackground.ts:99 |           deps.log(`[Failover] return blocked: ${reason}`, 'RETURN_BLOCKED', `return blocked: ${reason}`, 'warn');
run_2f4_verification.ps1:26 |     'binance_activation_mock_test_59w2f1.ts',
run_2f4_verification.ps1:27 |     'binance_backfill_rules_mock_test_59w2f3b.ts',
run_2f4_verification.ps1:28 |     'binance_depth_mock_test_59w2d.ts',
run_2f4_verification.ps1:29 |     'binance_forming_label_mock_test_59w2f3c.ts',
run_2f4_verification.ps1:30 |     'binance_gap_repair_mock_test_59w2f3.ts',
run_2f4_verification.ps1:31 |     'binance_health_mock_test_59w2e.ts',
run_2f4_verification.ps1:32 |     'binance_kline_mock_test_59w2b.ts',
run_2f4_verification.ps1:33 |     'binance_price_mock_test_59w2c.ts',
run_2f4_verification.ps1:34 |     'binance_ticker_candle_mock_test_59w2f2.ts',
run_2f4_verification.ps1:35 |     'binance_ws_mock_test_59w2a.ts'
run_tests.ts:6 |     const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-state', method: 'GET' }, (res) => {
selftest.ts:2 | const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-selftest', method: 'GET' }, (res) => {
server.err:24 | [Collector] Binance /fapi/v1/exchangeInfo request failed (fetch failed); continuing with MEXC only.
server.out:11 | [Failover] State machine initialized to PRIMARY_OK on startup (is_fallback_active cleared). Primary=MEXC.
server.out:12 | [Collector] State machine initialized to PRIMARY_OK on startup (is_fallback_active cleared). Primary=MEXC.
server.out:13 | [Failover] Transitioned PRIMARY_OK -> FALLBACK_PENDING: all required streams UNAVAILABLE
server.out:14 | [Collector] Transitioned PRIMARY_OK -> FALLBACK_PENDING: all required streams UNAVAILABLE
server.out:129 | [Failover] Transitioned FALLBACK_PENDING -> PRIMARY_OK: required stream recovered before 30s
server.out:130 | [Collector] Transitioned FALLBACK_PENDING -> PRIMARY_OK: required stream recovered before 30s
test1.ts:5 |     const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-state', method: 'GET' }, (res) => {
test1.ts:28 |   // Test 1: Outage on → FALLBACK_ACTIVE → off → wait for PRIMARY_OK
server.ts.bak-predup:138 | const BINANCE_EXCHANGE_INFO_URL = 'https://fapi.binance.com/fapi/v1/exchangeInfo';
server.ts.bak-predup:139 | const BINANCE_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';
server.ts.bak-predup:159 | const BINANCE_KLINE_MAX_LIMIT_PER_REQUEST = 1500;
server.ts.bak-predup:265 |   binanceSymbol: string | null;
server.ts.bak-predup:266 |   isBinanceFallbackEligible: boolean;
server.ts.bak-predup:327 |   binanceSymbol: string | null;
server.ts.bak-predup:328 |   isBinanceFallbackEligible: boolean;
server.ts.bak-predup:341 |   source: 'MEXC' | 'BINANCE_FALLBACK';
server.ts.bak-predup:357 |   binanceSymbol: string;
server.ts.bak-predup:360 |   binanceFirst3MonthlyCandles: MonthBoundaryCandleSample[];
server.ts.bak-predup:361 |   binanceMatching2020JuneToAugustCandles: MonthBoundaryCandleSample[];
server.ts.bak-predup:429 | interface BinanceSymbolInfo {
server.ts.bak-predup:470 |   is_fallback_active: boolean;
server.ts.bak-predup:484 | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub
server.ts.bak-predup:486 | export type FailoverState =
server.ts.bak-predup:488 |   | 'FALLBACK_PENDING'
server.ts.bak-predup:489 |   | 'FALLBACK_ACTIVE'
server.ts.bak-predup:492 | export const FAILOVER_PENDING_TIMEOUT_MS = 30 * 1000; // 30s
server.ts.bak-predup:493 | export const FAILOVER_RETURN_CONFIRMATION_MS = 60 * 1000; // 60s
server.ts.bak-predup:504 | let currentPrimaryExchange: 'MEXC' | 'BINANCE' = 'MEXC';
server.ts.bak-predup:505 | let failoverState: FailoverState = 'PRIMARY_OK';
server.ts.bak-predup:506 | let fallbackPendingEnteredAtMs: number | null = null;
server.ts.bak-predup:508 | let fallbackActiveEnteredAtMs: number | null = null;
server.ts.bak-predup:509 | const fallbackBlockedLoggedReasons = new Set<string>();
server.ts.bak-predup:512 | let failoverEvalInterval: NodeJS.Timeout | null = null;
server.ts.bak-predup:514 | // Step 5.9.2b Item 5: Binance live source stub
server.ts.bak-predup:515 | function processBinanceLiveSourceStub(action: string, payload?: unknown): void {
server.ts.bak-predup:516 |   const msg = `Binance live source stub: action=${action}${payload ? ` payload=${JSON.stringify(payload)}` : ''}`;
server.ts.bak-predup:517 |   console.log(`[BinanceLiveStub] ${msg}`);
server.ts.bak-predup:518 |   appendCollectorLog('BINANCE_LIVE_STUB', msg);
server.ts.bak-predup:522 | async function loadPersistedPrimaryExchange(): Promise<'MEXC' | 'BINANCE'> {
server.ts.bak-predup:528 |     const res = await pool.query<{ primary_exchange: string }>(
server.ts.bak-predup:529 |       'SELECT primary_exchange FROM scanner_settings WHERE setting_id = 1 LIMIT 1;'
server.ts.bak-predup:533 |       (res.rows[0].primary_exchange === 'MEXC' || res.rows[0].primary_exchange === 'BINANCE')
server.ts.bak-predup:535 |       currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' | 'BINANCE';
server.ts.bak-predup:540 |     console.log('[Settings] Failed to load persisted primary_exchange, defaulting to MEXC:', err);
server.ts.bak-predup:547 | async function resetFailoverStateMachineOnStartup(): Promise<void> {
server.ts.bak-predup:548 |   failoverState = 'PRIMARY_OK';
server.ts.bak-predup:549 |   fallbackPendingEnteredAtMs = null;
server.ts.bak-predup:551 |   fallbackActiveEnteredAtMs = null;
server.ts.bak-predup:552 |   fallbackBlockedLoggedReasons.clear();
server.ts.bak-predup:557 |       `UPDATE provider_health SET is_fallback_active = FALSE, recorded_at = NOW() WHERE provider = 'MEXC';`
server.ts.bak-predup:560 |       row.is_fallback_active = false;
server.ts.bak-predup:563 |     console.log('[Failover] Error clearing is_fallback_active on startup:', err);
server.ts.bak-predup:566 |   const logMsg = `State machine initialized to PRIMARY_OK on startup (is_fallback_active cleared). Primary=${currentPrimaryExchange}.`;
server.ts.bak-predup:567 |   console.log(`[Failover] ${logMsg}`);
server.ts.bak-predup:568 |   appendCollectorLog('FAILOVER_STARTUP_RESET', logMsg);
server.ts.bak-predup:571 | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility
server.ts.bak-predup:572 | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> {
server.ts.bak-predup:575 |       `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
server.ts.bak-predup:579 |       return { eligible: false, reason: 'no eligible active instruments with Binance symbol' };
server.ts.bak-predup:590 | export interface FailoverEvalInput {
server.ts.bak-predup:591 |   currentState: FailoverState;
server.ts.bak-predup:592 |   primaryExchange: 'MEXC' | 'BINANCE';
server.ts.bak-predup:602 | export interface FailoverEvalOutput {
server.ts.bak-predup:603 |   nextState: FailoverState;
server.ts.bak-predup:606 |   isFallbackActive: boolean;
server.ts.bak-predup:619 | export function evaluateFailoverStateMachineStep(input: FailoverEvalInput): FailoverEvalOutput {
server.ts.bak-predup:646 |           nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:649 |           isFallbackActive: false,
server.ts.bak-predup:651 |           log: `Transitioned PRIMARY_OK -> FALLBACK_PENDING: all required streams UNAVAILABLE`,
server.ts.bak-predup:658 |         isFallbackActive: false,
server.ts.bak-predup:664 |     case 'FALLBACK_PENDING': {
server.ts.bak-predup:670 |           isFallbackActive: false,
server.ts.bak-predup:672 |           log: `Transitioned FALLBACK_PENDING -> PRIMARY_OK: required stream recovered before ${FAILOVER_PENDING_TIMEOUT_MS / 1000}s`,
server.ts.bak-predup:676 |       if (elapsed >= FAILOVER_PENDING_TIMEOUT_MS) {
server.ts.bak-predup:679 |             nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:682 |             isFallbackActive: true,
server.ts.bak-predup:684 |             log: `Transitioned FALLBACK_PENDING -> FALLBACK_ACTIVE: ${elapsed / 1000}s elapsed and pre-checks passed`,
server.ts.bak-predup:688 |             nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:691 |             isFallbackActive: false,
server.ts.bak-predup:693 |             log: `fallback blocked: ${preCheckReason || 'is_binance_fallback_eligible pre-check failed'}`,
server.ts.bak-predup:698 |         nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:701 |         isFallbackActive: false,
server.ts.bak-predup:703 |         log: `Remained FALLBACK_PENDING: ${elapsed / 1000}s / ${FAILOVER_PENDING_TIMEOUT_MS / 1000}s elapsed`,
server.ts.bak-predup:707 |     case 'FALLBACK_ACTIVE': {
server.ts.bak-predup:713 |           isFallbackActive: true,
server.ts.bak-predup:715 |           log: `Transitioned FALLBACK_ACTIVE -> RETURN_PENDING: all required primary streams HEALTHY`,
server.ts.bak-predup:719 |         nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:722 |         isFallbackActive: true,
server.ts.bak-predup:724 |         log: 'Remained FALLBACK_ACTIVE',
server.ts.bak-predup:731 |           nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:734 |           isFallbackActive: true,
server.ts.bak-predup:736 |           log: `Transitioned RETURN_PENDING -> FALLBACK_ACTIVE: stream failed again within ${FAILOVER_RETURN_CONFIRMATION_MS / 1000}s`,
server.ts.bak-predup:740 |       if (elapsed >= FAILOVER_RETURN_CONFIRMATION_MS && restReconcilePass) {
server.ts.bak-predup:745 |           isFallbackActive: false,
server.ts.bak-predup:754 |         isFallbackActive: true,
server.ts.bak-predup:756 |         log: `Remained RETURN_PENDING: ${elapsed / 1000}s / ${FAILOVER_RETURN_CONFIRMATION_MS / 1000}s elapsed`,
server.ts.bak-predup:771 |   const fallbackSinceMs = fallbackActiveEnteredAtMs ?? returnEnteredAtMs;
server.ts.bak-predup:778 |       binanceSymbol: meta.binanceSymbol,
server.ts.bak-predup:779 |       isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts.bak-predup:785 |   let gapCreatedAfterFallback = false;
server.ts.bak-predup:789 |       [fallbackSinceMs]
server.ts.bak-predup:791 |     gapCreatedAfterFallback = Number(gapRes.rows[0]?.count ?? 0) > 0;
server.ts.bak-predup:793 |     return { pass: false, reason: 'gap_created_after_fallback: db error', checkedPairs };
server.ts.bak-predup:796 |   if (gapCreatedAfterFallback) {
server.ts.bak-predup:797 |     return { pass: false, reason: 'gap_created_after_fallback', checkedPairs };
server.ts.bak-predup:948 | const BINANCE_EXCHANGE_INFO_URL = 'https://fapi.binance.com/fapi/v1/exchangeInfo';
server.ts.bak-predup:949 | const BINANCE_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';
server.ts.bak-predup:969 | const BINANCE_KLINE_MAX_LIMIT_PER_REQUEST = 1500;
server.ts.bak-predup:1075 |   binanceSymbol: string | null;
server.ts.bak-predup:1076 |   isBinanceFallbackEligible: boolean;
server.ts.bak-predup:1137 |   binanceSymbol: string | null;
server.ts.bak-predup:1138 |   isBinanceFallbackEligible: boolean;
server.ts.bak-predup:1151 |   source: 'MEXC' | 'BINANCE_FALLBACK';
server.ts.bak-predup:1167 |   binanceSymbol: string;
server.ts.bak-predup:1170 |   binanceFirst3MonthlyCandles: MonthBoundaryCandleSample[];
server.ts.bak-predup:1171 |   binanceMatching2020JuneToAugustCandles: MonthBoundaryCandleSample[];
server.ts.bak-predup:1239 | interface BinanceSymbolInfo {
server.ts.bak-predup:1280 |   is_fallback_active: boolean;
server.ts.bak-predup:1294 | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub
server.ts.bak-predup:1296 | export type FailoverState =
server.ts.bak-predup:1298 |   | 'FALLBACK_PENDING'
server.ts.bak-predup:1299 |   | 'FALLBACK_ACTIVE'
server.ts.bak-predup:1302 | export const FAILOVER_PENDING_TIMEOUT_MS = 30 * 1000; // 30s
server.ts.bak-predup:1303 | export const FAILOVER_RETURN_CONFIRMATION_MS = 60 * 1000; // 60s
server.ts.bak-predup:1314 | let currentPrimaryExchange: 'MEXC' | 'BINANCE' = 'MEXC';
server.ts.bak-predup:1315 | let failoverState: FailoverState = 'PRIMARY_OK';
server.ts.bak-predup:1316 | let fallbackPendingEnteredAtMs: number | null = null;
server.ts.bak-predup:1318 | let fallbackActiveEnteredAtMs: number | null = null;
server.ts.bak-predup:1319 | const fallbackBlockedLoggedReasons = new Set<string>();
server.ts.bak-predup:1322 | let failoverEvalInterval: NodeJS.Timeout | null = null;
server.ts.bak-predup:1324 | // Step 5.9.2b Item 5: Binance live source stub
server.ts.bak-predup:1325 | function processBinanceLiveSourceStub(action: string, payload?: unknown): void {
server.ts.bak-predup:1326 |   const msg = `Binance live source stub: action=${action}${payload ? ` payload=${JSON.stringify(payload)}` : ''}`;
server.ts.bak-predup:1327 |   console.log(`[BinanceLiveStub] ${msg}`);
server.ts.bak-predup:1328 |   appendCollectorLog('BINANCE_LIVE_STUB', msg);
server.ts.bak-predup:1332 | async function loadPersistedPrimaryExchange(): Promise<'MEXC' | 'BINANCE'> {
server.ts.bak-predup:1338 |     const res = await pool.query<{ primary_exchange: string }>(
server.ts.bak-predup:1339 |       'SELECT primary_exchange FROM scanner_settings WHERE setting_id = 1 LIMIT 1;'
server.ts.bak-predup:1343 |       (res.rows[0].primary_exchange === 'MEXC' || res.rows[0].primary_exchange === 'BINANCE')
server.ts.bak-predup:1345 |       currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' | 'BINANCE';
server.ts.bak-predup:1350 |     console.log('[Settings] Failed to load persisted primary_exchange, defaulting to MEXC:', err);
server.ts.bak-predup:1357 | async function resetFailoverStateMachineOnStartup(): Promise<void> {
server.ts.bak-predup:1358 |   failoverState = 'PRIMARY_OK';
server.ts.bak-predup:1359 |   fallbackPendingEnteredAtMs = null;
server.ts.bak-predup:1361 |   fallbackActiveEnteredAtMs = null;
server.ts.bak-predup:1362 |   fallbackBlockedLoggedReasons.clear();
server.ts.bak-predup:1367 |       `UPDATE provider_health SET is_fallback_active = FALSE, recorded_at = NOW() WHERE provider = 'MEXC';`
server.ts.bak-predup:1370 |       row.is_fallback_active = false;
server.ts.bak-predup:1373 |     console.log('[Failover] Error clearing is_fallback_active on startup:', err);
server.ts.bak-predup:1376 |   const logMsg = `State machine initialized to PRIMARY_OK on startup (is_fallback_active cleared). Primary=${currentPrimaryExchange}.`;
server.ts.bak-predup:1377 |   console.log(`[Failover] ${logMsg}`);
server.ts.bak-predup:1378 |   appendCollectorLog('FAILOVER_STARTUP_RESET', logMsg);
server.ts.bak-predup:1381 | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility
server.ts.bak-predup:1382 | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> {
server.ts.bak-predup:1385 |       `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
server.ts.bak-predup:1389 |       return { eligible: false, reason: 'no eligible active instruments with Binance symbol' };
server.ts.bak-predup:1400 | export interface FailoverEvalInput {
server.ts.bak-predup:1401 |   currentState: FailoverState;
server.ts.bak-predup:1402 |   primaryExchange: 'MEXC' | 'BINANCE';
server.ts.bak-predup:1412 | export interface FailoverEvalOutput {
server.ts.bak-predup:1413 |   nextState: FailoverState;
server.ts.bak-predup:1416 |   isFallbackActive: boolean;
server.ts.bak-predup:1429 | export function evaluateFailoverStateMachineStep(input: FailoverEvalInput): FailoverEvalOutput {
server.ts.bak-predup:1456 |           nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:1459 |           isFallbackActive: false,
server.ts.bak-predup:1461 |           log: `Transitioned PRIMARY_OK -> FALLBACK_PENDING: all required streams UNAVAILABLE`,
server.ts.bak-predup:1468 |         isFallbackActive: false,
server.ts.bak-predup:1474 |     case 'FALLBACK_PENDING': {
server.ts.bak-predup:1480 |           isFallbackActive: false,
server.ts.bak-predup:1482 |           log: `Transitioned FALLBACK_PENDING -> PRIMARY_OK: required stream recovered before ${FAILOVER_PENDING_TIMEOUT_MS / 1000}s`,
server.ts.bak-predup:1486 |       if (elapsed >= FAILOVER_PENDING_TIMEOUT_MS) {
server.ts.bak-predup:1489 |             nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:1492 |             isFallbackActive: true,
server.ts.bak-predup:1494 |             log: `Transitioned FALLBACK_PENDING -> FALLBACK_ACTIVE: ${elapsed / 1000}s elapsed and pre-checks passed`,
server.ts.bak-predup:1498 |             nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:1501 |             isFallbackActive: false,
server.ts.bak-predup:1503 |             log: `fallback blocked: ${preCheckReason || 'is_binance_fallback_eligible pre-check failed'}`,
server.ts.bak-predup:1508 |         nextState: 'FALLBACK_PENDING',
server.ts.bak-predup:1511 |         isFallbackActive: false,
server.ts.bak-predup:1513 |         log: `Remained FALLBACK_PENDING: ${elapsed / 1000}s / ${FAILOVER_PENDING_TIMEOUT_MS / 1000}s elapsed`,
server.ts.bak-predup:1517 |     case 'FALLBACK_ACTIVE': {
server.ts.bak-predup:1523 |           isFallbackActive: true,
server.ts.bak-predup:1525 |           log: `Transitioned FALLBACK_ACTIVE -> RETURN_PENDING: all required primary streams HEALTHY`,
server.ts.bak-predup:1529 |         nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:1532 |         isFallbackActive: true,
server.ts.bak-predup:1534 |         log: 'Remained FALLBACK_ACTIVE',
server.ts.bak-predup:1541 |           nextState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:1544 |           isFallbackActive: true,
server.ts.bak-predup:1546 |           log: `Transitioned RETURN_PENDING -> FALLBACK_ACTIVE: stream failed again within ${FAILOVER_RETURN_CONFIRMATION_MS / 1000}s`,
server.ts.bak-predup:1550 |       if (elapsed >= FAILOVER_RETURN_CONFIRMATION_MS && restReconcilePass) {
server.ts.bak-predup:1555 |           isFallbackActive: false,
server.ts.bak-predup:1564 |         isFallbackActive: true,
server.ts.bak-predup:1566 |         log: `Remained RETURN_PENDING: ${elapsed / 1000}s / ${FAILOVER_RETURN_CONFIRMATION_MS / 1000}s elapsed`,
server.ts.bak-predup:1580 | let failoverEvalInFlight = false;
server.ts.bak-predup:1583 | async function evaluateRealFailoverStateMachine(nowMs = Date.now()): Promise<void> {
server.ts.bak-predup:1584 |   if (failoverEvalInFlight) return;
server.ts.bak-predup:1585 |   failoverEvalInFlight = true;
server.ts.bak-predup:1599 |     if (failoverState === 'FALLBACK_PENDING') {
server.ts.bak-predup:1600 |       const chk = await checkBinanceFallbackEligibility();
server.ts.bak-predup:1607 |     if (failoverState === 'RETURN_PENDING' && returnPendingEnteredAtMs !== null) {
server.ts.bak-predup:1609 |       if (returnElapsed >= FAILOVER_RETURN_CONFIRMATION_MS) {
server.ts.bak-predup:1619 |             console.log(`[Failover] ${blockedLog}`);
server.ts.bak-predup:1628 |     const step = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1629 |       currentState: failoverState,
server.ts.bak-predup:1633 |       pendingEnteredAtMs: fallbackPendingEnteredAtMs,
server.ts.bak-predup:1641 |       if (preCheckReason && !fallbackBlockedLoggedReasons.has(preCheckReason)) {
server.ts.bak-predup:1642 |         fallbackBlockedLoggedReasons.add(preCheckReason);
server.ts.bak-predup:1643 |         console.log(`[Failover] ${step.log}`);
server.ts.bak-predup:1644 |         appendCollectorLog('FAILOVER_BLOCKED', step.log, 'warn');
server.ts.bak-predup:1649 |     if (step.nextState !== failoverState) {
server.ts.bak-predup:1650 |       const prevState = failoverState;
server.ts.bak-predup:1651 |       failoverState = step.nextState;
server.ts.bak-predup:1652 |       fallbackPendingEnteredAtMs = step.nextPendingEnteredAtMs;
server.ts.bak-predup:1654 |       if (step.nextState === 'FALLBACK_ACTIVE') {
server.ts.bak-predup:1655 |         fallbackActiveEnteredAtMs = nowMs;
server.ts.bak-predup:1657 |         fallbackActiveEnteredAtMs = null;
server.ts.bak-predup:1667 |       console.log(`[Failover] ${logMsg}`);
server.ts.bak-predup:1668 |       appendCollectorLog('FAILOVER_STATE_CHANGED', logMsg);
server.ts.bak-predup:1670 |       const shouldBeFallbackActive = step.isFallbackActive;
server.ts.bak-predup:1672 |         `UPDATE provider_health SET is_fallback_active = $1, recorded_at = NOW() WHERE provider = 'MEXC';`,
server.ts.bak-predup:1673 |         [shouldBeFallbackActive]
server.ts.bak-predup:1676 |         row.is_fallback_active = shouldBeFallbackActive;
server.ts.bak-predup:1682 |       fallbackPendingEnteredAtMs = step.nextPendingEnteredAtMs;
server.ts.bak-predup:1686 |     failoverEvalInFlight = false;
server.ts.bak-predup:1690 | function runFailoverStateMachineSelftest(): {
server.ts.bak-predup:1694 |     from: FailoverState;
server.ts.bak-predup:1695 |     to: FailoverState;
server.ts.bak-predup:1703 |     from: FailoverState;
server.ts.bak-predup:1704 |     to: FailoverState;
server.ts.bak-predup:1735 |   // 1. PRIMARY_OK -> FALLBACK_PENDING
server.ts.bak-predup:1736 |   const t1 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1746 |     transitionId: '1_PRIMARY_OK_TO_FALLBACK_PENDING',
server.ts.bak-predup:1750 |     pass: t1.nextState === 'FALLBACK_PENDING' && t1.action === 'ENTER_PENDING',
server.ts.bak-predup:1754 |   // 2. FALLBACK_PENDING -> PRIMARY_OK (recovers before 30s)
server.ts.bak-predup:1755 |   const t2 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1756 |     currentState: 'FALLBACK_PENDING',
server.ts.bak-predup:1765 |     transitionId: '2_FALLBACK_PENDING_TO_PRIMARY_OK_ABORT',
server.ts.bak-predup:1766 |     from: 'FALLBACK_PENDING',
server.ts.bak-predup:1773 |   // 3. FALLBACK_PENDING -> FALLBACK_PENDING (30s elapsed but pre-checks fail)
server.ts.bak-predup:1774 |   const t3 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1775 |     currentState: 'FALLBACK_PENDING',
server.ts.bak-predup:1782 |     preCheckReason: 'no eligible active instruments with Binance symbol',
server.ts.bak-predup:1785 |     transitionId: '3_FALLBACK_PENDING_BLOCKED_PRECHECK',
server.ts.bak-predup:1786 |     from: 'FALLBACK_PENDING',
server.ts.bak-predup:1789 |     pass: t3.nextState === 'FALLBACK_PENDING' && t3.action === 'BLOCKED',
server.ts.bak-predup:1793 |   // 4. FALLBACK_PENDING -> FALLBACK_ACTIVE (30s elapsed and pre-checks pass)
server.ts.bak-predup:1794 |   const t4 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1795 |     currentState: 'FALLBACK_PENDING',
server.ts.bak-predup:1804 |     transitionId: '4_FALLBACK_PENDING_TO_FALLBACK_ACTIVE',
server.ts.bak-predup:1805 |     from: 'FALLBACK_PENDING',
server.ts.bak-predup:1809 |       t4.nextState === 'FALLBACK_ACTIVE' &&
server.ts.bak-predup:1811 |       t4.isFallbackActive === true,
server.ts.bak-predup:1815 |   // 5. FALLBACK_ACTIVE -> RETURN_PENDING (primary streams HEALTHY)
server.ts.bak-predup:1816 |   const t5 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1817 |     currentState: 'FALLBACK_ACTIVE',
server.ts.bak-predup:1826 |     transitionId: '5_FALLBACK_ACTIVE_TO_RETURN_PENDING',
server.ts.bak-predup:1827 |     from: 'FALLBACK_ACTIVE',
server.ts.bak-predup:1834 |   // 6. RETURN_PENDING -> FALLBACK_ACTIVE (fails again within 60s)
server.ts.bak-predup:1835 |   const t6 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1845 |     transitionId: '6_RETURN_PENDING_TO_FALLBACK_ACTIVE_ABORT',
server.ts.bak-predup:1849 |     pass: t6.nextState === 'FALLBACK_ACTIVE' && t6.action === 'ABORT_RETURN',
server.ts.bak-predup:1854 |   const t7 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1872 |       t7.isFallbackActive === false,
server.ts.bak-predup:1877 |   const t8 = evaluateFailoverStateMachineStep({
server.ts.bak-predup:1895 |       t8.isFallbackActive === true,
server.ts.bak-predup:1914 |           is_fallback_active,
server.ts.bak-predup:1940 |             is_fallback_active,
server.ts.bak-predup:1964 |               is_fallback_active,
server.ts.bak-predup:1978 |               is_fallback_active,
server.ts.bak-predup:1991 |             mRow.is_fallback_active,
server.ts.bak-predup:2008 |         existing.is_fallback_active !== mRow.is_fallback_active;
server.ts.bak-predup:2017 |               is_fallback_active = $4,
server.ts.bak-predup:2031 |               is_fallback_active,
server.ts.bak-predup:2042 |             mRow.is_fallback_active,
server.ts.bak-predup:2127 |             is_fallback_active,
server.ts.bak-predup:2184 |           is_fallback_active,
server.ts.bak-predup:2250 |       void evaluateRealFailoverStateMachine();
server.ts.bak-predup:2261 |     binance_symbol: string | null;
server.ts.bak-predup:2262 |     is_binance_fallback_eligible: boolean;
server.ts.bak-predup:2269 |         binance_symbol,
server.ts.bak-predup:2270 |         is_binance_fallback_eligible,
server.ts.bak-predup:2290 |       binanceSymbol: row.binance_symbol ?? null,
server.ts.bak-predup:2291 |       isBinanceFallbackEligible: Boolean(row.is_binance_fallback_eligible && row.binance_symbol),
server.ts.bak-predup:3377 |           binanceSymbol: meta?.binanceSymbol ?? null,
server.ts.bak-predup:3378 |           isBinanceFallbackEligible: Boolean(meta?.isBinanceFallbackEligible),
server.ts.bak-predup:3475 | function mapTimeframeToBinanceInterval(tf: BackfillTimeframe): '4h' | '1d' | '1w' | '1M' {
server.ts.bak-predup:3650 | async function fetchBinanceKlinePage(
server.ts.bak-predup:3651 |   binanceSymbol: string,
server.ts.bak-predup:3655 |   limit = BINANCE_KLINE_MAX_LIMIT_PER_REQUEST
server.ts.bak-predup:3657 |   const interval = mapTimeframeToBinanceInterval(tf);
server.ts.bak-predup:3659 |     symbol: binanceSymbol,
server.ts.bak-predup:3661 |     limit: String(Math.min(limit, BINANCE_KLINE_MAX_LIMIT_PER_REQUEST)),
server.ts.bak-predup:3670 |   const url = `${BINANCE_KLINES_URL}?${params.toString()}`;
server.ts.bak-predup:3685 |         throw new Error('Unexpected Binance klines response');
server.ts.bak-predup:3730 |           source: 'BINANCE_FALLBACK',
server.ts.bak-predup:3760 |     if (candidate.isBinanceFallbackEligible && candidate.binanceSymbol) {
server.ts.bak-predup:3761 |       const binPage = await fetchBinanceKlinePage(
server.ts.bak-predup:3762 |         candidate.binanceSymbol,
server.ts.bak-predup:3834 |   if (candidate.isBinanceFallbackEligible && candidate.binanceSymbol) {
server.ts.bak-predup:3837 |     let binanceSucceeded = false;
server.ts.bak-predup:3838 |     let binanceReachedBeginning = false;
server.ts.bak-predup:3842 |       const pageBars = await fetchBinanceKlinePage(
server.ts.bak-predup:3843 |         candidate.binanceSymbol,
server.ts.bak-predup:3851 |       binanceSucceeded = true;
server.ts.bak-predup:3853 |         binanceReachedBeginning = true;
server.ts.bak-predup:3871 |         pageBars.length < BINANCE_KLINE_MAX_LIMIT_PER_REQUEST - 1 ||
server.ts.bak-predup:3875 |         binanceReachedBeginning = true;
server.ts.bak-predup:3881 |         binanceReachedBeginning = true;
server.ts.bak-predup:3887 |     if (binanceSucceeded && byOpenTimeMs.size > 0) {
server.ts.bak-predup:3889 |       return { bars, reachedBeginning: binanceReachedBeginning };
server.ts.bak-predup:3912 |   if (candidate.isBinanceFallbackEligible && candidate.binanceSymbol) {
server.ts.bak-predup:3913 |     const binBars = await fetchBinanceKlinePage(
server.ts.bak-predup:3914 |       candidate.binanceSymbol,
server.ts.bak-predup:4114 |   source: 'MEXC' | 'BINANCE_FALLBACK';
server.ts.bak-predup:4159 |     source: r.source === 'BINANCE_FALLBACK' ? 'BINANCE_FALLBACK' : 'MEXC',
server.ts.bak-predup:4226 |         let hasBinanceFallback = false;
server.ts.bak-predup:4241 |           if (mBar.source === 'BINANCE_FALLBACK') {
server.ts.bak-predup:4242 |             hasBinanceFallback = true;
server.ts.bak-predup:4256 |           source: hasBinanceFallback ? 'BINANCE_FALLBACK' : 'MEXC',
server.ts.bak-predup:4478 |         binance_symbol: string | null;
server.ts.bak-predup:4479 |         is_binance_fallback_eligible: boolean;
server.ts.bak-predup:4485 |             i.binance_symbol,
server.ts.bak-predup:4486 |             i.is_binance_fallback_eligible
server.ts.bak-predup:4499 |           binanceSymbol: r.binance_symbol ?? null,
server.ts.bak-predup:4500 |           isBinanceFallbackEligible: Boolean(r.is_binance_fallback_eligible && r.binance_symbol),
server.ts.bak-predup:4658 |       `${BINANCE_KLINES_URL}?symbol=BTCUSDT&interval=1M&limit=1500&startTime=0`,
server.ts.bak-predup:4664 |     const binanceFirst3MonthlyCandles: MonthBoundaryCandleSample[] = [];
server.ts.bak-predup:4665 |     const binanceMatching2020JuneToAugustCandles: MonthBoundaryCandleSample[] = [];
server.ts.bak-predup:4673 |           binanceFirst3MonthlyCandles.push({
server.ts.bak-predup:4689 |           binanceMatching2020JuneToAugustCandles.push({
server.ts.bak-predup:4716 |       binanceMatching2020JuneToAugustCandles.length === 3 &&
server.ts.bak-predup:4718 |         (m, idx) => m.openTimeMs === binanceMatching2020JuneToAugustCandles[idx].openTimeMs
server.ts.bak-predup:4724 |       binanceSymbol: 'BTCUSDT',
server.ts.bak-predup:4727 |       binanceFirst3MonthlyCandles,
server.ts.bak-predup:4728 |       binanceMatching2020JuneToAugustCandles,
server.ts.bak-predup:5018 |   last_attempt_exchange: 'MEXC' | 'BINANCE' | null;
server.ts.bak-predup:5020 |   repair_source: 'MEXC' | 'BINANCE' | null;
server.ts.bak-predup:5608 |   if (currentPrimaryExchange === 'BINANCE') {
server.ts.bak-predup:5609 |     const skippedReason = 'skipped: Binance repair not available yet';
server.ts.bak-predup:5836 | async function fetchBinanceEquivalenceMap(): Promise<{
server.ts.bak-predup:5841 |     const response = await fetch(BINANCE_EXCHANGE_INFO_URL, {
server.ts.bak-predup:5847 |       const reason = `Binance /fapi/v1/exchangeInfo returned HTTP ${response.status}; continuing with MEXC only.`;
server.ts.bak-predup:5852 |     const body = (await response.json()) as { symbols?: BinanceSymbolInfo[] };
server.ts.bak-predup:5854 |       const reason = 'Binance /fapi/v1/exchangeInfo returned unexpected payload; continuing with MEXC only.';
server.ts.bak-predup:5879 |     const reason = `Binance /fapi/v1/exchangeInfo request failed (${msg}); continuing with MEXC only.`;
server.ts.bak-predup:5916 |     const binanceResult = await fetchBinanceEquivalenceMap();
server.ts.bak-predup:5917 |     const binanceMap = binanceResult.map;
server.ts.bak-predup:5923 |     const activeBinanceSymbols: Array<string | null> = [];
server.ts.bak-predup:5929 |     const activeBinanceEligibles: boolean[] = [];
server.ts.bak-predup:5968 |       let binanceSymbol: string | null = null;
server.ts.bak-predup:5969 |       let isBinanceFallbackEligible = false;
server.ts.bak-predup:5971 |       if (isEligibleActivePerp && binanceMap) {
server.ts.bak-predup:5973 |         const matchedBinanceSymbol = binanceMap.get(lookupKey) ?? null;
server.ts.bak-predup:5974 |         if (matchedBinanceSymbol) {
server.ts.bak-predup:5975 |           binanceSymbol = matchedBinanceSymbol;
server.ts.bak-predup:5976 |           isBinanceFallbackEligible = true;
server.ts.bak-predup:5989 |         binance_equivalence_checked: binanceMap !== null,
server.ts.bak-predup:5990 |         binance_blocked_reason: binanceResult.blockedReason,
server.ts.bak-predup:6000 |         activeBinanceSymbols.push(binanceSymbol);
server.ts.bak-predup:6006 |         activeBinanceEligibles.push(isBinanceFallbackEligible);
server.ts.bak-predup:6024 |             binance_symbol,
server.ts.bak-predup:6035 |             is_binance_fallback_eligible,
server.ts.bak-predup:6044 |             u.binance_symbol,
server.ts.bak-predup:6055 |             u.is_binance_fallback_eligible,
server.ts.bak-predup:6074 |             binance_symbol,
server.ts.bak-predup:6080 |             is_binance_fallback_eligible,
server.ts.bak-predup:6086 |             binance_symbol = CASE
server.ts.bak-predup:6087 |               WHEN $12::boolean THEN EXCLUDED.binance_symbol
server.ts.bak-predup:6088 |               ELSE instruments.binance_symbol
server.ts.bak-predup:6098 |             is_binance_fallback_eligible = CASE
server.ts.bak-predup:6099 |               WHEN $12::boolean THEN EXCLUDED.is_binance_fallback_eligible
server.ts.bak-predup:6100 |               ELSE instruments.is_binance_fallback_eligible
server.ts.bak-predup:6109 |           activeBinanceSymbols,
server.ts.bak-predup:6115 |           activeBinanceEligibles,
server.ts.bak-predup:6117 |           binanceMap !== null,
server.ts.bak-predup:6129 |             is_binance_fallback_eligible = FALSE,
server.ts.bak-predup:6169 |             is_binance_fallback_eligible = FALSE,
server.ts.bak-predup:6297 |   source: 'MEXC' | 'BINANCE_FALLBACK' | null;
server.ts.bak-predup:6529 |           binanceSymbol: meta.binanceSymbol,
server.ts.bak-predup:6530 |           isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts.bak-predup:6539 |           binanceSymbol: meta.binanceSymbol,
server.ts.bak-predup:6540 |           isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts.bak-predup:7374 |     source: r.source === 'BINANCE_FALLBACK' ? 'BINANCE_FALLBACK' : 'MEXC',
server.ts.bak-predup:7501 |     let hasBinance = false;
server.ts.bak-predup:7516 |       if (part.source === 'BINANCE_FALLBACK') {
server.ts.bak-predup:7517 |         hasBinance = true;
server.ts.bak-predup:7536 |       source: hasBinance ? 'BINANCE_FALLBACK' : 'MEXC',
server.ts.bak-predup:7695 |   source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts.bak-predup:8115 |     source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts.bak-predup:8429 |       source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts.bak-predup:9724 |             is_fallback_active,
server.ts.bak-predup:9753 |             is_fallback_active,
server.ts.bak-predup:9865 |   if (failoverEvalInterval) {
server.ts.bak-predup:9866 |     clearInterval(failoverEvalInterval);
server.ts.bak-predup:9867 |     failoverEvalInterval = null;
server.ts.bak-predup:10072 |     await resetFailoverStateMachineOnStartup();
server.ts.bak-predup:10074 |     if (!failoverEvalInterval) {
server.ts.bak-predup:10075 |       failoverEvalInterval = setInterval(() => {
server.ts.bak-predup:10076 |         void evaluateRealFailoverStateMachine();
server.ts.bak-predup:10360 |             is_fallback_active,
server.ts.bak-predup:10516 |     if (primary !== 'MEXC' && primary !== 'BINANCE') {
server.ts.bak-predup:10518 |         error: 'Invalid primary exchange. Must be "MEXC" or "BINANCE".',
server.ts.bak-predup:10522 |     if (failoverState !== 'PRIMARY_OK') {
server.ts.bak-predup:10524 |         error: `Cannot switch primary exchange while failover state is ${failoverState}. Must be PRIMARY_OK.`,
server.ts.bak-predup:10549 |         `UPDATE scanner_settings SET primary_exchange = $1, updated_at = NOW() WHERE setting_id = 1;`,
server.ts.bak-predup:10588 |     if (primary === 'BINANCE') {
server.ts.bak-predup:10589 |       processBinanceLiveSourceStub('SWITCH_TO_BINANCE_PRIMARY', { previous: previousPrimary });
server.ts.bak-predup:10591 |       processBinanceLiveSourceStub('SWITCH_TO_MEXC_PRIMARY', { previous: previousPrimary });
server.ts.bak-predup:10596 |     appendCollectorLog('PRIMARY_EXCHANGE_CHANGED', logMsg);
server.ts.bak-predup:10605 |   // Step 5.9.2b Test-only route to set/restore failoverState for verification (remove in 5.11)
server.ts.bak-predup:10606 |   app.post('/api/v1/_test/failover-state', (req, res) => {
server.ts.bak-predup:10608 |     const allowed: FailoverState[] = ['PRIMARY_OK', 'FALLBACK_PENDING', 'FALLBACK_ACTIVE', 'RETURN_PENDING'];
server.ts.bak-predup:10612 |     const previous = failoverState;
server.ts.bak-predup:10613 |     failoverState = state;
server.ts.bak-predup:10614 |     return res.json({ previous, current: failoverState, testOnly: true });
server.ts.bak-predup:10617 |   app.get('/api/v1/_test/failover-state', async (_req, res) => {
server.ts.bak-predup:10618 |     await evaluateRealFailoverStateMachine();
server.ts.bak-predup:10619 |     return res.json({ current: failoverState, testOnly: true });
server.ts.bak-predup:10629 |     await evaluateRealFailoverStateMachine();
server.ts.bak-predup:10632 |       failoverState,
server.ts.bak-predup:10638 |     await evaluateRealFailoverStateMachine();
server.ts.bak-predup:10641 |       failoverState,
server.ts.bak-predup:10682 |   // Step 5.9.2b Failover State Machine Selftest endpoint
server.ts.bak-predup:10683 |   app.get('/api/v1/_test/failover-selftest', async (_req, res) => {
server.ts.bak-predup:10684 |     const selftestResult = runFailoverStateMachineSelftest();
server.ts.bak-predup:10686 |     currentPrimaryExchange = 'BINANCE';
server.ts.bak-predup:10687 |     const engineGuardResultWhenBinance = await runGapReconciliation();
server.ts.bak-predup:10692 |       engineGuardResultWhenBinance,
server.ts.bak-predup:10987 |         binanceMappedResult,
server.ts.bak-predup:10988 |         activeBinanceMappedResult,
server.ts.bak-predup:10993 |         byIsBinanceFallbackEligibleResult,
server.ts.bak-predup:11001 |           'SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL'
server.ts.bak-predup:11004 |           "SELECT COUNT(*)::text AS count FROM instruments WHERE status = 'ACTIVE' AND is_binance_fallback_eligible = TRUE"
server.ts.bak-predup:11018 |         pool.query<{ is_binance_fallback_eligible: boolean; count: string }>(
server.ts.bak-predup:11019 |           'SELECT is_binance_fallback_eligible, COUNT(*)::text AS count FROM instruments GROUP BY is_binance_fallback_eligible ORDER BY is_binance_fallback_eligible'
server.ts.bak-predup:11028 |               binance_symbol,
server.ts.bak-predup:11039 |               is_binance_fallback_eligible,
server.ts.bak-predup:11075 |       const is_binance_fallback_eligible: Record<string, number> = {};
server.ts.bak-predup:11076 |       for (const row of byIsBinanceFallbackEligibleResult.rows) {
server.ts.bak-predup:11077 |         is_binance_fallback_eligible[String(row.is_binance_fallback_eligible)] = Number(row.count);
server.ts.bak-predup:11083 |         binanceMappedCount: Number(binanceMappedResult.rows[0]?.count ?? 0),
server.ts.bak-predup:11084 |         activeBinanceMappedCount: Number(activeBinanceMappedResult.rows[0]?.count ?? 0),
server.ts.bak-predup:11089 |         is_binance_fallback_eligible,
server.ts.bak-predup:11096 |         binanceMappedCount: 0,
server.ts.bak-predup:11097 |         activeBinanceMappedCount: 0,
server.ts.bak-predup:11102 |         is_binance_fallback_eligible: {},
server.ts.bak-predup:11159 |               is_fallback_active,
server.ts.bak-predup:11604 |               is_fallback_active,
server.ts.bak-predup:11980 |               is_fallback_active,
server.ts.bak-predup:12198 |           binanceMaxLimitPerRequest: BINANCE_KLINE_MAX_LIMIT_PER_REQUEST,
test1.py:5 |     r = requests.get('http://localhost:3000/api/v1/_test/failover-state')
test1.py:26 |     r = requests.get('http://localhost:3000/api/v1/_test/failover-state')
test1b.ts:6 |     const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-state', method: 'GET' }, (res) => {
server.ts:439 |   is_fallback_active: boolean;
server.ts:547 |           is_fallback_active,
server.ts:573 |             is_fallback_active,
server.ts:597 |               is_fallback_active,
server.ts:611 |               is_fallback_active,
server.ts:624 |             mRow.is_fallback_active,
server.ts:641 |         existing.is_fallback_active !== mRow.is_fallback_active;
server.ts:650 |               is_fallback_active = $4,
server.ts:664 |               is_fallback_active,
server.ts:675 |             mRow.is_fallback_active,
server.ts:760 |             is_fallback_active,
server.ts:817 |           is_fallback_active,
server.ts:8095 |             is_fallback_active,
server.ts:8124 |             is_fallback_active,
server.ts:9059 |             is_fallback_active,
server.ts:9714 |               is_fallback_active,
server.ts:10155 |               is_fallback_active,
server.ts:10527 |               is_fallback_active,
src/store/useScannerStore.ts:61 | function getThresholdValue(enabled: boolean, preset: string, custom: number, fallback: number): number | null {
src/store/useScannerStore.ts:63 |   const value = preset === 'Custom' ? custom : (PRESET_THRESHOLD_VALUES[preset] ?? fallback);
src/services/scannerFilterService.ts:49 |     // fallback
src/services/scannerFilterService.ts:59 |     // fallback
