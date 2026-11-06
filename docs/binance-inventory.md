# Binance repository inventory

Snapshot search: `rg -n -i --no-ignore --hidden binance .`, excluding `node_modules/`, `dist/`, `.git/`, and this inventory file (excluded to avoid self-matches).
Total matches: 1220

## Per-file match counts

- binanceActivation.ts: 20
- binanceHealth.ts: 58
- binanceKlines.ts: 106
- binanceWs.ts: 213
- binance_activation_mock_test_59w2f1.ts: 35
- binance_backfill_rules_mock_test_59w2f3b.ts: 17
- binance_depth_mock_test_59w2d.ts: 14
- binance_forming_label_mock_test_59w2f3c.ts: 8
- binance_gap_repair_mock_test_59w2f3.ts: 10
- binance_health_mock_test_59w2e.ts: 15
- binance_kline_live_test_59w2b.ts: 35
- binance_kline_mock_test_59w2b.ts: 75
- binance_price_mock_test_59w2c.ts: 44
- binance_ticker_candle_mock_test_59w2f2.ts: 24
- binance_ws_mock_test_59w2a.ts: 15
- check_backfill_rules.ts: 4
- check_gap_repair_rule.ts: 11
- check_gaps_constraints.ts: 3
- check_q593_eligibility.ts: 2
- check_upsert_rule.ts: 3
- db/schema.sql: 11
- docs/DECISIONS.md: 33
- docs/HTF_Scanner_PRD.md: 34
- docs/MVP.md: 4
- docs/roadmap.md: 23
- gapRepairPolicy.ts: 21
- run_2f4_verification.ps1: 10
- server.err: 1
- server.ts: 171
- server.ts.bak-predup: 200

## All matches grouped by file

### binanceActivation.ts
binanceActivation.ts:1 | import type { BinanceProviderHealthWriter } from './binanceHealth';
binanceActivation.ts:3 | export type BinanceActiveSource = 'BINANCE' | 'BINANCE_FALLBACK';
binanceActivation.ts:5 | export interface BinanceActivationRunner {
binanceActivation.ts:6 |   setSourceLabelResolver(resolver: () => BinanceActiveSource): void;
binanceActivation.ts:11 | export function isBinanceActivationEnabled(value: string | undefined): boolean {
binanceActivation.ts:15 | export type BinanceLiveSource = 'BINANCE' | 'BINANCE_FALLBACK' | null;
binanceActivation.ts:17 | export function shouldWriteBinanceLiveData(
binanceActivation.ts:19 |   activeSource: BinanceLiveSource,
binanceActivation.ts:20 |   eventSource: Exclude<BinanceLiveSource, null>
binanceActivation.ts:25 | export function clearInactiveBinanceTickers<T extends { source: string }>(
binanceActivation.ts:27 |   activeSource: BinanceLiveSource
binanceActivation.ts:31 |     if (ticker.source === 'BINANCE' || ticker.source === 'BINANCE_FALLBACK') tickers.delete(key);
binanceActivation.ts:35 | export class BinanceActivationController {
binanceActivation.ts:36 |   private source: BinanceActiveSource | null = null;
binanceActivation.ts:40 |     private readonly runners: readonly BinanceActivationRunner[],
binanceActivation.ts:41 |     private readonly health: Pick<BinanceProviderHealthWriter, 'activate' | 'deactivate' | 'setActivationFlags'>,
binanceActivation.ts:44 |       runner.setSourceLabelResolver(() => this.source ?? 'BINANCE');
binanceActivation.ts:48 |   get activeSource(): BinanceActiveSource | null { return this.source; }
binanceActivation.ts:51 |   async transition(next: BinanceActiveSource | null): Promise<void> {
binanceActivation.ts:66 |     await this.health.setActivationFlags(next === 'BINANCE', next === 'BINANCE_FALLBACK');

### binanceHealth.ts
binanceHealth.ts:1 | import type { BinanceFormingCandle } from './binanceKlines';
binanceHealth.ts:2 | import type { BinanceConnectionStatus } from './binanceWs';
binanceHealth.ts:3 | import type { BinanceDepthBook, BinancePriceTicker } from './binanceWs';
binanceHealth.ts:5 | export const BINANCE_HEALTH_ROW_DEFINITIONS = [
binanceHealth.ts:18 | export type BinanceHealthComponent = typeof BINANCE_HEALTH_ROW_DEFINITIONS[number]['component'];
binanceHealth.ts:19 | export type BinanceHealthState = 'HEALTHY' | 'DEGRADED' | 'UNAVAILABLE';
binanceHealth.ts:21 | export interface BinanceHealthRow {
binanceHealth.ts:23 |   provider: 'BINANCE';
binanceHealth.ts:24 |   component: BinanceHealthComponent;
binanceHealth.ts:26 |   health_state: BinanceHealthState;
binanceHealth.ts:36 | export interface BinanceHealthRowSeed {
binanceHealth.ts:37 |   provider: 'BINANCE';
binanceHealth.ts:38 |   component: BinanceHealthComponent;
binanceHealth.ts:40 |   health_state: BinanceHealthState;
binanceHealth.ts:46 | export interface BinanceHealthRowUpdate {
binanceHealth.ts:47 |   health_state: BinanceHealthState;
binanceHealth.ts:53 | export interface BinanceHealthPersistence {
binanceHealth.ts:54 |   findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null>;
binanceHealth.ts:55 |   insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow>;
binanceHealth.ts:56 |   update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow>;
binanceHealth.ts:57 |   updateActivationFlags(healthId: string, isPrimaryActive: boolean, isFallbackActive: boolean): Promise<BinanceHealthRow>;
binanceHealth.ts:61 | export class SqlBinanceHealthPersistence implements BinanceHealthPersistence {
binanceHealth.ts:66 |   async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
binanceHealth.ts:67 |     const result = await this.db.query<BinanceHealthRow>(
binanceHealth.ts:72 |        WHERE provider = 'BINANCE' AND component = $1
binanceHealth.ts:80 |   async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
binanceHealth.ts:81 |     const result = await this.db.query<BinanceHealthRow>(
binanceHealth.ts:93 |     if (!row) throw new Error(`BINANCE provider_health insert returned no row for ${seed.component}`);
binanceHealth.ts:97 |   async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
binanceHealth.ts:98 |     const result = await this.db.query<BinanceHealthRow>(
binanceHealth.ts:110 |     if (!row) throw new Error(`BINANCE provider_health update found no row ${healthId}`);
binanceHealth.ts:118 |   ): Promise<BinanceHealthRow> {
binanceHealth.ts:119 |     const result = await this.db.query<BinanceHealthRow>(
binanceHealth.ts:122 |        WHERE health_id = $1 AND provider = 'BINANCE'
binanceHealth.ts:129 |     if (!row) throw new Error(`BINANCE provider_health flag update found no row ${healthId}`);
binanceHealth.ts:134 | export interface BinanceHealthObservation {
binanceHealth.ts:141 |  * Writes BINANCE provider_health rows only after activation. Reuses the MEXC
binanceHealth.ts:144 | export class BinanceProviderHealthWriter {
binanceHealth.ts:147 |   private readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
binanceHealth.ts:148 |   private readonly pending = new Map<BinanceHealthComponent, Promise<void>>();
binanceHealth.ts:150 |   constructor(private readonly persistence: BinanceHealthPersistence) {}
binanceHealth.ts:158 |       for (const definition of BINANCE_HEALTH_ROW_DEFINITIONS) {
binanceHealth.ts:162 |           provider: 'BINANCE',
binanceHealth.ts:181 |     for (const definition of BINANCE_HEALTH_ROW_DEFINITIONS) {
binanceHealth.ts:194 |     component: BinanceHealthComponent,
binanceHealth.ts:195 |     healthState: BinanceHealthState,
binanceHealth.ts:196 |     observation: BinanceHealthObservation = {},
binanceHealth.ts:211 |     component: BinanceHealthComponent,
binanceHealth.ts:212 |     status: Pick<BinanceConnectionStatus, 'health' | 'consecutiveFailures' | 'reconnectCount' | 'lastError'>,
binanceHealth.ts:229 |   observeKlineState(candle: Pick<BinanceFormingCandle, 'timeframe' | 'quality' | 'updatedAtIso'>): Promise<void> {
binanceHealth.ts:230 |     const component = `KLINE_${candle.timeframe}` as BinanceHealthComponent;
binanceHealth.ts:235 |   observePriceState(ticker: Pick<BinancePriceTicker, 'quality' | 'updatedAtIso'>): Promise<void> {
binanceHealth.ts:239 |   observeDepthState(book: Pick<BinanceDepthBook, 'quality' | 'updatedAtMs'>): Promise<void> {
binanceHealth.ts:245 |   observeRestState(healthState: BinanceHealthState, observation: BinanceHealthObservation = {}): Promise<void> {
binanceHealth.ts:249 |   private enqueue(component: BinanceHealthComponent, action: () => Promise<void>): Promise<void> {
binanceHealth.ts:259 |     component: BinanceHealthComponent,
binanceHealth.ts:260 |     healthState: BinanceHealthState,
binanceHealth.ts:261 |     observation: BinanceHealthObservation,

### binanceKlines.ts
binanceKlines.ts:2 |  * 5.9W.2b: Binance kline streams on the /market route (4H, D, W, M).
binanceKlines.ts:4 |  * Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
binanceKlines.ts:5 |  *  - 10: streams only for instruments with a binance_symbol and fallback
binanceKlines.ts:6 |  *        eligibility; others are UNAVAILABLE while BINANCE is primary.
binanceKlines.ts:8 |  *  - 17: live candle source is BINANCE under manual primary, BINANCE_FALLBACK
binanceKlines.ts:12 |  * injected (BINANCE primary or FALLBACK_ACTIVE). The default predicate returns
binanceKlines.ts:24 |   BinanceWsManager,
binanceKlines.ts:25 |   BinanceStreamCategory,
binanceKlines.ts:26 | } from './binanceWs';
binanceKlines.ts:28 | // ---- Decision 16: Binance routes (base URL from binanceWs.ts) ----
binanceKlines.ts:29 | export const BINANCE_KLINE_ROUTE: BinanceStreamCategory = 'market';
binanceKlines.ts:31 | // ---- Binance REST (public, read-only, no API key) ----
binanceKlines.ts:32 | export const BINANCE_REST_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';
binanceKlines.ts:34 | // Mirror of mapTimeframeToBinanceInterval (server.ts:2976-2987)
binanceKlines.ts:35 | export type BinanceKlineTimeframe = '4H' | 'D' | 'W' | 'M';
binanceKlines.ts:36 | export const BINANCE_KLINE_INTERVAL_MAP: Record<BinanceKlineTimeframe, string> = {
binanceKlines.ts:43 | export function mapBinanceIntervalToTimeframe(
binanceKlines.ts:45 | ): BinanceKlineTimeframe | null {
binanceKlines.ts:61 | export function computeBinanceCandleCloseTimeMs(
binanceKlines.ts:63 |   tf: BinanceKlineTimeframe
binanceKlines.ts:80 | export interface BinanceKlineEligibleRow {
binanceKlines.ts:82 |   binanceSymbol: string | null;
binanceKlines.ts:83 |   isBinanceFallbackEligible: boolean;
binanceKlines.ts:86 | export interface BinanceKlineInstrument {
binanceKlines.ts:88 |   binanceSymbol: string;
binanceKlines.ts:91 | export function filterEligibleBinanceKlineInstruments(
binanceKlines.ts:92 |   rows: BinanceKlineEligibleRow[]
binanceKlines.ts:93 | ): BinanceKlineInstrument[] {
binanceKlines.ts:97 |         typeof row.binanceSymbol === 'string' &&
binanceKlines.ts:98 |         row.binanceSymbol.trim().length > 0 &&
binanceKlines.ts:99 |         row.isBinanceFallbackEligible
binanceKlines.ts:103 |       binanceSymbol: (row.binanceSymbol as string).trim().toUpperCase(),
binanceKlines.ts:108 |   binanceSymbol: string,
binanceKlines.ts:109 |   tf: BinanceKlineTimeframe
binanceKlines.ts:111 |   return `${binanceSymbol.toLowerCase()}@kline_${BINANCE_KLINE_INTERVAL_MAP[tf]}`;
binanceKlines.ts:115 | export type BinanceKlineSource = 'BINANCE' | 'BINANCE_FALLBACK';
binanceKlines.ts:117 | export interface BinanceFormingCandle {
binanceKlines.ts:119 |   binanceSymbol: string;
binanceKlines.ts:120 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:129 |   q: number; // base volume (Binance k.v)
binanceKlines.ts:130 |   a: number; // quote turnover (Binance k.q)
binanceKlines.ts:131 |   source: BinanceKlineSource;
binanceKlines.ts:137 | // ---- Raw Binance frame shapes (combined stream on /market) ----
binanceKlines.ts:138 | interface BinanceKlineK {
binanceKlines.ts:153 | export interface ParsedBinanceKlineFrame {
binanceKlines.ts:157 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:172 | export function parseBinanceKlineFrame(frame: unknown): ParsedBinanceKlineFrame | null {
binanceKlines.ts:180 |   const k = data.k as BinanceKlineK;
binanceKlines.ts:183 |   const timeframe = mapBinanceIntervalToTimeframe(interval);
binanceKlines.ts:214 |     closeTimeMs: computeBinanceCandleCloseTimeMs(tSec * 1000, timeframe),
binanceKlines.ts:228 | export interface BinanceKlineCloseEvent {
binanceKlines.ts:232 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:243 | export interface BinanceKlinePendingConfirm {
binanceKlines.ts:246 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:255 | export interface BinanceKlineCloseConfirmTask {
binanceKlines.ts:258 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:267 | export const BINANCE_KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS = 30 * 1000;
binanceKlines.ts:268 | export const BINANCE_KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS = 30 * 1000;
binanceKlines.ts:269 | export const BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES = 3;
binanceKlines.ts:271 | /** Read-only Binance REST kline fetch for one closed candle (no API key). */
binanceKlines.ts:272 | export async function fetchSingleBinanceRestClosedCandle(
binanceKlines.ts:273 |   binanceSymbol: string,
binanceKlines.ts:279 |   const url = `${BINANCE_REST_KLINES_URL}?symbol=${encodeURIComponent(
binanceKlines.ts:280 |     binanceSymbol
binanceKlines.ts:306 | export type BinanceKlineLogger = (message: string) => void;
binanceKlines.ts:308 | export interface BinanceKlineRunnerOptions {
binanceKlines.ts:309 |   logger?: BinanceKlineLogger;
binanceKlines.ts:311 |   onCloseConfirmed?: (close: BinanceKlineConfirmedClose) => void | Promise<void>;
binanceKlines.ts:316 | export interface BinanceKlineConfirmedClose {
binanceKlines.ts:319 |   timeframe: BinanceKlineTimeframe;
binanceKlines.ts:323 |   source: BinanceKlineSource;
binanceKlines.ts:329 |  * Drives Binance kline streams through the 5.9W.2a connection manager.
binanceKlines.ts:331 |  * returns false. Activated by injecting a predicate (BINANCE primary or
binanceKlines.ts:334 | export class BinanceKlineStreamRunner {
binanceKlines.ts:335 |   private manager: BinanceWsManager | null = null;
binanceKlines.ts:336 |   private readonly forming = new Map<string, BinanceFormingCandle>();
binanceKlines.ts:337 |   private readonly closeEvents: BinanceKlineCloseEvent[] = [];
binanceKlines.ts:340 |   private readonly pendingConfirmByPair = new Map<string, BinanceKlinePendingConfirm>();
binanceKlines.ts:342 |   private readonly knownStreams = new Map<string, BinanceKlineInstrument>();
binanceKlines.ts:347 |   private sourceResolver: () => BinanceKlineSource = () => 'BINANCE';
binanceKlines.ts:349 |   constructor(private readonly options: BinanceKlineRunnerOptions = {}) {}
binanceKlines.ts:356 |   setSourceLabelResolver(resolver: () => BinanceKlineSource): void {
binanceKlines.ts:368 |   getFormingCandles(): BinanceFormingCandle[] {
binanceKlines.ts:372 |   getCloseEvents(): BinanceKlineCloseEvent[] {
binanceKlines.ts:376 |   getPendingConfirmations(): BinanceKlinePendingConfirm[] {
binanceKlines.ts:384 |   startInstruments(manager: BinanceWsManager, instruments: BinanceKlineInstrument[]): string[] {
binanceKlines.ts:389 |         'kline streams skipped: inactive (default off; needs BINANCE primary or FALLBACK_ACTIVE)'
binanceKlines.ts:397 |       for (const tf of Object.keys(BINANCE_KLINE_INTERVAL_MAP) as BinanceKlineTimeframe[]) {
binanceKlines.ts:398 |         const stream = buildKlineStreamName(instrument.binanceSymbol, tf);
binanceKlines.ts:399 |         manager.subscribe(BINANCE_KLINE_ROUTE, stream);
binanceKlines.ts:432 |   ingestFrame(frame: unknown): BinanceFormingCandle | null {
binanceKlines.ts:434 |     const parsed = parseBinanceKlineFrame(frame);
binanceKlines.ts:439 |       binanceSymbol: parsed.symbol,
binanceKlines.ts:444 |       source === 'BINANCE_FALLBACK' ? 'DEGRADED' : 'HEALTHY';
binanceKlines.ts:477 |     const forming: BinanceFormingCandle = {
binanceKlines.ts:479 |       binanceSymbol: parsed.symbol,
binanceKlines.ts:504 |   private queueCloseConfirmation(task: BinanceKlineCloseConfirmTask): void {
binanceKlines.ts:530 |         const boundaryMs = computeBinanceCandleCloseTimeMs(task.oldTSec * 1000, task.timeframe);
binanceKlines.ts:531 |         const earliestRunMs = boundaryMs + (this.options.restConfirmMinDelayMs ?? BINANCE_KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS);
binanceKlines.ts:537 |         for (let attempt = 1; attempt <= BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES; attempt += 1) {
binanceKlines.ts:540 |             const restBar = await fetchSingleBinanceRestClosedCandle(
binanceKlines.ts:592 |             if (attempt < BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES) {
binanceKlines.ts:594 |                 setTimeout(r, BINANCE_KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS)
binanceKlines.ts:610 |           attempts: BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES,
binanceKlines.ts:614 |           `KLINE_PENDING_CONFIRM symbol=${task.symbol} interval=${task.interval} timeframe=${task.timeframe} old_t=${task.oldTSec} after ${BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES} tries (pushed values not stored): ${lastError ?? 'unknown error'}`
binanceKlines.ts:623 |     const logger = this.options.logger ?? ((msg: string) => console.log(`[BinanceKlines] ${msg}`));

### binanceWs.ts
binanceWs.ts:2 |  * 5.9W.2a: Binance WebSocket connection manager skeleton (no streams).
binanceWs.ts:4 |  * Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
binanceWs.ts:10 |  *  - 16: base URL wss://fstream.binance.com with routed paths; depth on /public,
binanceWs.ts:13 |  * IDLE BY DEFAULT: this module opens no socket until BinanceWsManager.start() is
binanceWs.ts:21 | export const BINANCE_WS_BASE_URL = 'wss://fstream.binance.com';
binanceWs.ts:22 | export type BinanceStreamCategory = 'public' | 'market';
binanceWs.ts:23 | export const BINANCE_STREAM_ROUTES: Record<BinanceStreamCategory, string> = {
binanceWs.ts:29 | export const BINANCE_STREAM_CAP_PER_CONNECTION = 200;
binanceWs.ts:30 | // TEST VALUE (decision 12): Binance limit is 10 incoming messages per second
binanceWs.ts:32 | export const BINANCE_SUBSCRIBE_PACING_PER_SEC = 5;
binanceWs.ts:35 | export const BINANCE_WS_BACKOFF_BASE_MS = 1_000;
binanceWs.ts:36 | export const BINANCE_WS_BACKOFF_MAX_MS = 30_000;
binanceWs.ts:37 | export const BINANCE_WS_UNAVAILABLE_FAILURE_THRESHOLD = 5;
binanceWs.ts:40 | export const BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS = 24 * 60 * 60 * 1000;
binanceWs.ts:42 | // ---- Ping/pong (Binance server pings every 3 min; pong must arrive within 10 min) ----
binanceWs.ts:43 | export const BINANCE_WS_PING_INTERVAL_MS = 3 * 60 * 1000;
binanceWs.ts:44 | export const BINANCE_WS_PONG_TIMEOUT_MS = 10 * 60 * 1000;
binanceWs.ts:46 | export type BinanceConnectionHealth =
binanceWs.ts:53 | export interface BinanceConnectionStatus {
binanceWs.ts:54 |   category: BinanceStreamCategory;
binanceWs.ts:57 |   health: BinanceConnectionHealth;
binanceWs.ts:68 | export interface BinanceWsManagerStatus {
binanceWs.ts:72 |   connections: BinanceConnectionStatus[];
binanceWs.ts:77 | export type BinanceRawMessageHandler = (frame: unknown) => void;
binanceWs.ts:78 | export interface BinanceStreamFrameHandler {
binanceWs.ts:80 |   handler: BinanceRawMessageHandler;
binanceWs.ts:83 | export function dispatchBinanceStreamFrame(
binanceWs.ts:85 |   handlers: Iterable<BinanceStreamFrameHandler>,
binanceWs.ts:86 |   onError: (error: unknown) => void = (error) => console.error('[BinanceWsManager] frame handler failed:', error),
binanceWs.ts:100 | export interface BinanceConnectionLifecycleEvent {
binanceWs.ts:102 |   category: BinanceStreamCategory;
binanceWs.ts:106 | export type BinanceConnectionLifecycleHandler = (event: BinanceConnectionLifecycleEvent) => void;
binanceWs.ts:108 | let binanceSubscribeIdCounter = 0;
binanceWs.ts:112 |  * Holds up to BINANCE_STREAM_CAP_PER_CONNECTION streams, sends subscribe /
binanceWs.ts:116 | export class BinanceConnection {
binanceWs.ts:117 |   readonly category: BinanceStreamCategory;
binanceWs.ts:121 |   health: BinanceConnectionHealth = 'IDLE';
binanceWs.ts:140 |   private rawMessageHandler: BinanceRawMessageHandler | null = null;
binanceWs.ts:141 |   private lifecycleHandler: BinanceConnectionLifecycleHandler | null = null;
binanceWs.ts:144 |     category: BinanceStreamCategory,
binanceWs.ts:147 |     private readonly plannedReconnectMs: number = BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS
binanceWs.ts:155 |     return this.assignedStreams.size >= BINANCE_STREAM_CAP_PER_CONNECTION;
binanceWs.ts:218 |     // Binance server sends ping frames; respond with pong promptly
binanceWs.ts:260 |     binanceSubscribeIdCounter += 1;
binanceWs.ts:262 |       JSON.stringify({ method, params: [stream], id: binanceSubscribeIdCounter })
binanceWs.ts:271 |       const batch = this.outboundQueue.splice(0, BINANCE_SUBSCRIBE_PACING_PER_SEC);
binanceWs.ts:295 |           this.lastError = `no pong within ${BINANCE_WS_PONG_TIMEOUT_MS}ms`;
binanceWs.ts:301 |         }, BINANCE_WS_PONG_TIMEOUT_MS);
binanceWs.ts:305 |     }, BINANCE_WS_PING_INTERVAL_MS);
binanceWs.ts:336 |       this.consecutiveFailures >= BINANCE_WS_UNAVAILABLE_FAILURE_THRESHOLD
binanceWs.ts:341 |       BINANCE_WS_BACKOFF_BASE_MS * Math.pow(2, this.consecutiveFailures - 1),
binanceWs.ts:342 |       BINANCE_WS_BACKOFF_MAX_MS
binanceWs.ts:383 |   setRawMessageHandler(handler: BinanceRawMessageHandler | null): void {
binanceWs.ts:387 |   setLifecycleHandler(handler: BinanceConnectionLifecycleHandler | null): void {
binanceWs.ts:419 |   getStatus(): BinanceConnectionStatus {
binanceWs.ts:465 |  * Manages routed Binance connections per category. Streams are assigned to the
binanceWs.ts:471 | export class BinanceWsManager {
binanceWs.ts:473 |   private baseUrl = BINANCE_WS_BASE_URL;
binanceWs.ts:474 |   private plannedReconnectMs = BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS;
binanceWs.ts:475 |   private connections: BinanceConnection[] = [];
binanceWs.ts:476 |   private nextIndexByCategory: Record<BinanceStreamCategory, number> = { public: 0, market: 0 };
binanceWs.ts:477 |   private pendingRawMessageHandler: BinanceRawMessageHandler | null = null;
binanceWs.ts:478 |   private pendingLifecycleHandler: BinanceConnectionLifecycleHandler | null = null;
binanceWs.ts:479 |   private readonly streamFrameHandlers = new Map<symbol, BinanceStreamFrameHandler>();
binanceWs.ts:480 |   private readonly dispatchRawMessage: BinanceRawMessageHandler = (frame) => {
binanceWs.ts:485 |         console.error('[BinanceWsManager] default frame handler failed:', error);
binanceWs.ts:488 |     dispatchBinanceStreamFrame(frame, this.streamFrameHandlers.values());
binanceWs.ts:510 |   setRawMessageHandler(handler: BinanceRawMessageHandler | null): void {
binanceWs.ts:517 |   registerStreamFrameHandler(streams: readonly string[], handler: BinanceRawMessageHandler): () => void {
binanceWs.ts:518 |     const token = Symbol('binance-stream-frame-handler');
binanceWs.ts:524 |   setConnectionLifecycleHandler(handler: BinanceConnectionLifecycleHandler | null): void {
binanceWs.ts:529 |   reconnect(category: BinanceStreamCategory, stream: string): void {
binanceWs.ts:538 |   subscribe(category: BinanceStreamCategory, stream: string): void {
binanceWs.ts:540 |       console.warn('[BinanceWsManager] subscribe ignored: manager is not started');
binanceWs.ts:546 |   unsubscribe(category: BinanceStreamCategory, stream: string): void {
binanceWs.ts:555 |   getStatus(): BinanceWsManagerStatus {
binanceWs.ts:565 |   getConnectionStatuses(): BinanceConnectionStatus[] {
binanceWs.ts:572 |       console.warn('[BinanceWsManager] setBaseUrlForTest ignored: connections already exist');
binanceWs.ts:581 |       console.warn('[BinanceWsManager] setPlannedReconnectIntervalForTest ignored: below 1000ms');
binanceWs.ts:594 |   private pickOrCreateConnection(category: BinanceStreamCategory): BinanceConnection {
binanceWs.ts:600 |     const connection = new BinanceConnection(
binanceWs.ts:603 |       `${this.baseUrl}${BINANCE_STREAM_ROUTES[category]}`,
binanceWs.ts:615 | export const binanceWsManager = new BinanceWsManager();
binanceWs.ts:618 | export function getBinanceWsManagerStatus(): BinanceWsManagerStatus {
binanceWs.ts:619 |   return binanceWsManager.getStatus();
binanceWs.ts:623 | // 5.9W.2c: Binance price stream on the /market route (USD-M <symbol>@ticker).
binanceWs.ts:625 | // Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
binanceWs.ts:626 | //  - 10: streams only for instruments with a binance_symbol and fallback
binanceWs.ts:627 | //        eligibility; instruments without them are UNAVAILABLE while BINANCE
binanceWs.ts:630 | //        the MEXC-identical reconnect policy all live in BinanceWsManager
binanceWs.ts:633 | //  - 17: live price source is BINANCE under manual primary, BINANCE_FALLBACK
binanceWs.ts:636 | // Source: official Binance USD-M Futures WebSocket docs, "Individual Symbol
binanceWs.ts:647 | // injected (BINANCE primary or FALLBACK_ACTIVE). Wiring the predicate to the
binanceWs.ts:652 | export const BINANCE_PRICE_ROUTE: BinanceStreamCategory = 'market';
binanceWs.ts:655 | export function buildPriceStreamName(binanceSymbol: string): string {
binanceWs.ts:656 |   return `${binanceSymbol.toLowerCase()}@ticker`;
binanceWs.ts:660 | // filterEligibleBinanceKlineInstruments, binanceKlines.ts:91-105) ----
binanceWs.ts:661 | export interface BinancePriceEligibleRow {
binanceWs.ts:663 |   binanceSymbol: string | null;
binanceWs.ts:664 |   isBinanceFallbackEligible: boolean;
binanceWs.ts:667 | export interface BinancePriceInstrument {
binanceWs.ts:669 |   binanceSymbol: string;
binanceWs.ts:672 | export function filterEligibleBinancePriceInstruments(
binanceWs.ts:673 |   rows: BinancePriceEligibleRow[]
binanceWs.ts:674 | ): BinancePriceInstrument[] {
binanceWs.ts:678 |         typeof row.binanceSymbol === 'string' &&
binanceWs.ts:679 |         row.binanceSymbol.trim().length > 0 &&
binanceWs.ts:680 |         row.isBinanceFallbackEligible
binanceWs.ts:684 |       binanceSymbol: (row.binanceSymbol as string).trim().toUpperCase(),
binanceWs.ts:689 | export type BinancePriceSource = 'BINANCE' | 'BINANCE_FALLBACK';
binanceWs.ts:691 | export interface BinancePriceTicker {
binanceWs.ts:693 |   binanceSymbol: string;
binanceWs.ts:698 |   source: BinancePriceSource;
binanceWs.ts:705 | export interface ParsedBinancePriceFrame {
binanceWs.ts:717 | export function parseBinancePriceFrame(frame: unknown): ParsedBinancePriceFrame | null {
binanceWs.ts:750 | export type BinancePriceLogger = (message: string) => void;
binanceWs.ts:752 | export interface BinancePriceRunnerOptions {
binanceWs.ts:753 |   logger?: BinancePriceLogger;
binanceWs.ts:755 |   onTicker?: (ticker: BinancePriceTicker) => void;
binanceWs.ts:763 | export class BinancePriceStreamRunner {
binanceWs.ts:764 |   private manager: BinanceWsManager | null = null;
binanceWs.ts:765 |   private readonly tickers = new Map<string, BinancePriceTicker>();
binanceWs.ts:767 |   private readonly knownStreams = new Map<string, BinancePriceInstrument>();
binanceWs.ts:772 |   private sourceResolver: () => BinancePriceSource = () => 'BINANCE';
binanceWs.ts:774 |   constructor(private readonly options: BinancePriceRunnerOptions = {}) {}
binanceWs.ts:781 |   setSourceLabelResolver(resolver: () => BinancePriceSource): void {
binanceWs.ts:793 |   getTickers(): BinancePriceTicker[] {
binanceWs.ts:801 |   startInstruments(manager: BinanceWsManager, instruments: BinancePriceInstrument[]): string[] {
binanceWs.ts:806 |         'price streams skipped: inactive (default off; needs BINANCE primary or FALLBACK_ACTIVE)'
binanceWs.ts:814 |       const stream = buildPriceStreamName(instrument.binanceSymbol);
binanceWs.ts:815 |       manager.subscribe(BINANCE_PRICE_ROUTE, stream);
binanceWs.ts:847 |   ingestFrame(frame: unknown): BinancePriceTicker | null {
binanceWs.ts:849 |     const parsed = parseBinancePriceFrame(frame);
binanceWs.ts:854 |       binanceSymbol: parsed.symbol,
binanceWs.ts:858 |       source === 'BINANCE_FALLBACK' ? 'DEGRADED' : 'HEALTHY';
binanceWs.ts:861 |     const ticker: BinancePriceTicker = {
binanceWs.ts:863 |       binanceSymbol: parsed.symbol,
binanceWs.ts:882 |     const logger = this.options.logger ?? ((msg: string) => console.log(`[BinancePrice] ${msg}`));
binanceWs.ts:892 | export const BINANCE_DEPTH_ROUTE: BinanceStreamCategory = 'public';
binanceWs.ts:893 | export const BINANCE_DEPTH_LEVELS = 10;
binanceWs.ts:894 | export const BINANCE_DEPTH_UPDATE_INTERVAL_MS = 500;
binanceWs.ts:895 | export const BINANCE_DEPTH_STALE_MULTIPLIER = 5;
binanceWs.ts:896 | export const BINANCE_DEPTH_RESYNC_TRY_LIMIT = 3;
binanceWs.ts:897 | export const BINANCE_DEPTH_SNAPSHOT_LIMIT = 10;
binanceWs.ts:898 | export const BINANCE_DEPTH_STALE_TIMEOUT_MS =
binanceWs.ts:899 |   BINANCE_DEPTH_UPDATE_INTERVAL_MS * BINANCE_DEPTH_STALE_MULTIPLIER;
binanceWs.ts:901 | export function buildDepthStreamName(binanceSymbol: string): string {
binanceWs.ts:902 |   return `${binanceSymbol.toLowerCase()}@depth${BINANCE_DEPTH_LEVELS}@${BINANCE_DEPTH_UPDATE_INTERVAL_MS}ms`;
binanceWs.ts:905 | type BinanceDepthLevel = [price: string, quantity: string];
binanceWs.ts:906 | export interface BinanceDepthBook {
binanceWs.ts:911 |   bids: BinanceDepthLevel[];
binanceWs.ts:912 |   asks: BinanceDepthLevel[];
binanceWs.ts:913 |   source: BinancePriceSource;
binanceWs.ts:917 | export interface ParsedBinanceDepthFrame {
binanceWs.ts:925 |   bids: BinanceDepthLevel[];
binanceWs.ts:926 |   asks: BinanceDepthLevel[];
binanceWs.ts:929 | export interface ParsedBinanceDepthSnapshot {
binanceWs.ts:933 |   bids: BinanceDepthLevel[];
binanceWs.ts:934 |   asks: BinanceDepthLevel[];
binanceWs.ts:936 | const parseDepthLevels = (value: unknown): BinanceDepthLevel[] | null => {
binanceWs.ts:938 |   const levels: BinanceDepthLevel[] = [];
binanceWs.ts:950 | /** Parse a Binance combined /public depth frame. Invalid frames are harmless. */
binanceWs.ts:951 | export function parseBinanceDepthFrame(frame: unknown): ParsedBinanceDepthFrame | null {
binanceWs.ts:979 | export function parseBinanceDepthSnapshot(value: unknown): ParsedBinanceDepthSnapshot | null {
binanceWs.ts:994 | export interface BinanceDepthInstrument {
binanceWs.ts:996 |   binanceSymbol: string;
binanceWs.ts:998 | export interface BinanceDepthRunnerOptions {
binanceWs.ts:999 |   logger?: BinancePriceLogger;
binanceWs.ts:1005 | interface BinanceDepthSymbolState {
binanceWs.ts:1006 |   instrument: BinanceDepthInstrument;
binanceWs.ts:1008 |   book: BinanceDepthBook | null;
binanceWs.ts:1018 | export class BinanceDepthStreamRunner {
binanceWs.ts:1019 |   private manager: BinanceWsManager | null = null;
binanceWs.ts:1020 |   private readonly symbols = new Map<string, BinanceDepthSymbolState>();
binanceWs.ts:1024 |   private sourceResolver: () => BinancePriceSource = () => 'BINANCE';
binanceWs.ts:1026 |   constructor(private readonly options: BinanceDepthRunnerOptions = {}) {}
binanceWs.ts:1028 |   setSourceLabelResolver(resolver: () => BinancePriceSource): void { this.sourceResolver = resolver; }
binanceWs.ts:1031 |   getBooks(): BinanceDepthBook[] {
binanceWs.ts:1034 |   getBook(symbol: string): BinanceDepthBook | null {
binanceWs.ts:1038 |   startInstruments(manager: BinanceWsManager, instruments: BinanceDepthInstrument[]): string[] {
binanceWs.ts:1045 |       if (event.event !== 'open' || event.category !== BINANCE_DEPTH_ROUTE) return;
binanceWs.ts:1055 |       const symbol = instrument.binanceSymbol.trim().toUpperCase();
binanceWs.ts:1057 |       const state: BinanceDepthSymbolState = {
binanceWs.ts:1058 |         instrument: { ...instrument, binanceSymbol: symbol }, stream,
binanceWs.ts:1064 |       manager.subscribe(BINANCE_DEPTH_ROUTE, stream);
binanceWs.ts:1085 |       for (const stream of this.subscribedStreams) this.manager.unsubscribe(BINANCE_DEPTH_ROUTE, stream);
binanceWs.ts:1091 |   ingestFrame(frame: unknown): BinanceDepthBook | null {
binanceWs.ts:1093 |     const parsed = parseBinanceDepthFrame(frame);
binanceWs.ts:1105 |   private applyParsedFrame(state: BinanceDepthSymbolState, frame: ParsedBinanceDepthFrame): void {
binanceWs.ts:1117 |     const quality = source === 'BINANCE' ? 'HEALTHY' : 'DEGRADED';
binanceWs.ts:1122 |       bids: frame.bids.map((level) => [...level] as BinanceDepthLevel),
binanceWs.ts:1123 |       asks: frame.asks.map((level) => [...level] as BinanceDepthLevel),
binanceWs.ts:1130 |   private async takeSnapshot(state: BinanceDepthSymbolState, resync: boolean): Promise<void> {
binanceWs.ts:1137 |     const base = (this.options.restBaseUrl ?? 'https://fapi.binance.com').replace(/\/$/, '');
binanceWs.ts:1138 |     const url = `${base}/fapi/v1/depth?symbol=${state.instrument.binanceSymbol}&limit=${BINANCE_DEPTH_SNAPSHOT_LIMIT}`;
binanceWs.ts:1142 |       const snapshot = parseBinanceDepthSnapshot(await response.json());
binanceWs.ts:1146 |         symbol: state.instrument.binanceSymbol, lastUpdateId: snapshot.lastUpdateId,
binanceWs.ts:1148 |         bids: snapshot.bids.map((level) => [...level] as BinanceDepthLevel),
binanceWs.ts:1149 |         asks: snapshot.asks.map((level) => [...level] as BinanceDepthLevel),
binanceWs.ts:1150 |         source, quality: source === 'BINANCE' ? 'HEALTHY' : 'DEGRADED', updatedAtMs: Date.now(),
binanceWs.ts:1156 |       this.log(`depth snapshot ${state.instrument.binanceSymbol} lastUpdateId=${snapshot.lastUpdateId} resync=${resync}`);
binanceWs.ts:1160 |         const parsed = parseBinanceDepthFrame(pending);
binanceWs.ts:1165 |       this.log(`depth snapshot failed ${state.instrument.binanceSymbol} try=${state.resyncTries} error=${error instanceof Error ? error.message : String(error)}`);
binanceWs.ts:1166 |       state.book = this.withQuality(state, state.resyncTries >= BINANCE_DEPTH_RESYNC_TRY_LIMIT ? 'UNAVAILABLE' : 'DEGRADED');
binanceWs.ts:1167 |       if (state.resyncTries >= BINANCE_DEPTH_RESYNC_TRY_LIMIT) {
binanceWs.ts:1169 |         if (resync) this.manager?.reconnect(BINANCE_DEPTH_ROUTE, state.stream);
binanceWs.ts:1182 |   private armStaleTimer(state: BinanceDepthSymbolState): void {
binanceWs.ts:1187 |       this.log(`depth stale ${state.instrument.binanceSymbol} timeout=${BINANCE_DEPTH_STALE_TIMEOUT_MS}ms; reconnect`);
binanceWs.ts:1188 |       this.manager?.reconnect(BINANCE_DEPTH_ROUTE, state.stream);
binanceWs.ts:1189 |     }, BINANCE_DEPTH_STALE_TIMEOUT_MS);
binanceWs.ts:1191 |   private clearStaleTimer(state: BinanceDepthSymbolState): void {
binanceWs.ts:1195 |   private withQuality(state: BinanceDepthSymbolState, quality: BinanceDepthBook['quality']): BinanceDepthBook | null {
binanceWs.ts:1200 |     (this.options.logger ?? ((msg) => console.log(`[BinanceDepth] ${msg}`)))(message);

### binance_activation_mock_test_59w2f1.ts
binance_activation_mock_test_59w2f1.ts:2 | import { BinanceActivationController, BinanceActiveSource, isBinanceActivationEnabled } from './binanceActivation';
binance_activation_mock_test_59w2f1.ts:4 |   BinanceHealthComponent,
binance_activation_mock_test_59w2f1.ts:5 |   BinanceHealthPersistence,
binance_activation_mock_test_59w2f1.ts:6 |   BinanceHealthRow,
binance_activation_mock_test_59w2f1.ts:7 |   BinanceHealthRowSeed,
binance_activation_mock_test_59w2f1.ts:8 |   BinanceHealthRowUpdate,
binance_activation_mock_test_59w2f1.ts:9 |   BinanceProviderHealthWriter,
binance_activation_mock_test_59w2f1.ts:10 | } from './binanceHealth';
binance_activation_mock_test_59w2f1.ts:11 | import { dispatchBinanceStreamFrame, BinanceStreamFrameHandler } from './binanceWs';
binance_activation_mock_test_59w2f1.ts:13 | class MockHealthPersistence implements BinanceHealthPersistence {
binance_activation_mock_test_59w2f1.ts:14 |   readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
binance_activation_mock_test_59w2f1.ts:17 |   async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
binance_activation_mock_test_59w2f1.ts:21 |   async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
binance_activation_mock_test_59w2f1.ts:23 |     const row: BinanceHealthRow = {
binance_activation_mock_test_59w2f1.ts:32 |   async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
binance_activation_mock_test_59w2f1.ts:44 |   ): Promise<BinanceHealthRow> {
binance_activation_mock_test_59w2f1.ts:56 |   resolveSource: () => BinanceActiveSource = () => 'BINANCE';
binance_activation_mock_test_59w2f1.ts:57 |   setSourceLabelResolver(resolver: () => BinanceActiveSource): void { this.resolveSource = resolver; }
binance_activation_mock_test_59w2f1.ts:64 |   const offWriter = new BinanceProviderHealthWriter(offPersistence);
binance_activation_mock_test_59w2f1.ts:66 |   const offController = new BinanceActivationController(
binance_activation_mock_test_59w2f1.ts:67 |     isBinanceActivationEnabled(undefined), [offRunner], offWriter,
binance_activation_mock_test_59w2f1.ts:69 |   await offController.transition('BINANCE');
binance_activation_mock_test_59w2f1.ts:76 |   const writer = new BinanceProviderHealthWriter(persistence);
binance_activation_mock_test_59w2f1.ts:78 |   const controller = new BinanceActivationController(true, runners, writer);
binance_activation_mock_test_59w2f1.ts:79 |   await controller.transition('BINANCE');
binance_activation_mock_test_59w2f1.ts:82 |   assert(runners.every((runner) => runner.resolveSource() === 'BINANCE'));
binance_activation_mock_test_59w2f1.ts:84 |   console.log('[2 manual-primary] starts=3 label=BINANCE flags=true,false rows=10');
binance_activation_mock_test_59w2f1.ts:87 |   await controller.transition('BINANCE');
binance_activation_mock_test_59w2f1.ts:89 |   await controller.transition('BINANCE_FALLBACK');
binance_activation_mock_test_59w2f1.ts:90 |   assert(runners.every((runner) => runner.resolveSource() === 'BINANCE_FALLBACK'));
binance_activation_mock_test_59w2f1.ts:92 |   console.log('[3 automatic-fallback] starts=3 label=BINANCE_FALLBACK flags=false,true');
binance_activation_mock_test_59w2f1.ts:95 |   await controller.transition('BINANCE_FALLBACK');
binance_activation_mock_test_59w2f1.ts:105 |   const handlers: BinanceStreamFrameHandler[] = [
binance_activation_mock_test_59w2f1.ts:109 |   dispatchBinanceStreamFrame({ stream: 'btcusdt@ticker', data: {} }, handlers, (error) => errors.push(error));
binance_activation_mock_test_59w2f1.ts:110 |   dispatchBinanceStreamFrame({ stream: 'ethusdt@ticker', data: {} }, handlers, (error) => errors.push(error));

### binance_backfill_rules_mock_test_59w2f3b.ts
binance_backfill_rules_mock_test_59w2f3b.ts:6 |     name: 'worker skipped under BINANCE primary',
binance_backfill_rules_mock_test_59w2f3b.ts:7 |     actual: selectBackfillSource('BINANCE', 'BINANCE'),
binance_backfill_rules_mock_test_59w2f3b.ts:11 |     name: 'worker skipped under BINANCE_FALLBACK',
binance_backfill_rules_mock_test_59w2f3b.ts:12 |     actual: selectBackfillSource('MEXC', 'BINANCE_FALLBACK'),
binance_backfill_rules_mock_test_59w2f3b.ts:21 |     name: 'catch-up skipped under BINANCE primary',
binance_backfill_rules_mock_test_59w2f3b.ts:22 |     actual: selectBackfillSource('BINANCE', 'BINANCE'),
binance_backfill_rules_mock_test_59w2f3b.ts:26 |     name: 'catch-up skipped under BINANCE_FALLBACK',
binance_backfill_rules_mock_test_59w2f3b.ts:27 |     actual: selectBackfillSource('MEXC', 'BINANCE_FALLBACK'),
binance_backfill_rules_mock_test_59w2f3b.ts:31 |     name: 'backfill source never emits BINANCE_FALLBACK',
binance_backfill_rules_mock_test_59w2f3b.ts:36 |     name: 'all BINANCE bases produce BINANCE',
binance_backfill_rules_mock_test_59w2f3b.ts:37 |     actual: resolveDerivedCandleSource(['BINANCE', 'BINANCE']),
binance_backfill_rules_mock_test_59w2f3b.ts:38 |     expected: 'BINANCE',
binance_backfill_rules_mock_test_59w2f3b.ts:46 |     name: 'mixed MEXC and BINANCE bases produce no row',
binance_backfill_rules_mock_test_59w2f3b.ts:47 |     actual: resolveDerivedCandleSource(['MEXC', 'BINANCE']),
binance_backfill_rules_mock_test_59w2f3b.ts:51 |     name: 'BINANCE_FALLBACK base keeps fallback label',
binance_backfill_rules_mock_test_59w2f3b.ts:52 |     actual: resolveDerivedCandleSource(['MEXC', 'BINANCE_FALLBACK']),
binance_backfill_rules_mock_test_59w2f3b.ts:53 |     expected: 'BINANCE_FALLBACK',

### binance_depth_mock_test_59w2d.ts
binance_depth_mock_test_59w2d.ts:1 | /** 5.9W.2d — local mock WebSocket + local mock REST only; no Binance calls. */
binance_depth_mock_test_59w2d.ts:7 |   BINANCE_DEPTH_RESYNC_TRY_LIMIT,
binance_depth_mock_test_59w2d.ts:8 |   BinanceDepthStreamRunner,
binance_depth_mock_test_59w2d.ts:9 |   BinanceWsManager,
binance_depth_mock_test_59w2d.ts:11 |   parseBinanceDepthFrame,
binance_depth_mock_test_59w2d.ts:12 | } from './binanceWs';
binance_depth_mock_test_59w2d.ts:138 | let managerForCleanup: BinanceWsManager | null = null;
binance_depth_mock_test_59w2d.ts:139 | let runnerForCleanup: BinanceDepthStreamRunner | null = null;
binance_depth_mock_test_59w2d.ts:171 |   const manager = new BinanceWsManager();
binance_depth_mock_test_59w2d.ts:174 |   const runner = new BinanceDepthStreamRunner({
binance_depth_mock_test_59w2d.ts:179 |       const parsed = parseBinanceDepthFrame(frame);
binance_depth_mock_test_59w2d.ts:189 |   const instruments = ['BTCUSDT', 'STALEUSDT', 'FAILUSDT'].map((binanceSymbol) => ({ instrumentId: binanceSymbol, binanceSymbol }));
binance_depth_mock_test_59w2d.ts:203 |   const parsed = parseBinanceDepthFrame(baseline);
binance_depth_mock_test_59w2d.ts:257 |   if (failures !== BINANCE_DEPTH_RESYNC_TRY_LIMIT) fail(`failed resync attempts=${failures}`);

### binance_forming_label_mock_test_59w2f3c.ts
binance_forming_label_mock_test_59w2f3c.ts:6 |     name: 'all BINANCE bases retain BINANCE label',
binance_forming_label_mock_test_59w2f3c.ts:7 |     actual: resolveDerivedFormingCandleSource(['BINANCE', 'BINANCE']),
binance_forming_label_mock_test_59w2f3c.ts:8 |     expected: 'BINANCE',
binance_forming_label_mock_test_59w2f3c.ts:16 |     name: 'any BINANCE_FALLBACK base retains fallback label',
binance_forming_label_mock_test_59w2f3c.ts:17 |     actual: resolveDerivedFormingCandleSource(['MEXC', 'BINANCE_FALLBACK']),
binance_forming_label_mock_test_59w2f3c.ts:18 |     expected: 'BINANCE_FALLBACK',
binance_forming_label_mock_test_59w2f3c.ts:21 |     name: 'MEXC and BINANCE bases produce MIXED display label',
binance_forming_label_mock_test_59w2f3c.ts:22 |     actual: resolveDerivedFormingCandleSource(['MEXC', 'BINANCE']),

### binance_gap_repair_mock_test_59w2f3.ts
binance_gap_repair_mock_test_59w2f3.ts:7 |     eligible: isGapRepairCandidateEligible('MEXC', 'BINANCE_FALLBACK', 'BTCUSDT', 'BINANCE', 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:12 |     name: 'both borders BINANCE = repair source BINANCE',
binance_gap_repair_mock_test_59w2f3.ts:13 |     eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', 'BINANCE', 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:15 |     source: selectGapRepairSource('BINANCE', 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:19 |     eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', 'MEXC', 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:25 |     eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', null, 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:30 |     name: 'null binance_symbol = skipped',
binance_gap_repair_mock_test_59w2f3.ts:31 |     eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', null, 'BINANCE', 'BINANCE'),
binance_gap_repair_mock_test_59w2f3.ts:37 |     eligible: isGapRepairCandidateEligible('MEXC', null, 'BTC_USDT', 'BINANCE', null),
binance_gap_repair_mock_test_59w2f3.ts:45 |   if (testCase.name.startsWith('both borders')) assert.equal(testCase.source, 'BINANCE');

### binance_health_mock_test_59w2e.ts
binance_health_mock_test_59w2e.ts:3 |   BinanceHealthComponent,
binance_health_mock_test_59w2e.ts:4 |   BinanceHealthPersistence,
binance_health_mock_test_59w2e.ts:5 |   BinanceHealthRow,
binance_health_mock_test_59w2e.ts:6 |   BinanceHealthRowSeed,
binance_health_mock_test_59w2e.ts:7 |   BinanceHealthRowUpdate,
binance_health_mock_test_59w2e.ts:8 |   BinanceProviderHealthWriter,
binance_health_mock_test_59w2e.ts:9 | } from './binanceHealth';
binance_health_mock_test_59w2e.ts:11 | class MockHealthPersistence implements BinanceHealthPersistence {
binance_health_mock_test_59w2e.ts:12 |   readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
binance_health_mock_test_59w2e.ts:17 |   async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
binance_health_mock_test_59w2e.ts:21 |   async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
binance_health_mock_test_59w2e.ts:23 |     const row: BinanceHealthRow = {
binance_health_mock_test_59w2e.ts:35 |   async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
binance_health_mock_test_59w2e.ts:47 |   ): Promise<BinanceHealthRow> {
binance_health_mock_test_59w2e.ts:58 |   const writer = new BinanceProviderHealthWriter(persistence);

### binance_kline_live_test_59w2b.ts
binance_kline_live_test_59w2b.ts:2 |  * 5.9W.2b live read-only Binance kline test (PUBLIC streams, no API key).
binance_kline_live_test_59w2b.ts:3 |  * - Verifies default-off, then activates the runner (simulates BINANCE primary).
binance_kline_live_test_59w2b.ts:6 |  * - Maps frames to the forming-candle structure with source labels (BINANCE,
binance_kline_live_test_59w2b.ts:7 |  *   then BINANCE_FALLBACK for decision 17).
binance_kline_live_test_59w2b.ts:10 |  * Run with the dev server up: npx tsx binance_kline_live_test_59w2b.ts
binance_kline_live_test_59w2b.ts:15 |   BinanceWsManager,
binance_kline_live_test_59w2b.ts:16 |   getBinanceWsManagerStatus,
binance_kline_live_test_59w2b.ts:17 | } from './binanceWs';
binance_kline_live_test_59w2b.ts:19 |   BinanceKlineStreamRunner,
binance_kline_live_test_59w2b.ts:20 |   BinanceKlineEligibleRow,
binance_kline_live_test_59w2b.ts:21 |   BinanceKlineTimeframe,
binance_kline_live_test_59w2b.ts:23 |   filterEligibleBinanceKlineInstruments,
binance_kline_live_test_59w2b.ts:24 | } from './binanceKlines';
binance_kline_live_test_59w2b.ts:49 |   log('=== 5.9W.2b live read-only Binance kline test start (public streams, no API key) ===');
binance_kline_live_test_59w2b.ts:52 |   const eligRes = await pool.query<BinanceKlineEligibleRow & { display_symbol: string }>(
binance_kline_live_test_59w2b.ts:54 |             binance_symbol AS "binanceSymbol",
binance_kline_live_test_59w2b.ts:55 |             is_binance_fallback_eligible AS "isBinanceFallbackEligible",
binance_kline_live_test_59w2b.ts:63 |   const instruments = filterEligibleBinanceKlineInstruments(eligRes.rows);
binance_kline_live_test_59w2b.ts:70 |   const manager = new BinanceWsManager();
binance_kline_live_test_59w2b.ts:71 |   const rawByInterval = new Map<BinanceKlineTimeframe, unknown>();
binance_kline_live_test_59w2b.ts:74 |   const runner = new BinanceKlineStreamRunner({
binance_kline_live_test_59w2b.ts:87 |       const tf = ({ '4h': '4H', '1d': 'D', '1w': 'W', '1M': 'M' } as Record<string, BinanceKlineTimeframe>)[interval];
binance_kline_live_test_59w2b.ts:91 |         for (const tfKey of ['4H', 'D', 'W', 'M'] as BinanceKlineTimeframe[]) {
binance_kline_live_test_59w2b.ts:103 |   const idleStatus = getBinanceWsManagerStatus;
binance_kline_live_test_59w2b.ts:107 |   // 3. Activate (simulates BINANCE primary; decision 17 label BINANCE)
binance_kline_live_test_59w2b.ts:109 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_kline_live_test_59w2b.ts:113 |   if (manager.getStatus().connections.length < 1) fail('no Binance /market connection created');
binance_kline_live_test_59w2b.ts:132 |       const key = `${candle.binanceSymbol}|${candle.timeframe}`;
binance_kline_live_test_59w2b.ts:147 |   // 6. Decision 17: automatic-failover label BINANCE_FALLBACK + DEGRADED
binance_kline_live_test_59w2b.ts:148 |   runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
binance_kline_live_test_59w2b.ts:149 |   log('[decision 17] source resolver switched to BINANCE_FALLBACK (simulates automatic failover)');
binance_kline_live_test_59w2b.ts:155 |       .map((c) => `${c.binanceSymbol}|${c.timeframe} source=${c.source} quality=${c.quality}`)
binance_kline_live_test_59w2b.ts:158 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_kline_live_test_59w2b.ts:163 |     'https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1d&limit=2',
binance_kline_live_test_59w2b.ts:226 |     `[mock close forming] BTCUSDT|D tSec=${runner.getFormingCandles().find((c) => c.binanceSymbol === 'BTCUSDT' && c.timeframe === 'D')?.tSec} (must equal mock new open t=${Number(openRow[0]) / 1000})`

### binance_kline_mock_test_59w2b.ts
binance_kline_mock_test_59w2b.ts:3 |  * (doc-based mock; never contacts the real Binance: the kline REST fetch is
binance_kline_mock_test_59w2b.ts:6 |  * Run with the dev server up: npx tsx binance_kline_mock_test_59w2b.ts
binance_kline_mock_test_59w2b.ts:14 |  *    BinanceKlineStreamRunner.ingestFrame -> parseBinanceKlineFrame) and the
binance_kline_mock_test_59w2b.ts:17 |  *  - Source labels (decision 17): BINANCE under manual primary,
binance_kline_mock_test_59w2b.ts:18 |  *    BINANCE_FALLBACK on automatic failover; default OFF subscribes nothing.
binance_kline_mock_test_59w2b.ts:30 |   BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES,
binance_kline_mock_test_59w2b.ts:31 |   BINANCE_KLINE_INTERVAL_MAP,
binance_kline_mock_test_59w2b.ts:32 |   BinanceKlineEligibleRow,
binance_kline_mock_test_59w2b.ts:33 |   BinanceKlineStreamRunner,
binance_kline_mock_test_59w2b.ts:34 |   BinanceKlineTimeframe,
binance_kline_mock_test_59w2b.ts:35 |   computeBinanceCandleCloseTimeMs,
binance_kline_mock_test_59w2b.ts:36 |   filterEligibleBinanceKlineInstruments,
binance_kline_mock_test_59w2b.ts:37 |   mapBinanceIntervalToTimeframe,
binance_kline_mock_test_59w2b.ts:38 |   parseBinanceKlineFrame,
binance_kline_mock_test_59w2b.ts:39 | } from './binanceKlines';
binance_kline_mock_test_59w2b.ts:40 | import { BinanceWsManager } from './binanceWs';
binance_kline_mock_test_59w2b.ts:46 | const FRAME_INTERVAL_MS = 250; // Binance-like mock update speed
binance_kline_mock_test_59w2b.ts:48 | const TIMEFRAMES: BinanceKlineTimeframe[] = ['4H', 'D', 'W', 'M'];
binance_kline_mock_test_59w2b.ts:88 | function finalCandle(symbol: string, tf: BinanceKlineTimeframe, openMs: number): MockCandle {
binance_kline_mock_test_59w2b.ts:111 | const INTERVAL_MS: Record<Exclude<BinanceKlineTimeframe, 'M'>, number> = {
binance_kline_mock_test_59w2b.ts:117 | function intervalMsFor(tf: BinanceKlineTimeframe, openMs: number): number {
binance_kline_mock_test_59w2b.ts:125 | function nextOpenMs(openMs: number, tf: BinanceKlineTimeframe): number {
binance_kline_mock_test_59w2b.ts:129 | function floorToInterval(nowMs: number, tf: BinanceKlineTimeframe): number {
binance_kline_mock_test_59w2b.ts:140 | function pastOpenMs(tf: BinanceKlineTimeframe): number {
binance_kline_mock_test_59w2b.ts:149 |   tf: BinanceKlineTimeframe,
binance_kline_mock_test_59w2b.ts:154 |   const closeMs = computeBinanceCandleCloseTimeMs(openMs, tf);
binance_kline_mock_test_59w2b.ts:157 |     stream: `${symbol.toLowerCase()}@kline_${BINANCE_KLINE_INTERVAL_MAP[tf]}`,
binance_kline_mock_test_59w2b.ts:166 |         i: BINANCE_KLINE_INTERVAL_MAP[tf],
binance_kline_mock_test_59w2b.ts:218 | // ---- Local mock REST (Binance /fapi/v1/klines array shape) ----
binance_kline_mock_test_59w2b.ts:222 | function buildRestRow(symbol: string, tf: BinanceKlineTimeframe | null, openMs: number, perturb: boolean): unknown[] {
binance_kline_mock_test_59w2b.ts:225 |   const closeMs = computeBinanceCandleCloseTimeMs(openMs, tf);
binance_kline_mock_test_59w2b.ts:263 |   const row = buildRestRow(symbol, mapBinanceIntervalToTimeframe(interval), startMs, perturb);
binance_kline_mock_test_59w2b.ts:269 |   log(`[mock rest] listening on ${REST_URL}/fapi/v1/klines (Binance REST shape, no real Binance)`);
binance_kline_mock_test_59w2b.ts:272 | // ---- Never contact the real Binance REST: redirect to the local mock REST ----
binance_kline_mock_test_59w2b.ts:289 |   if (parsed.hostname !== 'fapi.binance.com') {
binance_kline_mock_test_59w2b.ts:303 |   tf: BinanceKlineTimeframe;
binance_kline_mock_test_59w2b.ts:309 | function parseStreamName(stream: string): { symbol: string; tf: BinanceKlineTimeframe } | null {
binance_kline_mock_test_59w2b.ts:312 |   const tf = mapBinanceIntervalToTimeframe(m[2]);
binance_kline_mock_test_59w2b.ts:359 |       ws.send(JSON.stringify({ result: null, id: msg.id ?? 0 })); // Binance-like ack
binance_kline_mock_test_59w2b.ts:367 |       if (!parsed || streamScripts.has(stream)) return; // Binance replaces; keep one loop
binance_kline_mock_test_59w2b.ts:416 |   log('=== 5.9W.2b simulated test start: local mock ws + local mock REST (doc-based mock, no real Binance) ===');
binance_kline_mock_test_59w2b.ts:421 |   const eligRes = await pool.query<BinanceKlineEligibleRow & { display_symbol: string }>(
binance_kline_mock_test_59w2b.ts:423 |             binance_symbol AS "binanceSymbol",
binance_kline_mock_test_59w2b.ts:424 |             is_binance_fallback_eligible AS "isBinanceFallbackEligible",
binance_kline_mock_test_59w2b.ts:431 |   const instruments = filterEligibleBinanceKlineInstruments(eligRes.rows);
binance_kline_mock_test_59w2b.ts:432 |   log(`[setup] eligible instruments: ${instruments.map((i) => i.binanceSymbol).join(', ')}`);
binance_kline_mock_test_59w2b.ts:438 |   // uses past boundaries (documented test hook, binanceKlines.ts:312).
binance_kline_mock_test_59w2b.ts:440 |   const rawByTf = new Map<BinanceKlineTimeframe, unknown>();
binance_kline_mock_test_59w2b.ts:443 |   const manager = new BinanceWsManager();
binance_kline_mock_test_59w2b.ts:445 |   const runner = new BinanceKlineStreamRunner({
binance_kline_mock_test_59w2b.ts:462 |       const tf = mapBinanceIntervalToTimeframe(m[1]);
binance_kline_mock_test_59w2b.ts:478 |   // 2. Activate (simulates BINANCE primary; decision 17 label BINANCE)
binance_kline_mock_test_59w2b.ts:480 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_kline_mock_test_59w2b.ts:509 |     const intervalMs = computeBinanceCandleCloseTimeMs(t, tf) - t;
binance_kline_mock_test_59w2b.ts:511 |     const parsed = parseBinanceKlineFrame(frame);
binance_kline_mock_test_59w2b.ts:512 |     if (!parsed) fail(`${tf}: parseBinanceKlineFrame returned null`);
binance_kline_mock_test_59w2b.ts:514 |     if (parsed.timeframe !== tf || parsed.interval !== BINANCE_KLINE_INTERVAL_MAP[tf]) {
binance_kline_mock_test_59w2b.ts:535 |     const intervalSec = (computeBinanceCandleCloseTimeMs(e.oldTSec * 1000, e.timeframe) - e.oldTSec * 1000) / 1000;
binance_kline_mock_test_59w2b.ts:552 |   // 5. Decision 17 labels: BINANCE primary vs automatic failover
binance_kline_mock_test_59w2b.ts:553 |   const candle = (symbol: string, tf: BinanceKlineTimeframe) =>
binance_kline_mock_test_59w2b.ts:554 |     runner.getFormingCandles().find((c) => c.binanceSymbol === symbol && c.timeframe === tf);
binance_kline_mock_test_59w2b.ts:557 |   if (!btc4h || btc4h.source !== 'BINANCE' || btc4h.quality !== 'HEALTHY') fail('BINANCE primary label wrong');
binance_kline_mock_test_59w2b.ts:558 |   if (!ethD || ethD.source !== 'BINANCE' || ethD.quality !== 'HEALTHY') fail('BINANCE primary label wrong (ETH D)');
binance_kline_mock_test_59w2b.ts:559 |   log(`[5 label] predicate=BINANCE primary -> BTCUSDT|4H source=${btc4h.source} quality=${btc4h.quality} ; ETHUSDT|D source=${ethD.source} quality=${ethD.quality}`);
binance_kline_mock_test_59w2b.ts:560 |   runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
binance_kline_mock_test_59w2b.ts:561 |   log('[5 label] source resolver -> BINANCE_FALLBACK (simulates automatic failover)');
binance_kline_mock_test_59w2b.ts:564 |   await waitFor('failover label applied', () => candle('BTCUSDT', '4H')?.source === 'BINANCE_FALLBACK', 3000);
binance_kline_mock_test_59w2b.ts:566 |   if (!fbCandle || fbCandle.quality !== 'DEGRADED') fail('BINANCE_FALLBACK must be DEGRADED');
binance_kline_mock_test_59w2b.ts:568 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_kline_mock_test_59w2b.ts:570 |   await waitFor('back to BINANCE label', () => candle('BTCUSDT', '4H')?.source === 'BINANCE', 3000);
binance_kline_mock_test_59w2b.ts:571 |   log(`[5 label] resolver back to BINANCE -> BTCUSDT|4H source=${candle('BTCUSDT', '4H')?.source} quality=${candle('BTCUSDT', '4H')?.quality}`);
binance_kline_mock_test_59w2b.ts:610 |   if (!failEvent || failEvent.attempts !== BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES || failEvent.attempts !== 3) {
binance_kline_mock_test_59w2b.ts:633 |     `[7 malformed] same parse path -> parseBinanceKlineFrame(missing k)=${JSON.stringify(parseBinanceKlineFrame(MALFORMED_MISSING_K))} parseBinanceKlineFrame(bad number)=${JSON.stringify(parseBinanceKlineFrame(MALFORMED_BAD_NUMBER))}`
binance_kline_mock_test_59w2b.ts:637 |     () => runner.getFormingCandles().some((c) => c.binanceSymbol === 'MOCKBADUSDT' && c.timeframe === '4H'),
binance_kline_mock_test_59w2b.ts:646 |   log('[7 malformed] ingest path drops them silently (parse null at binanceKlines.ts:415-416; JSON-level catch at binanceWs.ts:359-361); runner emitted no error log line');

### binance_price_mock_test_59w2c.ts
binance_price_mock_test_59w2c.ts:3 |  * never contacts the real Binance). Complements the 5.9W.2a/2b mock tests.
binance_price_mock_test_59w2c.ts:5 |  * Run: npx tsx binance_price_mock_test_59w2c.ts
binance_price_mock_test_59w2c.ts:7 |  * Covers (all through the existing BinanceWsManager connection manager, so
binance_price_mock_test_59w2c.ts:15 |  *  - Source labels: BINANCE under manual primary, BINANCE_FALLBACK on
binance_price_mock_test_59w2c.ts:26 |   BINANCE_STREAM_CAP_PER_CONNECTION,
binance_price_mock_test_59w2c.ts:27 |   BinancePriceEligibleRow,
binance_price_mock_test_59w2c.ts:28 |   BinancePriceStreamRunner,
binance_price_mock_test_59w2c.ts:29 |   BinanceWsManager,
binance_price_mock_test_59w2c.ts:31 |   filterEligibleBinancePriceInstruments,
binance_price_mock_test_59w2c.ts:32 |   parseBinancePriceFrame,
binance_price_mock_test_59w2c.ts:33 | } from './binanceWs';
binance_price_mock_test_59w2c.ts:176 |       ws.send(JSON.stringify({ result: null, id: msg.id ?? 0 })); // Binance-like ack
binance_price_mock_test_59w2c.ts:242 |   log('=== 5.9W.2c simulated test start: local mock ws (doc-based mock, no real Binance) ===');
binance_price_mock_test_59w2c.ts:247 |   const eligRes = await pool.query<BinancePriceEligibleRow & { display_symbol: string }>(
binance_price_mock_test_59w2c.ts:249 |             binance_symbol AS "binanceSymbol",
binance_price_mock_test_59w2c.ts:250 |             is_binance_fallback_eligible AS "isBinanceFallbackEligible",
binance_price_mock_test_59w2c.ts:257 |   const instruments = filterEligibleBinancePriceInstruments(eligRes.rows);
binance_price_mock_test_59w2c.ts:258 |   log(`[setup] eligible instruments: ${instruments.map((i) => i.binanceSymbol).join(', ')}`);
binance_price_mock_test_59w2c.ts:267 |   const manager = new BinanceWsManager();
binance_price_mock_test_59w2c.ts:269 |   const runner = new BinancePriceStreamRunner({
binance_price_mock_test_59w2c.ts:298 |   // 2. Activate (simulates BINANCE primary; decision 17 label BINANCE)
binance_price_mock_test_59w2c.ts:300 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_price_mock_test_59w2c.ts:327 |     const parsed = parseBinancePriceFrame(frame);
binance_price_mock_test_59w2c.ts:328 |     if (!parsed) fail(`${symbol}: parseBinancePriceFrame returned null`);
binance_price_mock_test_59w2c.ts:332 |     const ticker = runner.getTickers().find((t) => t.binanceSymbol === symbol);
binance_price_mock_test_59w2c.ts:339 |       ticker.source !== 'BINANCE' ||
binance_price_mock_test_59w2c.ts:351 |   // 4. Decision 17 labels: BINANCE primary vs automatic failover
binance_price_mock_test_59w2c.ts:352 |   runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
binance_price_mock_test_59w2c.ts:353 |   log('[4 label] source resolver -> BINANCE_FALLBACK (simulates automatic failover)');
binance_price_mock_test_59w2c.ts:355 |   await waitFor('failover label applied', () => runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT')?.source === 'BINANCE_FALLBACK', 3000);
binance_price_mock_test_59w2c.ts:356 |   const fbTicker = runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT');
binance_price_mock_test_59w2c.ts:357 |   if (!fbTicker || fbTicker.quality !== 'DEGRADED') fail('BINANCE_FALLBACK must be DEGRADED');
binance_price_mock_test_59w2c.ts:359 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_price_mock_test_59w2c.ts:361 |   await waitFor('back to BINANCE label', () => runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT')?.source === 'BINANCE', 3000);
binance_price_mock_test_59w2c.ts:362 |   const backTicker = runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT');
binance_price_mock_test_59w2c.ts:363 |   if (!backTicker || backTicker.quality !== 'HEALTHY') fail('BINANCE primary must be HEALTHY');
binance_price_mock_test_59w2c.ts:364 |   log(`[4 label] predicate=BINANCE primary -> BTCUSDT source=${backTicker.source} quality=${backTicker.quality}`);
binance_price_mock_test_59w2c.ts:376 |     `[5 malformed] same parse path -> parseBinancePriceFrame(missing c)=${JSON.stringify(parseBinancePriceFrame(MALFORMED_MISSING_C))} parseBinancePriceFrame(bad number)=${JSON.stringify(parseBinancePriceFrame(MALFORMED_BAD_NUMBER))}`
binance_price_mock_test_59w2c.ts:380 |     () => runner.getTickers().some((t) => t.binanceSymbol === MOCK_BAD_SYMBOL),
binance_price_mock_test_59w2c.ts:389 |   log('[5 malformed] ingest path drops them silently (parse null at binanceWs.ts price parser; JSON-level catch at binanceWs.ts notifyRawMessage); runner emitted no error log line');
binance_price_mock_test_59w2c.ts:396 |   const m5 = new BinanceWsManager();
binance_price_mock_test_59w2c.ts:410 |   const m6 = new BinanceWsManager();
binance_price_mock_test_59w2c.ts:413 |   for (let i = 1; i <= BINANCE_STREAM_CAP_PER_CONNECTION + 5; i += 1) {
binance_price_mock_test_59w2c.ts:420 |     )} totalStreamCount=${s6.totalStreamCount} cap=${BINANCE_STREAM_CAP_PER_CONNECTION}`

### binance_ticker_candle_mock_test_59w2f2.ts
binance_ticker_candle_mock_test_59w2f2.ts:2 | import { clearInactiveBinanceTickers, shouldWriteBinanceLiveData } from './binanceActivation';
binance_ticker_candle_mock_test_59w2f2.ts:3 | import { BinanceKlineStreamRunner } from './binanceKlines';
binance_ticker_candle_mock_test_59w2f2.ts:4 | import { BinancePriceStreamRunner } from './binanceWs';
binance_ticker_candle_mock_test_59w2f2.ts:5 | import type { BinancePriceTicker } from './binanceWs';
binance_ticker_candle_mock_test_59w2f2.ts:8 |   const writes: BinancePriceTicker[] = [];
binance_ticker_candle_mock_test_59w2f2.ts:9 |   const memory = new Map<string, BinancePriceTicker>();
binance_ticker_candle_mock_test_59w2f2.ts:11 |   let active: 'BINANCE' | 'BINANCE_FALLBACK' | null = null;
binance_ticker_candle_mock_test_59w2f2.ts:12 |   const priceRunner = new BinancePriceStreamRunner({
binance_ticker_candle_mock_test_59w2f2.ts:14 |       if (shouldWriteBinanceLiveData(enabled, active, ticker.source)) {
binance_ticker_candle_mock_test_59w2f2.ts:28 |   assert.equal(writes.length, 0, 'MEXC active writes nothing from Binance');
binance_ticker_candle_mock_test_59w2f2.ts:29 |   active = 'BINANCE';
binance_ticker_candle_mock_test_59w2f2.ts:32 |   assert.equal(writes[0]?.source, 'BINANCE');
binance_ticker_candle_mock_test_59w2f2.ts:33 |   active = 'BINANCE_FALLBACK';
binance_ticker_candle_mock_test_59w2f2.ts:34 |   priceRunner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
binance_ticker_candle_mock_test_59w2f2.ts:36 |   assert.equal(writes[1]?.source, 'BINANCE_FALLBACK');
binance_ticker_candle_mock_test_59w2f2.ts:38 |   clearInactiveBinanceTickers(memory, active);
binance_ticker_candle_mock_test_59w2f2.ts:40 |   assert.equal(writes.length, 2, 'leaving Binance stops writes');
binance_ticker_candle_mock_test_59w2f2.ts:41 |   assert.equal(memory.size, 0, 'leaving Binance clears its stale ticker');
binance_ticker_candle_mock_test_59w2f2.ts:45 |   const runner = new BinanceKlineStreamRunner({
binance_ticker_candle_mock_test_59w2f2.ts:49 |       if (shouldWriteBinanceLiveData(enabled, active, close.source)) {
binance_ticker_candle_mock_test_59w2f2.ts:54 |   active = 'BINANCE';
binance_ticker_candle_mock_test_59w2f2.ts:56 |   runner.setSourceLabelResolver(() => 'BINANCE');
binance_ticker_candle_mock_test_59w2f2.ts:77 |   assert.equal(stored[0].source, 'BINANCE');
binance_ticker_candle_mock_test_59w2f2.ts:80 |   console.log('[PASS] Binance ticker gating and REST-confirmed candle upsert');

### binance_ws_mock_test_59w2a.ts
binance_ws_mock_test_59w2a.ts:2 |  * 5.9W.2a simulated test — LOCAL MOCK WEBSOCKET SERVER ONLY (never contacts Binance).
binance_ws_mock_test_59w2a.ts:3 |  * Run: npx tsx binance_ws_mock_test_59w2a.ts
binance_ws_mock_test_59w2a.ts:10 |   BinanceWsManager,
binance_ws_mock_test_59w2a.ts:11 |   BINANCE_STREAM_CAP_PER_CONNECTION,
binance_ws_mock_test_59w2a.ts:12 | } from './binanceWs';
binance_ws_mock_test_59w2a.ts:57 |       // Binance-like SUBSCRIBE ack: a data frame (resets consecutiveFailures)
binance_ws_mock_test_59w2a.ts:68 |   // Binance-like: server pings; the client must answer with pong
binance_ws_mock_test_59w2a.ts:79 |   log(`=== 5.9W.2a simulated test start, local mock ws://127.0.0.1:${PORT} (no real Binance) ===`);
binance_ws_mock_test_59w2a.ts:104 |   const m1 = new BinanceWsManager();
binance_ws_mock_test_59w2a.ts:137 |   const m1b = new BinanceWsManager();
binance_ws_mock_test_59w2a.ts:140 |   for (let i = 1; i <= BINANCE_STREAM_CAP_PER_CONNECTION + 5; i += 1) {
binance_ws_mock_test_59w2a.ts:148 |     )} totalStreamCount=${s1b.totalStreamCount} cap=${BINANCE_STREAM_CAP_PER_CONNECTION}`
binance_ws_mock_test_59w2a.ts:157 |   const m2 = new BinanceWsManager();
binance_ws_mock_test_59w2a.ts:182 |   const m3 = new BinanceWsManager();
binance_ws_mock_test_59w2a.ts:223 |   const m4 = new BinanceWsManager();

### check_backfill_rules.ts
check_backfill_rules.ts:265 |     await seedCandle(backfillTf, case1Time, 10, 'BINANCE');
check_backfill_rules.ts:268 |     reportCase(1, case1.rows[0]?.source === 'BINANCE' && Number(case1.rows[0]?.open_price) === 10, case1.rows);
check_backfill_rules.ts:278 |     await runDerivedUpsert(case3Time, 60, 'BINANCE');
check_backfill_rules.ts:292 |     await seedCandle(backfillTf, skippedTime, 100, 'BINANCE');

### check_gap_repair_rule.ts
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

### check_gaps_constraints.ts
check_gaps_constraints.ts:31 |     const binanceColumns = await pool.query(
check_gaps_constraints.ts:36 |          AND column_name ILIKE '%binance%'
check_gaps_constraints.ts:39 |     console.log(`INSTRUMENT_BINANCE_COLS ${JSON.stringify(binanceColumns.rows)}`);

### check_q593_eligibility.ts
check_q593_eligibility.ts:7 |     `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
check_q593_eligibility.ts:9 |   console.log('binance fallback eligible active instruments:', elig.rows[0].count);

### check_upsert_rule.ts
check_upsert_rule.ts:83 |       { n: 1, initialSource: 'MEXC', nextSource: 'BINANCE', original: 10, next: 20, timeOffset: 0 },
check_upsert_rule.ts:84 |       { n: 2, initialSource: 'BINANCE', nextSource: 'BINANCE_FALLBACK', original: 30, next: 40, timeOffset: 14400 },
check_upsert_rule.ts:85 |       { n: 3, initialSource: 'BINANCE', nextSource: 'BINANCE', original: 50, next: 60, timeOffset: 28800 },

### db/schema.sql
db/schema.sql:18 |     binance_symbol VARCHAR(64),            -- Validated fallback symbol if equivalent exists (e.g., 'BTCUSDT')
db/schema.sql:30 |     is_binance_fallback_eligible BOOLEAN NOT NULL DEFAULT FALSE,
db/schema.sql:55 |         CHECK (source IN ('MEXC', 'BINANCE', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:107 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:169 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:241 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA'))
db/schema.sql:250 |         CHECK (provider IN ('MEXC', 'BINANCE', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:291 |         CHECK (source IN ('MEXC', 'BINANCE_FALLBACK', 'TIINGO', 'TWELVEDATA')),
db/schema.sql:382 |         CHECK (last_attempt_exchange IS NULL OR last_attempt_exchange IN ('MEXC', 'BINANCE')),
db/schema.sql:386 |         CHECK (repair_source IS NULL OR repair_source IN ('MEXC', 'BINANCE')),
db/schema.sql:405 |         CHECK (primary_exchange IN ('MEXC', 'BINANCE')),

### docs/DECISIONS.md
docs/DECISIONS.md:62 | 3. Binance failover state machine is built in 5.9: failover only when all required
docs/DECISIONS.md:63 |    MEXC K-line streams are unavailable; pre-checks on Binance health and equivalence
docs/DECISIONS.md:64 |    (is_binance_fallback_eligible); provider_health is_fallback_active; source
docs/DECISIONS.md:65 |    BINANCE_FALLBACK on every fallback value; return to MEXC after a confirmation
docs/DECISIONS.md:66 |    period (for example 60 s) plus a passed REST reconcile and continuity. No Binance
docs/DECISIONS.md:67 |    WebSocket yet: closed candles come from Binance REST, and the live forming candle
docs/DECISIONS.md:73 |    (MEXC or Binance, per the manual switch). The automatic failover never
docs/DECISIONS.md:74 |    fills history holes: no cross-exchange filling, and BINANCE_FALLBACK is not
docs/DECISIONS.md:76 |    or BINANCE). Candles already stored are not replaced (PRD 13.3). Gaps the
docs/DECISIONS.md:83 | 5. A manual switch lets the user change the primary exchange (MEXC or Binance);
docs/DECISIONS.md:88 |    over to Binance, with Binance primary it falls back to MEXC.
docs/DECISIONS.md:93 | 8. Candles produced while Binance is primary use a new source value, BINANCE,
docs/DECISIONS.md:95 |    BINANCE_FALLBACK stays reserved for automatic failover values, so a
docs/DECISIONS.md:96 |    BINANCE_FALLBACK row count still shows whether failover ever ran.
docs/DECISIONS.md:102 | 1. Manual primary (MEXC or BINANCE) is persisted in table scanner_settings (one row) and kept across restarts.
docs/DECISIONS.md:104 | 3. Binance live source is STUBBED in 5.9 (logs only, no Binance REST or WebSocket). BINANCE is test-only until 5.9W, then the flag is removed. Gap repair with BINANCE primary returns "skipped: Binance repair not available yet" (no MEXC fetch). Amended by decision 5.
docs/DECISIONS.md:105 | 4. Failover state machine: PRIMARY_OK, FALLBACK_PENDING (30 s test value), FALLBACK_ACTIVE, RETURN_PENDING (60 s + REST reconcile + continuity). Entry: all required K-line streams of the primary are UNAVAILABLE (required set: 4H, D, W, M; 3M, 6M, 1Y are derived from M). The state machine is evaluated by one collector-level 1 s timer, started after singleton lock acquisition and cleared only on collector shutdown, independent of the K-line WebSocket, plus on health updates. If pre-checks fail after 30 s: stay in FALLBACK_PENDING, re-check on that 1 s loop and on health updates (no state-specific retry timer), log "fallback blocked" once per reason. Manual switch only in PRIMARY_OK. Binance primary falling back to MEXC keeps source MEXC. State is NOT persisted: restart resets to PRIMARY_OK (clears is_fallback_active, one log line); the saved primary is kept.
docs/DECISIONS.md:106 | 5. New phase 5.9W (Binance WebSocket: K-lines, price, depth, same health states and labels) after 5.9 and before forex 5.10. Amends decision 3 ("no Binance WebSocket yet").
docs/DECISIONS.md:107 | 6. is_primary_active on MEXC provider_health rows follows the primary (FALSE while Binance is primary); is_fallback_active follows the state machine.
docs/DECISIONS.md:120 | ## 5.9W Binance WebSocket (LOCKED 2026-10-14)
docs/DECISIONS.md:122 | 10. Streams are opened only for instruments that have a binance_symbol and
docs/DECISIONS.md:123 |     fallback eligibility (instruments.is_binance_fallback_eligible); instruments
docs/DECISIONS.md:124 |     without them are UNAVAILABLE while BINANCE is primary.
docs/DECISIONS.md:129 | 12. The subscribe pacer is kept; Binance pacing is about 5 subscribes per
docs/DECISIONS.md:131 |     connection). Stream cap 200 per connection as a config constant (Binance
docs/DECISIONS.md:142 | 15. provider_health rows are written for BINANCE; the hardcoded MEXC updates
docs/DECISIONS.md:146 | 16. Base URL wss://fstream.binance.com with routed paths; depth streams on
docs/DECISIONS.md:148 |     (legacy decommissioned 2026-04-23). Source: official Binance USD-M
docs/DECISIONS.md:151 | 17. Live candle source is BINANCE under manual primary; BINANCE_FALLBACK is
docs/DECISIONS.md:155 | 19. Binance depth uses the 10-level partial book stream at 500 ms, stored as
docs/DECISIONS.md:158 | 20. Simulated Binance depth handling: each frame replaces the stored top-10
docs/DECISIONS.md:165 |     as a baseline and set `previous u` to its `u`; UNVERIFIED against Binance
docs/DECISIONS.md:168 | 21. Simulated 5.9W.2e provider health: BINANCE uses the same 10 component keys

### docs/HTF_Scanner_PRD.md
docs/HTF_Scanner_PRD.md:385 | **Binance is the secondary resilience/fallback provider.**
docs/HTF_Scanner_PRD.md:387 | Binance may only be used where:
docs/HTF_Scanner_PRD.md:392 | MEXC-specific order-book liquidity must never be replaced with Binance
docs/HTF_Scanner_PRD.md:397 | `BINANCE_FALLBACK`
docs/HTF_Scanner_PRD.md:433 | Binance: BTCUSDT
docs/HTF_Scanner_PRD.md:444 | If no reliable equivalent exists, Binance fallback is not permitted for
docs/HTF_Scanner_PRD.md:592 | **Binance REST**
docs/HTF_Scanner_PRD.md:862 | A manual switch (POST /api/v1/scanner/primary-exchange, persisted in scanner_settings, kept across restarts) lets the user change the primary exchange to BINANCE or back to MEXC. The primary is not fixed to MEXC. The manual switch is separate from the automatic failover, which stays in place. The manual switch changes live data and newly produced candles only; stored history is not rewritten or re-fetched (PRD 13.3, closed candles immutable). Candles produced while BINANCE is primary carry the new source value BINANCE; BINANCE_FALLBACK stays reserved for automatic failover values.
docs/HTF_Scanner_PRD.md:864 | Automatic failover goes to the other exchange: with MEXC primary it fails over to Binance, with BINANCE primary it falls back to MEXC. The primary stays in place during partial failures. Failover activates only when:
docs/HTF_Scanner_PRD.md:870 | Gap repair fetches missing candles from the current primary exchange only (MEXC or BINANCE, per the manual switch). The automatic failover never fills history holes: no cross-exchange filling, and BINANCE_FALLBACK is not used for repaired history. Repaired candles carry their real source (MEXC or BINANCE). Candles already stored are not replaced (PRD 13.3). Gaps the primary cannot return are recorded as unrecoverable with limited retries; if the primary is switched later, a gap can be retried against the new primary.
docs/HTF_Scanner_PRD.md:874 | Amendment (2026-10-12, 5.9.2b decision 5): Binance WebSocket (K-lines, price, depth) is no longer out of scope. It is built in phase 5.9W, after 5.9 and before forex 5.10. Until then the Binance live source is a stub and BINANCE as primary is test-only.
docs/HTF_Scanner_PRD.md:896 | ## 14.8 Binance pre-failover
docs/HTF_Scanner_PRD.md:898 | Before activating Binance fallback:
docs/HTF_Scanner_PRD.md:900 | -   verify Binance health
docs/HTF_Scanner_PRD.md:905 | If Binance is not healthy enough:
docs/HTF_Scanner_PRD.md:935 | -   `BINANCE_FALLBACK`
docs/HTF_Scanner_PRD.md:1024 | │   └── Binance manager
docs/HTF_Scanner_PRD.md:1249 | The browser must never connect directly to MEXC or Binance.
docs/HTF_Scanner_PRD.md:1955 | MEXC / Binance
docs/HTF_Scanner_PRD.md:2034 |                             MEXC    Binance
docs/HTF_Scanner_PRD.md:2069 | Collector → MEXC/Binance
docs/HTF_Scanner_PRD.md:2200 |   Historical fallback                   Binance REST
docs/HTF_Scanner_PRD.md:2203 |   Binance fallback                      Enabled
docs/HTF_Scanner_PRD.md:2448 | -   [ ] Binance is fallback.
docs/HTF_Scanner_PRD.md:2475 | -   [ ] Binance activates only when all required MEXC timeframe streams
docs/HTF_Scanner_PRD.md:2477 | -   [ ] Binance equivalent instruments are validated.
docs/HTF_Scanner_PRD.md:2478 | -   [ ] Binance fallback source is explicit.
docs/HTF_Scanner_PRD.md:2479 | -   [ ] Binance liquidity never masquerades as MEXC liquidity.
docs/HTF_Scanner_PRD.md:2558 | -   treating Binance liquidity as MEXC liquidity
docs/HTF_Scanner_PRD.md:2612 | 13. Binance fallback connector
docs/HTF_Scanner_PRD.md:2663 |                  │          MEXC    Binance
docs/HTF_Scanner_PRD.md:2714 | -   Binance fallback.
docs/HTF_Scanner_PRD.md:2715 | -   MEXC-specific liquidity cannot be replaced by Binance liquidity.
docs/HTF_Scanner_PRD.md:2717 |     global Binance failover.

### docs/MVP.md
docs/MVP.md:11 | - Remove all Binance code (feeds, REST, exchange-info, failover, diagnostics). Leave DB columns untouched.
docs/MVP.md:13 | - Out of scope: Binance, forex, clusters, trend arrows/% and drawer baselines, alerts, login, off-cap Liquidity refresh, the old catch-up path (replaced by scan-time rebuild).
docs/MVP.md:51 | - After a Scan, one MEXC ticker stream turns on. No depth, kline or Binance sockets, no timers.
docs/MVP.md:67 | 1. Remove Binance; scan-only startup (collector gated off).

### docs/roadmap.md
docs/roadmap.md:13 | - [x] 5.9 Reconciliation and Binance failover (LOCKED 2026-10-14)
docs/roadmap.md:14 | - [ ] 5.9W Binance WebSocket (K-lines, price, depth; same health states and labels) (NEW, after 5.9, before 5.10a)
docs/roadmap.md:80 | ## 5.9 Reconciliation and Binance failover (LOCKED 2026-10-14)
docs/roadmap.md:83 |   - Findings: POST /scanner/reconcile only read the DB (server.ts:8256-8259); UI Reconcile button is a local 400 ms timer; Binance fallback was per-REST-fetch only and never ran live (0 BINANCE_FALLBACK rows); no reconnect reconciliation, failover state or hysteresis found; DB gaps in D 2, W 26, M 12, 3M 6, 6M 5, 1Y 2 pairs (cause UNVERIFIED), none in 4H
docs/roadmap.md:85 |   - [x] Gap repair rules, Binance failover and return rules, POST /scanner/reconcile behavior
docs/roadmap.md:96 | - [x] 5.9.3 Testing (including the Binance fallback, never tested live before)
docs/roadmap.md:103 |   - [x] Q-5.9.3-D LOCKED 2026-10-14: forming candle marked DEGRADED in FALLBACK_ACTIVE and cleared on PRIMARY_OK; one Binance stub line on FALLBACK_ACTIVE entry
docs/roadmap.md:112 | ## 5.9W Binance WebSocket (new, after 5.9, before 5.10a)
docs/roadmap.md:114 | Goal: real Binance live data (K-lines, price, depth) with the same health states and labels as MEXC. Replaces the 5.9 Binance stub; the BINANCE test-only flag (testOnly:true) is removed here. Gap repair with BINANCE primary becomes available here.
docs/roadmap.md:118 |   - [ ] 5.9W.2a Binance connection manager skeleton, no streams (IN PROGRESS 2026-10-14)
docs/roadmap.md:122 |   - [ ] 5.9W.2e BINANCE provider_health rows (decision 21): same 10 MEXC component keys/timeframes; derived 3M/6M/1Y follow M; REST covers kline close confirmation + depth snapshots. Create on first activation; default OFF writes/creates nothing. HEALTHY / DEGRADED / UNAVAILABLE; stale => DEGRADED; 5 socket failures or 3 failed depth resyncs => UNAVAILABLE; recovery => HEALTHY. Feed reconnect_count, error_reason, last_usable_event_at from manager/runner; write on state transitions or counter changes. Primary/fallback flags remain schema defaults until 2f; no schema change. UNVERIFIED: provider_session_id population, multi-socket reconnect-count aggregation, REST-state arbitration, and row target for 3 failed resyncs. No live primary/failover wiring (2f).
docs/roadmap.md:123 |   - [ ] 5.9W.2g Stream-cap live test (re-check the 1024 vs 200 Binance doc conflict with a real subscribe test)
docs/roadmap.md:124 |   - [ ] 5.9W.2f Replace the Binance stub and wire primary/failover behavior (decision 17)
docs/roadmap.md:125 |     - [x] 5.9W.2f.1 Runner activation, source resolvers, and BINANCE provider_health flags — LOCKED (simulated pass), commit fcac39c
docs/roadmap.md:126 |       - Parked: 2a T1 and 2c T5 pacing flakes; one silent depth stream reconnects the shared connection after 2.5 s (designed, unproven live); real Binance behavior; DB-backed 2e; production host reach to Binance.
docs/roadmap.md:127 |     - [x] 5.9W.2f.2 Price updates to inMemoryTickers and Binance candle upserts — LOCKED (simulated pass), commit 14fde84
docs/roadmap.md:128 |       - OI decision a (null OI fails OI route, Binance can qualify by turnover); candle upsert is same-source-only. candles.source exists in db/schema.sql (VARCHAR(32) NOT NULL, no default); no separate migration found.
docs/roadmap.md:130 |       - Binance primary repairs only BINANCE-bordered gaps with BINANCE source; fallback and unowned gaps stay untouched; MEXC repair behavior remains unchanged.
docs/roadmap.md:131 |       - Backfill runs only on MEXC primary, never fetches Binance fallback, skips first-push catch-up under Binance primary/fallback, uses same-source-only upserts, and emits derived candles only for uniform MEXC/BINANCE bases (fallback label retained).
docs/roadmap.md:133 |       - Mock tests: binance_activation_mock_test_59w2f1.ts, binance_backfill_rules_mock_test_59w2f3b.ts, binance_depth_mock_test_59w2d.ts, binance_forming_label_mock_test_59w2f3c.ts, binance_gap_repair_mock_test_59w2f3.ts, binance_health_mock_test_59w2e.ts, binance_kline_mock_test_59w2b.ts, binance_price_mock_test_59w2c.ts, binance_ticker_candle_mock_test_59w2f2.ts, binance_ws_mock_test_59w2a.ts.
docs/roadmap.md:135 |       - UNVERIFIED: live Binance behavior; production-host reach to Binance; hardcoded "MEXC" at src/components/EventDetailDrawer.tsx:381; decision 21 provider_health questions (provider_session_id population, multi-socket reconnect-count aggregation, REST-state arbitration, and row target for three failed depth resyncs); Binance stream-cap live test (decision 12).
docs/roadmap.md:143 |   - [x] 5.9W.3.4 Fix 2a T1 and 2c T5 pacing flakes — DONE/LOCKED (2a T1 20/20 PASS with exact [5,5,2]; interval 1ms and cap 10 mutations each T1 FAIL 3/3; binanceWs.ts diff empty; 2c health assertion set aside)
docs/roadmap.md:185 | - [ ] VERIFY4 items (settings row after BINANCE switch, restart persistence, gap retry reset, how PENDING was forced for the 409 test, is_binance_fallback_eligible definition, whether KLINE_3M/6M/1Y are real WebSocket streams): status UNVERIFIED, confirm whether still needed

### gapRepairPolicy.ts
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

### run_2f4_verification.ps1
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

### server.err
server.err:24 | [Collector] Binance /fapi/v1/exchangeInfo request failed (fetch failed); continuing with MEXC only.

### server.ts
server.ts:20 | import { BinanceActivationController, clearInactiveBinanceTickers, isBinanceActivationEnabled, shouldWriteBinanceLiveData } from './binanceActivation';
server.ts:21 | import { BinanceKlineStreamRunner, filterEligibleBinanceKlineInstruments } from './binanceKlines';
server.ts:22 | import { BinanceProviderHealthWriter, SqlBinanceHealthPersistence } from './binanceHealth';
server.ts:65 | const BINANCE_RUNNERS_ENABLED = false;
server.ts:66 | const binanceActivationController: { activeSource: any; transition: (source: any) => Promise<void> } = {
server.ts:196 | const BINANCE_EXCHANGE_INFO_URL = 'https://fapi.binance.com/fapi/v1/exchangeInfo';
server.ts:197 | const BINANCE_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';
server.ts:217 | const BINANCE_KLINE_MAX_LIMIT_PER_REQUEST = 1500;
server.ts:319 |   binanceSymbol: string | null;
server.ts:320 |   isBinanceFallbackEligible: boolean;
server.ts:331 |   source: 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK';
server.ts:382 |   binanceSymbol: string | null;
server.ts:383 |   isBinanceFallbackEligible: boolean;
server.ts:396 |   source: 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK';
server.ts:460 | interface BinanceSymbolInfo {
server.ts:515 | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub
server.ts:543 | let currentPrimaryExchange: 'MEXC' | 'BINANCE' = 'MEXC';
server.ts:562 | function resolveActiveBinanceSource(): 'BINANCE' | 'BINANCE_FALLBACK' | null {
server.ts:563 |   if (!BINANCE_RUNNERS_ENABLED) return null;
server.ts:565 |   if (currentPrimaryExchange === 'BINANCE') {
server.ts:566 |     return failoverUsingOtherExchange ? null : 'BINANCE';
server.ts:568 |   return failoverUsingOtherExchange ? 'BINANCE_FALLBACK' : null;
server.ts:571 | async function syncBinanceLiveSource(action: string): Promise<void> {
server.ts:572 |   if (!BINANCE_RUNNERS_ENABLED) {
server.ts:573 |     if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC') {
server.ts:578 |   const nextSource = resolveActiveBinanceSource();
server.ts:580 |     await binanceActivationController.transition(nextSource);
server.ts:581 |     clearInactiveBinanceTickers(inMemoryTickers, nextSource);
server.ts:582 |     console.log(`[BinanceLive] action=${action} source=${nextSource ?? 'INACTIVE'}`);
server.ts:583 |     if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC') {
server.ts:587 |     console.error('[BinanceLive] activation transition failed:', error);
server.ts:592 | async function loadPersistedPrimaryExchange(): Promise<'MEXC' | 'BINANCE'> {
server.ts:603 |       (res.rows[0].primary_exchange === 'MEXC' || res.rows[0].primary_exchange === 'BINANCE')
server.ts:605 |       currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' | 'BINANCE';
server.ts:719 | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility
server.ts:720 | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> {
server.ts:723 |       `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
server.ts:727 |       return { eligible: false, reason: 'no eligible active instruments with Binance symbol' };
server.ts:740 |   primaryExchange: 'MEXC' | 'BINANCE';
server.ts:841 |             log: `fallback blocked: ${preCheckReason || 'is_binance_fallback_eligible pre-check failed'}`,
server.ts:933 |       binanceSymbol: meta.binanceSymbol,
server.ts:934 |       isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts:1119 |       const chk = await checkBinanceFallbackEligibility();
server.ts:1230 |       await syncBinanceLiveSource(`FAILOVER_${step.nextState}`);
server.ts:1332 |     preCheckReason: 'no eligible active instruments with Binance symbol',
server.ts:1812 |     binance_symbol: string | null;
server.ts:1813 |     is_binance_fallback_eligible: boolean;
server.ts:1821 |         binance_symbol,
server.ts:1822 |         is_binance_fallback_eligible,
server.ts:1843 |       binanceSymbol: row.binance_symbol ?? null,
server.ts:1844 |       isBinanceFallbackEligible: Boolean(row.is_binance_fallback_eligible && row.binance_symbol),
server.ts:2838 |           binanceSymbol: meta?.binanceSymbol ?? null,
server.ts:2839 |           isBinanceFallbackEligible: Boolean(meta?.isBinanceFallbackEligible),
server.ts:3061 | function mapTimeframeToBinanceInterval(tf: BackfillTimeframe): '4h' | '1d' | '1w' | '1M' {
server.ts:3254 | async function fetchBinanceKlinePage(
server.ts:3255 |   binanceSymbol: string,
server.ts:3259 |   limit = BINANCE_KLINE_MAX_LIMIT_PER_REQUEST
server.ts:3261 |   const interval = mapTimeframeToBinanceInterval(tf);
server.ts:3263 |     symbol: binanceSymbol,
server.ts:3265 |     limit: String(Math.min(limit, BINANCE_KLINE_MAX_LIMIT_PER_REQUEST)),
server.ts:3274 |   const url = `${BINANCE_KLINES_URL}?${params.toString()}`;
server.ts:3289 |         throw new Error('Unexpected Binance klines response');
server.ts:3334 |           source: 'BINANCE_FALLBACK',
server.ts:3636 |   source: 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK';
server.ts:4009 |         binance_symbol: string | null;
server.ts:4010 |         is_binance_fallback_eligible: boolean;
server.ts:4016 |             i.binance_symbol,
server.ts:4017 |             i.is_binance_fallback_eligible
server.ts:4030 |           binanceSymbol: r.binance_symbol ?? null,
server.ts:4031 |           isBinanceFallbackEligible: Boolean(r.is_binance_fallback_eligible && r.binance_symbol),
server.ts:4045 |   if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4091 |   if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4112 |     if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4120 |     if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4134 |   if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4138 |   if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4167 |     selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC' &&
server.ts:4180 |           if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') {
server.ts:4210 |           selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC'
server.ts:4486 |   last_attempt_exchange: 'MEXC' | 'BINANCE' | null;
server.ts:4488 |   repair_source: 'MEXC' | 'BINANCE' | null;
server.ts:4658 |   if (selectGapRepairSource(currentPrimaryExchange, resolveActiveBinanceSource()) === null) {
server.ts:4762 |     if (repairSource === 'BINANCE') {
server.ts:4763 |       const instRow = await db.query<{ binance_symbol: string | null }>(
server.ts:4764 |         `SELECT binance_symbol FROM instruments WHERE instrument_id = $1`,
server.ts:4767 |       repairSymbol = instRow.rows[0]?.binance_symbol ?? null;
server.ts:4799 |         resolveActiveBinanceSource(),
server.ts:4858 |     if (repairSource === 'BINANCE') attemptedCount += 1;
server.ts:4871 |         : repairSource === 'BINANCE'
server.ts:4872 |           ? await fetchBinanceKlinePage(repairSymbol, gap.timeframe, startSec * 1000, endSec * 1000)
server.ts:4887 |         : (fetchError ? `BINANCE fetch error: ${fetchError}` : 'BINANCE fetch returned null (error)');
server.ts:5001 |         : `BINANCE fully repaired: inserted ${insertedForThisGap}/${gap.missing_candle_count} candles`;
server.ts:5024 |         : `BINANCE partial: ${insertedForThisGap} of ${gap.missing_candle_count} filled`;
server.ts:5056 |             repair_source = CASE WHEN $4::varchar(32) = 'BINANCE' THEN $4::varchar(32) ELSE repair_source END,
server.ts:5075 |             repair_source = CASE WHEN $4::varchar(32) = 'BINANCE' THEN $4::varchar(32) ELSE repair_source END,
server.ts:5151 |   const repairSource = selectGapRepairSource(currentPrimaryExchange, resolveActiveBinanceSource());
server.ts:5153 |     const skippedReason = 'skipped: BINANCE_FALLBACK does not repair gaps';
server.ts:5380 | async function fetchBinanceEquivalenceMap(): Promise<{
server.ts:5385 |     const response = await fetch(BINANCE_EXCHANGE_INFO_URL, {
server.ts:5391 |       const reason = `Binance /fapi/v1/exchangeInfo returned HTTP ${response.status}; continuing with MEXC only.`;
server.ts:5396 |     const body = (await response.json()) as { symbols?: BinanceSymbolInfo[] };
server.ts:5398 |       const reason = 'Binance /fapi/v1/exchangeInfo returned unexpected payload; continuing with MEXC only.';
server.ts:5423 |     const reason = `Binance /fapi/v1/exchangeInfo request failed (${msg}); continuing with MEXC only.`;
server.ts:5460 |     const binanceResult = await fetchBinanceEquivalenceMap();
server.ts:5461 |     const binanceMap = binanceResult.map;
server.ts:5467 |     const activeBinanceSymbols: Array<string | null> = [];
server.ts:5473 |     const activeBinanceEligibles: boolean[] = [];
server.ts:5512 |       let binanceSymbol: string | null = null;
server.ts:5513 |       let isBinanceFallbackEligible = false;
server.ts:5515 |       if (isEligibleActivePerp && binanceMap) {
server.ts:5517 |         const matchedBinanceSymbol = binanceMap.get(lookupKey) ?? null;
server.ts:5518 |         if (matchedBinanceSymbol) {
server.ts:5519 |           binanceSymbol = matchedBinanceSymbol;
server.ts:5520 |           isBinanceFallbackEligible = true;
server.ts:5533 |         binance_equivalence_checked: binanceMap !== null,
server.ts:5534 |         binance_blocked_reason: binanceResult.blockedReason,
server.ts:5544 |         activeBinanceSymbols.push(binanceSymbol);
server.ts:5550 |         activeBinanceEligibles.push(isBinanceFallbackEligible);
server.ts:5568 |             binance_symbol,
server.ts:5579 |             is_binance_fallback_eligible,
server.ts:5588 |             u.binance_symbol,
server.ts:5599 |             u.is_binance_fallback_eligible,
server.ts:5618 |             binance_symbol,
server.ts:5624 |             is_binance_fallback_eligible,
server.ts:5630 |             binance_symbol = CASE
server.ts:5631 |               WHEN $12::boolean THEN EXCLUDED.binance_symbol
server.ts:5632 |               ELSE instruments.binance_symbol
server.ts:5642 |             is_binance_fallback_eligible = CASE
server.ts:5643 |               WHEN $12::boolean THEN EXCLUDED.is_binance_fallback_eligible
server.ts:5644 |               ELSE instruments.is_binance_fallback_eligible
server.ts:5653 |           activeBinanceSymbols,
server.ts:5659 |           activeBinanceEligibles,
server.ts:5661 |           binanceMap !== null,
server.ts:5673 |             is_binance_fallback_eligible = FALSE,
server.ts:5713 |             is_binance_fallback_eligible = FALSE,
server.ts:5842 |   source: 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | 'MIXED' | null;
server.ts:6051 |     selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC'
server.ts:6077 |           binanceSymbol: meta.binanceSymbol,
server.ts:6078 |           isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts:6087 |           binanceSymbol: meta.binanceSymbol,
server.ts:6088 |           isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
server.ts:6203 |   source: 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' = 'MEXC'
server.ts:6760 |         selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC' &&
server.ts:7167 |   source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts:7735 |     source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts:8054 |       source: 'MEXC' | 'BINANCE_FALLBACK' | 'TIINGO' | 'TWELVEDATA';
server.ts:10608 |     if (primary !== 'MEXC' && primary !== 'BINANCE') {
server.ts:10610 |         error: 'Invalid primary exchange. Must be "MEXC" or "BINANCE".',
server.ts:10679 |     await syncBinanceLiveSource(`MANUAL_PRIMARY_${primary}`);
server.ts:10805 |     currentPrimaryExchange = 'BINANCE';
server.ts:10806 |     const engineGuardResultWhenBinance = await runGapReconciliation();
server.ts:10811 |       engineGuardResultWhenBinance,
server.ts:11106 |         binanceMappedResult,
server.ts:11107 |         activeBinanceMappedResult,
server.ts:11112 |         byIsBinanceFallbackEligibleResult,
server.ts:11120 |           'SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL'
server.ts:11123 |           "SELECT COUNT(*)::text AS count FROM instruments WHERE status = 'ACTIVE' AND is_binance_fallback_eligible = TRUE"
server.ts:11137 |         pool.query<{ is_binance_fallback_eligible: boolean; count: string }>(
server.ts:11138 |           'SELECT is_binance_fallback_eligible, COUNT(*)::text AS count FROM instruments GROUP BY is_binance_fallback_eligible ORDER BY is_binance_fallback_eligible'
server.ts:11147 |               binance_symbol,
server.ts:11158 |               is_binance_fallback_eligible,
server.ts:11194 |       const is_binance_fallback_eligible: Record<string, number> = {};
server.ts:11195 |       for (const row of byIsBinanceFallbackEligibleResult.rows) {
server.ts:11196 |         is_binance_fallback_eligible[String(row.is_binance_fallback_eligible)] = Number(row.count);
server.ts:11202 |         binanceMappedCount: Number(binanceMappedResult.rows[0]?.count ?? 0),
server.ts:11203 |         activeBinanceMappedCount: Number(activeBinanceMappedResult.rows[0]?.count ?? 0),
server.ts:11208 |         is_binance_fallback_eligible,
server.ts:11215 |         binanceMappedCount: 0,
server.ts:11216 |         activeBinanceMappedCount: 0,
server.ts:11221 |         is_binance_fallback_eligible: {},
server.ts:12309 |           binanceMaxLimitPerRequest: BINANCE_KLINE_MAX_LIMIT_PER_REQUEST,

### server.ts.bak-predup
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
server.ts.bak-predup:484 | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub
server.ts.bak-predup:504 | let currentPrimaryExchange: 'MEXC' | 'BINANCE' = 'MEXC';
server.ts.bak-predup:514 | // Step 5.9.2b Item 5: Binance live source stub
server.ts.bak-predup:515 | function processBinanceLiveSourceStub(action: string, payload?: unknown): void {
server.ts.bak-predup:516 |   const msg = `Binance live source stub: action=${action}${payload ? ` payload=${JSON.stringify(payload)}` : ''}`;
server.ts.bak-predup:517 |   console.log(`[BinanceLiveStub] ${msg}`);
server.ts.bak-predup:518 |   appendCollectorLog('BINANCE_LIVE_STUB', msg);
server.ts.bak-predup:522 | async function loadPersistedPrimaryExchange(): Promise<'MEXC' | 'BINANCE'> {
server.ts.bak-predup:533 |       (res.rows[0].primary_exchange === 'MEXC' || res.rows[0].primary_exchange === 'BINANCE')
server.ts.bak-predup:535 |       currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' | 'BINANCE';
server.ts.bak-predup:571 | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility
server.ts.bak-predup:572 | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> {
server.ts.bak-predup:575 |       `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
server.ts.bak-predup:579 |       return { eligible: false, reason: 'no eligible active instruments with Binance symbol' };
server.ts.bak-predup:592 |   primaryExchange: 'MEXC' | 'BINANCE';
server.ts.bak-predup:693 |             log: `fallback blocked: ${preCheckReason || 'is_binance_fallback_eligible pre-check failed'}`,
server.ts.bak-predup:778 |       binanceSymbol: meta.binanceSymbol,
server.ts.bak-predup:779 |       isBinanceFallbackEligible: meta.isBinanceFallbackEligible,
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
server.ts.bak-predup:1294 | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub
server.ts.bak-predup:1314 | let currentPrimaryExchange: 'MEXC' | 'BINANCE' = 'MEXC';
server.ts.bak-predup:1324 | // Step 5.9.2b Item 5: Binance live source stub
server.ts.bak-predup:1325 | function processBinanceLiveSourceStub(action: string, payload?: unknown): void {
server.ts.bak-predup:1326 |   const msg = `Binance live source stub: action=${action}${payload ? ` payload=${JSON.stringify(payload)}` : ''}`;
server.ts.bak-predup:1327 |   console.log(`[BinanceLiveStub] ${msg}`);
server.ts.bak-predup:1328 |   appendCollectorLog('BINANCE_LIVE_STUB', msg);
server.ts.bak-predup:1332 | async function loadPersistedPrimaryExchange(): Promise<'MEXC' | 'BINANCE'> {
server.ts.bak-predup:1343 |       (res.rows[0].primary_exchange === 'MEXC' || res.rows[0].primary_exchange === 'BINANCE')
server.ts.bak-predup:1345 |       currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' | 'BINANCE';
server.ts.bak-predup:1381 | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility
server.ts.bak-predup:1382 | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> {
server.ts.bak-predup:1385 |       `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
server.ts.bak-predup:1389 |       return { eligible: false, reason: 'no eligible active instruments with Binance symbol' };
server.ts.bak-predup:1402 |   primaryExchange: 'MEXC' | 'BINANCE';
server.ts.bak-predup:1503 |             log: `fallback blocked: ${preCheckReason || 'is_binance_fallback_eligible pre-check failed'}`,
server.ts.bak-predup:1600 |       const chk = await checkBinanceFallbackEligibility();
server.ts.bak-predup:1782 |     preCheckReason: 'no eligible active instruments with Binance symbol',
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
server.ts.bak-predup:10516 |     if (primary !== 'MEXC' && primary !== 'BINANCE') {
server.ts.bak-predup:10518 |         error: 'Invalid primary exchange. Must be "MEXC" or "BINANCE".',
server.ts.bak-predup:10588 |     if (primary === 'BINANCE') {
server.ts.bak-predup:10589 |       processBinanceLiveSourceStub('SWITCH_TO_BINANCE_PRIMARY', { previous: previousPrimary });
server.ts.bak-predup:10591 |       processBinanceLiveSourceStub('SWITCH_TO_MEXC_PRIMARY', { previous: previousPrimary });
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
server.ts.bak-predup:12198 |           binanceMaxLimitPerRequest: BINANCE_KLINE_MAX_LIMIT_PER_REQUEST,

## Importers of Binance modules

binanceActivation.ts:1 | import type { BinanceProviderHealthWriter } from './binanceHealth';
binanceHealth.ts:1 | import type { BinanceFormingCandle } from './binanceKlines';
binanceHealth.ts:2 | import type { BinanceConnectionStatus } from './binanceWs';
binanceHealth.ts:3 | import type { BinanceDepthBook, BinancePriceTicker } from './binanceWs';
binanceKlines.ts:26 | } from './binanceWs';
binance_activation_mock_test_59w2f1.ts:2 | import { BinanceActivationController, BinanceActiveSource, isBinanceActivationEnabled } from './binanceActivation';
binance_activation_mock_test_59w2f1.ts:10 | } from './binanceHealth';
binance_activation_mock_test_59w2f1.ts:11 | import { dispatchBinanceStreamFrame, BinanceStreamFrameHandler } from './binanceWs';
binance_backfill_rules_mock_test_59w2f3b.ts:2 | import { resolveDerivedCandleSource, selectBackfillSource } from './gapRepairPolicy';
binance_depth_mock_test_59w2d.ts:12 | } from './binanceWs';
binance_forming_label_mock_test_59w2f3c.ts:2 | import { resolveDerivedFormingCandleSource } from './gapRepairPolicy';
binance_gap_repair_mock_test_59w2f3.ts:2 | import { isGapRepairCandidateEligible, selectGapRepairSource } from './gapRepairPolicy';
binance_health_mock_test_59w2e.ts:9 | } from './binanceHealth';
binance_kline_live_test_59w2b.ts:17 | } from './binanceWs';
binance_kline_live_test_59w2b.ts:24 | } from './binanceKlines';
binance_kline_mock_test_59w2b.ts:39 | } from './binanceKlines';
binance_kline_mock_test_59w2b.ts:40 | import { BinanceWsManager } from './binanceWs';
binance_price_mock_test_59w2c.ts:33 | } from './binanceWs';
binance_ticker_candle_mock_test_59w2f2.ts:2 | import { clearInactiveBinanceTickers, shouldWriteBinanceLiveData } from './binanceActivation';
binance_ticker_candle_mock_test_59w2f2.ts:3 | import { BinanceKlineStreamRunner } from './binanceKlines';
binance_ticker_candle_mock_test_59w2f2.ts:4 | import { BinancePriceStreamRunner } from './binanceWs';
binance_ticker_candle_mock_test_59w2f2.ts:5 | import type { BinancePriceTicker } from './binanceWs';
binance_ws_mock_test_59w2a.ts:12 | } from './binanceWs';
server.ts:20 | import { BinanceActivationController, clearInactiveBinanceTickers, isBinanceActivationEnabled, shouldWriteBinanceLiveData } from './binanceActivation';
server.ts:21 | import { BinanceKlineStreamRunner, filterEligibleBinanceKlineInstruments } from './binanceKlines';
server.ts:22 | import { BinanceProviderHealthWriter, SqlBinanceHealthPersistence } from './binanceHealth';
server.ts:29 | } from './gapRepairPolicy';

## File names containing "binance"

binanceActivation.ts
binanceHealth.ts
binanceKlines.ts
binanceWs.ts
binance_activation_mock_test_59w2f1.ts
binance_backfill_rules_mock_test_59w2f3b.ts
binance_depth_mock_test_59w2d.ts
binance_forming_label_mock_test_59w2f3c.ts
binance_gap_repair_mock_test_59w2f3.ts
binance_health_mock_test_59w2e.ts
binance_kline_live_test_59w2b.ts
binance_kline_mock_test_59w2b.ts
binance_price_mock_test_59w2c.ts
binance_ticker_candle_mock_test_59w2f2.ts
binance_ws_mock_test_59w2a.ts

## server.ts match classifications

| file:line | class | line text |
|---|---|---|
| server.ts:20 | discovery | import { BinanceActivationController, clearInactiveBinanceTickers, isBinanceActivationEnabled, shouldWriteBinanceLiveData } from './binanceActivation'; |
| server.ts:21 | WS | import { BinanceKlineStreamRunner, filterEligibleBinanceKlineInstruments } from './binanceKlines'; |
| server.ts:22 | other | import { BinanceProviderHealthWriter, SqlBinanceHealthPersistence } from './binanceHealth'; |
| server.ts:65 | other | const BINANCE_RUNNERS_ENABLED = false; |
| server.ts:66 | other | const binanceActivationController: { activeSource: any; transition: (source: any) => Promise<void> } = { |
| server.ts:196 | REST | const BINANCE_EXCHANGE_INFO_URL = 'https://fapi.binance.com/fapi/v1/exchangeInfo'; |
| server.ts:197 | REST | const BINANCE_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines'; |
| server.ts:217 | other | const BINANCE_KLINE_MAX_LIMIT_PER_REQUEST = 1500; |
| server.ts:319 | other | binanceSymbol: string \| null; |
| server.ts:320 | failover | isBinanceFallbackEligible: boolean; |
| server.ts:331 | failover | source: 'MEXC' \| 'BINANCE' \| 'BINANCE_FALLBACK'; |
| server.ts:382 | other | binanceSymbol: string \| null; |
| server.ts:383 | failover | isBinanceFallbackEligible: boolean; |
| server.ts:396 | failover | source: 'MEXC' \| 'BINANCE' \| 'BINANCE_FALLBACK'; |
| server.ts:460 | other | interface BinanceSymbolInfo { |
| server.ts:515 | failover | // Step 5.9.2b: Failover State Machine, Persisted Primary, and Binance Stub |
| server.ts:543 | other | let currentPrimaryExchange: 'MEXC' \| 'BINANCE' = 'MEXC'; |
| server.ts:562 | failover | function resolveActiveBinanceSource(): 'BINANCE' \| 'BINANCE_FALLBACK' \| null { |
| server.ts:563 | other | if (!BINANCE_RUNNERS_ENABLED) return null; |
| server.ts:565 | other | if (currentPrimaryExchange === 'BINANCE') { |
| server.ts:566 | failover | return failoverUsingOtherExchange ? null : 'BINANCE'; |
| server.ts:568 | failover | return failoverUsingOtherExchange ? 'BINANCE_FALLBACK' : null; |
| server.ts:571 | other | async function syncBinanceLiveSource(action: string): Promise<void> { |
| server.ts:572 | other | if (!BINANCE_RUNNERS_ENABLED) { |
| server.ts:573 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC') { |
| server.ts:578 | discovery | const nextSource = resolveActiveBinanceSource(); |
| server.ts:580 | other | await binanceActivationController.transition(nextSource); |
| server.ts:581 | discovery | clearInactiveBinanceTickers(inMemoryTickers, nextSource); |
| server.ts:582 | other | console.log(`[BinanceLive] action=${action} source=${nextSource ?? 'INACTIVE'}`); |
| server.ts:583 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC') { |
| server.ts:587 | other | console.error('[BinanceLive] activation transition failed:', error); |
| server.ts:592 | other | async function loadPersistedPrimaryExchange(): Promise<'MEXC' \| 'BINANCE'> { |
| server.ts:603 | failover | (res.rows[0].primary_exchange === 'MEXC' \|\| res.rows[0].primary_exchange === 'BINANCE') |
| server.ts:605 | failover | currentPrimaryExchange = res.rows[0].primary_exchange as 'MEXC' \| 'BINANCE'; |
| server.ts:719 | failover | // Step 5.9.2b Item 2: Pre-check for Binance fallback eligibility |
| server.ts:720 | failover | async function checkBinanceFallbackEligibility(): Promise<{ eligible: boolean; reason?: string }> { |
| server.ts:723 | failover | `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';` |
| server.ts:727 | other | return { eligible: false, reason: 'no eligible active instruments with Binance symbol' }; |
| server.ts:740 | other | primaryExchange: 'MEXC' \| 'BINANCE'; |
| server.ts:841 | failover | log: `fallback blocked: ${preCheckReason \|\| 'is_binance_fallback_eligible pre-check failed'}`, |
| server.ts:933 | other | binanceSymbol: meta.binanceSymbol, |
| server.ts:934 | failover | isBinanceFallbackEligible: meta.isBinanceFallbackEligible, |
| server.ts:1119 | failover | const chk = await checkBinanceFallbackEligibility(); |
| server.ts:1230 | failover | await syncBinanceLiveSource(`FAILOVER_${step.nextState}`); |
| server.ts:1332 | other | preCheckReason: 'no eligible active instruments with Binance symbol', |
| server.ts:1812 | discovery | binance_symbol: string \| null; |
| server.ts:1813 | failover | is_binance_fallback_eligible: boolean; |
| server.ts:1821 | discovery | binance_symbol, |
| server.ts:1822 | failover | is_binance_fallback_eligible, |
| server.ts:1843 | discovery | binanceSymbol: row.binance_symbol ?? null, |
| server.ts:1844 | failover | isBinanceFallbackEligible: Boolean(row.is_binance_fallback_eligible && row.binance_symbol), |
| server.ts:2838 | other | binanceSymbol: meta?.binanceSymbol ?? null, |
| server.ts:2839 | failover | isBinanceFallbackEligible: Boolean(meta?.isBinanceFallbackEligible), |
| server.ts:3061 | REST | function mapTimeframeToBinanceInterval(tf: BackfillTimeframe): '4h' \| '1d' \| '1w' \| '1M' { |
| server.ts:3254 | REST | async function fetchBinanceKlinePage( |
| server.ts:3255 | other | binanceSymbol: string, |
| server.ts:3259 | other | limit = BINANCE_KLINE_MAX_LIMIT_PER_REQUEST |
| server.ts:3261 | REST | const interval = mapTimeframeToBinanceInterval(tf); |
| server.ts:3263 | other | symbol: binanceSymbol, |
| server.ts:3265 | other | limit: String(Math.min(limit, BINANCE_KLINE_MAX_LIMIT_PER_REQUEST)), |
| server.ts:3274 | REST | const url = `${BINANCE_KLINES_URL}?${params.toString()}`; |
| server.ts:3289 | REST | throw new Error('Unexpected Binance klines response'); |
| server.ts:3334 | failover | source: 'BINANCE_FALLBACK', |
| server.ts:3636 | failover | source: 'MEXC' \| 'BINANCE' \| 'BINANCE_FALLBACK'; |
| server.ts:4009 | discovery | binance_symbol: string \| null; |
| server.ts:4010 | failover | is_binance_fallback_eligible: boolean; |
| server.ts:4016 | discovery | i.binance_symbol, |
| server.ts:4017 | failover | i.is_binance_fallback_eligible |
| server.ts:4030 | discovery | binanceSymbol: r.binance_symbol ?? null, |
| server.ts:4031 | failover | isBinanceFallbackEligible: Boolean(r.is_binance_fallback_eligible && r.binance_symbol), |
| server.ts:4045 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4091 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4112 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4120 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4134 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4138 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4167 | discovery | selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC' && |
| server.ts:4180 | discovery | if (selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC') { |
| server.ts:4210 | discovery | selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC' |
| server.ts:4486 | other | last_attempt_exchange: 'MEXC' \| 'BINANCE' \| null; |
| server.ts:4488 | other | repair_source: 'MEXC' \| 'BINANCE' \| null; |
| server.ts:4658 | discovery | if (selectGapRepairSource(currentPrimaryExchange, resolveActiveBinanceSource()) === null) { |
| server.ts:4762 | other | if (repairSource === 'BINANCE') { |
| server.ts:4763 | discovery | const instRow = await db.query<{ binance_symbol: string \| null }>( |
| server.ts:4764 | discovery | `SELECT binance_symbol FROM instruments WHERE instrument_id = $1`, |
| server.ts:4767 | discovery | repairSymbol = instRow.rows[0]?.binance_symbol ?? null; |
| server.ts:4799 | discovery | resolveActiveBinanceSource(), |
| server.ts:4858 | other | if (repairSource === 'BINANCE') attemptedCount += 1; |
| server.ts:4871 | other | : repairSource === 'BINANCE' |
| server.ts:4872 | REST | ? await fetchBinanceKlinePage(repairSymbol, gap.timeframe, startSec * 1000, endSec * 1000) |
| server.ts:4887 | other | : (fetchError ? `BINANCE fetch error: ${fetchError}` : 'BINANCE fetch returned null (error)'); |
| server.ts:5001 | other | : `BINANCE fully repaired: inserted ${insertedForThisGap}/${gap.missing_candle_count} candles`; |
| server.ts:5024 | other | : `BINANCE partial: ${insertedForThisGap} of ${gap.missing_candle_count} filled`; |
| server.ts:5056 | other | repair_source = CASE WHEN $4::varchar(32) = 'BINANCE' THEN $4::varchar(32) ELSE repair_source END, |
| server.ts:5075 | other | repair_source = CASE WHEN $4::varchar(32) = 'BINANCE' THEN $4::varchar(32) ELSE repair_source END, |
| server.ts:5151 | discovery | const repairSource = selectGapRepairSource(currentPrimaryExchange, resolveActiveBinanceSource()); |
| server.ts:5153 | failover | const skippedReason = 'skipped: BINANCE_FALLBACK does not repair gaps'; |
| server.ts:5380 | REST | async function fetchBinanceEquivalenceMap(): Promise<{ |
| server.ts:5385 | other | const response = await fetch(BINANCE_EXCHANGE_INFO_URL, { |
| server.ts:5391 | REST | const reason = `Binance /fapi/v1/exchangeInfo returned HTTP ${response.status}; continuing with MEXC only.`; |
| server.ts:5396 | other | const body = (await response.json()) as { symbols?: BinanceSymbolInfo[] }; |
| server.ts:5398 | REST | const reason = 'Binance /fapi/v1/exchangeInfo returned unexpected payload; continuing with MEXC only.'; |
| server.ts:5423 | REST | const reason = `Binance /fapi/v1/exchangeInfo request failed (${msg}); continuing with MEXC only.`; |
| server.ts:5460 | REST | const binanceResult = await fetchBinanceEquivalenceMap(); |
| server.ts:5461 | other | const binanceMap = binanceResult.map; |
| server.ts:5467 | discovery | const activeBinanceSymbols: Array<string \| null> = []; |
| server.ts:5473 | discovery | const activeBinanceEligibles: boolean[] = []; |
| server.ts:5512 | other | let binanceSymbol: string \| null = null; |
| server.ts:5513 | failover | let isBinanceFallbackEligible = false; |
| server.ts:5515 | other | if (isEligibleActivePerp && binanceMap) { |
| server.ts:5517 | other | const matchedBinanceSymbol = binanceMap.get(lookupKey) ?? null; |
| server.ts:5518 | other | if (matchedBinanceSymbol) { |
| server.ts:5519 | other | binanceSymbol = matchedBinanceSymbol; |
| server.ts:5520 | failover | isBinanceFallbackEligible = true; |
| server.ts:5533 | discovery | binance_equivalence_checked: binanceMap !== null, |
| server.ts:5534 | other | binance_blocked_reason: binanceResult.blockedReason, |
| server.ts:5544 | discovery | activeBinanceSymbols.push(binanceSymbol); |
| server.ts:5550 | failover | activeBinanceEligibles.push(isBinanceFallbackEligible); |
| server.ts:5568 | discovery | binance_symbol, |
| server.ts:5579 | failover | is_binance_fallback_eligible, |
| server.ts:5588 | discovery | u.binance_symbol, |
| server.ts:5599 | failover | u.is_binance_fallback_eligible, |
| server.ts:5618 | discovery | binance_symbol, |
| server.ts:5624 | failover | is_binance_fallback_eligible, |
| server.ts:5630 | discovery | binance_symbol = CASE |
| server.ts:5631 | discovery | WHEN $12::boolean THEN EXCLUDED.binance_symbol |
| server.ts:5632 | discovery | ELSE instruments.binance_symbol |
| server.ts:5642 | failover | is_binance_fallback_eligible = CASE |
| server.ts:5643 | failover | WHEN $12::boolean THEN EXCLUDED.is_binance_fallback_eligible |
| server.ts:5644 | failover | ELSE instruments.is_binance_fallback_eligible |
| server.ts:5653 | discovery | activeBinanceSymbols, |
| server.ts:5659 | discovery | activeBinanceEligibles, |
| server.ts:5661 | other | binanceMap !== null, |
| server.ts:5673 | failover | is_binance_fallback_eligible = FALSE, |
| server.ts:5713 | failover | is_binance_fallback_eligible = FALSE, |
| server.ts:5842 | failover | source: 'MEXC' \| 'BINANCE' \| 'BINANCE_FALLBACK' \| 'MIXED' \| null; |
| server.ts:6051 | discovery | selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) !== 'MEXC' |
| server.ts:6077 | other | binanceSymbol: meta.binanceSymbol, |
| server.ts:6078 | failover | isBinanceFallbackEligible: meta.isBinanceFallbackEligible, |
| server.ts:6087 | other | binanceSymbol: meta.binanceSymbol, |
| server.ts:6088 | failover | isBinanceFallbackEligible: meta.isBinanceFallbackEligible, |
| server.ts:6203 | failover | source: 'MEXC' \| 'BINANCE' \| 'BINANCE_FALLBACK' = 'MEXC' |
| server.ts:6760 | discovery | selectBackfillSource(currentPrimaryExchange, resolveActiveBinanceSource()) === 'MEXC' && |
| server.ts:7167 | failover | source: 'MEXC' \| 'BINANCE_FALLBACK' \| 'TIINGO' \| 'TWELVEDATA'; |
| server.ts:7735 | failover | source: 'MEXC' \| 'BINANCE_FALLBACK' \| 'TIINGO' \| 'TWELVEDATA'; |
| server.ts:8054 | failover | source: 'MEXC' \| 'BINANCE_FALLBACK' \| 'TIINGO' \| 'TWELVEDATA'; |
| server.ts:10608 | other | if (primary !== 'MEXC' && primary !== 'BINANCE') { |
| server.ts:10610 | other | error: 'Invalid primary exchange. Must be "MEXC" or "BINANCE".', |
| server.ts:10679 | other | await syncBinanceLiveSource(`MANUAL_PRIMARY_${primary}`); |
| server.ts:10805 | other | currentPrimaryExchange = 'BINANCE'; |
| server.ts:10806 | other | const engineGuardResultWhenBinance = await runGapReconciliation(); |
| server.ts:10811 | other | engineGuardResultWhenBinance, |
| server.ts:11106 | other | binanceMappedResult, |
| server.ts:11107 | discovery | activeBinanceMappedResult, |
| server.ts:11112 | failover | byIsBinanceFallbackEligibleResult, |
| server.ts:11120 | failover | 'SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL' |
| server.ts:11123 | failover | "SELECT COUNT(*)::text AS count FROM instruments WHERE status = 'ACTIVE' AND is_binance_fallback_eligible = TRUE" |
| server.ts:11137 | failover | pool.query<{ is_binance_fallback_eligible: boolean; count: string }>( |
| server.ts:11138 | failover | 'SELECT is_binance_fallback_eligible, COUNT(*)::text AS count FROM instruments GROUP BY is_binance_fallback_eligible ORDER BY is_binance_fallback_eligible' |
| server.ts:11147 | discovery | binance_symbol, |
| server.ts:11158 | failover | is_binance_fallback_eligible, |
| server.ts:11194 | failover | const is_binance_fallback_eligible: Record<string, number> = {}; |
| server.ts:11195 | failover | for (const row of byIsBinanceFallbackEligibleResult.rows) { |
| server.ts:11196 | failover | is_binance_fallback_eligible[String(row.is_binance_fallback_eligible)] = Number(row.count); |
| server.ts:11202 | other | binanceMappedCount: Number(binanceMappedResult.rows[0]?.count ?? 0), |
| server.ts:11203 | discovery | activeBinanceMappedCount: Number(activeBinanceMappedResult.rows[0]?.count ?? 0), |
| server.ts:11208 | failover | is_binance_fallback_eligible, |
| server.ts:11215 | other | binanceMappedCount: 0, |
| server.ts:11216 | discovery | activeBinanceMappedCount: 0, |
| server.ts:11221 | failover | is_binance_fallback_eligible: {}, |
| server.ts:12309 | other | binanceMaxLimitPerRequest: BINANCE_KLINE_MAX_LIMIT_PER_REQUEST, |
