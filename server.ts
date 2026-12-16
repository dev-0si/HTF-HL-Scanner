import 'dotenv/config';
import { parse as parseDotenv } from 'dotenv';
import { AsyncLocalStorage } from 'node:async_hooks';
import { readFileSync } from 'node:fs';
import { monitorEventLoopDelay, performance } from 'node:perf_hooks';
import { fileURLToPath } from 'node:url';
import crypto from 'crypto';
import express from 'express';
import http from 'http';
import path from 'path';
import { Pool, PoolClient } from 'pg';
import { createServer as createViteServer } from 'vite';
import { WebSocket, WebSocketServer } from 'ws';
import {
  classifyEventOutcomePure,
  computeEventDistancePure,
  evaluateTickCrossPure,
} from './src/events/eventLogic.ts';
import { calculateMetricTrend, calculateOpenInterestTrend } from './src/services/openInterestTrend.ts';
import { mergeBulkTickerMetrics } from './src/services/mexcTickerMetrics.ts';
import { bootstrapTiingoFxFeed, getFxInstrumentCatalog, getLatestFxQuote, getTiingoFxFeedSnapshot } from './src/fx/tiingoFxFeed.ts';
import { fetchTiingoFxHistory } from './src/fx/fxCandleService.ts';

const fxChartCandleCache = new Map<string, { expiresAt: number; candles: Array<Record<string, unknown>> }>();

// dotenv/config reads from process.cwd(); also resolve the project .env beside
// this server entry point so launches from another working directory still load
// the local Tiingo token. A non-empty process environment value keeps priority.
if (!process.env.TIINGO_API_TOKEN?.trim()) {
  try {
    const serverEnvPath = fileURLToPath(new URL('./.env', import.meta.url));
    const serverEnv = parseDotenv(readFileSync(serverEnvPath));
    if (serverEnv.TIINGO_API_TOKEN?.trim()) {
      process.env.TIINGO_API_TOKEN = serverEnv.TIINGO_API_TOKEN.trim();
    }
  } catch {
    // Keep optional provider credentials optional when no local .env is present.
  }
}
import type {
  FinalEventOutcome,
  PureCrossDetectorState,
  ReferenceSide,
} from './src/events/eventLogic.ts';
const PORT = 3000;
const WS_PATH = '/api/v1/ws';
const COLLECTOR_LOCK_ID = 104729;
let scannerRunCounter = 0;
type ScannerMexcInterval = 'Min1' | 'Min60' | 'Hour4' | 'Day1' | 'Week1' | 'Month1';
type ScannerMexcRequestMetrics = { totalRequests: number; byInterval: Record<ScannerMexcInterval, number> };
const scannerMexcRequestMetricsContext = new AsyncLocalStorage<ScannerMexcRequestMetrics>();

async function fetchScannerMexcRest(interval: ScannerMexcInterval, url: string, options: RequestInit): Promise<Response> {
  try {
    return await fetch(url, options);
  } finally {
    const metrics = scannerMexcRequestMetricsContext.getStore();
    if (metrics) {
      metrics.totalRequests += 1;
      metrics.byInterval[interval] += 1;
    }
  }
}

export const ALLOWED_WS_EVENT_TYPES = [
  'EVENT_CREATED',
  'EVENT_UPDATED',
  'EVENT_REMOVED',
  'CLUSTER_CREATED',
  'CLUSTER_UPDATED',
  'CLUSTER_REMOVED',
  'PROVIDER_STATUS_CHANGED',
  'DATA_QUALITY_CHANGED',
  'SYSTEM_STATUS_CHANGED',
] as const;

export type ScannerWsEventType = (typeof ALLOWED_WS_EVENT_TYPES)[number];

export interface ScannerWsMessage<T = unknown> {
  type: ScannerWsEventType;
  payload: T;
  timestamp: string;
}

type ScanDiagEndpoint = 'Min1' | 'Min60' | 'Hour4' | 'Day1' | 'Week1' | 'Month1';
type ScanDiagState = {
  runId: string;
  requests: Map<ScanDiagEndpoint, Array<{ latencyMs: number; status: number }>>;
  neonWrites: Array<{ name: string; latencyMs: number }>;
};
let activeScanDiagnostics: ScanDiagState | null = null;
function recordScanDiagRequest(endpoint: ScanDiagEndpoint, status: number, latencyMs: number, response?: Response): void {
  if (!activeScanDiagnostics || process.env.SCAN_DIAG !== '1') return;
  const requests = activeScanDiagnostics.requests.get(endpoint) ?? [];
  requests.push({ latencyMs, status });
  activeScanDiagnostics.requests.set(endpoint, requests);
  console.log(`[Scanner][SCAN_DIAG] request endpoint=${endpoint} status=${status || 'NO_RESPONSE'} latency_ms=${latencyMs}`);
  if (!response) return;
  const headers: Array<[string, string]> = [];
  response.headers.forEach((value, name) => {
    if (/rate|limit/i.test(name) || name.toLowerCase() === 'retry-after') headers.push([name, value]);
  });
  if (status === 429 || headers.length > 0) {
    console.log(`[Scanner][SCAN_DIAG] rate_limit endpoint=${endpoint} status=${status} headers=${JSON.stringify(headers)}`);
  }
}
function percentile(values: number[], p: number): number | null {
  if (values.length === 0) return null;
  const sorted = [...values].sort((a, b) => a - b);
  return sorted[Math.ceil(p * sorted.length) - 1];
}
async function timeScanNeonWrite<T>(name: string, operation: () => Promise<T>): Promise<T> {
  const startedAtMs = Date.now();
  try {
    return await operation();
  } finally {
    if (activeScanDiagnostics && process.env.SCAN_DIAG === '1') {
      const latencyMs = Date.now() - startedAtMs;
      activeScanDiagnostics.neonWrites.push({ name, latencyMs });
      console.log(`[Scanner][SCAN_DIAG] neon_write name=${name} latency_ms=${latencyMs}`);
    }
  }
}

const pool = new Pool({
  connectionString: process.env.DATABASE_URL || undefined,
  max: 10,
  idleTimeoutMillis: 30_000,
  connectionTimeoutMillis: 10_000,
  // Neon may take longer than 20 seconds to return the full reference-candle
  // cache during bootstrap; aborting that read prevents all MEXC sockets from
  // starting and leaves the crypto feed unavailable.
  query_timeout: 60_000,
});
async function retryActiveEventInsert<T>(operation: () => Promise<T>): Promise<T> {
  let lastError: unknown;
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      return await operation();
    } catch (err) {
      lastError = err;
      if (attempt < 3) await new Promise((resolve) => setTimeout(resolve, attempt * 500));
    }
  }
  throw lastError;
}
const SCANNER_PG_CONNECTION_ERROR_CODES = new Set(['ECONNRESET', 'ETIMEDOUT', '57P01']);
function attachScannerPgClientError(client: PoolClient): () => void {
  const listener = (err: Error & { code?: string }) => {
    console.warn(`[Scanner] pg client error: ${err.code ?? 'UNKNOWN'} ${err.message}`);
  };
  client.on('error', listener);
  return () => client.removeListener('error', listener);
}
function isScannerPgConnectionError(err: unknown): boolean {
  return typeof err === 'object' && err !== null && 'code' in err &&
    SCANNER_PG_CONNECTION_ERROR_CODES.has(String((err as { code?: unknown }).code));
}
process.on('unhandledRejection', (reason) => {
  console.error('[Scanner] unhandledRejection:', reason);
  if (!isScannerPgConnectionError(reason)) process.exit(1);
});
process.on('uncaughtException', (err) => {
  console.error('[Scanner] uncaughtException:', err);
  if (!isScannerPgConnectionError(err)) process.exit(1);
});
let scannerThresholdSettingsReady = false;
pool.on('error', (err) => {
  console.warn('[DB] Unexpected error on idle client:', err.message);
});

function deriveDirectDatabaseUrl(rawUrl: string | undefined): string | undefined {
  if (!rawUrl || rawUrl.trim().length === 0) {
    return undefined;
  }
  try {
    const parsed = new URL(rawUrl.trim());
    parsed.hostname = parsed.hostname.replace(/-pooler(?=\.|$)/i, '');
    return parsed.toString();
  } catch {
    return rawUrl.trim().replace(/-pooler(?=\.)/i, '');
  }
}

const collectorLockConnectionString =
  typeof process.env.DATABASE_URL_DIRECT === 'string' &&
    process.env.DATABASE_URL_DIRECT.trim().length > 0
    ? process.env.DATABASE_URL_DIRECT.trim()
    : deriveDirectDatabaseUrl(process.env.DATABASE_URL);

const collectorLockPool = new Pool({
  connectionString: collectorLockConnectionString || undefined,
  max: 2,
  connectionTimeoutMillis: 10_000,
  query_timeout: 15_000,
});
collectorLockPool.on('error', (err) => {
  console.warn('[DB] Unexpected error on idle lock client:', err.message);
});

const wss = new WebSocketServer({ noServer: true });
wss.on('connection', (client, request) => {
  console.log(`[PriceDiag] server_ws_client_added set_size=${wss.clients.size} path=${new URL(request.url ?? '/', `http://${request.headers.host ?? 'localhost'}`).pathname} at=${new Date().toISOString()}`);
  client.on('close', (code, reason) => console.warn(`[PriceDiag] server_ws_client_removed set_size=${wss.clients.size} code=${code} reason=${reason.toString()} at=${new Date().toISOString()}`));
});

const priceDiagTotals = new Map<string, number>();
const priceDiagLastLoggedAt = new Map<string, number>();
const priceDiagSourceCounts = new Map<string, number>();
const priceDiagSourceLastMessageAt = new Map<string, string>();
const priceDiagReasonTotals = { collector_inactive: 0, symbol_excluded: 0, no_active_event: 0, no_ref_candle: 0, value_unchanged: 0, dirty_set: 0 };
const priceDiagLastDirtyAtMsByEventId = new Map<string, number>();
let priceDiagRandomTrackedSymbol: string | null = null;
function logPriceDiag(key: string, increment: number, details: string): void {
  const count = (priceDiagTotals.get(key) ?? 0) + increment;
  priceDiagTotals.set(key, count);
  const nowMs = Date.now();
  if (nowMs - (priceDiagLastLoggedAt.get(key) ?? 0) < 5000) return;
  priceDiagLastLoggedAt.set(key, nowMs);
  console.log(`[PriceDiag] ${key} count=${count} ${details}`);
}

function recordPriceDiagSource(key: string, increment: number, timestamp: string): void {
  priceDiagSourceCounts.set(key, (priceDiagSourceCounts.get(key) ?? 0) + increment);
  priceDiagSourceLastMessageAt.set(key, timestamp);
}

function logFixedSymbolPriceDiag(): void {
  const activeEvents = Array.from(activeEventsById.values());
  let armedActiveEvents = 0;
  for (const event of activeEvents) {
    const refCandle = referenceCandlesCache.get(`${event.instrument_id}|${event.timeframe}`);
    if (!refCandle) continue;
    const lifecycleKey = makeLifecycleKey(
      event.instrument_id,
      event.timeframe,
      refCandle.referenceCandleCloseTimeMs,
      event.reference_side
    );
    if (activeEventsByLifecycleKey.get(lifecycleKey)?.event_id === event.event_id) {
      armedActiveEvents += 1;
    }
  }
  logPriceDiag(
    'active_event_reference_counts',
    1,
    `active=${activeEvents.length} armed=${armedActiveEvents} unarmed=${activeEvents.length - armedActiveEvents} no_ref_ticks=${priceDiagReasonTotals.no_ref_candle} checked_ticks=${priceDiagTotals.get('price_update_reasons') ?? 0}`
  );

  const tracked = Array.from(trackedKlineSymbols);
  if (!priceDiagRandomTrackedSymbol || !tracked.includes(priceDiagRandomTrackedSymbol)) {
    priceDiagRandomTrackedSymbol = tracked.length > 0 ? tracked[Math.floor(Math.random() * tracked.length)] : null;
  }
  const symbols = ['BTC_USDT', 'ETH_USDT', priceDiagRandomTrackedSymbol ?? 'NO_TRACKED_SYMBOL'];
  const snapshots = symbols.map((symbol) => {
    const instrumentId = activeInstrumentsByMexcSymbol.get(symbol)?.instrumentId;
    const ticker = instrumentId ? inMemoryTickers.get(instrumentId) : undefined;
    const events = instrumentId
      ? Array.from(activeEventsById.values()).filter((item) => item.instrument_id === instrumentId)
      : [];
    return {
      symbol,
      ticker_lastPrice: ticker?.lastPrice ?? null,
      event_current_price: events[0]?.current_price ?? null,
      last_dirty_set_at: events[0]
        ? (priceDiagLastDirtyAtMsByEventId.get(events[0].event_id)
          ? new Date(priceDiagLastDirtyAtMsByEventId.get(events[0].event_id)!).toISOString()
          : null)
        : null,
      active_events: events.map((event) => {
        const refCandle = referenceCandlesCache.get(`${event.instrument_id}|${event.timeframe}`);
        const lifecycleKey = refCandle
          ? makeLifecycleKey(event.instrument_id, event.timeframe, refCandle.referenceCandleCloseTimeMs, event.reference_side)
          : null;
        return {
          event_id: event.event_id,
          timeframe: event.timeframe,
          has_reference_candle: refCandle !== undefined,
          armed: lifecycleKey !== null && activeEventsByLifecycleKey.get(lifecycleKey)?.event_id === event.event_id,
          current_price: event.current_price,
          last_dirty_set_at: priceDiagLastDirtyAtMsByEventId.get(event.event_id)
            ? new Date(priceDiagLastDirtyAtMsByEventId.get(event.event_id)!).toISOString()
            : null,
        };
      }),
    };
  });
  logPriceDiag('fixed_symbol_prices', 1, JSON.stringify(snapshots));
}

export function broadcastScannerMessage<T = unknown>(
  type: ScannerWsEventType,
  payload: T
): number {
  const message: ScannerWsMessage<T> = {
    type,
    payload,
    timestamp: new Date().toISOString(),
  };
  const serialized = JSON.stringify(message);
  let sentCount = 0;

  for (const client of wss.clients) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(serialized);
      sentCount += 1;
    }
  }

  if (type === 'EVENT_UPDATED') logPriceDiag('server_broadcast', 1, `connected=${wss.clients.size} sent=${sentCount}`);

  return sentCount;
}

let collectorLockClient: PoolClient | null = null;
let collectorLockKeepaliveInterval: NodeJS.Timeout | null = null;
let collectorActive = false;
let collectorBootstrapping = false;
let startupEventReconciliationReady = false;
let collectorShuttingDown = false;
let contractDiscoveryInterval: NodeJS.Timeout | null = null;
let liquiditySnapshotInterval: NodeJS.Timeout | null = null;
let derivedHtfBoundaryTimeout: NodeJS.Timeout | null = null;
let mexcPriceWs: WebSocket | null = null;
let mexcPriceWsSubscribeSent = false;
let mexcPriceWsSubscribeSentAt: string | null = null;
let mexcPricePingInterval: NodeJS.Timeout | null = null;
let priceDiagInterval: NodeJS.Timeout | null = null;
let priceDiagNextExpectedTickMs = 0;
let mexcPriceStaleTimer: NodeJS.Timeout | null = null;
let mexcPriceReconnectTimeout: NodeJS.Timeout | null = null;
let mexcPriceReconnectAttempts = 0;
let mexcPriceLastUsableAt: Date | null = null;
let mexcPriceSessionCounter = 0;
let mexcPriceCurrentSessionId: string | null = null;
const subscribedDealSymbols = new Set<string>();
const recentDealPricesBySymbol = new Map<string, { price: number; receivedAtMs: number }>();
let lastMexcDealSubscriptionSyncAtMs = 0;
let mexcDealSubscriptionAckCount = 0;
let mexcDealSubscriptionErrorCount = 0;
let mexcDealMessageCount = 0;
let mexcDealLastMessageAt: string | null = null;
let mexcDealLastErrorLogAtMs = 0;

let mexcDepthWs: WebSocket | null = null;
let mexcDepthPingInterval: NodeJS.Timeout | null = null;
let mexcDepthStaleTimer: NodeJS.Timeout | null = null;
let mexcDepthReconnectTimeout: NodeJS.Timeout | null = null;
let mexcDepthReconnectAttempts = 0;
let mexcDepthLastUsableAt: Date | null = null;
let mexcDepthSessionCounter = 0;
let mexcDepthCurrentSessionId: string | null = null;

let mexcKlineWs: WebSocket | null = null;
let mexcKlinePingInterval: NodeJS.Timeout | null = null;
let mexcKlineHealthEvalInterval: NodeJS.Timeout | null = null;
let mexcKlineReconnectTimeout: NodeJS.Timeout | null = null;
let mexcKlineSubPacingTimer: NodeJS.Timeout | null = null;
let mexcKlineReconnectAttempts = 0;
let mexcKlineSessionCounter = 0;
let mexcKlineCurrentSessionId: string | null = null;
let simulatedKlineWsDown = false;

function terminateWebSocketQuietly(ws: WebSocket | null): void {
  if (!ws) return;
  try {
    ws.removeAllListeners();
    // ws.terminate() aborts the handshake when CONNECTING and emits an error
    // asynchronously. Keep a handler attached after removing runtime listeners.
    ws.on('error', () => {});
    ws.terminate();
  } catch {
    // Teardown is best-effort; a closing socket must not crash the process.
  }
}

const MEXC_CONTRACT_DETAIL_URL = 'https://contract.mexc.com/api/v1/contract/detail';
const MEXC_CONTRACT_TICKER_URL = 'https://contract.mexc.com/api/v1/contract/ticker';
const MEXC_CONTRACT_DEPTH_BASE_URL = 'https://contract.mexc.com/api/v1/contract/depth';
const MEXC_CONTRACT_KLINE_BASE_URL = 'https://contract.mexc.com/api/v1/contract/kline';
const MEXC_FUTURES_WS_URL = 'wss://contract.mexc.com/edge';
const CONTRACT_DISCOVERY_INTERVAL_MS = 15 * 60 * 1000;
const LIQUIDITY_SNAPSHOT_INTERVAL_MS = 60 * 1000;
const LIQUIDITY_SNAPSHOT_RETENTION_HOURS = 24;
const MEXC_PING_INTERVAL_MS = 20 * 1000;

// PRD Section 10.3, 10.4, 10.7, 36 Depth constants:
const MAX_DEPTH_SUBSCRIBED_SYMBOLS = 100;
const DEPTH_BOOK_LEVELS = 10;
const DEPTH_FRESHNESS_THRESHOLD_MS = 5 * 1000;

// Step 5.5a & 5.5b K-line backfill & derived calendar HTF constants:
const BACKFILL_TIMEFRAMES = ['4H', 'D', 'W', 'M'] as const;
type BackfillTimeframe = (typeof BACKFILL_TIMEFRAMES)[number];
const DERIVED_CALENDAR_TIMEFRAMES = ['3M', '6M', '1Y'] as const;
type DerivedCalendarTimeframe = (typeof DERIVED_CALENDAR_TIMEFRAMES)[number];
const ALL_CANDLE_TIMEFRAMES = ['4H', 'D', 'W', 'M', '3M', '6M', '1Y'] as const;
const KLINE_BACKFILL_MAX_CANDLES_4H_D_W = 500;
const KLINE_NO_HISTORY_RECHECK_INTERVAL_MS = 24 * 60 * 60 * 1000;
const MEXC_KLINE_MAX_POINTS_PER_REQUEST = 2000;
const KLINE_BACKFILL_MAX_PAGES_PER_TF = 30;
const KLINE_BACKFILL_CONCURRENCY = 2;
const KLINE_BACKFILL_MIN_INTERVAL_MS = 110; // ~9 req/sec (under MEXC's 20 req/2s limit for /api/v1/contract/kline/{symbol})

// Step 5.6 Live K-line WebSocket & Rollup constants (TEST VALUES, configurable, PRD 14.4 style):
const MEXC_KLINE_INTERVALS = ['Hour4', 'Day1', 'Week1', 'Month1'] as const;
type MexcKlineInterval = (typeof MEXC_KLINE_INTERVALS)[number];
const KLINE_WS_SUB_PACING_PER_SEC = 25;
const KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS = 30 * 1000;
const KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS = 30 * 1000;
const KLINE_CLOSE_REST_CONFIRM_MAX_TRIES = 3;
const KLINE_CLOSE_EVENTS_RING_BUFFER_MAX = 50;
const KLINE_INTERVAL_STALE_MINIMUM_TIMEOUT_MS = 30 * 1000;
const KLINE_INTERVAL_EXPECTED_UPDATE_MS = 10 * 1000;
const KLINE_INTERVAL_STALE_MULTIPLIER = 3;
const KLINE_INTERVAL_STALE_AFTER_MS = Math.max(
  KLINE_INTERVAL_STALE_MINIMUM_TIMEOUT_MS,
  KLINE_INTERVAL_EXPECTED_UPDATE_MS * KLINE_INTERVAL_STALE_MULTIPLIER
); // 30s
const KLINE_SYMBOL_STALE_MINIMUM_TIMEOUT_MS = 60 * 1000;
const KLINE_SYMBOL_EXPECTED_UPDATE_MS = 20 * 1000;
const KLINE_SYMBOL_STALE_MULTIPLIER = 3;
const KLINE_SYMBOL_STALE_AFTER_MS = Math.max(
  KLINE_SYMBOL_STALE_MINIMUM_TIMEOUT_MS,
  KLINE_SYMBOL_EXPECTED_UPDATE_MS * KLINE_SYMBOL_STALE_MULTIPLIER
); // 60s

// Starting values (OUR CHOICE, not locked in PRD):
const COLLECTOR_LOCK_RETRY_INTERVAL_MS = 2 * 1000;
const COLLECTOR_LOCK_RETRY_MAX_MS = 60 * 1000;
const COLLECTOR_LOCK_BACKGROUND_RETRY_INTERVAL_MS = 10 * 1000;
const COLLECTOR_LOCK_KEEPALIVE_INTERVAL_MS = 30 * 1000;
const COLLECTOR_LOG_RING_BUFFER_MAX = 200;
const MEXC_PRICE_WS_STALE_MS = 15 * 1000;
const MEXC_DEPTH_WS_STALE_MS = 5 * 1000;
const MEXC_WS_BACKOFF_BASE_MS = 1000;
const MEXC_WS_BACKOFF_MAX_MS = 30 * 1000;
const MEXC_WS_UNAVAILABLE_FAILURE_THRESHOLD = 5;
const DEPTH_REST_RECOVERY_MAX_RETRIES = 3;
const DEPTH_REST_RECOVERY_CONCURRENCY = 2;
const DEPTH_REST_RECOVERY_MIN_INTERVAL_MS = 250; // Max 4 REST depth requests/sec (8 per 2s < MEXC 10 req/2s limit)
const DEPTH_REST_RECOVERY_PER_SYMBOL_COOLDOWN_MS = 5000;

export interface CollectorLogEntry {
  seq: number;
  timestamp: string;
  event: string;
  message: string;
}

const collectorLogBuffer: CollectorLogEntry[] = [];
let collectorLogSeq = 0;

function sanitizeLogText(text: string): string {
  let sanitized = text;
  const dbUrl = process.env.DATABASE_URL?.trim();
  const dbDirectUrl = process.env.DATABASE_URL_DIRECT?.trim();
  const derivedDirectUrl = collectorLockConnectionString?.trim();
  if (dbUrl) {
    sanitized = sanitized.split(dbUrl).join('[REDACTED]');
  }
  if (dbDirectUrl) {
    sanitized = sanitized.split(dbDirectUrl).join('[REDACTED]');
  }
  if (derivedDirectUrl) {
    sanitized = sanitized.split(derivedDirectUrl).join('[REDACTED]');
  }
  sanitized = sanitized.replace(/postgres(?:ql)?:\/\/[^\s"']+/gi, '[REDACTED]');
  return sanitized;
}

function appendCollectorLog(
  event: string,
  message: string,
  level: 'info' | 'warn' = 'info'
): void {
  const safeMessage = sanitizeLogText(message);
  collectorLogSeq += 1;
  collectorLogBuffer.push({
    seq: collectorLogSeq,
    timestamp: new Date().toISOString(),
    event,
    message: safeMessage,
  });
  if (collectorLogBuffer.length > COLLECTOR_LOG_RING_BUFFER_MAX) {
    collectorLogBuffer.splice(0, collectorLogBuffer.length - COLLECTOR_LOG_RING_BUFFER_MAX);
  }
  if (level === 'warn') {
    console.warn(`[Collector] ${safeMessage}`);
  } else {
    console.log(`[Collector] ${safeMessage}`);
  }
}

// Other quote assets (e.g., 'USDC', 'USD') can be added here later.
const ALLOWED_QUOTE_ASSETS = ['USDT'];

function isExcludedStockSymbol(baseOrMexcSymbol: string | null | undefined): boolean {
  return (baseOrMexcSymbol ?? '').trim().toUpperCase().includes('STOCK');
}

interface KlineTrackingCandidate {
  instrumentId: string;
  mexcSymbol: string;
  isPerpetual: boolean;
}

function selectTrackedKlineCandidates(candidates: KlineTrackingCandidate[]): KlineTrackingCandidate[] {
  const selected = candidates.filter((candidate) =>
    candidate.isPerpetual &&
    !isExcludedStockSymbol(candidate.mexcSymbol)
  );
  console.log(`[Track] candidates=${candidates.length} selected=${selected.length}`);
  return selected;
}

interface ActiveInstrumentMeta {
  instrumentId: string;
  displaySymbol: string;
  mexcSymbol: string;
  isPerpetual: boolean;
  contractSize: number | null;
}

interface InMemoryTickerState {
  instrumentId: string;
  mexcSymbol: string;
  lastPrice: number;
  volume24: number;
  amount24: number;
  holdVol: number | null;
  source: 'MEXC';
  updatedAt: Date;
}

interface InMemoryOrderBookLevel {
  price: number;
  volumeContracts: number;
}

interface InMemoryDepthDeltaItem {
  asks: Array<[number, number, number?]>;
  bids: Array<[number, number, number?]>;
  begin: number;
  end: number;
  version: number;
  cts: number;
}

interface InMemoryOrderBookState {
  instrumentId: string;
  mexcSymbol: string;
  bids: InMemoryOrderBookLevel[]; // Top 10 sorted price DESC
  asks: InMemoryOrderBookLevel[]; // Top 10 sorted price ASC
  version: number | null;
  lastUpdatedAt: Date | null;
  isValid: boolean;
  isRecovering: boolean;
  recoveryAttempts: number;
  recoveryCount: number;
  lastRecoveryAtMs: number;
  lastRecoveryReason: string | null;
  pendingDeltas: InMemoryDepthDeltaItem[];
}

// Keyed by mexc_symbol (e.g., 'BTC_USDT') for ACTIVE instruments only
const activeInstrumentsByMexcSymbol = new Map<string, ActiveInstrumentMeta>();
// Keyed by instrument_id (e.g., 'CRYPTO:BTC_USDT_PERP') for ACTIVE instruments only
const inMemoryTickers = new Map<string, InMemoryTickerState>();
// Keyed by mexc_symbol (e.g., 'BTC_USDT') for currently depth-subscribed symbols (max 100)
const subscribedDepthSymbols = new Set<string>();
const inMemoryOrderBooks = new Map<string, InMemoryOrderBookState>();
const depthRecoveryQueue: Array<{ mexcSymbol: string; reason: string }> = [];
const depthRecoveryQueuedSymbols = new Set<string>();
let activeDepthRecoveryWorkers = 0;
let nextAllowedDepthRestFetchMs = 0;
let totalRestBookRecoveries = 0;

// Step 5.5a K-line backfill queue & state
interface BackfillCandidate {
  instrumentId: string;
  mexcSymbol: string;
}

interface NormalizedKlineBar {
  openTimeMs: number;
  closeTimeMs: number;
  openPrice: number;
  highPrice: number;
  lowPrice: number;
  closePrice: number;
  volumeContracts: number | null;
  turnoverUsd: number | null;
  isCompleted: boolean;
  source: 'MEXC';
}

const fullyBackfilledInstrumentTimeframes = new Set<string>();
interface NoHistoryYetState {
  lastCheckedAtMs: number;
  boundaryCheckedMs: number;
}
const noHistoryYetByInstrumentTimeframe = new Map<string, NoHistoryYetState>();
const klineBackfillQueue: BackfillCandidate[] = [];
const klineBackfillQueuedInstruments = new Set<string>();
let klineBackfillPaused = false;
let activeKlineBackfillWorkers = 0;
let nextAllowedKlineRestFetchMs = 0;
let klineBackfillCompletedInstrumentsCount = 0;
let klineBackfillTotalQueuedCount = 0;
let klineBackfillLastRunAt: string | null = null;

async function acquireKlineRestRateLimitSlot(): Promise<void> {
  const now = Date.now();
  const scheduledAt = Math.max(now, nextAllowedKlineRestFetchMs);
  nextAllowedKlineRestFetchMs = scheduledAt + KLINE_BACKFILL_MIN_INTERVAL_MS;
  const waitMs = scheduledAt - now;
  if (waitMs > 0) {
    await new Promise((r) => setTimeout(r, waitMs));
  }
}

async function acquireDepthRestRateLimitSlot(): Promise<void> {
  const now = Date.now();
  const scheduledAt = Math.max(now, nextAllowedDepthRestFetchMs);
  nextAllowedDepthRestFetchMs = scheduledAt + DEPTH_REST_RECOVERY_MIN_INTERVAL_MS;
  const waitMs = scheduledAt - now;
  if (waitMs > 0) {
    await new Promise((r) => setTimeout(r, waitMs));
  }
}

interface MexcContractDetail {
  symbol?: string;
  baseCoin?: string;
  quoteCoin?: string;
  settleCoin?: string;
  contractSize?: number | string;
  futureType?: number;
  state?: number;
  apiAllowed?: boolean;
  priceScale?: number;
  volScale?: number;
  amountScale?: number;
  priceUnit?: number | string;
  volUnit?: number | string;
  maxLeverage?: number;
  typeLabel?: unknown;
  tagIdList?: unknown;
}

interface MexcTickerItem {
  symbol?: string;
  lastPrice?: number | string;
  volume24?: number | string;
  amount24?: number | string;
  holdVol?: number | string;
  timestamp?: number;
}

const INITIAL_MEXC_COMPONENTS: ReadonlyArray<{
  component: string;
  timeframe: string | null;
}> = [
    { component: 'REST', timeframe: null },
    { component: 'PRICE_WS', timeframe: null },
    { component: 'DEPTH_WS', timeframe: null },
    { component: 'KLINE_4H', timeframe: '4H' },
    { component: 'KLINE_D', timeframe: 'D' },
    { component: 'KLINE_W', timeframe: 'W' },
    { component: 'KLINE_M', timeframe: 'M' },
    { component: 'KLINE_3M', timeframe: '3M' },
    { component: 'KLINE_6M', timeframe: '6M' },
    { component: 'KLINE_1Y', timeframe: '1Y' },
  ];

const DERIVED_KLINE_COMPONENTS: ReadonlyArray<{
  component: 'KLINE_3M' | 'KLINE_6M' | 'KLINE_1Y';
  timeframe: DerivedCalendarTimeframe;
}> = [
    { component: 'KLINE_3M', timeframe: '3M' },
    { component: 'KLINE_6M', timeframe: '6M' },
    { component: 'KLINE_1Y', timeframe: '1Y' },
  ];

interface CachedProviderHealthRow {
  health_id: string;
  provider: string;
  component: string;
  timeframe: string | null;
  health_state: string;
  provider_session_id: string | null;
  last_usable_event_at: string | null;
  reconnect_count: number;
  error_reason: string | null;
  recorded_at: string;
}

const cachedMexcHealthByComponent = new Map<string, CachedProviderHealthRow>();
const lastMexcHealthDbWriteMsByComponent = new Map<string, number>();
const mexcHealthWriteInFlightByComponent = new Set<string>();
const MEXC_HEALTH_HEARTBEAT_DB_INTERVAL_MS = 10_000;

let lastMexcKlineError: string | null = null;
function getLastMexcKlineError(): string | null {
  return lastMexcKlineError;
}

async function ensureScannerThresholdSettingsStorage(): Promise<void> {
  await pool.query(`
    ALTER TABLE scanner_settings
      ADD COLUMN IF NOT EXISTS liquidity_threshold NUMERIC
        CHECK (liquidity_threshold IS NULL OR liquidity_threshold > 0),
      ADD COLUMN IF NOT EXISTS oi_threshold NUMERIC
        CHECK (oi_threshold IS NULL OR oi_threshold > 0),
      ADD COLUMN IF NOT EXISTS turnover_threshold NUMERIC
        CHECK (turnover_threshold IS NULL OR turnover_threshold > 0)
  `);
  await pool.query(`
    INSERT INTO scanner_settings (setting_id)
    VALUES (1)
    ON CONFLICT (setting_id) DO NOTHING
  `);
}

function parseThresholdSetting(value: unknown): { valid: boolean; value: number | null } {
  if (value === null || (typeof value === 'string' && value.trim() === '')) {
    return { valid: true, value: null };
  }
  if (typeof value !== 'number' || !Number.isFinite(value) || value <= 0) {
    return { valid: false, value: null };
  }
  return { valid: true, value };
}

interface ScannerThresholdSettings {
  liquidityThreshold: number | null;
  oiThreshold: number | null;
  turnoverThreshold: number | null;
}

async function readScannerThresholdSettings(): Promise<ScannerThresholdSettings> {
  const result = await pool.query<{
    liquidity_threshold: string | null;
    oi_threshold: string | null;
    turnover_threshold: string | null;
  }>(`
    SELECT liquidity_threshold::text, oi_threshold::text, turnover_threshold::text
    FROM scanner_settings
    WHERE setting_id = 1
  `);
  const row = result.rows[0];
  if (!row) throw new Error('Threshold settings row is unavailable.');
  return {
    liquidityThreshold: row.liquidity_threshold === null ? null : Number(row.liquidity_threshold),
    oiThreshold: row.oi_threshold === null ? null : Number(row.oi_threshold),
    turnoverThreshold: row.turnover_threshold === null ? null : Number(row.turnover_threshold),
  };
}

function qualifiesByScannerThresholds(
  settings: ScannerThresholdSettings,
  metrics: { liquidityAmountUsd: number | null; openInterestUsd: number | null; turnover24hUsd: number | null }
): boolean {
  return (
    metrics.liquidityAmountUsd !== null && metrics.liquidityAmountUsd >= (settings.liquidityThreshold ?? 100_000) &&
    metrics.openInterestUsd !== null && metrics.openInterestUsd >= (settings.oiThreshold ?? 100_000) &&
    metrics.turnover24hUsd !== null && metrics.turnover24hUsd >= (settings.turnoverThreshold ?? 100_000)
  );
}

function scannerThresholdQualificationSql(alias: string): string {
  return `EXISTS (
    SELECT 1 FROM scanner_settings ss
    WHERE ss.setting_id = 1 AND (
      COALESCE(${alias}.bid_depth_10_usd, 0) + COALESCE(${alias}.ask_depth_10_usd, 0) >= COALESCE(ss.liquidity_threshold, 100000)
      AND ${alias}.open_interest_usd >= COALESCE(ss.oi_threshold, 100000)
      AND COALESCE(${alias}.turnover_24h_usd, ${alias}.volume_24h_contracts) >= COALESCE(ss.turnover_threshold, 100000)
    )
  )`;
}

// Step 5.9.2b Item 2: Reset on restart
async function syncDerivedCalendarKlinesHealthFromM(): Promise<void> {
  try {
    const mRes = await pool.query<CachedProviderHealthRow>(
      `
        SELECT
          health_id,
          provider,
          component,
          timeframe,
          health_state,
          provider_session_id,
          last_usable_event_at,
          reconnect_count,
          error_reason,
          recorded_at
        FROM provider_health
        WHERE provider = 'MEXC' AND component = 'KLINE_M'
        ORDER BY recorded_at DESC
        LIMIT 1
      `
    );
    const mRow = mRes.rows[0];
    if (!mRow) return;
    cachedMexcHealthByComponent.set('KLINE_M', mRow);

    for (const derived of DERIVED_KLINE_COMPONENTS) {
      const existingRes = await pool.query<CachedProviderHealthRow>(
        `
          SELECT
            health_id,
            provider,
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
          FROM provider_health
          WHERE provider = 'MEXC' AND component = $1
          ORDER BY recorded_at DESC
          LIMIT 1
        `,
        [derived.component]
      );

      const existing = existingRes.rows[0];
      if (!existing) {
        const insRes = await pool.query<CachedProviderHealthRow>(
          `
            INSERT INTO provider_health (
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
            RETURNING
              health_id,
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason,
              recorded_at
          `,
          [
            'MEXC',
            derived.component,
            derived.timeframe,
            mRow.health_state,
            mRow.provider_session_id,
            mRow.last_usable_event_at,
            mRow.reconnect_count,
            mRow.error_reason,
          ]
        );
        if (insRes.rows[0]) {
          cachedMexcHealthByComponent.set(derived.component, insRes.rows[0]);
          broadcastScannerMessage('PROVIDER_STATUS_CHANGED', insRes.rows[0]);
        }
        continue;
      }

      const stateChanged = existing.health_state !== mRow.health_state;

      if (stateChanged || existing.reconnect_count !== mRow.reconnect_count) {
        const updRes = await pool.query<CachedProviderHealthRow>(
          `
            UPDATE provider_health
            SET
              health_state = $2,
              provider_session_id = $3,
              last_usable_event_at = $4,
              reconnect_count = $5,
              error_reason = $6,
              recorded_at = NOW()
            WHERE health_id = $1
            RETURNING
              health_id,
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason,
              recorded_at
          `,
          [
            existing.health_id,
            mRow.health_state,
            mRow.provider_session_id,
            mRow.last_usable_event_at,
            mRow.reconnect_count,
            mRow.error_reason,
          ]
        );
        if (updRes.rows[0]) {
          cachedMexcHealthByComponent.set(derived.component, updRes.rows[0]);
          if (stateChanged) {
            broadcastScannerMessage('PROVIDER_STATUS_CHANGED', updRes.rows[0]);
          }
        }
      } else {
        existing.last_usable_event_at = mRow.last_usable_event_at;
        existing.provider_session_id = mRow.provider_session_id;
        existing.error_reason = mRow.error_reason;
        cachedMexcHealthByComponent.set(derived.component, existing);
      }
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    appendCollectorLog(
      'DERIVED_KLINE_HEALTH_SYNC_ERROR',
      `Failed to sync KLINE_3M/6M/1Y health from KLINE_M: ${msg}`,
      'warn'
    );
  }
}

async function updateMexcComponentHealth(
  component: string,
  nextState: 'HEALTHY' | 'DEGRADED' | 'STALE' | 'RECOVERING' | 'UNAVAILABLE',
  options: {
    lastUsableEventAt?: Date | null;
    errorReason?: string | null;
    incrementReconnectCount?: boolean;
    resetReconnectCount?: boolean;
    providerSessionId?: string | null;
    diagnosticTrigger?: string;
  } = {}
): Promise<void> {
  const cached = cachedMexcHealthByComponent.get(component);
  const stateChangedInCache = !cached || cached.health_state !== nextState;
  const hasCounterChange = Boolean(options.incrementReconnectCount || options.resetReconnectCount);

  // Write to the database and emit PROVIDER_STATUS_CHANGED ONLY when a status changes (or reconnect counter changes). No health write per push.
  if (!stateChangedInCache && !hasCounterChange && cached) {
    if (options.lastUsableEventAt) {
      cached.last_usable_event_at = options.lastUsableEventAt.toISOString();
    }
    if (options.providerSessionId) {
      cached.provider_session_id = options.providerSessionId;
    }
    cached.error_reason = options.errorReason ?? null;
    if (component === 'KLINE_M') {
      for (const derived of DERIVED_KLINE_COMPONENTS) {
        const dRow = cachedMexcHealthByComponent.get(derived.component);
        if (dRow) {
          dRow.last_usable_event_at = cached.last_usable_event_at;
          dRow.provider_session_id = cached.provider_session_id;
          dRow.error_reason = cached.error_reason;
        }
      }
    }
    return;
  }

  if (mexcHealthWriteInFlightByComponent.has(component) && !stateChangedInCache) {
    return;
  }

  mexcHealthWriteInFlightByComponent.add(component);
  try {
    let existingRow = cached;

    if (!existingRow) {
      const existingResult = await pool.query<CachedProviderHealthRow>(
        `
          SELECT
            health_id,
            provider,
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
          FROM provider_health
          WHERE provider = 'MEXC' AND component = $1
          ORDER BY recorded_at DESC
          LIMIT 1
        `,
        [component]
      );

      existingRow = existingResult.rows[0];
      if (!existingRow) {
        return;
      }
      cachedMexcHealthByComponent.set(component, existingRow);
    }

    const previousState = existingRow.health_state;
    const stateChanged = previousState !== nextState;

    if (!stateChanged && !hasCounterChange) {
      if (options.lastUsableEventAt) {
        existingRow.last_usable_event_at = options.lastUsableEventAt.toISOString();
      }
      if (options.providerSessionId) {
        existingRow.provider_session_id = options.providerSessionId;
      }
      existingRow.error_reason = options.errorReason ?? null;
      return;
    }

    if (RATE_DIAG_ENABLED) recordPoolDiagTrackedCall('component_health_write', options.diagnosticTrigger ?? 'unspecified', poolDiagCallSite(), undefined, undefined, component);
    const updateResult = await pool.query<CachedProviderHealthRow>(
      `
        UPDATE provider_health
        SET
          health_state = $2,
          last_usable_event_at = COALESCE($3, last_usable_event_at),
          error_reason = $4,
          reconnect_count = CASE
            WHEN $5::boolean THEN 0
            WHEN $6::boolean THEN reconnect_count + 1
            ELSE reconnect_count
          END,
          provider_session_id = COALESCE($7, provider_session_id),
          recorded_at = NOW()
        WHERE health_id = $1
        RETURNING
          health_id,
          provider,
          component,
          timeframe,
          health_state,
          provider_session_id,
          last_usable_event_at,
          reconnect_count,
          error_reason,
          recorded_at
      `,
      [
        existingRow.health_id,
        nextState,
        options.lastUsableEventAt ?? null,
        options.errorReason ?? null,
        Boolean(options.resetReconnectCount),
        Boolean(options.incrementReconnectCount),
        options.providerSessionId ?? null,
      ]
    );

    lastMexcHealthDbWriteMsByComponent.set(component, Date.now());

    if (updateResult.rows.length > 0) {
      const updatedRow = updateResult.rows[0];
      cachedMexcHealthByComponent.set(component, updatedRow);
      if (stateChanged) {
        broadcastScannerMessage('PROVIDER_STATUS_CHANGED', updatedRow);

        const klineTfMap: Record<string, BackfillTimeframe> = {
          KLINE_4H: '4H',
          KLINE_D: 'D',
          KLINE_W: 'W',
          KLINE_M: 'M',
        };
        const recoveryTf = klineTfMap[component];
        if (
          recoveryTf &&
          (previousState === 'UNAVAILABLE' || previousState === 'STALE') &&
          nextState === 'HEALTHY'
        ) {
          if (!collectorActive) {
            console.log(
              `[GapReconcile] Recovery hook skipped for ${component} (${recoveryTf}): collector is not active`
            );
          } else if (isGapReconcileInProgress) {
            console.log(
              `[GapReconcile] Recovery hook skipped for ${component} (${recoveryTf}): run already in progress`
            );
          } else {
            console.log(
              `[GapReconcile] Recovery hook triggered for ${component} (${recoveryTf}) (transitioned from ${previousState} to HEALTHY)`
            );
            appendCollectorLog(
              'GAP_RECONCILE_RECOVERY',
              `Recovery hook triggered for ${component} (${recoveryTf}) from ${previousState} to HEALTHY`
            );
            void runGapReconciliation({ timeframe: recoveryTf, force: true }).catch((err) => {
              console.log(
                `[GapReconcile] Recovery hook background run for ${recoveryTf} failed: ${err instanceof Error ? err.message : String(err)
                }`
              );
            });
          }
        }
      }
      if (component === 'KLINE_M') {
        await syncDerivedCalendarKlinesHealthFromM();
      }
    }
  } finally {
    mexcHealthWriteInFlightByComponent.delete(component);
  }
}

async function refreshActiveInstrumentsCache(): Promise<void> {
  const result = await pool.query<{
    instrument_id: string;
    display_symbol: string;
    mexc_symbol: string | null;
    base_asset: string | null;
    is_perpetual: boolean;
    contract_size: string | null;
  }>(
    `
      SELECT
        instrument_id,
        display_symbol,
        mexc_symbol,
        base_asset,
        is_perpetual,
        contract_size::text AS contract_size
      FROM instruments
      WHERE market_type = 'CRYPTO'
        AND status = 'ACTIVE'
        AND quote_asset = ANY($1::varchar[])
        AND mexc_symbol IS NOT NULL
    `,
    [ALLOWED_QUOTE_ASSETS]
  );

  const nextMap = new Map<string, ActiveInstrumentMeta>();
  const activeIds = new Set<string>();

  for (const row of result.rows) {
    if (!row.mexc_symbol || isExcludedStockSymbol(row.base_asset ?? row.mexc_symbol)) continue;
    const parsedSize = row.contract_size !== null ? Number(row.contract_size) : NaN;
    nextMap.set(row.mexc_symbol, {
      instrumentId: row.instrument_id,
      displaySymbol: row.display_symbol,
      mexcSymbol: row.mexc_symbol,
      isPerpetual: row.is_perpetual,
      contractSize: Number.isFinite(parsedSize) ? parsedSize : null,
    });
    activeIds.add(row.instrument_id);
  }

  activeInstrumentsByMexcSymbol.clear();
  for (const [k, v] of nextMap.entries()) {
    activeInstrumentsByMexcSymbol.set(k, v);
  }

  // Remove any cached in-memory ticker state for instruments no longer ACTIVE
  for (const existingId of Array.from(inMemoryTickers.keys())) {
    if (!activeIds.has(existingId)) {
      inMemoryTickers.delete(existingId);
    }
  }
}

function computeMonetaryOpenInterestUsd(
  holdVol: number | null,
  contractSize: number | null,
  lastPrice: number | null
): number | null {
  if (
    holdVol === null ||
    contractSize === null ||
    lastPrice === null ||
    !Number.isFinite(holdVol) ||
    !Number.isFinite(contractSize) ||
    !Number.isFinite(lastPrice)
  ) {
    return null;
  }
  return holdVol * contractSize * lastPrice;
}

function ingestMexcTickerItem(item: MexcTickerItem, now: Date): boolean {
  const mexcSymbol = typeof item.symbol === 'string' ? item.symbol.trim() : '';
  if (!mexcSymbol || isExcludedStockSymbol(mexcSymbol)) return false;

  const meta = activeInstrumentsByMexcSymbol.get(mexcSymbol);
  if (!meta) {
    // Ignore symbols that are not ACTIVE (USDT only)
    return false;
  }

  const tickerLastPrice = Number(item.lastPrice);
  const recentDeal = recentDealPricesBySymbol.get(mexcSymbol);
  const lastPrice = recentDeal && now.getTime() - recentDeal.receivedAtMs < 1500
    ? recentDeal.price
    : tickerLastPrice;
  const volume24 = Number(item.volume24);
  const amount24 = Number(item.amount24);

  if (
    !Number.isFinite(lastPrice) ||
    !Number.isFinite(volume24) ||
    !Number.isFinite(amount24)
  ) {
    return false;
  }

  const existing = inMemoryTickers.get(meta.instrumentId);
  const parsedHoldVol =
    item.holdVol !== undefined && item.holdVol !== null ? Number(item.holdVol) : NaN;
  const holdVol = Number.isFinite(parsedHoldVol)
    ? parsedHoldVol
    : existing?.holdVol ?? null;

  inMemoryTickers.set(meta.instrumentId, {
    instrumentId: meta.instrumentId,
    mexcSymbol,
    lastPrice,
    volume24,
    amount24,
    holdVol,
    source: 'MEXC',
    updatedAt: now,
  });

  logPriceDiag('event_price_update', 1, `instrument=${meta.instrumentId}`);
  onPriceTickForCrossDetection(meta, lastPrice, now);

  return true;
}

async function fetchMexcBulkRestTickers(): Promise<void> {
  if (!collectorActive) return;

  try {
    const response = await fetch(MEXC_CONTRACT_TICKER_URL, {
      headers: { Accept: 'application/json' },
      signal: AbortSignal.timeout(15000),
    });

    if (!response.ok) {
      throw new Error(`MEXC contract/ticker returned HTTP ${response.status}`);
    }

    const payload = (await response.json()) as {
      success?: boolean;
      code?: number;
      data?: MexcTickerItem[] | MexcTickerItem;
    };

    const list: MexcTickerItem[] = Array.isArray(payload?.data)
      ? payload.data
      : payload?.data
        ? [payload.data]
        : [];

    const now = new Date();
    recordPriceDiagSource('MEXC_BULK_REST', 1, now.toISOString());
    for (const item of list) {
      const mexcSymbol = typeof item.symbol === 'string' ? item.symbol.trim() : '';
      if (!mexcSymbol) continue;
      const meta = activeInstrumentsByMexcSymbol.get(mexcSymbol);
      if (!meta) continue;

      const existing = inMemoryTickers.get(meta.instrumentId);

      if (existing) {
        inMemoryTickers.set(meta.instrumentId, mergeBulkTickerMetrics(existing, item));
      } else {
        ingestMexcTickerItem(item, now);
      }
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    console.warn(`[Collector] MEXC bulk REST ticker fetch failed: ${msg}`);
  }
}

function normalizeAndSliceOrderBookSide(
  levels: InMemoryOrderBookLevel[],
  side: 'BIDS' | 'ASKS'
): InMemoryOrderBookLevel[] {
  const byPrice = new Map<number, number>();
  for (const lvl of levels) {
    if (
      Number.isFinite(lvl.price) &&
      lvl.price > 0 &&
      Number.isFinite(lvl.volumeContracts) &&
      lvl.volumeContracts > 0
    ) {
      byPrice.set(lvl.price, lvl.volumeContracts);
    }
  }

  const deduped: InMemoryOrderBookLevel[] = [];
  for (const [price, volumeContracts] of byPrice.entries()) {
    deduped.push({ price, volumeContracts });
  }

  if (side === 'BIDS') {
    deduped.sort((a, b) => b.price - a.price);
  } else {
    deduped.sort((a, b) => a.price - b.price);
  }

  // Keep only top-10 bid and ask levels in memory (PRD Section 10.3)
  return deduped.slice(0, DEPTH_BOOK_LEVELS);
}

function applyDepthDeltaToOrderBook(
  book: InMemoryOrderBookState,
  delta: InMemoryDepthDeltaItem,
  now: Date
): { applied: boolean; needsRecovery: boolean; reason: string | null } {
  if (book.version === null) {
    return {
      applied: false,
      needsRecovery: true,
      reason: 'Order book version not initialized',
    };
  }

  // Old/already-applied delta
  if (delta.end <= book.version) {
    return { applied: false, needsRecovery: false, reason: null };
  }

  // Sequence gap detected: expected delta.begin <= book.version + 1 && delta.end >= book.version + 1
  if (delta.begin > book.version + 1) {
    book.isValid = false;
    return {
      applied: false,
      needsRecovery: true,
      reason: `Sequence gap for ${book.mexcSymbol}: local version ${book.version}, delta [${delta.begin}..${delta.end}]`,
    };
  }

  const bidMap = new Map<number, number>();
  for (const b of book.bids) {
    bidMap.set(b.price, b.volumeContracts);
  }
  for (const rawBid of delta.bids) {
    if (!Array.isArray(rawBid) || rawBid.length < 2) continue;
    const price = Number(rawBid[0]);
    const vol = Number(rawBid[1]);
    if (!Number.isFinite(price) || price <= 0 || !Number.isFinite(vol)) continue;
    if (vol <= 0) {
      bidMap.delete(price);
    } else {
      bidMap.set(price, vol);
    }
  }

  const askMap = new Map<number, number>();
  for (const a of book.asks) {
    askMap.set(a.price, a.volumeContracts);
  }
  for (const rawAsk of delta.asks) {
    if (!Array.isArray(rawAsk) || rawAsk.length < 2) continue;
    const price = Number(rawAsk[0]);
    const vol = Number(rawAsk[1]);
    if (!Number.isFinite(price) || price <= 0 || !Number.isFinite(vol)) continue;
    if (vol <= 0) {
      askMap.delete(price);
    } else {
      askMap.set(price, vol);
    }
  }

  const nextBids = normalizeAndSliceOrderBookSide(
    Array.from(bidMap.entries()).map(([price, volumeContracts]) => ({
      price,
      volumeContracts,
    })),
    'BIDS'
  );
  const nextAsks = normalizeAndSliceOrderBookSide(
    Array.from(askMap.entries()).map(([price, volumeContracts]) => ({
      price,
      volumeContracts,
    })),
    'ASKS'
  );

  // If book is empty or crossed (best bid >= best ask), mark not fresh and recover from REST snapshot
  if (
    nextBids.length === 0 ||
    nextAsks.length === 0 ||
    nextBids[0].price >= nextAsks[0].price
  ) {
    book.isValid = false;
    return {
      applied: false,
      needsRecovery: true,
      reason: `Order book crossed or empty for ${book.mexcSymbol} (bestBid=${nextBids[0]?.price ?? 'none'}, bestAsk=${nextAsks[0]?.price ?? 'none'})`,
    };
  }

  book.bids = nextBids;
  book.asks = nextAsks;
  book.version = delta.version;
  book.lastUpdatedAt = now;
  book.isValid = true;
  return { applied: true, needsRecovery: false, reason: null };
}

function enqueueDepthBookRecovery(mexcSymbol: string, reason: string, force = false): void {
  if (!collectorActive || !subscribedDepthSymbols.has(mexcSymbol)) {
    return;
  }
  if (depthRecoveryQueuedSymbols.has(mexcSymbol)) {
    return;
  }

  const book = inMemoryOrderBooks.get(mexcSymbol);
  const nowMs = Date.now();
  if (
    !force &&
    book &&
    book.lastRecoveryAtMs > 0 &&
    nowMs - book.lastRecoveryAtMs < DEPTH_REST_RECOVERY_PER_SYMBOL_COOLDOWN_MS
  ) {
    book.isValid = false;
    book.lastRecoveryReason = reason;
    return;
  }

  if (book) {
    book.isValid = false;
    book.isRecovering = true;
    book.lastRecoveryReason = reason;
  }

  depthRecoveryQueuedSymbols.add(mexcSymbol);
  depthRecoveryQueue.push({ mexcSymbol, reason });
  void drainDepthRecoveryQueue();
}

async function recoverOrderBookFromRest(mexcSymbol: string, reason: string): Promise<boolean> {
  if (!collectorActive || !subscribedDepthSymbols.has(mexcSymbol)) {
    return false;
  }

  const meta = activeInstrumentsByMexcSymbol.get(mexcSymbol);
  if (!meta) {
    return false;
  }

  let book = inMemoryOrderBooks.get(mexcSymbol);
  if (!book) {
    book = {
      instrumentId: meta.instrumentId,
      mexcSymbol,
      bids: [],
      asks: [],
      version: null,
      lastUpdatedAt: null,
      isValid: false,
      isRecovering: true,
      recoveryAttempts: 0,
      recoveryCount: 0,
      lastRecoveryAtMs: 0,
      lastRecoveryReason: reason,
      pendingDeltas: [],
    };
    inMemoryOrderBooks.set(mexcSymbol, book);
  }

  for (let attempt = 1; attempt <= DEPTH_REST_RECOVERY_MAX_RETRIES; attempt += 1) {
    if (!collectorActive || !subscribedDepthSymbols.has(mexcSymbol)) {
      return false;
    }

    try {
      await acquireDepthRestRateLimitSlot();
      if (!collectorActive || !subscribedDepthSymbols.has(mexcSymbol)) {
        return false;
      }

      book.recoveryAttempts = attempt;
      book.lastRecoveryAtMs = Date.now();
      const url = `${MEXC_CONTRACT_DEPTH_BASE_URL}/${encodeURIComponent(mexcSymbol)}?limit=${DEPTH_BOOK_LEVELS}`;
      const response = await fetch(url, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(10000),
      });

      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }

      const payload = (await response.json()) as {
        success?: boolean;
        code?: number;
        message?: string;
        data?: {
          asks?: Array<[number | string, number | string, (number | string)?]>;
          bids?: Array<[number | string, number | string, (number | string)?]>;
          version?: number | string;
          timestamp?: number;
        };
      };

      if (payload?.success === false || payload?.code === 510) {
        throw new Error(payload?.message || `MEXC code ${payload?.code}`);
      }

      const data = payload?.data;
      const rawAsks = Array.isArray(data?.asks) ? data.asks : [];
      const rawBids = Array.isArray(data?.bids) ? data.bids : [];
      const version = Number(data?.version);

      if (!Number.isFinite(version) || rawAsks.length === 0 || rawBids.length === 0) {
        throw new Error('Invalid REST depth snapshot structure');
      }

      const parsedBids = normalizeAndSliceOrderBookSide(
        rawBids.map((b) => ({
          price: Number(b[0]),
          volumeContracts: Number(b[1]),
        })),
        'BIDS'
      );
      const parsedAsks = normalizeAndSliceOrderBookSide(
        rawAsks.map((a) => ({
          price: Number(a[0]),
          volumeContracts: Number(a[1]),
        })),
        'ASKS'
      );

      if (
        parsedBids.length === 0 ||
        parsedAsks.length === 0 ||
        parsedBids[0].price >= parsedAsks[0].price
      ) {
        throw new Error('Empty or crossed REST depth snapshot');
      }

      const now = new Date();
      book.bids = parsedBids;
      book.asks = parsedAsks;
      book.version = version;
      book.lastUpdatedAt = now;
      book.isValid = true;
      book.isRecovering = false;
      book.recoveryAttempts = 0;
      book.recoveryCount += 1;
      totalRestBookRecoveries += 1;
      book.lastRecoveryReason = reason;

      // Replay buffered deltas that arrived while REST snapshot was in flight
      const buffered = book.pendingDeltas.splice(0, book.pendingDeltas.length);
      buffered.sort((a, b) => a.begin - b.begin);
      for (const delta of buffered) {
        if (delta.end <= book.version) {
          continue;
        }
        const res = applyDepthDeltaToOrderBook(book, delta, now);
        if (res.needsRecovery) {
          // If buffered stream still had a gap after snapshot, keep valid snapshot as base
          book.bids = parsedBids;
          book.asks = parsedAsks;
          book.version = version;
          book.lastUpdatedAt = now;
          book.isValid = true;
          break;
        }
      }

      return book.isValid;
    } catch {
      if (attempt < DEPTH_REST_RECOVERY_MAX_RETRIES) {
        await new Promise((r) => setTimeout(r, 500 * attempt));
      }
    }
  }

  book.isValid = false;
  book.isRecovering = false;
  book.pendingDeltas = [];
  return false;
}

async function drainDepthRecoveryQueue(): Promise<void> {
  while (
    collectorActive &&
    activeDepthRecoveryWorkers < DEPTH_REST_RECOVERY_CONCURRENCY &&
    depthRecoveryQueue.length > 0
  ) {
    const task = depthRecoveryQueue.shift();
    if (!task) break;

    activeDepthRecoveryWorkers += 1;
    void (async () => {
      try {
        await recoverOrderBookFromRest(task.mexcSymbol, task.reason);
      } finally {
        depthRecoveryQueuedSymbols.delete(task.mexcSymbol);
        activeDepthRecoveryWorkers -= 1;
        if (depthRecoveryQueue.length > 0) {
          void drainDepthRecoveryQueue();
        }
      }
    })();
  }
}

function computeOrderBookMetrics(
  mexcSymbol: string,
  contractSize: number | null,
  now: Date
): {
  bidDepth10Usd: number | null;
  askDepth10Usd: number | null;
  spreadBps: number | null;
  isDepthSubscribed: boolean;
  isOrderbookFresh: boolean;
} {
  const isDepthSubscribed = subscribedDepthSymbols.has(mexcSymbol);
  if (!isDepthSubscribed) {
    // Unsubscribed symbols keep schema defaults: null, null, null, false, true
    return {
      bidDepth10Usd: null,
      askDepth10Usd: null,
      spreadBps: null,
      isDepthSubscribed: false,
      isOrderbookFresh: true,
    };
  }

  const book = inMemoryOrderBooks.get(mexcSymbol);
  if (
    !book ||
    !book.isValid ||
    book.isRecovering ||
    !book.lastUpdatedAt ||
    book.bids.length === 0 ||
    book.asks.length === 0 ||
    contractSize === null ||
    !Number.isFinite(contractSize) ||
    contractSize <= 0
  ) {
    return {
      bidDepth10Usd: null,
      askDepth10Usd: null,
      spreadBps: null,
      isDepthSubscribed: true,
      isOrderbookFresh: false,
    };
  }

  const ageMs = now.getTime() - book.lastUpdatedAt.getTime();
  const isOrderbookFresh = ageMs <= DEPTH_FRESHNESS_THRESHOLD_MS;

  if (!isOrderbookFresh) {
    // Stale book (> 5s): mark not fresh and do not treat as current (PRD 10.5 & 10.7)
    return {
      bidDepth10Usd: null,
      askDepth10Usd: null,
      spreadBps: null,
      isDepthSubscribed: true,
      isOrderbookFresh: false,
    };
  }

  let bidDepth10Usd = 0;
  for (const lvl of book.bids.slice(0, DEPTH_BOOK_LEVELS)) {
    bidDepth10Usd += lvl.price * lvl.volumeContracts * contractSize;
  }

  let askDepth10Usd = 0;
  for (const lvl of book.asks.slice(0, DEPTH_BOOK_LEVELS)) {
    askDepth10Usd += lvl.price * lvl.volumeContracts * contractSize;
  }

  const bestBid = book.bids[0].price;
  const bestAsk = book.asks[0].price;
  const midPrice = (bestAsk + bestBid) / 2;
  const spreadBps =
    midPrice > 0 && bestAsk >= bestBid
      ? ((bestAsk - bestBid) / midPrice) * 10000
      : null;

  return {
    bidDepth10Usd,
    askDepth10Usd,
    spreadBps,
    isDepthSubscribed: true,
    isOrderbookFresh: true,
  };
}

async function syncDepthSubscriptions(rankedTopSymbols: string[]): Promise<{
  subscribedAdded: string[];
  unsubscribedRemoved: string[];
}> {
  const desiredSet = new Set(rankedTopSymbols.slice(0, MAX_DEPTH_SUBSCRIBED_SYMBOLS));
  const subscribedAdded: string[] = [];
  const unsubscribedRemoved: string[] = [];

  // 1. Unsubscribe symbols no longer in the top 100
  for (const existingSymbol of Array.from(subscribedDepthSymbols)) {
    if (!desiredSet.has(existingSymbol)) {
      subscribedDepthSymbols.delete(existingSymbol);
      inMemoryOrderBooks.delete(existingSymbol);
      unsubscribedRemoved.push(existingSymbol);

      if (mexcDepthWs && mexcDepthWs.readyState === WebSocket.OPEN) {
        try {
          mexcDepthWs.send(
            JSON.stringify({ method: 'unsub.depth', param: { symbol: existingSymbol } })
          );
        } catch {
          // Handled by socket error/close
        }
      }
    }
  }

  // 2. Subscribe newly qualified symbols in the top 100
  for (const nextSymbol of desiredSet) {
    if (!subscribedDepthSymbols.has(nextSymbol)) {
      subscribedDepthSymbols.add(nextSymbol);
      subscribedAdded.push(nextSymbol);

      const meta = activeInstrumentsByMexcSymbol.get(nextSymbol);
      if (meta) {
        inMemoryOrderBooks.set(nextSymbol, {
          instrumentId: meta.instrumentId,
          mexcSymbol: nextSymbol,
          bids: [],
          asks: [],
          version: null,
          lastUpdatedAt: null,
          isValid: false,
          isRecovering: true,
          recoveryAttempts: 0,
          recoveryCount: 0,
          lastRecoveryAtMs: 0,
          lastRecoveryReason: 'Initial REST snapshot',
          pendingDeltas: [],
        });
      }

      if (mexcDepthWs && mexcDepthWs.readyState === WebSocket.OPEN) {
        try {
          mexcDepthWs.send(
            JSON.stringify({ method: 'sub.depth', param: { symbol: nextSymbol } })
          );
        } catch {
          // Handled by socket error/close
        }
      }

      enqueueDepthBookRecovery(nextSymbol, 'Initial REST snapshot', true);
    }
  }

  if (subscribedAdded.length > 0 || unsubscribedRemoved.length > 0) {
    appendCollectorLog(
      'DEPTH_SUBSCRIPTIONS_SYNCED',
      `Depth subscriptions synced: total=${subscribedDepthSymbols.size}, added=${subscribedAdded.length}, removed=${unsubscribedRemoved.length}`
    );
  }

  return { subscribedAdded, unsubscribedRemoved };
}

function clearMexcDepthWsTimers(): void {
  if (mexcDepthPingInterval) {
    clearInterval(mexcDepthPingInterval);
    mexcDepthPingInterval = null;
  }
  if (mexcDepthStaleTimer) {
    clearTimeout(mexcDepthStaleTimer);
    mexcDepthStaleTimer = null;
  }
}

function resetMexcDepthStaleTimer(sessionId: string): void {
  if (mexcDepthStaleTimer) {
    clearTimeout(mexcDepthStaleTimer);
  }
  mexcDepthStaleTimer = setTimeout(() => {
    if (!collectorActive || mexcDepthCurrentSessionId !== sessionId) return;
    if (subscribedDepthSymbols.size === 0) return;
    void updateMexcComponentHealth('DEPTH_WS', 'STALE', {
      errorReason: `No usable depth message received for ${MEXC_DEPTH_WS_STALE_MS / 1000}s`,
      providerSessionId: sessionId,
      diagnosticTrigger: 'depth_stale_timer',
    }).catch(() => { });
  }, MEXC_DEPTH_WS_STALE_MS);
}

function scheduleMexcDepthWsReconnect(reason: string): void {
  clearMexcDepthWsTimers();
  if (!collectorActive) return;

  if (mexcDepthReconnectTimeout) {
    return;
  }

  // Mark all local books invalid on stream disconnect (PRD 13.1 & 10.5)
  for (const book of inMemoryOrderBooks.values()) {
    book.isValid = false;
  }

  mexcDepthReconnectAttempts += 1;
  const nextState =
    mexcDepthReconnectAttempts >= MEXC_WS_UNAVAILABLE_FAILURE_THRESHOLD
      ? 'UNAVAILABLE'
      : 'RECOVERING';

  void updateMexcComponentHealth('DEPTH_WS', nextState, {
    errorReason: reason,
    incrementReconnectCount: true,
    providerSessionId: mexcDepthCurrentSessionId,
    diagnosticTrigger: 'depth_reconnect',
  }).catch(() => { });

  const delayMs = Math.min(
    MEXC_WS_BACKOFF_BASE_MS * Math.pow(2, mexcDepthReconnectAttempts - 1),
    MEXC_WS_BACKOFF_MAX_MS
  );

  appendCollectorLog(
    'DEPTH_WS_RECONNECT_SCHEDULED',
    `MEXC DEPTH_WS reconnect attempt #${mexcDepthReconnectAttempts} scheduled in ${delayMs}ms (${reason})`,
    'warn'
  );

  mexcDepthReconnectTimeout = setTimeout(() => {
    mexcDepthReconnectTimeout = null;
    connectMexcDepthWs();
  }, delayMs);
}

function connectMexcDepthWs(): void {
  if (!collectorActive) return;

  clearMexcDepthWsTimers();
  if (mexcDepthWs) {
    terminateWebSocketQuietly(mexcDepthWs);
    mexcDepthWs = null;
  }

  mexcDepthSessionCounter += 1;
  const sessionId = `mexc-depth-ws-${Date.now()}-${mexcDepthSessionCounter}`;
  mexcDepthCurrentSessionId = sessionId;

  let ws: WebSocket;
  try {
    ws = new WebSocket(MEXC_FUTURES_WS_URL);
    mexcDepthWs = ws;
  } catch (err) {
    const reason = err instanceof Error ? err.message : 'Depth WebSocket creation failed';
    appendCollectorLog('DEPTH_WS_ERROR', `MEXC DEPTH_WS creation error: ${reason}`, 'warn');
    scheduleMexcDepthWsReconnect(reason);
    return;
  }

  ws.on('open', () => {
    if (!collectorActive || mexcDepthCurrentSessionId !== sessionId) return;

    appendCollectorLog(
      'DEPTH_WS_CONNECT',
      `MEXC DEPTH_WS connected (${sessionId}, subscribedSymbols=${subscribedDepthSymbols.size})`
    );

    try {
      for (const sym of subscribedDepthSymbols) {
        ws.send(JSON.stringify({ method: 'sub.depth', param: { symbol: sym } }));
        enqueueDepthBookRecovery(sym, 'Reconnect REST snapshot reconciliation', true);
      }
    } catch (err) {
      const reason = err instanceof Error ? err.message : 'Failed to send sub.depth';
      appendCollectorLog('DEPTH_WS_ERROR', `MEXC DEPTH_WS subscribe error: ${reason}`, 'warn');
      scheduleMexcDepthWsReconnect(reason);
      return;
    }

    resetMexcDepthStaleTimer(sessionId);

    mexcDepthPingInterval = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        try {
          ws.send(JSON.stringify({ method: 'ping' }));
        } catch {
          // Handled by error/close events
        }
      }
    }, MEXC_PING_INTERVAL_MS);
  });

  ws.on('message', (rawData) => {
    if (!collectorActive || mexcDepthCurrentSessionId !== sessionId) return;

    try {
      const text = rawData.toString();
      const parsed = JSON.parse(text) as {
        channel?: string;
        symbol?: string;
        data?: {
          asks?: Array<[number, number, number?]>;
          bids?: Array<[number, number, number?]>;
          begin?: number;
          end?: number;
          version?: number;
          cts?: number;
        };
        ts?: number;
      };

      if (
        parsed.channel === 'push.depth' &&
        typeof parsed.symbol === 'string' &&
        parsed.data &&
        typeof parsed.data === 'object'
      ) {
        const mexcSymbol = parsed.symbol.trim();
        if (isExcludedStockSymbol(mexcSymbol) || !subscribedDepthSymbols.has(mexcSymbol)) {
          return;
        }

        const now = new Date();
        const rawAsks = Array.isArray(parsed.data.asks) ? parsed.data.asks : [];
        const rawBids = Array.isArray(parsed.data.bids) ? parsed.data.bids : [];
        const version = Number(parsed.data.version);
        const begin =
          parsed.data.begin !== undefined ? Number(parsed.data.begin) : version;
        const end = parsed.data.end !== undefined ? Number(parsed.data.end) : version;
        const cts = parsed.data.cts !== undefined ? Number(parsed.data.cts) : now.getTime();

        if (!Number.isFinite(version) || !Number.isFinite(begin) || !Number.isFinite(end)) {
          return;
        }

        const delta: InMemoryDepthDeltaItem = {
          asks: rawAsks,
          bids: rawBids,
          begin,
          end,
          version,
          cts,
        };

        const book = inMemoryOrderBooks.get(mexcSymbol);
        if (!book) {
          enqueueDepthBookRecovery(mexcSymbol, 'Missing local order book state');
        } else if (book.isRecovering || book.version === null || !book.isValid) {
          if (book.pendingDeltas.length < 200) {
            book.pendingDeltas.push(delta);
          }
          if (!book.isRecovering) {
            enqueueDepthBookRecovery(mexcSymbol, 'Order book invalid or uninitialized');
          }
        } else {
          const result = applyDepthDeltaToOrderBook(book, delta, now);
          if (result.needsRecovery && result.reason) {
            enqueueDepthBookRecovery(mexcSymbol, result.reason);
          }
        }

        const hadPriorFailure = mexcDepthReconnectAttempts > 0;
        mexcDepthReconnectAttempts = 0;
        mexcDepthLastUsableAt = now;
        resetMexcDepthStaleTimer(sessionId);

        void updateMexcComponentHealth('DEPTH_WS', 'HEALTHY', {
          lastUsableEventAt: now,
          errorReason: null,
          resetReconnectCount: hadPriorFailure,
          providerSessionId: sessionId,
          diagnosticTrigger: 'depth_message',
        }).catch(() => { });
      }
    } catch {
      // Ignore malformed message without crashing
    }
  });

  ws.on('error', (err) => {
    if (!collectorActive || mexcDepthCurrentSessionId !== sessionId) return;
    const reason = err instanceof Error ? err.message : 'MEXC DEPTH_WS socket error';
    appendCollectorLog('DEPTH_WS_ERROR', `MEXC DEPTH_WS error (${sessionId}): ${reason}`, 'warn');
  });

  ws.on('close', (code, reasonBuf) => {
    if (!collectorActive || mexcDepthCurrentSessionId !== sessionId) return;
    const reasonText = reasonBuf ? reasonBuf.toString() : '';
    const reason = `MEXC DEPTH_WS closed (code ${code}${reasonText ? `: ${reasonText}` : ''})`;
    appendCollectorLog('DEPTH_WS_CLOSE', `${reason} (${sessionId})`, 'warn');
    scheduleMexcDepthWsReconnect(reason);
  });
}

let liquiditySnapshotWriting = false;

async function writeLiquiditySnapshots(): Promise<void> {
  if (!collectorActive || liquiditySnapshotWriting) return;
  liquiditySnapshotWriting = true;

  try {
    await refreshActiveInstrumentsCache();
    await fetchMexcBulkRestTickers();
    const thresholdSettings = await readScannerThresholdSettings();

    const seenInstrumentIds = new Set<string>();
    const candidates: Array<{
      instrumentId: string;
      mexcSymbol: string;
      isPerpetual: boolean;
      contractSize: number | null;
      volume24: number;
      turnover24: number;
      rawHoldVol: number | null;
      openInterestUsd: number | null;
      passesTurnover: boolean;
      passesOi: boolean;
    }> = [];

    for (const meta of activeInstrumentsByMexcSymbol.values()) {
      if (seenInstrumentIds.has(meta.instrumentId)) continue;
      const ticker = inMemoryTickers.get(meta.instrumentId);
      if (!ticker || !Number.isFinite(ticker.lastPrice)) continue;

      seenInstrumentIds.add(meta.instrumentId);

      const openInterestUsd = computeMonetaryOpenInterestUsd(
        ticker.holdVol,
        meta.contractSize,
        ticker.lastPrice
      );

      const turnover24 = Number.isFinite(ticker.amount24) ? ticker.amount24 : ticker.volume24;
      const passesTurnover = thresholdSettings.turnoverThreshold !== null && turnover24 >= thresholdSettings.turnoverThreshold;
      const passesOi = thresholdSettings.oiThreshold !== null && openInterestUsd !== null && openInterestUsd >= thresholdSettings.oiThreshold;

      candidates.push({
        instrumentId: meta.instrumentId,
        mexcSymbol: meta.mexcSymbol,
        isPerpetual: meta.isPerpetual,
        contractSize: meta.contractSize,
        volume24: ticker.volume24,
        turnover24,
        rawHoldVol: ticker.holdVol,
        openInterestUsd,
        passesTurnover,
        passesOi,
      });
    }

    const trackedCandidates = selectTrackedKlineCandidates(candidates.map((candidate) => ({
      instrumentId: candidate.instrumentId,
      mexcSymbol: candidate.mexcSymbol,
      isPerpetual: candidate.isPerpetual,
    })));
    const trackedBackfillCandidates = trackedCandidates.map(({ instrumentId, mexcSymbol }) => ({ instrumentId, mexcSymbol }));
    syncKlineSubscriptions(trackedCandidates.map((candidate) => candidate.mexcSymbol));
    void enqueueQualifiedSymbolsForKlineBackfill(trackedBackfillCandidates);

    if (candidates.length === 0) {
      return;
    }

    // Default liquidity ranking: Highest Turnover (PRD Section 7.8 & 36)
    candidates.sort((a, b) => b.turnover24 - a.turnover24);

    // Re-rank top MAX_DEPTH_SUBSCRIBED_SYMBOLS (100) by 24h turnover and subscribe/unsubscribe only differences
    const topDepthSymbols = candidates
      .slice(0, MAX_DEPTH_SUBSCRIBED_SYMBOLS)
      .map((c) => c.mexcSymbol);
    const syncDiff = await syncDepthSubscriptions(topDepthSymbols);

    // If new symbols were just subscribed, wait up to 8s for initial REST snapshots to complete
    if (syncDiff.subscribedAdded.length > 0) {
      const waitStart = Date.now();
      while (
        collectorActive &&
        (depthRecoveryQueue.length > 0 || activeDepthRecoveryWorkers > 0) &&
        Date.now() - waitStart < 8000
      ) {
        await new Promise((r) => setTimeout(r, 150));
      }
    }

    const snapshotTime = new Date();

    // Atomic single-statement batch insert so a snapshot_time batch is never observed partially written
    const instrumentIds: string[] = [];
    const volumes: number[] = [];
    const turnovers: number[] = [];
    const holdVols: Array<number | null> = [];
    const openInterests: Array<number | null> = [];
    const bidDepths: Array<number | null> = [];
    const askDepths: Array<number | null> = [];
    const spreadBpsList: Array<number | null> = [];
    const isDepthSubscribedList: boolean[] = [];
    const isOrderbookFreshList: boolean[] = [];
    const safetyFlags: boolean[] = [];
    const turnoverFlags: boolean[] = [];
    const oiFlags: boolean[] = [];

    for (const c of candidates) {
      const depthMetrics = computeOrderBookMetrics(
        c.mexcSymbol,
        c.contractSize,
        snapshotTime
      );
      const previousLiquiditySnapshot = latestLiquiditySnapshotsByInstrument.get(c.instrumentId);
      const oiTrend = calculateOpenInterestTrend(
        previousLiquiditySnapshot?.openInterestContracts,
        c.rawHoldVol
      );
      const turnoverTrend = calculateMetricTrend(
        previousLiquiditySnapshot?.turnover24hUsd,
        c.turnover24
      );

      instrumentIds.push(c.instrumentId);
      volumes.push(c.volume24);
      turnovers.push(c.turnover24);
      holdVols.push(c.rawHoldVol);
      openInterests.push(c.openInterestUsd);
      bidDepths.push(depthMetrics.bidDepth10Usd);
      askDepths.push(depthMetrics.askDepth10Usd);
      spreadBpsList.push(depthMetrics.spreadBps);
      isDepthSubscribedList.push(depthMetrics.isDepthSubscribed);
      isOrderbookFreshList.push(depthMetrics.isOrderbookFresh);
      safetyFlags.push(true);
      turnoverFlags.push(c.passesTurnover);
      oiFlags.push(c.passesOi);

      const liquidityAmountUsd = depthMetrics.bidDepth10Usd === null || depthMetrics.askDepth10Usd === null
        ? null
        : depthMetrics.bidDepth10Usd + depthMetrics.askDepth10Usd;
      const isQualified = qualifiesByScannerThresholds(thresholdSettings, {
        liquidityAmountUsd,
        openInterestUsd: c.openInterestUsd,
        turnover24hUsd: c.turnover24,
      });

      latestLiquiditySnapshotsByInstrument.set(c.instrumentId, {
        turnover24hUsd: c.turnover24,
        turnoverDeltaPct: turnoverTrend.deltaPct,
        turnoverDirection: turnoverTrend.direction,
        openInterestUsd: c.openInterestUsd,
        openInterestContracts: c.rawHoldVol,
        openInterestDeltaPct: oiTrend.deltaPct,
        openInterestDirection: oiTrend.direction,
        bidDepth10Usd: depthMetrics.bidDepth10Usd,
        askDepth10Usd: depthMetrics.askDepth10Usd,
        isLiquidityQualified: isQualified,
      });

      for (const event of activeEventsById.values()) {
        if (event.instrument_id !== c.instrumentId) continue;
        event.open_interest_usd = c.openInterestUsd === null ? null : String(c.openInterestUsd);
        event.open_interest_contracts = c.rawHoldVol === null ? null : String(c.rawHoldVol);
        broadcastScannerMessage('EVENT_UPDATED', {
          event_id: event.event_id,
          instrument_id: event.instrument_id,
          symbol: event.symbol,
          open_interest_usd: event.open_interest_usd,
          open_interest_contracts: event.open_interest_contracts,
          open_interest_delta_pct: oiTrend.deltaPct,
          open_interest_direction: oiTrend.direction,
          turnover_24h_usd: c.turnover24,
          turnover_delta_pct: turnoverTrend.deltaPct,
          turnover_direction: turnoverTrend.direction,
        });
        const bidDepth = depthMetrics.bidDepth10Usd === null ? null : String(depthMetrics.bidDepth10Usd);
        const askDepth = depthMetrics.askDepth10Usd === null ? null : String(depthMetrics.askDepth10Usd);
        if (event.bid_depth_10_usd !== bidDepth || event.ask_depth_10_usd !== askDepth) {
          event.bid_depth_10_usd = bidDepth;
          event.ask_depth_10_usd = askDepth;
          event._dirtyForBroadcast = true;
          priceDiagLastDirtyAtMsByEventId.set(event.event_id, Date.now());
        }
      }
    }

    await pool.query(
      `
        INSERT INTO liquidity_snapshots (
          instrument_id,
          snapshot_time,
          volume_24h_contracts,
          turnover_24h_usd,
          raw_hold_vol,
          open_interest_usd,
          bid_depth_10_usd,
          ask_depth_10_usd,
          spread_bps,
          is_depth_subscribed,
          is_orderbook_fresh,
          passes_default_safety,
          passes_default_turnover,
          passes_default_oi,
          source
        )
        SELECT
          u.instrument_id,
          $1::timestamptz,
          u.volume_24h_contracts,
          u.turnover_24h_usd,
          u.raw_hold_vol,
          u.open_interest_usd,
          u.bid_depth_10_usd,
          u.ask_depth_10_usd,
          u.spread_bps,
          u.is_depth_subscribed,
          u.is_orderbook_fresh,
          u.passes_default_safety,
          u.passes_default_turnover,
          u.passes_default_oi,
          'MEXC'
        FROM UNNEST(
          $2::varchar(64)[],
          $3::numeric[],
          $4::numeric[],
          $5::numeric[],
          $6::numeric[],
          $7::numeric[],
          $8::numeric[],
          $9::numeric[],
          $10::boolean[],
          $11::boolean[],
          $12::boolean[],
          $13::boolean[],
          $14::boolean[]
        ) WITH ORDINALITY AS u(
          instrument_id,
          volume_24h_contracts,
          turnover_24h_usd,
          raw_hold_vol,
          open_interest_usd,
          bid_depth_10_usd,
          ask_depth_10_usd,
          spread_bps,
          is_depth_subscribed,
          is_orderbook_fresh,
          passes_default_safety,
          passes_default_turnover,
          passes_default_oi,
          ord
        )
        WHERE NOT EXISTS (
          SELECT 1
          FROM liquidity_snapshots ls
          WHERE ls.instrument_id = u.instrument_id
            AND ls.snapshot_time = $1::timestamptz
        )
        ORDER BY u.ord ASC
      `,
      [
        snapshotTime.toISOString(),
        instrumentIds,
        volumes,
        turnovers,
        holdVols,
        openInterests,
        bidDepths,
        askDepths,
        spreadBpsList,
        isDepthSubscribedList,
        isOrderbookFreshList,
        safetyFlags,
        turnoverFlags,
        oiFlags,
      ]
    );

    await pool.query(
      `
        UPDATE active_events AS ae
        SET open_interest_usd = u.open_interest_usd,
            open_interest_contracts = u.open_interest_contracts,
            bid_depth_10_usd = u.bid_depth_10_usd,
            ask_depth_10_usd = u.ask_depth_10_usd
        FROM UNNEST(
          $1::varchar(64)[],
          $2::numeric[],
          $3::numeric[],
          $4::numeric[],
          $5::numeric[]
        ) AS u(instrument_id, open_interest_usd, open_interest_contracts, bid_depth_10_usd, ask_depth_10_usd)
        WHERE ae.instrument_id = u.instrument_id
      `,
      [instrumentIds, openInterests, holdVols, bidDepths, askDepths]
    );

    appendCollectorLog(
      'LIQUIDITY_SNAPSHOT_WRITTEN',
      `Liquidity snapshots written: ${candidates.length} active instruments (${subscribedDepthSymbols.size} depth-subscribed) at ${snapshotTime.toISOString()}.`
    );

    await pruneOldLiquiditySnapshots(snapshotTime);

  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    appendCollectorLog(
      'LIQUIDITY_SNAPSHOT_ERROR',
      `Failed to write liquidity snapshots: ${msg}`,
      'warn'
    );
  } finally {
    liquiditySnapshotWriting = false;
  }
}

async function pruneOldLiquiditySnapshots(newestSnapshotTime: Date): Promise<number> {
  let totalDeleted = 0;
  try {
    while (true) {
      const res = await pool.query<{ deleted_cnt: string }>(
        `
          WITH to_delete AS (
            SELECT snapshot_id
            FROM liquidity_snapshots
            WHERE snapshot_time < NOW() - ($1::int * INTERVAL '1 hour')
              AND snapshot_time < $2::timestamptz
            LIMIT 50000
          ),
          deleted AS (
            DELETE FROM liquidity_snapshots
            WHERE snapshot_id IN (SELECT snapshot_id FROM to_delete)
            RETURNING snapshot_id
          )
          SELECT COUNT(*)::text AS deleted_cnt FROM deleted
        `,
        [LIQUIDITY_SNAPSHOT_RETENTION_HOURS, newestSnapshotTime.toISOString()]
      );
      const batchDeleted = Number(res.rows[0]?.deleted_cnt ?? 0);
      totalDeleted += batchDeleted;
      if (batchDeleted < 50000) {
        break;
      }
    }
    if (totalDeleted > 0) {
      appendCollectorLog(
        'LIQUIDITY_SNAPSHOTS_PRUNED',
        `Deleted ${totalDeleted} liquidity_snapshots rows older than ${LIQUIDITY_SNAPSHOT_RETENTION_HOURS}h.`
      );
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    appendCollectorLog(
      'LIQUIDITY_SNAPSHOTS_PRUNE_ERROR',
      `Failed to prune old liquidity_snapshots: ${msg}`,
      'warn'
    );
  }
  return totalDeleted;
}

function shouldRecheckNoHistoryTimeframe(
  key: string,
  tf: BackfillTimeframe,
  nowMs: number
): boolean {
  const entry = noHistoryYetByInstrumentTimeframe.get(key);
  if (!entry) return true;
  const currentBoundaryMs = getExpectedLatestClosedCandleCloseMs(nowMs, tf);
  // Recheck W once after each Monday 00:00 UTC and M once after each 1st of the month 00:00 UTC
  if (currentBoundaryMs > entry.boundaryCheckedMs) {
    return true;
  }
  // Recheck at most once every 24 hours otherwise
  if (nowMs - entry.lastCheckedAtMs >= KLINE_NO_HISTORY_RECHECK_INTERVAL_MS) {
    return true;
  }
  return false;
}

function mapTimeframeToMexcInterval(
  tf: BackfillTimeframe
): 'Hour4' | 'Day1' | 'Week1' | 'Month1' {
  switch (tf) {
    case '4H':
      return 'Hour4';
    case 'D':
      return 'Day1';
    case 'W':
      return 'Week1';
    case 'M':
      return 'Month1';
  }
}

function computeCandleCloseTimeMs(openTimeMs: number, tf: BackfillTimeframe): number {
  switch (tf) {
    case '4H':
      return openTimeMs + 4 * 3600 * 1000;
    case 'D':
      return openTimeMs + 24 * 3600 * 1000;
    case 'W':
      return openTimeMs + 7 * 24 * 3600 * 1000;
    case 'M': {
      const openDate = new Date(openTimeMs);
      return Date.UTC(openDate.getUTCFullYear(), openDate.getUTCMonth() + 1, 1, 0, 0, 0, 0);
    }
  }
}

function computeNextCandleOpenTimeMs(openTimeMs: number, tf: BackfillTimeframe): number {
  switch (tf) {
    case '4H':
      return openTimeMs + 4 * 3600 * 1000;
    case 'D':
      return openTimeMs + 24 * 3600 * 1000;
    case 'W':
      return openTimeMs + 7 * 24 * 3600 * 1000;
    case 'M': {
      const openDate = new Date(openTimeMs);
      return Date.UTC(openDate.getUTCFullYear(), openDate.getUTCMonth() + 1, 1, 0, 0, 0, 0);
    }
  }
}

function getExpectedLatestClosedCandleCloseMs(nowMs: number, tf: BackfillTimeframe): number {
  switch (tf) {
    case '4H': {
      const fourHoursMs = 4 * 3600 * 1000;
      return Math.floor(nowMs / fourHoursMs) * fourHoursMs;
    }
    case 'D': {
      const d = new Date(nowMs);
      return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), d.getUTCDate(), 0, 0, 0, 0);
    }
    case 'W': {
      const d = new Date(nowMs);
      const dayOfWeek = d.getUTCDay(); // 0 = Sunday, 1 = Monday
      const daysSinceMonday = (dayOfWeek + 6) % 7;
      return Date.UTC(
        d.getUTCFullYear(),
        d.getUTCMonth(),
        d.getUTCDate() - daysSinceMonday,
        0,
        0,
        0,
        0
      );
    }
    case 'M': {
      const d = new Date(nowMs);
      return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1, 0, 0, 0, 0);
    }
  }
}

async function fetchMexcKlinePage(
  mexcSymbol: string,
  tf: BackfillTimeframe,
  startSec?: number,
  endSec?: number,
  scanRequest?: { runId: string; symbol: string }
): Promise<NormalizedKlineBar[] | null> {
  const interval = mapTimeframeToMexcInterval(tf);
  const params = new URLSearchParams({ interval });
  if (startSec !== undefined && Number.isFinite(startSec) && startSec >= 0) {
    params.set('start', String(Math.floor(startSec)));
  }
  if (endSec !== undefined && Number.isFinite(endSec) && endSec >= 0) {
    params.set('end', String(Math.floor(endSec)));
  }

   const url = `${MEXC_CONTRACT_KLINE_BASE_URL}/${encodeURIComponent(mexcSymbol)}?${params.toString()}`;

  let lastError: string | null = null;
  const maxAttempts = scanRequest ? 1 : 3;
  for (let attempt = 1; attempt <= maxAttempts; attempt += 1) {
    let requestStartedAtMs: number | null = null;
    let requestDiagnosticLogged = false;
    let requestAttemptRecorded = false;
    try {
      await acquireKlineRestRateLimitSlot();
      requestStartedAtMs = Date.now();
      const response = await fetchScannerMexcRest(interval, url, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(15000),
      });
      if (scanRequest && activeScanDiagnostics && process.env.SCAN_DIAG === '1') {
        recordScanDiagRequest(interval as ScanDiagEndpoint, response.status, Date.now() - requestStartedAtMs, response);
        requestAttemptRecorded = true;
      }
      const requestElapsedMs = Date.now() - requestStartedAtMs;
      if (scanRequest && (!response.ok || requestElapsedMs > 3000)) {
        console.log(`[Scanner] Candle request runId=${scanRequest.runId} symbol=${scanRequest.symbol} timeframe=${tf} http_status=${response.status} elapsed_ms=${requestElapsedMs}`);
        requestDiagnosticLogged = true;
      }
      if (!response.ok) {
        throw new Error(`HTTP ${response.status}`);
      }
      const payload = (await response.json()) as {
        success?: boolean;
        code?: number;
        message?: string;
        data?: {
          time?: number[];
          open?: Array<number | string>;
          high?: Array<number | string>;
          low?: Array<number | string>;
          close?: Array<number | string>;
          vol?: Array<number | string>;
          amount?: Array<number | string>;
        };
      };

      if (payload?.success === false || (payload?.code !== undefined && payload.code !== 0)) {
        lastError = payload?.message || `MEXC kline code ${payload?.code}`;
        throw new Error(lastError);
      }

      const data = payload?.data;
      const times = Array.isArray(data?.time) ? data.time : [];
      const opens = Array.isArray(data?.open) ? data.open : [];
      const highs = Array.isArray(data?.high) ? data.high : [];
      const lows = Array.isArray(data?.low) ? data.low : [];
      const closes = Array.isArray(data?.close) ? data.close : [];
      const vols = Array.isArray(data?.vol) ? data.vol : [];
      const amounts = Array.isArray(data?.amount) ? data.amount : [];

      const nowMs = Date.now();
      const bars: NormalizedKlineBar[] = [];
      for (let i = 0; i < times.length; i += 1) {
        const openTimeSec = Number(times[i]);
        const openPrice = Number(opens[i]);
        const highPrice = Number(highs[i]);
        const lowPrice = Number(lows[i]);
        const closePrice = Number(closes[i]);
        const volNum = vols[i] !== undefined ? Number(vols[i]) : NaN;
        const amountNum = amounts[i] !== undefined ? Number(amounts[i]) : NaN;

        if (
          !Number.isFinite(openTimeSec) ||
          openTimeSec <= 0 ||
          !Number.isFinite(openPrice) ||
          !Number.isFinite(highPrice) ||
          !Number.isFinite(lowPrice) ||
          !Number.isFinite(closePrice) ||
          highPrice < lowPrice
        ) {
          continue;
        }

        const openTimeMs = Math.round(openTimeSec * 1000);
        if (openTimeMs > nowMs + 60_000) {
          continue;
        }
        const closeTimeMs = computeCandleCloseTimeMs(openTimeMs, tf);
        const isCompleted = closeTimeMs <= nowMs;
        // PRD 11.3: REST backfill ends at the latest completed candle; WebSocket owns the current forming candle.
        if (!isCompleted) {
          continue;
        }

        bars.push({
          openTimeMs,
          closeTimeMs,
          openPrice,
          highPrice,
          lowPrice,
          closePrice,
          volumeContracts: Number.isFinite(volNum) ? volNum : null,
          turnoverUsd: Number.isFinite(amountNum) ? amountNum : null,
          isCompleted: true,
          source: 'MEXC',
        });
      }

       bars.sort((a, b) => a.openTimeMs - b.openTimeMs);
       return bars;
     } catch (e) {
       lastMexcKlineError = e instanceof Error ? e.message : String(e);
        const requestElapsedMs = requestStartedAtMs === null ? 0 : Date.now() - requestStartedAtMs;
        if (scanRequest && activeScanDiagnostics && process.env.SCAN_DIAG === '1' && !requestAttemptRecorded && requestStartedAtMs !== null) {
          recordScanDiagRequest(interval as ScanDiagEndpoint, 0, requestElapsedMs);
          requestAttemptRecorded = true;
        }
        if (scanRequest && !requestDiagnosticLogged && requestElapsedMs > 3000) {
          console.log(`[Scanner] Candle request runId=${scanRequest.runId} symbol=${scanRequest.symbol} timeframe=${tf} http_status=NO_RESPONSE elapsed_ms=${requestElapsedMs} error=${lastMexcKlineError}`);
        }
        if (attempt < maxAttempts) {
         await new Promise((r) => setTimeout(r, 400 * attempt));
       }
     }
   }

   return null;
 }

type ScanAgeInterval = 'Day1' | 'Hour4' | 'Min60' | 'Min1';

interface ScanAgeBar {
  openTimeMs: number;
  closeTimeMs: number;
  highPrice: number;
  lowPrice: number;
}

function getScanAgeIntervals(timeframe: AllCandleTimeframe): ScanAgeInterval[] {
  if (timeframe === '4H') return ['Min60', 'Min1'];
  if (timeframe === 'D') return ['Hour4', 'Min60', 'Min1'];
  if (timeframe === 'W') return ['Day1', 'Hour4', 'Min60', 'Min1'];
  return ['Day1', 'Hour4', 'Min60', 'Min1'];
}

function getScanAgeIntervalDurationMs(interval: ScanAgeInterval): number {
  switch (interval) {
    case 'Day1': return 24 * 60 * 60 * 1000;
    case 'Hour4': return 4 * 60 * 60 * 1000;
    case 'Min60': return 60 * 60 * 1000;
    case 'Min1': return 60 * 1000;
  }
}

async function fetchMexcScanAgeBars(
  mexcSymbol: string,
  interval: ScanAgeInterval,
  startMs: number,
  endMs: number
): Promise<ScanAgeBar[]> {
  const durationMs = getScanAgeIntervalDurationMs(interval);
  const maxWindowMs = durationMs * MEXC_KLINE_MAX_POINTS_PER_REQUEST;
  const barsByOpenTime = new Map<number, ScanAgeBar>();
  for (let pageStartMs = startMs; pageStartMs < endMs; pageStartMs += maxWindowMs) {
    const pageEndMs = Math.min(endMs, pageStartMs + maxWindowMs);
    const params = new URLSearchParams({
      interval,
      start: String(Math.floor(pageStartMs / 1000)),
      end: String(Math.floor(pageEndMs / 1000)),
    });
    const url = `${MEXC_CONTRACT_KLINE_BASE_URL}/${encodeURIComponent(mexcSymbol)}?${params.toString()}`;
    let page: ScanAgeBar[] | null = null;
    let lastError = 'MEXC age kline request failed';
    for (let attempt = 1; attempt <= 3 && page === null; attempt += 1) {
      let requestStartedAtMs: number | null = null;
      let diagRecorded = false;
      try {
        await acquireKlineRestRateLimitSlot();
        requestStartedAtMs = Date.now();
        const response = await fetchScannerMexcRest(interval, url, {
          headers: { Accept: 'application/json' },
          signal: AbortSignal.timeout(15000),
        });
        if (activeScanDiagnostics && process.env.SCAN_DIAG === '1') {
          recordScanDiagRequest(interval, response.status, Date.now() - requestStartedAtMs, response);
          diagRecorded = true;
        }
        if (!response.ok) throw new Error(`HTTP ${response.status}`);
        const payload = await response.json() as {
          success?: boolean;
          code?: number;
          message?: string;
          data?: { time?: number[]; high?: Array<number | string>; low?: Array<number | string> };
        };
        if (payload.success === false || (payload.code !== undefined && payload.code !== 0)) {
          throw new Error(payload.message || `MEXC kline code ${payload.code}`);
        }
        const times = Array.isArray(payload.data?.time) ? payload.data.time : [];
        const highs = Array.isArray(payload.data?.high) ? payload.data.high : [];
        const lows = Array.isArray(payload.data?.low) ? payload.data.low : [];
        page = [];
        for (let i = 0; i < times.length; i += 1) {
          const openTimeMs = Number(times[i]) * 1000;
          const highPrice = Number(highs[i]);
          const lowPrice = Number(lows[i]);
          if (!Number.isFinite(openTimeMs) || !Number.isFinite(highPrice) || !Number.isFinite(lowPrice)) continue;
          if (openTimeMs < pageStartMs || openTimeMs >= pageEndMs || highPrice < lowPrice) continue;
          page.push({ openTimeMs, closeTimeMs: openTimeMs + durationMs, highPrice, lowPrice });
        }
      } catch (error) {
        lastError = error instanceof Error ? error.message : String(error);
        if (activeScanDiagnostics && process.env.SCAN_DIAG === '1' && !diagRecorded && requestStartedAtMs !== null) {
          recordScanDiagRequest(interval, 0, Date.now() - requestStartedAtMs);
        }
        if (attempt < 3) await new Promise((resolve) => setTimeout(resolve, 400 * attempt));
      }
    }
    if (page === null) throw new Error(lastError);
    for (const bar of page) barsByOpenTime.set(bar.openTimeMs, bar);
  }
  return [...barsByOpenTime.values()].sort((a, b) => a.openTimeMs - b.openTimeMs);
}

async function findFirstMin1CrossAge(
  mexcSymbol: string,
  timeframe: AllCandleTimeframe,
  referenceCloseMs: number,
  referenceHigh: number,
  referenceLow: number,
  scanAtMs: number
): Promise<{ high: number | null; low: number | null }> {
  const intervals = getScanAgeIntervals(timeframe);
  const intervalBarsCache = new Map<string, Promise<ScanAgeBar[]>>();
  const loadBars = (interval: ScanAgeInterval, startMs: number, endMs: number) => {
    const key = `${interval}|${startMs}|${endMs}`;
    let pending = intervalBarsCache.get(key);
    if (!pending) {
      pending = fetchMexcScanAgeBars(mexcSymbol, interval, startMs, endMs);
      intervalBarsCache.set(key, pending);
    }
    return pending;
  };
  const findSide = async (side: 'HIGH' | 'LOW'): Promise<number | null> => {
    let startMs = referenceCloseMs;
    let endMs = scanAtMs;
    for (const interval of intervals) {
      const bars = await loadBars(interval, startMs, endMs);
      const crossing = bars.find((bar) => side === 'HIGH'
        ? bar.highPrice > referenceHigh
        : bar.lowPrice < referenceLow);
      if (!crossing) return null;
      if (interval === 'Min1') return crossing.openTimeMs;
      startMs = crossing.openTimeMs;
      endMs = Math.min(crossing.closeTimeMs, scanAtMs);
    }
    return null;
  };
  const [high, low] = await Promise.all([findSide('HIGH'), findSide('LOW')]);
  return { high, low };
}

async function fetchTargetClosedCandlesForTimeframe(
  candidate: BackfillCandidate,
  tf: BackfillTimeframe
): Promise<{ bars: NormalizedKlineBar[]; reachedBeginning: boolean } | null> {
  // For 4H, D, W: fetch only the newest 500 closed candles (single page).
  // For M: fetch all available closed monthly candles across pages.
  if (tf !== 'M') {
    const mexcPage = await fetchMexcKlinePage(candidate.mexcSymbol, tf);
    if (mexcPage !== null && mexcPage.length > 0) {
      const closedBars = mexcPage.filter((b) => b.isCompleted);
      const newest500 = closedBars.slice(-KLINE_BACKFILL_MAX_CANDLES_4H_D_W);
      return { bars: newest500, reachedBeginning: true };
    }

    if (mexcPage !== null && mexcPage.length === 0) {
      return { bars: [], reachedBeginning: true };
    }
    return null;
  }

  // Monthly (M): fetch all available closed candles in pages
  const byOpenTimeMs = new Map<number, NormalizedKlineBar>();
  let endSec: number | undefined = undefined;
  let mexcSucceeded = false;
  let reachedBeginning = false;

  for (let page = 1; page <= KLINE_BACKFILL_MAX_PAGES_PER_TF; page += 1) {
    if (!collectorActive) return null;
    const pageBars = await fetchMexcKlinePage(candidate.mexcSymbol, tf, undefined, endSec);
    if (pageBars === null) {
      break;
    }
    mexcSucceeded = true;
    if (pageBars.length === 0) {
      reachedBeginning = true;
      break;
    }

    let earliestOpenMs = Infinity;
    let newlyAdded = 0;
    for (const bar of pageBars) {
      if (!bar.isCompleted) continue;
      if (bar.openTimeMs < earliestOpenMs) {
        earliestOpenMs = bar.openTimeMs;
      }
      if (!byOpenTimeMs.has(bar.openTimeMs)) {
        byOpenTimeMs.set(bar.openTimeMs, bar);
        newlyAdded += 1;
      }
    }

    if (
      pageBars.length < MEXC_KLINE_MAX_POINTS_PER_REQUEST - 1 ||
      newlyAdded === 0 ||
      !Number.isFinite(earliestOpenMs)
    ) {
      reachedBeginning = true;
      break;
    }

    const nextEndSec = Math.floor(earliestOpenMs / 1000) - 1;
    if (nextEndSec <= 0 || (endSec !== undefined && nextEndSec >= endSec)) {
      reachedBeginning = true;
      break;
    }
    endSec = nextEndSec;
  }

  if (mexcSucceeded && byOpenTimeMs.size > 0) {
    const bars = Array.from(byOpenTimeMs.values()).sort((a, b) => a.openTimeMs - b.openTimeMs);
    return { bars, reachedBeginning };
  }

  if (mexcSucceeded && byOpenTimeMs.size === 0) {
    return { bars: [], reachedBeginning: true };
  }

  return null;
}

async function fetchIncrementalForwardCandlesForTimeframe(
  candidate: BackfillCandidate,
  tf: BackfillTimeframe,
  startSec: number
): Promise<NormalizedKlineBar[] | null> {
  const nowSec = Math.floor(Date.now() / 1000);
  const mexcBars = await fetchMexcKlinePage(candidate.mexcSymbol, tf, startSec, nowSec);
  if (mexcBars !== null && mexcBars.length > 0) {
    const closed = mexcBars.filter((b) => b.isCompleted);
    return tf === 'M' ? closed : closed.slice(-KLINE_BACKFILL_MAX_CANDLES_4H_D_W);
  }

  return mexcBars;
}

async function upsertCandlesAndMarkReference(
  instrumentId: string,
  tf: BackfillTimeframe,
  bars: NormalizedKlineBar[]
): Promise<void> {
  if (bars.length === 0) return;

  // PRD 11.3: Backfill writes ONLY closed candles (closeTimeMs <= nowMs).
  // WebSocket owns the forming candle.
  const nowMs = Date.now();
  const closedBars = bars.filter((b) => b.closeTimeMs <= nowMs);
  if (closedBars.length === 0) return;

  const targetBars =
    tf === 'M' ? closedBars : closedBars.slice(-KLINE_BACKFILL_MAX_CANDLES_4H_D_W);

  const openTimesIso: string[] = [];
  const closeTimesIso: string[] = [];
  const openPrices: number[] = [];
  const highPrices: number[] = [];
  const lowPrices: number[] = [];
  const closePrices: number[] = [];
  const volumes: Array<number | null> = [];
  const turnovers: Array<number | null> = [];
  const completedFlags: boolean[] = [];
  const sources: string[] = [];

  for (const b of targetBars) {
    openTimesIso.push(new Date(b.openTimeMs).toISOString());
    closeTimesIso.push(new Date(b.closeTimeMs).toISOString());
    openPrices.push(b.openPrice);
    highPrices.push(b.highPrice);
    lowPrices.push(b.lowPrice);
    closePrices.push(b.closePrice);
    volumes.push(b.volumeContracts);
    turnovers.push(b.turnoverUsd);
    completedFlags.push(true);
    sources.push(b.source);
  }

  const latestTargetOpenMs = Math.max(...targetBars.map((bar) => bar.openTimeMs));
  let upsertRes;
  for (let attempt = 0; ; attempt += 1) {
    try {
      upsertRes = await timeScanNeonWrite('candles_upsert', () => pool.query<{ candle_open_ms: string }>(
    `
      INSERT INTO candles (
        instrument_id,
        timeframe,
        candle_open_time,
        candle_close_time,
        open_price,
        high_price,
        low_price,
        close_price,
        volume_contracts,
        turnover_usd,
        is_completed,
        is_reference_candle,
        source,
        is_reconciled_correction,
        updated_at
      )
      SELECT
        $1::varchar(64),
        $2::varchar(4),
        u.candle_open_time,
        u.candle_close_time,
        u.open_price,
        u.high_price,
        u.low_price,
        u.close_price,
        u.volume_contracts,
        u.turnover_usd,
        TRUE,
        FALSE,
        u.source,
        FALSE,
        NOW()
      FROM UNNEST(
        $3::timestamptz[],
        $4::timestamptz[],
        $5::numeric[],
        $6::numeric[],
        $7::numeric[],
        $8::numeric[],
        $9::numeric[],
        $10::numeric[],
        $11::boolean[],
        $12::varchar(32)[]
      ) AS u(
        candle_open_time,
        candle_close_time,
        open_price,
        high_price,
        low_price,
        close_price,
        volume_contracts,
        turnover_usd,
        is_completed,
        source
      )
      ON CONFLICT (instrument_id, timeframe, candle_open_time) DO UPDATE SET
        candle_close_time = EXCLUDED.candle_close_time,
        open_price = EXCLUDED.open_price,
        high_price = EXCLUDED.high_price,
        low_price = EXCLUDED.low_price,
        close_price = EXCLUDED.close_price,
        volume_contracts = EXCLUDED.volume_contracts,
        turnover_usd = EXCLUDED.turnover_usd,
        is_completed = TRUE,
        source = EXCLUDED.source,
        updated_at = NOW()
      WHERE candles.source = EXCLUDED.source
      RETURNING (EXTRACT(EPOCH FROM candle_open_time) * 1000)::bigint::text AS candle_open_ms
    `,
    [
      instrumentId,
      tf,
      openTimesIso,
      closeTimesIso,
      openPrices,
      highPrices,
      lowPrices,
      closePrices,
      volumes,
      turnovers,
      completedFlags,
      sources,
    ]
      ));
      break;
    } catch (err) {
      if (attempt >= 1 || !isScannerPgConnectionError(err)) throw err;
      console.warn(`[Scanner] retrying candle upsert after ${(err as { code?: string }).code}`);
    }
  }

  // PRD 3.2 & 11.7: Mark ONLY the single most recently completed HTF candle (is_completed = TRUE)
  // as is_reference_candle = TRUE.
  if (upsertRes.rows.some((row) => Number(row.candle_open_ms) === latestTargetOpenMs)) {
    await timeScanNeonWrite('reference_candle_update', () => pool.query(
      `
        WITH latest_completed AS (
          SELECT candle_id
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
            AND is_completed = TRUE
          ORDER BY candle_open_time DESC
          LIMIT 1
        )
        UPDATE candles AS c
        SET
          is_reference_candle = (c.candle_id = (SELECT candle_id FROM latest_completed)),
          updated_at = NOW()
        WHERE c.instrument_id = $1::varchar(64)
          AND c.timeframe = $2::varchar(4)
          AND c.is_reference_candle IS DISTINCT FROM (c.candle_id = (SELECT candle_id FROM latest_completed))
      `,
      [instrumentId, tf]
    ));
  }

  // Keep only the newest 500 closed candles per symbol for 4H, D, W (never deleting is_reference_candle = TRUE)
  if (tf !== 'M') {
    await timeScanNeonWrite('candle_retention_delete', () => pool.query(
      `
        WITH ranked AS (
          SELECT
            candle_id,
            is_reference_candle,
            ROW_NUMBER() OVER (ORDER BY candle_open_time DESC) AS rn
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
        )
        DELETE FROM candles
        WHERE candle_id IN (
          SELECT candle_id
          FROM ranked
          WHERE rn > $3::int
            AND is_reference_candle = FALSE
        )
      `,
      [instrumentId, tf, KLINE_BACKFILL_MAX_CANDLES_4H_D_W]
    ));
  }

  await refreshReferenceCandleCacheForPair(instrumentId, tf);
}

interface StoredMonthlyCandleRow {
  openMs: number;
  openPrice: number;
  highPrice: number;
  lowPrice: number;
  closePrice: number;
  volumeContracts: number | null;
  turnoverUsd: number | null;
  source: 'MEXC';
}

async function buildDerivedCalendarCandlesFromM(instrumentId: string): Promise<boolean> {
  const mRes = await pool.query<{
    open_ms: string;
    open_price: string;
    high_price: string;
    low_price: string;
    close_price: string;
    volume_contracts: string | null;
    turnover_usd: string | null;
    source: string;
  }>(
    `
      SELECT
        (EXTRACT(EPOCH FROM candle_open_time) * 1000)::bigint::text AS open_ms,
        open_price::text AS open_price,
        high_price::text AS high_price,
        low_price::text AS low_price,
        close_price::text AS close_price,
        volume_contracts::text AS volume_contracts,
        turnover_usd::text AS turnover_usd,
        source
      FROM candles
      WHERE instrument_id = $1::varchar(64)
        AND timeframe = 'M'
        AND is_completed = TRUE
      ORDER BY candle_open_time ASC
    `,
    [instrumentId]
  );

  if (mRes.rows.length === 0) {
    return false;
  }

  const bars: StoredMonthlyCandleRow[] = mRes.rows.map((r) => ({
    openMs: Number(r.open_ms),
    openPrice: Number(r.open_price),
    highPrice: Number(r.high_price),
    lowPrice: Number(r.low_price),
    closePrice: Number(r.close_price),
    volumeContracts: r.volume_contracts !== null ? Number(r.volume_contracts) : null,
    turnoverUsd: r.turnover_usd !== null ? Number(r.turnover_usd) : null,
    source: r.source as StoredMonthlyCandleRow['source'],
  }));

  const firstStoredMOpenMs = bars[0].openMs;
  const barByOpenMs = new Map<number, StoredMonthlyCandleRow>();
  for (const b of bars) {
    barByOpenMs.set(b.openMs, b);
  }

  const nowMs = Date.now();
  const minYear = new Date(firstStoredMOpenMs).getUTCFullYear();
  const maxYear = new Date(nowMs).getUTCFullYear();

  const configs: ReadonlyArray<{
    tf: DerivedCalendarTimeframe;
    spanMonths: number;
    startMonths: ReadonlyArray<number>;
  }> = [
      { tf: '3M', spanMonths: 3, startMonths: [0, 3, 6, 9] }, // Jan, Apr, Jul, Oct
      { tf: '6M', spanMonths: 6, startMonths: [0, 6] }, // Jan, Jul
      { tf: '1Y', spanMonths: 12, startMonths: [0] }, // Jan
    ];

  let rebuiltAnyTimeframe = false;
  for (const cfg of configs) {
    const currentDate = new Date(nowMs);
    const currentYear = currentDate.getUTCFullYear();
    const currentMonth = currentDate.getUTCMonth();
    let latestCompletedPeriodOpenMs: number;
    if (cfg.tf === '1Y') {
      latestCompletedPeriodOpenMs = Date.UTC(currentYear - 1, 0, 1);
    } else {
      const currentPeriodStartMonth = Math.floor(currentMonth / cfg.spanMonths) * cfg.spanMonths;
      const currentPeriodCloseMs = Date.UTC(currentYear, currentPeriodStartMonth + cfg.spanMonths, 1);
      latestCompletedPeriodOpenMs = currentPeriodCloseMs <= nowMs
        ? Date.UTC(currentYear, currentPeriodStartMonth, 1)
        : Date.UTC(currentYear, currentPeriodStartMonth - cfg.spanMonths, 1);
    }
    const latestStoredRes = await pool.query<{ latest_open_time: Date | null }>(
      `
        SELECT MAX(candle_open_time) AS latest_open_time
        FROM candles
        WHERE instrument_id = $1::varchar(64)
          AND timeframe = $2::varchar(4)
          AND is_completed = TRUE
      `,
      [instrumentId, cfg.tf]
    );
    const latestStoredOpenMs = latestStoredRes.rows[0]?.latest_open_time
      ? new Date(latestStoredRes.rows[0].latest_open_time).getTime()
      : null;
    if (latestStoredOpenMs !== null && latestStoredOpenMs >= latestCompletedPeriodOpenMs) continue;
    rebuiltAnyTimeframe = true;

    const validDerivedBars: NormalizedKlineBar[] = [];
    const skippedMixedSourceOpenTimesIso: string[] = [];

    for (let year = minYear; year <= maxYear; year += 1) {
      for (const startMonth of cfg.startMonths) {
        const periodOpenMs = Date.UTC(year, startMonth, 1, 0, 0, 0, 0);
        const periodCloseMs = Date.UTC(year, startMonth + cfg.spanMonths, 1, 0, 0, 0, 0);

        // Rule 4(a): period must have ended (close time <= now UTC)
        if (periodCloseMs > nowMs) {
          continue;
        }

        const constituentMonths: StoredMonthlyCandleRow[] = [];
        let allMonthsExist = true;
        let containsFirstStoredM = false;

        for (let mOffset = 0; mOffset < cfg.spanMonths; mOffset += 1) {
          const monthOpenMs = Date.UTC(year, startMonth + mOffset, 1, 0, 0, 0, 0);
          if (monthOpenMs === firstStoredMOpenMs) {
            containsFirstStoredM = true;
          }
          const monthBar = barByOpenMs.get(monthOpenMs);
          if (!monthBar) {
            allMonthsExist = false;
            break;
          }
          constituentMonths.push(monthBar);
        }

        // Rule 4(b) & 4(c): ALL months in period must exist in candles table, and period must NOT
        // contain the symbol's first stored M candle (which may be a partial listing month).
        if (!allMonthsExist || containsFirstStoredM || constituentMonths.length !== cfg.spanMonths) {
          continue;
        }

        const openPrice = constituentMonths[0].openPrice;
        const closePrice = constituentMonths[constituentMonths.length - 1].closePrice;
        let highPrice = constituentMonths[0].highPrice;
        let lowPrice = constituentMonths[0].lowPrice;
        let volumeSum = 0;
        let hasAllVolumes = true;
        let turnoverSum = 0;
        let hasAllTurnovers = true;
        for (const mBar of constituentMonths) {
          if (mBar.highPrice > highPrice) highPrice = mBar.highPrice;
          if (mBar.lowPrice < lowPrice) lowPrice = mBar.lowPrice;
          if (mBar.volumeContracts !== null && Number.isFinite(mBar.volumeContracts)) {
            volumeSum += mBar.volumeContracts;
          } else {
            hasAllVolumes = false;
          }
          if (mBar.turnoverUsd !== null && Number.isFinite(mBar.turnoverUsd)) {
            turnoverSum += mBar.turnoverUsd;
          } else {
            hasAllTurnovers = false;
          }
        }

        const derivedSource = constituentMonths.length > 0 ? 'MEXC' : null;
        if (derivedSource === null) {
          skippedMixedSourceOpenTimesIso.push(new Date(periodOpenMs).toISOString());
          continue;
        }

        validDerivedBars.push({
          openTimeMs: periodOpenMs,
          closeTimeMs: periodCloseMs,
          openPrice,
          highPrice,
          lowPrice,
          closePrice,
          volumeContracts: hasAllVolumes ? Number(volumeSum.toFixed(8)) : null,
          turnoverUsd: hasAllTurnovers ? Number(turnoverSum.toFixed(4)) : null,
          isCompleted: true,
          source: derivedSource,
        });
      }
    }

    const client = await connectWithLagDiagnostics();
    const removeClientErrorListener = attachScannerPgClientError(client);
    try {
      await client.query('BEGIN');

      if (validDerivedBars.length === 0) {
        await client.query('COMMIT');
        await refreshReferenceCandleCacheForPair(instrumentId, cfg.tf);
        continue;
      }

      const openTimesIso = validDerivedBars.map((b) => new Date(b.openTimeMs).toISOString());
      const closeTimesIso = validDerivedBars.map((b) => new Date(b.closeTimeMs).toISOString());
      const openPrices = validDerivedBars.map((b) => b.openPrice);
      const highPrices = validDerivedBars.map((b) => b.highPrice);
      const lowPrices = validDerivedBars.map((b) => b.lowPrice);
      const closePrices = validDerivedBars.map((b) => b.closePrice);
      const volumes = validDerivedBars.map((b) => b.volumeContracts);
      const turnovers = validDerivedBars.map((b) => b.turnoverUsd);
      const sources = validDerivedBars.map((b) => b.source);

      await client.query(
        `
          INSERT INTO candles (
            instrument_id,
            timeframe,
            candle_open_time,
            candle_close_time,
            open_price,
            high_price,
            low_price,
            close_price,
            volume_contracts,
            turnover_usd,
            is_completed,
            is_reference_candle,
            source,
            is_reconciled_correction,
            updated_at
          )
          SELECT
            $1::varchar(64),
            $2::varchar(4),
            u.candle_open_time,
            u.candle_close_time,
            u.open_price,
            u.high_price,
            u.low_price,
            u.close_price,
            u.volume_contracts,
            u.turnover_usd,
            TRUE,
            FALSE,
            u.source,
            FALSE,
            NOW()
          FROM UNNEST(
            $3::timestamptz[],
            $4::timestamptz[],
            $5::numeric[],
            $6::numeric[],
            $7::numeric[],
            $8::numeric[],
            $9::numeric[],
            $10::numeric[],
            $11::varchar(32)[]
          ) AS u(
            candle_open_time,
            candle_close_time,
            open_price,
            high_price,
            low_price,
            close_price,
            volume_contracts,
            turnover_usd,
            source
          )
          ON CONFLICT (instrument_id, timeframe, candle_open_time) DO NOTHING
        `,
        [
          instrumentId,
          cfg.tf,
          openTimesIso,
          closeTimesIso,
          openPrices,
          highPrices,
          lowPrices,
          closePrices,
          volumes,
          turnovers,
          sources,
        ]
      );

      // Mark ONLY the newest closed period per symbol and timeframe as is_reference_candle = TRUE
      await client.query(
        `
          WITH latest_completed AS (
            SELECT candle_id
            FROM candles
            WHERE instrument_id = $1::varchar(64)
              AND timeframe = $2::varchar(4)
              AND is_completed = TRUE
            ORDER BY candle_open_time DESC
            LIMIT 1
          )
          UPDATE candles AS c
          SET
            is_reference_candle = (c.candle_id = (SELECT candle_id FROM latest_completed)),
            updated_at = NOW()
          WHERE c.instrument_id = $1::varchar(64)
            AND c.timeframe = $2::varchar(4)
            AND c.is_reference_candle IS DISTINCT FROM (c.candle_id = (SELECT candle_id FROM latest_completed))
        `,
        [instrumentId, cfg.tf]
      );

      await client.query('COMMIT');
    } catch (err) {
      await client.query('ROLLBACK').catch(() => { });
      throw err;
    } finally {
      removeClientErrorListener();
      client.release();
    }
    await refreshReferenceCandleCacheForPair(instrumentId, cfg.tf);
  }
  return rebuiltAnyTimeframe;
}

async function refreshLatestDerivedReferenceCandlesFromM(
  instrumentId: string,
  nowMs = Date.now()
): Promise<void> {
  const configs: ReadonlyArray<{ timeframe: DerivedCalendarTimeframe; spanMonths: number }> = [
    { timeframe: '3M', spanMonths: 3 },
    { timeframe: '6M', spanMonths: 6 },
    { timeframe: '1Y', spanMonths: 12 },
  ];
  const periods = configs.map((config) => {
    const closeMs = getExpectedLatestCalendarCandleCloseMs(nowMs, config.timeframe);
    const closeDate = new Date(closeMs);
    return {
      ...config,
      openMs: Date.UTC(closeDate.getUTCFullYear(), closeDate.getUTCMonth() - config.spanMonths, 1),
      closeMs,
    };
  });
  const queryStartMs = Math.min(...periods.map((period) => period.openMs));
  const queryEndMs = Math.max(...periods.map((period) => period.closeMs));
  const monthRes = await pool.query<{
    open_ms: string;
    open_price: string;
    high_price: string;
    low_price: string;
    close_price: string;
    volume_contracts: string | null;
    turnover_usd: string | null;
    source: string;
    first_open_ms: string | null;
  }>(
    `
      SELECT
        (EXTRACT(EPOCH FROM c.candle_open_time) * 1000)::bigint::text AS open_ms,
        c.open_price::text AS open_price,
        c.high_price::text AS high_price,
        c.low_price::text AS low_price,
        c.close_price::text AS close_price,
        c.volume_contracts::text AS volume_contracts,
        c.turnover_usd::text AS turnover_usd,
        c.source,
        (SELECT (EXTRACT(EPOCH FROM MIN(first_month.candle_open_time)) * 1000)::bigint::text
          FROM candles first_month
          WHERE first_month.instrument_id = $1::varchar(64)
            AND first_month.timeframe = 'M'
            AND first_month.is_completed = TRUE) AS first_open_ms
      FROM candles c
      WHERE c.instrument_id = $1::varchar(64)
        AND c.timeframe = 'M'
        AND c.is_completed = TRUE
        AND c.candle_open_time >= $2::timestamptz
        AND c.candle_open_time < $3::timestamptz
      ORDER BY c.candle_open_time ASC
    `,
    [instrumentId, new Date(queryStartMs).toISOString(), new Date(queryEndMs).toISOString()]
  );
  const monthlyByOpenMs = new Map<number, {
    openPrice: number;
    highPrice: number;
    lowPrice: number;
    closePrice: number;
    volumeContracts: number | null;
    turnoverUsd: number | null;
    source: string;
  }>();
  let firstStoredMonthOpenMs: number | null = null;
  for (const row of monthRes.rows) {
    const openMs = Number(row.open_ms);
    if (firstStoredMonthOpenMs === null && row.first_open_ms !== null) {
      firstStoredMonthOpenMs = Number(row.first_open_ms);
    }
    monthlyByOpenMs.set(openMs, {
      openPrice: Number(row.open_price),
      highPrice: Number(row.high_price),
      lowPrice: Number(row.low_price),
      closePrice: Number(row.close_price),
      volumeContracts: row.volume_contracts === null ? null : Number(row.volume_contracts),
      turnoverUsd: row.turnover_usd === null ? null : Number(row.turnover_usd),
      source: row.source,
    });
  }

  const derivedRows: NormalizedKlineBar[] = [];
  for (const period of periods) {
    const periodOpenDate = new Date(period.openMs);
    const monthOpenTimes = Array.from({ length: period.spanMonths }, (_, offset) =>
      Date.UTC(periodOpenDate.getUTCFullYear(), periodOpenDate.getUTCMonth() + offset, 1)
    );
    const constituents = Array.from({ length: period.spanMonths }, (_, offset) =>
      monthlyByOpenMs.get(monthOpenTimes[offset])
    );
    if (
      constituents.some((bar) => !bar || bar.source !== 'MEXC') ||
      (firstStoredMonthOpenMs !== null && monthOpenTimes.includes(firstStoredMonthOpenMs))
    ) continue;

    const monthlyBars = constituents as Array<NonNullable<(typeof constituents)[number]>>;
    const volumes = monthlyBars.map((bar) => bar.volumeContracts);
    const turnovers = monthlyBars.map((bar) => bar.turnoverUsd);
    derivedRows.push({
      openTimeMs: period.openMs,
      closeTimeMs: period.closeMs,
      openPrice: monthlyBars[0].openPrice,
      highPrice: Math.max(...monthlyBars.map((bar) => bar.highPrice)),
      lowPrice: Math.min(...monthlyBars.map((bar) => bar.lowPrice)),
      closePrice: monthlyBars[monthlyBars.length - 1].closePrice,
      volumeContracts: volumes.every((value) => value !== null && Number.isFinite(value))
        ? Number((volumes as number[]).reduce((sum, value) => sum + value, 0).toFixed(8))
        : null,
      turnoverUsd: turnovers.every((value) => value !== null && Number.isFinite(value))
        ? Number((turnovers as number[]).reduce((sum, value) => sum + value, 0).toFixed(4))
        : null,
      isCompleted: true,
      source: 'MEXC',
    });
  }

  const client = await connectWithLagDiagnostics();
  const removeClientErrorListener = attachScannerPgClientError(client);
  try {
    await client.query('BEGIN');
    if (derivedRows.length > 0) {
      await client.query(
        `
          INSERT INTO candles (
            instrument_id, timeframe, candle_open_time, candle_close_time,
            open_price, high_price, low_price, close_price,
            volume_contracts, turnover_usd, is_completed, is_reference_candle,
            source, is_reconciled_correction, updated_at
          )
          SELECT
            $1::varchar(64), u.timeframe, u.candle_open_time, u.candle_close_time,
            u.open_price, u.high_price, u.low_price, u.close_price,
            u.volume_contracts, u.turnover_usd, TRUE, FALSE,
            'MEXC', FALSE, NOW()
          FROM UNNEST(
            $2::varchar(4)[], $3::timestamptz[], $4::timestamptz[],
            $5::numeric[], $6::numeric[], $7::numeric[], $8::numeric[],
            $9::numeric[], $10::numeric[]
          ) AS u(timeframe, candle_open_time, candle_close_time, open_price, high_price,
                 low_price, close_price, volume_contracts, turnover_usd)
          ON CONFLICT (instrument_id, timeframe, candle_open_time) DO UPDATE SET
            candle_close_time = EXCLUDED.candle_close_time,
            open_price = EXCLUDED.open_price,
            high_price = EXCLUDED.high_price,
            low_price = EXCLUDED.low_price,
            close_price = EXCLUDED.close_price,
            volume_contracts = EXCLUDED.volume_contracts,
            turnover_usd = EXCLUDED.turnover_usd,
            is_completed = TRUE,
            source = 'MEXC',
            updated_at = NOW()
        `,
        [
          instrumentId,
          derivedRows.map((row) => periods.find((period) => period.openMs === row.openTimeMs)?.timeframe ?? '3M'),
          derivedRows.map((row) => new Date(row.openTimeMs).toISOString()),
          derivedRows.map((row) => new Date(row.closeTimeMs).toISOString()),
          derivedRows.map((row) => row.openPrice),
          derivedRows.map((row) => row.highPrice),
          derivedRows.map((row) => row.lowPrice),
          derivedRows.map((row) => row.closePrice),
          derivedRows.map((row) => row.volumeContracts),
          derivedRows.map((row) => row.turnoverUsd),
        ]
      );
    }
    await client.query(
      `
        UPDATE candles AS c
        SET is_reference_candle = COALESCE(
          c.candle_id = (
            SELECT newest.candle_id
            FROM candles newest
            WHERE newest.instrument_id = c.instrument_id
              AND newest.timeframe = c.timeframe
              AND newest.is_completed = TRUE
            ORDER BY newest.candle_open_time DESC
            LIMIT 1
          ), FALSE
        ), updated_at = NOW()
        WHERE c.instrument_id = $1::varchar(64)
          AND c.timeframe = ANY($2::varchar(4)[])
          AND c.is_reference_candle IS DISTINCT FROM COALESCE(
            c.candle_id = (
              SELECT newest.candle_id
              FROM candles newest
              WHERE newest.instrument_id = c.instrument_id
                AND newest.timeframe = c.timeframe
                AND newest.is_completed = TRUE
              ORDER BY newest.candle_open_time DESC
              LIMIT 1
            ), FALSE
          )
      `,
      [instrumentId, configs.map((config) => config.timeframe)]
    );
    await client.query('COMMIT');
  } catch (error) {
    await client.query('ROLLBACK').catch(() => {});
    throw error;
  } finally {
    removeClientErrorListener();
    client.release();
  }

  const refs = await pool.query<{
    timeframe: DerivedCalendarTimeframe;
    candle_open_time: Date;
    candle_close_time: Date;
    high_price: string;
    low_price: string;
  }>(
    `
      SELECT timeframe, candle_open_time, candle_close_time,
        high_price::text AS high_price, low_price::text AS low_price
      FROM candles
      WHERE instrument_id = $1::varchar(64)
        AND timeframe = ANY($2::varchar(4)[])
        AND is_reference_candle = TRUE
        AND is_completed = TRUE
    `,
    [instrumentId, configs.map((config) => config.timeframe)]
  );
  for (const timeframe of configs.map((config) => config.timeframe)) {
    referenceCandlesCache.delete(`${instrumentId}|${timeframe}`);
  }
  for (const row of refs.rows) {
    const openIso = new Date(row.candle_open_time).toISOString();
    const closeDate = new Date(row.candle_close_time);
    referenceCandlesCache.set(`${instrumentId}|${row.timeframe}`, {
      instrumentId,
      timeframe: row.timeframe,
      referenceCandleOpenTimeIso: openIso,
      referenceCandleCloseTimeIso: closeDate.toISOString(),
      referenceCandleCloseTimeMs: closeDate.getTime(),
      referenceHigh: Number(row.high_price),
      referenceLow: Number(row.low_price),
    });
  }
}

async function buildDerivedCalendarCandlesForAllStoredM(reason: string): Promise<void> {
  if (!collectorActive) return;
  const rebuildStartedAtMs = Date.now();
  try {
    const instRes = await pool.query<{ instrument_id: string; base_asset: string | null }>(
      `
        SELECT DISTINCT c.instrument_id, i.base_asset
        FROM candles AS c
        JOIN instruments AS i ON i.instrument_id = c.instrument_id
        WHERE c.timeframe = 'M' AND c.is_completed = TRUE
          AND i.status = 'ACTIVE'
          AND i.quote_asset = ANY($1::varchar[])
        ORDER BY c.instrument_id ASC
      `,
      [ALLOWED_QUOTE_ASSETS]
    );
    const eligibleRows = instRes.rows.filter((row) => !isExcludedStockSymbol(row.base_asset));
    const n = eligibleRows.length;
    let skipped = 0;
    let rebuilt = 0;
    let i = 0;
    for (const row of eligibleRows) {
      if (!collectorActive) break;
      const symbolStartedAtMs = Date.now();
      const symbolRebuilt = await buildDerivedCalendarCandlesFromM(row.instrument_id);
      if (symbolRebuilt) rebuilt += 1;
      else skipped += 1;
      console.log(`[DerivedRebuild] symbol=${i + 1}/${n} id=${row.instrument_id} ms=${Date.now() - symbolStartedAtMs}`);
      i += 1;
    }
    const syncHealthStartedAtMs = Date.now();
    await syncDerivedCalendarKlinesHealthFromM();
    console.log(`[DerivedRebuild] syncHealth ms=${Date.now() - syncHealthStartedAtMs}`);
    appendCollectorLog(
      'DERIVED_HTF_CANDLES_BUILT',
      `Built 3M/6M/1Y closed candles from stored M history for ${instRes.rows.length} symbols (${reason}).`
    );
    console.log(`[DerivedRebuild] total=${n} skipped=${skipped} rebuilt=${rebuilt} elapsed_ms=${Date.now() - rebuildStartedAtMs}`);
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    console.log(`[DerivedRebuild] error message=${msg}`);
    appendCollectorLog(
      'DERIVED_HTF_CANDLES_ERROR',
      `Failed to build 3M/6M/1Y candles (${reason}): ${msg}`,
      'warn'
    );
  }
}

function getNextQuarterStartUtcMs(nowMs: number): number {
  const d = new Date(nowMs);
  const year = d.getUTCFullYear();
  const month = d.getUTCMonth(); // 0..11
  const nextQuarterMonth = Math.floor(month / 3) * 3 + 3;
  return Date.UTC(year, nextQuarterMonth, 1, 0, 0, 5, 0); // 5s after 00:00:00 UTC on 1st of Jan/Apr/Jul/Oct
}

function scheduleNextDerivedCalendarBoundaryRun(): void {
  if (derivedHtfBoundaryTimeout) {
    clearTimeout(derivedHtfBoundaryTimeout);
    derivedHtfBoundaryTimeout = null;
  }
  if (!collectorActive) return;

  const nowMs = Date.now();
  const nextBoundaryMs = getNextQuarterStartUtcMs(nowMs);
  // Node setTimeout max delay is 2^31 - 1 ms (~24.85 days)
  const MAX_TIMEOUT_MS = 2_147_483_647;
  const delayMs = Math.max(1000, nextBoundaryMs - nowMs);

  if (delayMs > MAX_TIMEOUT_MS) {
    derivedHtfBoundaryTimeout = setTimeout(() => {
      scheduleNextDerivedCalendarBoundaryRun();
    }, MAX_TIMEOUT_MS);
    return;
  }

  derivedHtfBoundaryTimeout = setTimeout(() => {
    if (!collectorActive) return;
    void (async () => {
      const mInstRes = await pool.query<{
        instrument_id: string;
        mexc_symbol: string | null;
      }>(
        `
          SELECT
            i.instrument_id,
            i.mexc_symbol
          FROM instruments i
          WHERE i.instrument_id IN (
            SELECT DISTINCT instrument_id FROM candles WHERE timeframe = 'M'
          )
        `
      );
      const candidates: BackfillCandidate[] = [];
      for (const r of mInstRes.rows) {
        if (!r.mexc_symbol) continue;
        candidates.push({
          instrumentId: r.instrument_id,
          mexcSymbol: r.mexc_symbol,
        });
      }
      await enqueueQualifiedSymbolsForKlineBackfill(candidates);
      await buildDerivedCalendarCandlesForAllStoredM('quarter/half-year/year boundary');
      scheduleNextDerivedCalendarBoundaryRun();
    })();
  }, delayMs);
}

async function backfillInstrumentTimeframe(
  candidate: BackfillCandidate,
  tf: BackfillTimeframe
): Promise<boolean> {
  const key = `${candidate.instrumentId}|${tf}`;
  const nowMs = Date.now();
  const existingBoundsRes = await pool.query<{
    cnt: string;
    max_open_sec: string | null;
    max_close_ms: string | null;
    span_bars: string | null;
  }>(
    `
      SELECT
        COUNT(*) FILTER (WHERE is_completed = TRUE)::text AS cnt,
        EXTRACT(EPOCH FROM MAX(candle_open_time) FILTER (WHERE is_completed = TRUE))::bigint::text AS max_open_sec,
        (EXTRACT(EPOCH FROM MAX(candle_close_time) FILTER (WHERE is_completed = TRUE)) * 1000)::bigint::text AS max_close_ms,
        CASE
          WHEN $2::varchar(4) = '4H' THEN
            ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 14400.0) + 1
          WHEN $2::varchar(4) = 'D' THEN
            ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 86400.0) + 1
          WHEN $2::varchar(4) = 'W' THEN
            ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 604800.0) + 1
          ELSE
            ((EXTRACT(YEAR FROM AGE(MAX(candle_open_time), MIN(candle_open_time))) * 12) +
              EXTRACT(MONTH FROM AGE(MAX(candle_open_time), MIN(candle_open_time))) + 1)
        END::text AS span_bars
      FROM candles
      WHERE instrument_id = $1::varchar(64) AND timeframe = $2::varchar(4) AND is_completed = TRUE
    `,
    [candidate.instrumentId, tf]
  );

  const existingCount = Number(existingBoundsRes.rows[0]?.cnt ?? 0);
  const maxOpenSec = existingBoundsRes.rows[0]?.max_open_sec
    ? Number(existingBoundsRes.rows[0].max_open_sec)
    : null;
  const maxCloseMs = existingBoundsRes.rows[0]?.max_close_ms
    ? Number(existingBoundsRes.rows[0].max_close_ms)
    : null;
  const spanBars = existingBoundsRes.rows[0]?.span_bars
    ? Number(existingBoundsRes.rows[0].span_bars)
    : 0;
  const hasInternalGap = existingCount > 1 && spanBars > existingCount;
  const expectedCloseMs = getExpectedLatestClosedCandleCloseMs(nowMs, tf);


  if (existingCount === 0 && !shouldRecheckNoHistoryTimeframe(key, tf, nowMs)) {
    return true;
  }

  const isUpToDate =
    existingCount > 0 &&
    maxCloseMs !== null &&
    maxCloseMs >= expectedCloseMs &&
    (!hasInternalGap || fullyBackfilledInstrumentTimeframes.has(key));

  if (isUpToDate) {
    noHistoryYetByInstrumentTimeframe.delete(key);
    fullyBackfilledInstrumentTimeframes.add(key);
    return true;
  }

  if (existingCount > 0 && maxOpenSec !== null && !hasInternalGap) {
    const forwardBars = await fetchIncrementalForwardCandlesForTimeframe(
      candidate,
      tf,
      Math.max(0, maxOpenSec - 86400)
    );
    if (forwardBars && forwardBars.length > 0) {
      await upsertCandlesAndMarkReference(candidate.instrumentId, tf, forwardBars);
      if (tf === 'M') {
        await buildDerivedCalendarCandlesFromM(candidate.instrumentId);
      }
    }
    noHistoryYetByInstrumentTimeframe.delete(key);
    fullyBackfilledInstrumentTimeframes.add(key);
    return true;
  }

  const fullResult = await fetchTargetClosedCandlesForTimeframe(candidate, tf);
  if (fullResult) {
    const checkedNowMs = Date.now();
    if (fullResult.bars.length > 0) {
      noHistoryYetByInstrumentTimeframe.delete(key);
      await upsertCandlesAndMarkReference(candidate.instrumentId, tf, fullResult.bars);
      if (tf === 'M') {
        await buildDerivedCalendarCandlesFromM(candidate.instrumentId);
      }
      if (fullResult.reachedBeginning) {
        fullyBackfilledInstrumentTimeframes.add(key);
      }
    } else if (fullResult.reachedBeginning) {
      noHistoryYetByInstrumentTimeframe.set(key, {
        lastCheckedAtMs: checkedNowMs,
        boundaryCheckedMs: getExpectedLatestClosedCandleCloseMs(checkedNowMs, tf),
      });
      fullyBackfilledInstrumentTimeframes.add(key);
    }
  }
  return true;
}

async function drainKlineBackfillQueue(): Promise<void> {
  while (
    collectorActive &&
    !klineBackfillPaused &&
    activeKlineBackfillWorkers < KLINE_BACKFILL_CONCURRENCY &&
    klineBackfillQueue.length > 0
  ) {
    const candidate = klineBackfillQueue.shift();
    if (!candidate) break;

    activeKlineBackfillWorkers += 1;
    void (async () => {
      try {
        for (const tf of BACKFILL_TIMEFRAMES) {
          if (!collectorActive || klineBackfillPaused) break;
          await backfillInstrumentTimeframe(candidate, tf);
        }
        klineBackfillCompletedInstrumentsCount += 1;
        klineBackfillLastRunAt = new Date().toISOString();
      } catch (err) {
        const msg = err instanceof Error ? err.message : 'Unknown backfill error';
        appendCollectorLog(
          'KLINE_BACKFILL_ERROR',
          `Backfill error for ${candidate.mexcSymbol}: ${msg}`,
          'warn'
        );
      } finally {
        klineBackfillQueuedInstruments.delete(candidate.instrumentId);
        activeKlineBackfillWorkers -= 1;
        if (
          klineBackfillQueue.length > 0 &&
          !klineBackfillPaused
        ) {
          void drainKlineBackfillQueue();
        } else if (activeKlineBackfillWorkers === 0 && klineBackfillQueue.length === 0) {
          appendCollectorLog(
            'KLINE_BACKFILL_BATCH_COMPLETED',
            `K-line backfill queue drained (completedInstruments=${klineBackfillCompletedInstrumentsCount}).`
          );
        }
      }
    })();
  }
}

async function shouldEnqueueCandidateForKlineBackfill(
  candidateIds: string[]
): Promise<Set<string>> {
  const needsBackfill = new Set<string>();
  if (candidateIds.length === 0) return needsBackfill;

  type EligibilityRow = {
    instrument_id: string;
    timeframe: BackfillTimeframe;
    cnt: string;
    max_close_ms: string | null;
    span_bars: string | null;
  };
  let res: { rows: EligibilityRow[] };
  try {
    res = await pool.query<EligibilityRow>(
      `
        SELECT
          instrument_id,
          timeframe,
          COUNT(*)::text AS cnt,
          (EXTRACT(EPOCH FROM MAX(candle_close_time)) * 1000)::bigint::text AS max_close_ms,
          CASE
            WHEN timeframe = '4H' THEN
              ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 14400.0) + 1
            WHEN timeframe = 'D' THEN
              ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 86400.0) + 1
            WHEN timeframe = 'W' THEN
              ROUND(EXTRACT(EPOCH FROM (MAX(candle_open_time) - MIN(candle_open_time))) / 604800.0) + 1
            ELSE
              ((EXTRACT(YEAR FROM AGE(MAX(candle_open_time), MIN(candle_open_time))) * 12) +
                EXTRACT(MONTH FROM AGE(MAX(candle_open_time), MIN(candle_open_time))) + 1)
          END::text AS span_bars
        FROM candles
        WHERE instrument_id = ANY($1::varchar(64)[])
          AND timeframe IN ('4H', 'D', 'W', 'M')
          AND is_completed = TRUE
        GROUP BY instrument_id, timeframe
      `,
      [candidateIds]
    );
  } catch (err) {
    const code = (err as { code?: string } | null)?.code;
    const msg = err instanceof Error ? err.message : String(err);
    if (code === 'ETIMEDOUT' || /timeout/i.test(msg)) {
      for (const instrumentId of candidateIds) {
        console.log(`backfill_enqueue_db_timeout: ${instrumentId}`);
      }
    } else {
      console.warn(`[KlineBackfill] Enqueue eligibility DB query failed: ${msg}`);
    }
    return needsBackfill;
  }

  const byInstTf = new Map<
    string,
    { cnt: number; maxCloseMs: number | null; spanBars: number }
  >();
  for (const row of res.rows) {
    byInstTf.set(`${row.instrument_id}|${row.timeframe}`, {
      cnt: Number(row.cnt),
      maxCloseMs: row.max_close_ms ? Number(row.max_close_ms) : null,
      spanBars: row.span_bars ? Number(row.span_bars) : 0,
    });
  }

  const nowMs = Date.now();
  const expectedCloseByTf: Record<BackfillTimeframe, number> = {
    '4H': getExpectedLatestClosedCandleCloseMs(nowMs, '4H'),
    D: getExpectedLatestClosedCandleCloseMs(nowMs, 'D'),
    W: getExpectedLatestClosedCandleCloseMs(nowMs, 'W'),
    M: getExpectedLatestClosedCandleCloseMs(nowMs, 'M'),
  };

  for (const instId of candidateIds) {
    for (const tf of BACKFILL_TIMEFRAMES) {
      const key = `${instId}|${tf}`;
      const stats = byInstTf.get(key);
      if (!stats || stats.cnt === 0) {
        // First time qualifying or "no history yet" due for boundary/24h recheck
        if (shouldRecheckNoHistoryTimeframe(key, tf, nowMs)) {
          needsBackfill.add(instId);
          break;
        }
        continue;
      }
      // Clear "no history yet" flag if candles exist in DB
      noHistoryYetByInstrumentTimeframe.delete(key);

      // Check if newest closed candle is older than expected latest closed boundary
      if (stats.maxCloseMs === null || stats.maxCloseMs < expectedCloseByTf[tf]) {
        needsBackfill.add(instId);
        break;
      }
      // Check for internal timestamp gap (unless already verified on exchange in this process)
      if (
        stats.cnt > 1 &&
        stats.spanBars > stats.cnt &&
        !fullyBackfilledInstrumentTimeframes.has(key)
      ) {
        needsBackfill.add(instId);
        break;
      }
    }
  }

  return needsBackfill;
}

async function pruneAndCleanupCandlesOnStartup(): Promise<void> {
  klineBackfillPaused = true;
  try {
    // 1. Delete forming candles (is_completed = false) for 4H, D, W, M while never touching is_reference_candle = true
    const formingDelRes = await pool.query<{ timeframe: string; deleted_cnt: string }>(
      `
        WITH deleted AS (
          DELETE FROM candles
          WHERE timeframe IN ('4H', 'D', 'W', 'M')
            AND is_completed = FALSE
            AND is_reference_candle = FALSE
          RETURNING timeframe
        )
        SELECT timeframe, COUNT(*)::text AS deleted_cnt
        FROM deleted
        GROUP BY timeframe
      `
    );

    const formingDeletedByTf: Record<string, number> = { '4H': 0, D: 0, W: 0, M: 0 };
    for (const row of formingDelRes.rows) {
      formingDeletedByTf[row.timeframe] = Number(row.deleted_cnt);
    }

    // 2. Prune older closed candles for 4H, D, W keeping newest 500 per symbol, in batches of 50,000, never deleting is_reference_candle = true
    const prunedByTf: Record<string, number> = { '4H': 0, D: 0, W: 0 };
    for (const tf of ['4H', 'D', 'W'] as const) {
      while (true) {
        const batchRes = await pool.query<{ deleted_cnt: string }>(
          `
            WITH ranked AS (
              SELECT
                candle_id,
                is_reference_candle,
                ROW_NUMBER() OVER (
                  PARTITION BY instrument_id
                  ORDER BY candle_open_time DESC
                ) AS rn
              FROM candles
              WHERE timeframe = $1::varchar(4)
            ),
            to_delete AS (
              SELECT candle_id
              FROM ranked
              WHERE rn > $2::int
                AND is_reference_candle = FALSE
              LIMIT 50000
            ),
            deleted AS (
              DELETE FROM candles
              WHERE candle_id IN (SELECT candle_id FROM to_delete)
              RETURNING candle_id
            )
            SELECT COUNT(*)::text AS deleted_cnt FROM deleted
          `,
          [tf, KLINE_BACKFILL_MAX_CANDLES_4H_D_W]
        );
        const batchDeleted = Number(batchRes.rows[0]?.deleted_cnt ?? 0);
        prunedByTf[tf] += batchDeleted;
        if (batchDeleted < 50000) {
          break;
        }
      }
    }

    const totalFormingDeleted =
      formingDeletedByTf['4H'] +
      formingDeletedByTf.D +
      formingDeletedByTf.W +
      formingDeletedByTf.M;
    const totalPruned = prunedByTf['4H'] + prunedByTf.D + prunedByTf.W;

    if (totalFormingDeleted > 0 || totalPruned > 0) {
      appendCollectorLog(
        'CANDLES_PRUNED',
        `Candles pruned (formingDeleted: 4H=${formingDeletedByTf['4H']}, D=${formingDeletedByTf.D}, W=${formingDeletedByTf.W}, M=${formingDeletedByTf.M}; olderOver500Deleted: 4H=${prunedByTf['4H']}, D=${prunedByTf.D}, W=${prunedByTf.W}); running VACUUM FULL ANALYZE candles...`
      );
      await pool.query('VACUUM (FULL, ANALYZE) candles');
      appendCollectorLog('CANDLES_VACUUM_COMPLETED', 'VACUUM (FULL, ANALYZE) candles completed.');
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    appendCollectorLog('CANDLES_PRUNE_ERROR', `Candle prune error: ${msg}`, 'warn');
  } finally {
    klineBackfillPaused = false;
    void drainKlineBackfillQueue();
  }
}

async function enqueueQualifiedSymbolsForKlineBackfill(
  candidates: BackfillCandidate[]
): Promise<void> {
  if (!collectorActive || klineBackfillPaused || candidates.length === 0) return;

  const unqueuedCandidates = candidates.filter(
    (c) => !klineBackfillQueuedInstruments.has(c.instrumentId)
  );
  if (unqueuedCandidates.length === 0) return;

  let eligibleIds: Set<string>;
  try {
    eligibleIds = await shouldEnqueueCandidateForKlineBackfill(
      unqueuedCandidates.map((c) => c.instrumentId)
    );
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    console.warn(
      `[KlineBackfill] Enqueue eligibility check failed (${msg}); candidates left unqueued, retry next cycle`
    );
    return;
  }

  let added = 0;
  for (const c of unqueuedCandidates) {
    if (!eligibleIds.has(c.instrumentId)) continue;
    if (klineBackfillQueuedInstruments.has(c.instrumentId)) continue;

    klineBackfillQueuedInstruments.add(c.instrumentId);
    klineBackfillQueue.push(c);
    klineBackfillTotalQueuedCount += 1;
    added += 1;
  }

  if (added > 0) {
    appendCollectorLog(
      'KLINE_BACKFILL_ENQUEUED',
      `Enqueued ${added} tracked symbols for 4H/D/W/M candle backfill (queueSize=${klineBackfillQueue.length}).`
    );
    void drainKlineBackfillQueue();
  }
}

// ============================================================================
// Step 5.9: Historical Gap Detection & Repair Engine
// ============================================================================

const GAP_REPAIR_MAX_ATTEMPTS = 3;
const GAP_REPAIR_COOLDOWN_MS = 24 * 60 * 60 * 1000; // 24 hours
const GAP_RECONCILE_RUN_COOLDOWN_MS = 60 * 1000; // 60 seconds

let isGapReconcileInProgress = false;
let lastGapReconcileCompletedAtMs = 0;

interface GapRecord {
  gap_id: string;
  instrument_id: string;
  timeframe: BackfillTimeframe;
  gap_start_open_time: Date;
  gap_end_open_time: Date;
  missing_candle_count: number;
  status: 'OPEN' | 'REPAIRED' | 'UNRECOVERABLE';
  repair_attempt_count: number;
  last_attempt_at: Date | null;
  last_attempt_exchange: 'MEXC' | null;
  repaired_at: Date | null;
  repair_source: 'MEXC' | null;
  notes: string | null;
}

interface GapDetectionResult {
  trackedCount: number;
  detectedCount: number;
  insertedGapsCount: number;
}

interface GapRepairRunResult {
  eligibleGapsCount: number;
  skippedNotEligibleCount: number;
  attemptedGapsCount: number;
  repairedGapsCount: number;
  unrecoverableGapsCount: number;
  stillOpenGapsCount: number;
  candlesInsertedTotal: number;
  rebuiltDerivedInstrumentCount: number;
  stoppedOn429: boolean;
  gapDetails: Array<{
    gapId: string;
    instrumentId: string;
    timeframe: string;
    missingCount: number;
    returnedCount: number;
    insertedCount: number;
    status: string;
    notes: string;
  }>;
}

export interface RepairGapDeps {
  fetchBars?: (
    symbol: string,
    timeframe: BackfillTimeframe,
    startSec: number,
    endSec: number
  ) => Promise<NormalizedKlineBar[] | null>;
  client?: Pool | PoolClient;
}

export interface RepairGapOptions {
  force?: boolean;
  timeframe?: BackfillTimeframe;
  maxGaps?: number;
  instrumentId?: string;
  ignoreSpacing?: boolean;
  deps?: RepairGapDeps;
}

async function getTrackedInstrumentIdsForGapEngine(client?: Pool | PoolClient): Promise<string[]> {
  const db = client ?? pool;
  const snapRes = await db.query<{ instrument_id: string }>(
    `
      WITH latest_run AS (
        SELECT MAX(snapshot_time) AS snapshot_time
        FROM liquidity_snapshots
      )
      SELECT i.instrument_id
      FROM liquidity_snapshots ls
      JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
      JOIN instruments i ON i.instrument_id = ls.instrument_id
      WHERE ${scannerThresholdQualificationSql('ls')}
        AND i.status = 'ACTIVE'
        AND i.is_public_api_available = TRUE
        AND i.mexc_symbol IS NOT NULL
      ORDER BY ls.turnover_24h_usd DESC, i.mexc_symbol ASC
    `
  );
  return snapRes.rows.map((r) => r.instrument_id);
}

async function detectTrackedCandleGaps(
  client?: Pool | PoolClient,
  filterInstrumentId?: string
): Promise<GapDetectionResult> {
  const db = client ?? pool;
  let trackedIds: string[];
  if (filterInstrumentId) {
    trackedIds = [filterInstrumentId];
  } else {
    trackedIds = await getTrackedInstrumentIdsForGapEngine(db);
  }
  if (trackedIds.length === 0) {
    return { trackedCount: 0, detectedCount: 0, insertedGapsCount: 0 };
  }

  const detectInsertQuery = `
    WITH ordered AS (
      SELECT
        c.instrument_id,
        c.timeframe,
        c.candle_open_time,
        LEAD(c.candle_open_time) OVER (PARTITION BY c.instrument_id, c.timeframe ORDER BY c.candle_open_time) AS next_open
      FROM candles c
      WHERE c.instrument_id = ANY($1::varchar[])
        AND c.is_completed = TRUE
        AND c.timeframe IN ('4H', 'D', 'W', 'M')
    ),
    gaps AS (
      SELECT
        instrument_id,
        timeframe,
        CASE
          WHEN timeframe = '4H' THEN candle_open_time + interval '4 hours'
          WHEN timeframe = 'D' THEN candle_open_time + interval '1 day'
          WHEN timeframe = 'W' THEN candle_open_time + interval '7 days'
          WHEN timeframe = 'M' THEN candle_open_time + interval '1 month'
        END AS gap_start_open_time,
        CASE
          WHEN timeframe = '4H' THEN next_open - interval '4 hours'
          WHEN timeframe = 'D' THEN next_open - interval '1 day'
          WHEN timeframe = 'W' THEN next_open - interval '7 days'
          WHEN timeframe = 'M' THEN next_open - interval '1 month'
        END AS gap_end_open_time,
        CASE
          WHEN timeframe = '4H' THEN (EXTRACT(EPOCH FROM (next_open - candle_open_time)) / 14400)::integer - 1
          WHEN timeframe = 'D' THEN (EXTRACT(EPOCH FROM (next_open - candle_open_time)) / 86400)::integer - 1
          WHEN timeframe = 'W' THEN (EXTRACT(EPOCH FROM (next_open - candle_open_time)) / (7 * 86400))::integer - 1
          WHEN timeframe = 'M' THEN ((EXTRACT(YEAR FROM next_open) - EXTRACT(YEAR FROM candle_open_time)) * 12 +
                                     (EXTRACT(MONTH FROM next_open) - EXTRACT(MONTH FROM candle_open_time)) - 1)::integer
        END AS missing_candle_count
      FROM ordered
      WHERE next_open IS NOT NULL
        AND (
          (timeframe = '4H' AND next_open > candle_open_time + interval '4 hours') OR
          (timeframe = 'D' AND next_open > candle_open_time + interval '1 day') OR
          (timeframe = 'W' AND next_open > candle_open_time + interval '7 days') OR
          (timeframe = 'M' AND next_open > candle_open_time + interval '1 month')
        )
    )
    INSERT INTO candle_gaps (
      instrument_id,
      timeframe,
      gap_start_open_time,
      gap_end_open_time,
      missing_candle_count,
      status
    )
    SELECT
      instrument_id,
      timeframe,
      gap_start_open_time,
      gap_end_open_time,
      missing_candle_count,
      'OPEN'
    FROM gaps
    ON CONFLICT (instrument_id, timeframe, gap_start_open_time) DO NOTHING
    RETURNING gap_id;
  `;

  const insertRes = await db.query(detectInsertQuery, [trackedIds]);
  const totalGapsRes = await db.query<{ cnt: string }>(
    `SELECT COUNT(*)::text AS cnt FROM candle_gaps WHERE instrument_id = ANY($1::varchar[])`,
    [trackedIds]
  );

  return {
    trackedCount: trackedIds.length,
    detectedCount: Number(totalGapsRes.rows[0]?.cnt ?? 0),
    insertedGapsCount: insertRes.rows.length,
  };
}

async function repairEligibleCandleGaps(
  options?: RepairGapOptions,
  deps?: RepairGapDeps
): Promise<GapRepairRunResult> {
  const db = deps?.client ?? options?.deps?.client ?? pool;
  const injectedFetcher = deps?.fetchBars ?? options?.deps?.fetchBars;
  const repairSource = 'MEXC';
  const ignoreSpacing = options?.ignoreSpacing ?? options?.force ?? false;
  const targetTf = options?.timeframe;
  const targetInstrumentId = options?.instrumentId;
  const maxGaps = options?.maxGaps;

  let candidateQuery = `
    SELECT
      gap_id::text AS gap_id,
      instrument_id,
      timeframe,
      gap_start_open_time,
      gap_end_open_time,
      missing_candle_count,
      status,
      repair_attempt_count,
      last_attempt_at,
      last_attempt_exchange,
      repaired_at,
      repair_source,
      notes
    FROM candle_gaps
    WHERE 1=1
  `;
  const candidateParams: unknown[] = [];

  if (targetInstrumentId) {
    candidateParams.push(targetInstrumentId);
    candidateQuery += ` AND instrument_id = $${candidateParams.length}::varchar(64)`;
  }
  if (targetTf) {
    candidateParams.push(targetTf);
    candidateQuery += ` AND timeframe = $${candidateParams.length}::varchar(4)`;
  }

  candidateQuery += `
    ORDER BY
      CASE
        WHEN timeframe = 'M' THEN 1
        WHEN timeframe = 'W' THEN 2
        WHEN timeframe = 'D' THEN 3
        WHEN timeframe = '4H' THEN 4
        ELSE 5
      END,
      instrument_id ASC,
      gap_start_open_time ASC
  `;

  const candidateRes = await db.query<GapRecord>(candidateQuery, candidateParams);
  const candidateGaps = candidateRes.rows;

  const nowMs = Date.now();
  const eligibleGaps: GapRecord[] = [];
  let skippedNotEligible = 0;

  for (const g of candidateGaps) {
    if (g.status !== 'OPEN') {
      skippedNotEligible += 1;
      continue;
    }
    if (g.repair_attempt_count >= GAP_REPAIR_MAX_ATTEMPTS) {
      skippedNotEligible += 1;
      continue;
    }
    if (!ignoreSpacing && g.last_attempt_at) {
      const lastAttemptMs = new Date(g.last_attempt_at).getTime();
      if (nowMs - lastAttemptMs < GAP_REPAIR_COOLDOWN_MS) {
        skippedNotEligible += 1;
        continue;
      }
    }
    eligibleGaps.push(g);
    if (maxGaps && eligibleGaps.length >= maxGaps) {
      break;
    }
  }

  let attemptedCount = 0;
  let repairedCount = 0;
  let unrecoverableCount = 0;
  let stillOpenCount = 0;
  let candlesInsertedTotal = 0;
  let stoppedOn429 = false;
  const repairedMInstrumentIds = new Set<string>();
  const touchedPairs = new Map<string, Set<AllCandleTimeframe>>();
  const gapDetails: GapRepairRunResult['gapDetails'] = [];

  for (const gap of eligibleGaps) {
    let repairSymbol: string | null = null;
      for (const meta of activeInstrumentsByMexcSymbol.values()) {
        if (meta.instrumentId === gap.instrument_id) {
          repairSymbol = meta.mexcSymbol;
          break;
        }
      }
      if (!repairSymbol) {
        const instRow = await db.query<{ mexc_symbol: string }>(
          `SELECT mexc_symbol FROM instruments WHERE instrument_id = $1`,
          [gap.instrument_id]
        );
        repairSymbol = instRow.rows[0]?.mexc_symbol ?? null;
      }

    attemptedCount += 1;
    if (!repairSymbol) {
      const nextAttemptCount = gap.repair_attempt_count + 1;
      const isUnrecoverable = nextAttemptCount >= GAP_REPAIR_MAX_ATTEMPTS;
      const nextStatus = isUnrecoverable ? 'UNRECOVERABLE' : 'OPEN';
      const notes = `${repairSource} symbol not found for instrument ${gap.instrument_id}`;
      await db.query(
        `
          UPDATE candle_gaps
          SET
            status = $1::varchar(16),
            repair_attempt_count = $2::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $5::varchar(16),
            notes = $3::text,
            updated_at = NOW()
          WHERE gap_id = $4::bigint
        `,
        [nextStatus, nextAttemptCount, notes, gap.gap_id, repairSource]
      );
      if (isUnrecoverable) unrecoverableCount += 1;
      else stillOpenCount += 1;
      gapDetails.push({
        gapId: gap.gap_id,
        instrumentId: gap.instrument_id,
        timeframe: gap.timeframe,
        missingCount: gap.missing_candle_count,
        returnedCount: 0,
        insertedCount: 0,
        status: nextStatus,
        notes,
      });
      continue;
    }


    const gapStartMs = new Date(gap.gap_start_open_time).getTime();
    const gapEndMs = new Date(gap.gap_end_open_time).getTime();
    const startSec = Math.floor(gapStartMs / 1000);
    const endSec = Math.floor(computeCandleCloseTimeMs(gapEndMs, gap.timeframe) / 1000);

    let bars: NormalizedKlineBar[] | null = null;
    let fetchError: string | null = null;

    try {
      bars = injectedFetcher
        ? await injectedFetcher(repairSymbol, gap.timeframe, startSec, endSec)
        : await fetchMexcKlinePage(repairSymbol, gap.timeframe, startSec, endSec);
    } catch (err) {
      const errMsg = err instanceof Error ? err.message : String(err);
      fetchError = errMsg;
      bars = null;
      if (errMsg.includes('429')) {
        stoppedOn429 = true;
      }
    }

    // C4 Rule 1: A fetch that returns null (error) is NOT counted as an attempt
    if (bars === null) {
      const notes = fetchError ? `Fetch error: ${fetchError}` : 'Fetch returned null (error)';
      await db.query(
        `
          UPDATE candle_gaps
          SET
            notes = $1::text,
            updated_at = NOW()
          WHERE gap_id = $2::bigint
        `,
        [notes, gap.gap_id]
      );
      stillOpenCount += 1;
      gapDetails.push({
        gapId: gap.gap_id,
        instrumentId: gap.instrument_id,
        timeframe: gap.timeframe,
        missingCount: gap.missing_candle_count,
        returnedCount: 0,
        insertedCount: 0,
        status: 'OPEN',
        notes,
      });
      if (stoppedOn429) {
        break;
      }
      continue;
    }

    // C4 Rule 2: An empty or partial result IS counted as an attempt
    const nextAttemptCount = gap.repair_attempt_count + 1;

    const validGapBars = bars.filter((b) => {
      return (
        b.openTimeMs >= gapStartMs &&
        b.openTimeMs <= gapEndMs &&
        b.isCompleted &&
        Number.isFinite(b.openPrice) &&
        Number.isFinite(b.highPrice) &&
        Number.isFinite(b.lowPrice) &&
        Number.isFinite(b.closePrice) &&
        b.highPrice >= b.lowPrice
      );
    });

    let insertedForThisGap = 0;
    if (validGapBars.length > 0) {
      for (const b of validGapBars) {
        const insRes = await db.query(
          `
            INSERT INTO candles (
              instrument_id,
              timeframe,
              candle_open_time,
              candle_close_time,
              open_price,
              high_price,
              low_price,
              close_price,
              volume_contracts,
              turnover_usd,
              is_completed,
              is_reference_candle,
              source
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, FALSE, $11)
            ON CONFLICT (instrument_id, timeframe, candle_open_time) DO NOTHING
            RETURNING candle_id;
          `,
          [
            gap.instrument_id,
            gap.timeframe,
            new Date(b.openTimeMs),
            new Date(b.closeTimeMs),
            b.openPrice,
            b.highPrice,
            b.lowPrice,
            b.closePrice,
            b.volumeContracts,
            b.turnoverUsd,
            repairSource,
          ]
        );
        if (insRes.rows.length > 0) {
          insertedForThisGap += 1;
        }
      }
      candlesInsertedTotal += insertedForThisGap;
      if (insertedForThisGap > 0) {
        let tfSet = touchedPairs.get(gap.instrument_id);
        if (!tfSet) {
          tfSet = new Set<AllCandleTimeframe>();
          touchedPairs.set(gap.instrument_id, tfSet);
        }
        tfSet.add(gap.timeframe);
        if (gap.timeframe === 'M') {
          repairedMInstrumentIds.add(gap.instrument_id);
          tfSet.add('3M');
          tfSet.add('6M');
          tfSet.add('1Y');
        }
      }
    }

    const isFullyRepaired = insertedForThisGap >= gap.missing_candle_count;
    const isPartialRepaired = insertedForThisGap > 0 && insertedForThisGap < gap.missing_candle_count;
    const isExhausted = nextAttemptCount >= GAP_REPAIR_MAX_ATTEMPTS;

    let nextStatus: 'OPEN' | 'REPAIRED' | 'UNRECOVERABLE';
    let notes: string;

    if (isFullyRepaired) {
      nextStatus = 'REPAIRED';
      notes = `Fully repaired: inserted ${insertedForThisGap}/${gap.missing_candle_count} candles`;
      repairedCount += 1;
      await db.query(
        `
          UPDATE candle_gaps
          SET
            status = 'REPAIRED',
            repair_attempt_count = $1::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $4::varchar(16),
            repaired_at = NOW(),
            repair_source = $4::varchar(32),
            notes = $2::text,
            updated_at = NOW()
          WHERE gap_id = $3::bigint
        `,
        [nextAttemptCount, notes, gap.gap_id, repairSource]
      );
    } else if (isPartialRepaired) {
      // C4 Rule 3: a partly filled gap row is closed REPAIRED with notes 'partial: n of m filled' and the remaining runs become new rows with 0 attempts
      nextStatus = 'REPAIRED';
      notes = `partial: ${insertedForThisGap} of ${gap.missing_candle_count} filled`;
      repairedCount += 1;
      await db.query(
        `
          UPDATE candle_gaps
          SET
            status = 'REPAIRED',
            repair_attempt_count = $1::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $4::varchar(16),
            repaired_at = NOW(),
            repair_source = $4::varchar(32),
            notes = $2::text,
            updated_at = NOW()
          WHERE gap_id = $3::bigint
        `,
        [nextAttemptCount, notes, gap.gap_id, repairSource]
      );
      // Detect remaining gap runs and insert new rows with 0 attempts
      await detectTrackedCandleGaps(db, gap.instrument_id);
    } else if (isExhausted) {
      nextStatus = 'UNRECOVERABLE';
      notes = `${repairSource} returned 0 candles in gap window; max attempts reached (${nextAttemptCount}/${GAP_REPAIR_MAX_ATTEMPTS})`;
      unrecoverableCount += 1;
      await db.query(
        `
          UPDATE candle_gaps
          SET
            status = 'UNRECOVERABLE',
            repair_attempt_count = $1::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $4::varchar(16),
            notes = $2::text,
            updated_at = NOW()
          WHERE gap_id = $3::bigint
        `,
        [nextAttemptCount, notes, gap.gap_id, repairSource]
      );
    } else {
      nextStatus = 'OPEN';
      notes = `${repairSource} returned 0 candles in gap window (attempt ${nextAttemptCount}/${GAP_REPAIR_MAX_ATTEMPTS})`;
      stillOpenCount += 1;
      await db.query(
        `
          UPDATE candle_gaps
          SET
            status = 'OPEN',
            repair_attempt_count = $1::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $4::varchar(16),
            notes = $2::text,
            updated_at = NOW()
          WHERE gap_id = $3::bigint
        `,
        [nextAttemptCount, notes, gap.gap_id, repairSource]
      );
    }

    gapDetails.push({
      gapId: gap.gap_id,
      instrumentId: gap.instrument_id,
      timeframe: gap.timeframe,
      missingCount: gap.missing_candle_count,
      returnedCount: validGapBars.length,
      insertedCount: insertedForThisGap,
      status: nextStatus,
      notes,
    });

    if (stoppedOn429) {
      break;
    }
  }

  // Derived calendar rebuild: M is repaired first, then 3M/6M/1Y are rebuilt
  let rebuiltDerivedCount = 0;
  if (repairedMInstrumentIds.size > 0) {
    for (const instId of repairedMInstrumentIds) {
      try {
        await buildDerivedCalendarCandlesFromM(instId);
        rebuiltDerivedCount += 1;
      } catch (err) {
        console.error(`Error rebuilding derived calendar candles for ${instId}:`, err);
      }
    }
  }

  // C1: Reference cache: after inserts, replace the loadAllReferenceCandlesIntoCache call with refreshReferenceCandleCacheForPair for each instrument and timeframe actually touched (M, plus 3M, 6M, 1Y after an M insert). No refresh when nothing was inserted.
  if (candlesInsertedTotal > 0) {
    for (const [instId, tfs] of touchedPairs.entries()) {
      for (const tf of tfs) {
        try {
          await refreshReferenceCandleCacheForPair(instId, tf);
        } catch (err) {
          console.error(`Error refreshing reference cache for ${instId} ${tf}:`, err);
        }
      }
    }
  }

  return {
    eligibleGapsCount: eligibleGaps.length,
    skippedNotEligibleCount: skippedNotEligible,
    attemptedGapsCount: attemptedCount,
    repairedGapsCount: repairedCount,
    unrecoverableGapsCount: unrecoverableCount,
    stillOpenGapsCount: stillOpenCount,
    candlesInsertedTotal,
    rebuiltDerivedInstrumentCount: rebuiltDerivedCount,
    stoppedOn429,
    gapDetails,
  };
}

async function runGapReconciliation(options?: {
  force?: boolean;
  timeframe?: BackfillTimeframe;
  maxGaps?: number;
  instrumentId?: string;
  ignoreSpacing?: boolean;
}): Promise<{
  detection: GapDetectionResult;
  repair: GapRepairRunResult;
  skippedReason?: string;
}> {

  if (isGapReconcileInProgress) {
    throw new Error('Gap reconciliation is already in progress');
  }

  const nowMs = Date.now();
  if (!options?.force && !options?.ignoreSpacing && !options?.instrumentId && nowMs - lastGapReconcileCompletedAtMs < GAP_RECONCILE_RUN_COOLDOWN_MS) {
    const remainingSec = Math.ceil(
      (GAP_RECONCILE_RUN_COOLDOWN_MS - (nowMs - lastGapReconcileCompletedAtMs)) / 1000
    );
    throw new Error(`Gap reconciliation is on cooldown (${remainingSec}s remaining)`);
  }

  isGapReconcileInProgress = true;
  try {
    const detection = await detectTrackedCandleGaps(pool, options?.instrumentId);
    const repair = await repairEligibleCandleGaps(options);
    lastGapReconcileCompletedAtMs = Date.now();
    return { detection, repair };
  } finally {
    isGapReconcileInProgress = false;
  }
}

function clearMexcPriceWsTimers(): void {
  if (mexcPricePingInterval) {
    clearInterval(mexcPricePingInterval);
    mexcPricePingInterval = null;
  }
  if (mexcPriceStaleTimer) {
    clearTimeout(mexcPriceStaleTimer);
    mexcPriceStaleTimer = null;
  }
}

function startPriceDiagInterval(): void {
  if (priceDiagInterval) return;
  priceDiagNextExpectedTickMs = Date.now() + 5000;
  priceDiagInterval = setInterval(() => {
    const nowMs = Date.now();
    const driftMs = nowMs - priceDiagNextExpectedTickMs;
    priceDiagNextExpectedTickMs = nowMs + 5000;
    for (const source of ['MEXC_PRICE_WS', 'MEXC_DEAL_WS', 'MEXC_BULK_REST']) {
      const count = priceDiagSourceCounts.get(source) ?? 0;
      const lastMessageAt = priceDiagSourceLastMessageAt.get(source) ?? 'none';
      console.log(`[PriceDiag] source=${source} count_5s=${count} last_message_at=${lastMessageAt}`);
      priceDiagSourceCounts.set(source, 0);
    }
    const readyState = mexcPriceWs ? ['CONNECTING', 'OPEN', 'CLOSING', 'CLOSED'][mexcPriceWs.readyState] ?? String(mexcPriceWs.readyState) : 'NONE';
    console.log(`[PriceDiag] price_ws exists=${Boolean(mexcPriceWs)} connection_state=${readyState} subscribe_sent=${mexcPriceWsSubscribeSent} subscribe_sent_at=${mexcPriceWsSubscribeSentAt ?? 'none'}`);
    console.log(`[PriceDiag] event_loop_lag drift_ms=${driftMs}`);
  }, 5000);
}

function resetMexcPriceStaleTimer(sessionId: string): void {
  if (mexcPriceStaleTimer) {
    clearTimeout(mexcPriceStaleTimer);
  }
  mexcPriceStaleTimer = setTimeout(() => {
    if (!collectorActive || mexcPriceCurrentSessionId !== sessionId) return;
    void updateMexcComponentHealth('PRICE_WS', 'STALE', {
      errorReason: `No usable ticker message received for ${MEXC_PRICE_WS_STALE_MS / 1000}s`,
      providerSessionId: sessionId,
      diagnosticTrigger: 'price_stale_timer',
    }).catch(() => { });
  }, MEXC_PRICE_WS_STALE_MS);
}

function scheduleMexcPriceWsReconnect(reason: string): void {
  clearMexcPriceWsTimers();
  if (!collectorActive) {
    console.log(`[PriceDiag] reconnect_schedule_skipped reason=collector_inactive detail=${reason}`);
    return;
  }

  if (mexcPriceReconnectTimeout) {
    console.log('[PriceDiag] reconnect_schedule_skipped reason=timeout_already_pending');
    return;
  }

  mexcPriceReconnectAttempts += 1;
  const nextState =
    mexcPriceReconnectAttempts >= MEXC_WS_UNAVAILABLE_FAILURE_THRESHOLD
      ? 'UNAVAILABLE'
      : 'RECOVERING';

  void updateMexcComponentHealth('PRICE_WS', nextState, {
    errorReason: reason,
    incrementReconnectCount: true,
    providerSessionId: mexcPriceCurrentSessionId,
    diagnosticTrigger: 'price_reconnect',
  }).catch(() => { });

  const delayMs = Math.min(
    MEXC_WS_BACKOFF_BASE_MS * Math.pow(2, mexcPriceReconnectAttempts - 1),
    MEXC_WS_BACKOFF_MAX_MS
  );

  appendCollectorLog(
    'PRICE_WS_RECONNECT_SCHEDULED',
    `MEXC PRICE_WS reconnect attempt #${mexcPriceReconnectAttempts} scheduled in ${delayMs}ms (${reason})`,
    'warn'
  );

  mexcPriceReconnectTimeout = setTimeout(() => {
    mexcPriceReconnectTimeout = null;
    console.log('[PriceDiag] connect_call source=delayed_reconnect');
    connectMexcPriceWs();
  }, delayMs);
}

function syncMexcDealSubscriptions(): void {
  const ws = mexcPriceWs;
  if (!collectorActive || !ws || ws.readyState !== WebSocket.OPEN) return;
  lastMexcDealSubscriptionSyncAtMs = Date.now();

  const activeInstrumentIds = new Set(
    Array.from(activeEventsById.values(), (event) => event.instrument_id)
  );
  const desiredSymbols = new Set<string>();
  for (const meta of activeInstrumentsByMexcSymbol.values()) {
    if (activeInstrumentIds.has(meta.instrumentId)) desiredSymbols.add(meta.mexcSymbol);
  }

  for (const symbol of subscribedDealSymbols) {
    if (desiredSymbols.has(symbol)) continue;
    try {
      ws.send(JSON.stringify({ method: 'unsub.deal', param: { symbol } }));
      subscribedDealSymbols.delete(symbol);
      recentDealPricesBySymbol.delete(symbol);
    } catch {
      // Keep the symbol marked as subscribed until the socket reconnects.
    }
  }

  for (const symbol of desiredSymbols) {
    if (subscribedDealSymbols.has(symbol)) continue;
    try {
      ws.send(JSON.stringify({ method: 'sub.deal', param: { symbol, reduce: false } }));
      subscribedDealSymbols.add(symbol);
    } catch {
      // The next event lifecycle sync or reconnect will retry this subscription.
    }
  }
}

function connectMexcPriceWs(): void {
  console.log(`[PriceDiag] connect_invoked collectorActive=${collectorActive}`);
  if (!collectorActive) {
    console.log('[PriceDiag] connect_early_return reason=collector_inactive');
    return;
  }
  if (mexcPriceSessionCounter > 0) logPriceWsFrameEvent('reconnect');
  startPriceDiagInterval();
  mexcPriceWsSubscribeSent = false;
  mexcPriceWsSubscribeSentAt = null;

  clearMexcPriceWsTimers();
  if (mexcPriceWs) {
    terminateWebSocketQuietly(mexcPriceWs);
    mexcPriceWs = null;
  }

  mexcPriceSessionCounter += 1;
  const sessionId = `mexc-price-ws-${Date.now()}-${mexcPriceSessionCounter}`;
  mexcPriceCurrentSessionId = sessionId;

  let ws: WebSocket;
  try {
    ws = new WebSocket(MEXC_FUTURES_WS_URL);
    mexcPriceWs = ws;
  } catch (err) {
    const reason = err instanceof Error ? err.message : 'WebSocket creation failed';
    console.log(`[PriceDiag] connect_early_return reason=websocket_constructor_failed detail=${reason}`);
    appendCollectorLog('PRICE_WS_ERROR', `MEXC PRICE_WS creation error: ${reason}`, 'warn');
    scheduleMexcPriceWsReconnect(reason);
    return;
  }
  let probeSubscriptionsSent = false;

  ws.on('open', () => {
    logPriceWsFrameEvent('open');
    if (!collectorActive || mexcPriceCurrentSessionId !== sessionId) {
      console.log(`[PriceDiag] open_handler_early_return collectorActive=${collectorActive} session_match=${mexcPriceCurrentSessionId === sessionId}`);
      return;
    }

    appendCollectorLog('PRICE_WS_CONNECT', `MEXC PRICE_WS connected (${sessionId})`);
    subscribedDealSymbols.clear();

    try {
      ws.send(JSON.stringify({ method: 'sub.tickers', param: {} }));
      syncMexcDealSubscriptions();
      mexcPriceWsSubscribeSent = true;
      mexcPriceWsSubscribeSentAt = new Date().toISOString();
    } catch (err) {
      const reason = err instanceof Error ? err.message : 'Failed to send sub.tickers';
      console.log(`[PriceDiag] subscribe_early_return reason=send_failed detail=${reason}`);
      appendCollectorLog('PRICE_WS_ERROR', `MEXC PRICE_WS subscribe error: ${reason}`, 'warn');
      scheduleMexcPriceWsReconnect(reason);
      return;
    }

    resetMexcPriceStaleTimer(sessionId);

    mexcPricePingInterval = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        try {
          logPriceWsFrameEvent('ping_sent');
          ws.send(JSON.stringify({ method: 'ping' }));
        } catch {
          // Handled by error/close events
        }
      }
    }, MEXC_PING_INTERVAL_MS);
  });

  ws.on('message', (rawData) => {
    const frameReceivedAtMs = RATE_DIAG_ENABLED ? performance.now() : 0;
    if (!collectorActive || mexcPriceCurrentSessionId !== sessionId) {
      console.log(`[PriceDiag] message_handler_early_return collectorActive=${collectorActive} session_match=${mexcPriceCurrentSessionId === sessionId}`);
      return;
    }

    try {
      const text = rawData.toString();
      const parsed = JSON.parse(text) as {
        channel?: string;
        data?: unknown;
        ts?: number;
        symbol?: string;
      };

      if (parsed.channel === 'rs.sub.deal') {
        mexcDealSubscriptionAckCount += 1;
        return;
      }
      if (parsed.channel === 'rs.error') {
        mexcDealSubscriptionErrorCount += 1;
        const detail = typeof parsed.data === 'string' ? parsed.data : JSON.stringify(parsed.data ?? null);
        if (Date.now() - mexcDealLastErrorLogAtMs >= 30_000) {
          mexcDealLastErrorLogAtMs = Date.now();
          appendCollectorLog('PRICE_WS_SUBSCRIPTION_ERROR', `MEXC PRICE_WS subscription errors=${mexcDealSubscriptionErrorCount}: ${detail}`, 'warn');
        }
        return;
      }
      if (parsed.channel === 'pong') {
        logPriceWsFrameEvent('pong_received');
        return;
      }
      if (parsed.channel === 'push.deal' && parsed.data && typeof parsed.data === 'object') {
        mexcDealMessageCount += 1;
        mexcDealLastMessageAt = new Date().toISOString();
        const deal = parsed.data as { p?: unknown; t?: unknown };
        const symbol = typeof parsed.symbol === 'string' ? parsed.symbol.trim() : '';
        const price = Number(deal.p);
        if (!symbol || !subscribedDealSymbols.has(symbol) || !Number.isFinite(price) || price <= 0) return;
        const meta = activeInstrumentsByMexcSymbol.get(symbol);
        if (!meta) return;

        const now = new Date();
        recentDealPricesBySymbol.set(symbol, { price, receivedAtMs: now.getTime() });
        const ticker = inMemoryTickers.get(meta.instrumentId);
        if (ticker) {
          ticker.lastPrice = price;
          ticker.updatedAt = now;
        }
        recordPriceDiagSource('MEXC_DEAL_WS', 1, now.toISOString());
        onPriceTickForCrossDetection(meta, price, now);
        return;
      }
      if (parsed.channel === 'push.ticker') {
        if (PROBE_SUB_TICKER_ENABLED && parsed.data && typeof parsed.data === 'object') {
          const ticker = parsed.data as MexcTickerItem;
          const symbol = parsed.symbol ?? ticker.symbol;
          if (typeof symbol === 'string' && symbol.trim()) recordTickerProbeMessage(symbol.trim(), Date.now());
        }
        return;
      }

      if (parsed.channel === 'push.tickers' && Array.isArray(parsed.data)) {
        if (RATE_DIAG_ENABLED) lastMexcTickerPushAtMs = Date.now();
        if (PROBE_SUB_TICKER_ENABLED && !probeSubscriptionsSent) {
          const turnoverBySymbol = new Map<string, number>();
          for (const item of parsed.data) {
            if (!item || typeof item !== 'object' || !('symbol' in item) || typeof item.symbol !== 'string') continue;
            const ticker = item as MexcTickerItem;
            const turnover = Number(ticker.amount24);
            const symbol = ticker.symbol?.trim() ?? '';
            if (symbol && Number.isFinite(turnover)) turnoverBySymbol.set(symbol, turnover);
          }
          const probeSymbols = ['BTC_USDT', 'ETH_USDT'];
          for (const [symbol] of Array.from(turnoverBySymbol.entries()).sort((a, b) => b[1] - a[1])) {
            if (probeSymbols.length >= 5) break;
            if (!probeSymbols.includes(symbol)) probeSymbols.push(symbol);
          }
          for (const symbol of probeSymbols) {
            try {
              ws.send(JSON.stringify({ method: 'sub.ticker', param: { symbol } }));
            } catch {
              // Probe subscription failures must not interrupt ticker ingestion.
            }
          }
          probeSubscriptionsSent = true;
        }
        const handlerStartedAtMs = RATE_DIAG_ENABLED ? performance.now() : 0;
        if (RATE_DIAG_ENABLED) {
          if (rateDiag.lastFrameReceivedAt !== null) recordLagDiagMetric(rateDiag.receiveGapMs, frameReceivedAtMs - rateDiag.lastFrameReceivedAt);
          if (rateDiag.lastHandlerStartedAt !== null) recordLagDiagMetric(rateDiag.handlerStartGapMs, handlerStartedAtMs - rateDiag.lastHandlerStartedAt);
          rateDiag.lastFrameReceivedAt = frameReceivedAtMs;
          rateDiag.lastHandlerStartedAt = handlerStartedAtMs;
        }
        const now = new Date();
        recordFrameDiagTickerPush(parsed.data, now.getTime());
        recordRateDiagTickerPush(parsed.data, now.getTime());
        recordPriceDiagSource('MEXC_PRICE_WS', 1, now.toISOString());
        logPriceDiag('mexc_tickers_received', 1, `tickers=${parsed.data.length} last_message_at=${now.toISOString()}`);
        let usableCount = 0;

        for (const item of parsed.data) {
          if (item && typeof item === 'object') {
            if (ingestMexcTickerItem(item as MexcTickerItem, now)) {
              usableCount += 1;
            }
          }
        }

        if (usableCount > 0) {
          const hadPriorFailure = mexcPriceReconnectAttempts > 0;
          mexcPriceReconnectAttempts = 0;
          mexcPriceLastUsableAt = now;
          resetMexcPriceStaleTimer(sessionId);

          void updateMexcComponentHealth('PRICE_WS', 'HEALTHY', {
            lastUsableEventAt: now,
            errorReason: null,
            resetReconnectCount: hadPriorFailure,
            providerSessionId: sessionId,
            diagnosticTrigger: 'price_ticker_message',
          }).catch(() => { });
        }
        if (RATE_DIAG_ENABLED) recordLagDiagMetric(rateDiag.handlerDurationMs, performance.now() - handlerStartedAtMs);
      }
    } catch {
      // Ignore malformed message without crashing
    }
  });

  ws.on('error', (err) => {
    logPriceWsFrameEvent('error', `detail=${err.message}`);
    if (!collectorActive || mexcPriceCurrentSessionId !== sessionId) {
      console.log(`[PriceDiag] error_handler_early_return collectorActive=${collectorActive} session_match=${mexcPriceCurrentSessionId === sessionId}`);
      return;
    }
    const reason = err instanceof Error ? err.message : 'MEXC PRICE_WS socket error';
    appendCollectorLog('PRICE_WS_ERROR', `MEXC PRICE_WS error (${sessionId}): ${reason}`, 'warn');
  });

  ws.on('close', (code, reasonBuf) => {
    logPriceWsFrameEvent('close', `code=${code} reason=${reasonBuf?.toString() ?? ''}`);
    if (!collectorActive || mexcPriceCurrentSessionId !== sessionId) {
      console.log(`[PriceDiag] close_handler_early_return collectorActive=${collectorActive} session_match=${mexcPriceCurrentSessionId === sessionId}`);
      return;
    }
    mexcPriceWsSubscribeSent = false;
    mexcPriceWsSubscribeSentAt = null;
    subscribedDealSymbols.clear();
    const reasonText = reasonBuf ? reasonBuf.toString() : '';
    const reason = `MEXC PRICE_WS closed (code ${code}${reasonText ? `: ${reasonText}` : ''})`;
    appendCollectorLog('PRICE_WS_CLOSE', `${reason} (${sessionId})`, 'warn');
    scheduleMexcPriceWsReconnect(reason);
  });
}

function mapMexcStateToInstrumentStatus(
  state: number | undefined
): 'ACTIVE' | 'INACTIVE' | 'SUSPENDED' | 'DELISTED' {
  if (state === 0) return 'ACTIVE';
  if (state === 4) return 'SUSPENDED';
  if (state === 2) return 'DELISTED';
  return 'INACTIVE';
}

async function runMexcContractDiscovery(): Promise<void> {
  if (!collectorActive) {
    return;
  }

  try {
    const response = await fetch(MEXC_CONTRACT_DETAIL_URL, {
      headers: { Accept: 'application/json' },
      signal: AbortSignal.timeout(20000),
    });

    if (!response.ok) {
      throw new Error(`MEXC contract/detail returned HTTP ${response.status}`);
    }

    const payload = (await response.json()) as {
      success?: boolean;
      code?: number;
      data?: MexcContractDetail[] | MexcContractDetail;
    };

    const rawList: MexcContractDetail[] = Array.isArray(payload?.data)
      ? payload.data
      : payload?.data
        ? [payload.data]
        : [];

    if (rawList.length === 0) {
      throw new Error('MEXC contract/detail returned empty contract list');
    }


    const seenActivePerpIds = new Set<string>();
    const activeIds: string[] = [];
    const activeDisplaySymbols: string[] = [];
    const activeMexcSymbols: string[] = [];
    const activeBaseAssets: string[] = [];
    const activeQuoteAssets: string[] = [];
    const activeSettlementAssets: string[] = [];
    const activeContractSizes: Array<number | null> = [];
    const activePublicApis: boolean[] = [];
    const activeMetadataJsonList: string[] = [];

    const inactiveIds: string[] = [];
    const inactiveStatuses: string[] = [];
    const inactivePublicApis: boolean[] = [];
    const inactiveMetadataJsonList: string[] = [];

    for (const item of rawList) {
      const mexcSymbol = typeof item.symbol === 'string' ? item.symbol.trim() : '';
      const baseAsset = typeof item.baseCoin === 'string' ? item.baseCoin.trim().toUpperCase() : '';
      const quoteAsset = typeof item.quoteCoin === 'string' ? item.quoteCoin.trim().toUpperCase() : '';
      if (!mexcSymbol || !baseAsset || !quoteAsset) {
        continue;
      }

      if (isExcludedStockSymbol(baseAsset)) {
        inactiveIds.push(`CRYPTO:${mexcSymbol}_PERP`);
        inactiveStatuses.push('INACTIVE');
        inactivePublicApis.push(item.apiAllowed !== false);
        inactiveMetadataJsonList.push(JSON.stringify({ mexc_state: item.state ?? null, excluded_reason: 'STOCK_BASE' }));
        continue;
      }

      if (!ALLOWED_QUOTE_ASSETS.includes(quoteAsset)) {
        continue;
      }

      const settlementAsset =
        typeof item.settleCoin === 'string' && item.settleCoin.trim().length > 0
          ? item.settleCoin.trim().toUpperCase()
          : quoteAsset;

      const isPerpetual = item.futureType === undefined || item.futureType === 1;
      if (!isPerpetual) {
        continue;
      }

      const instrumentId = `CRYPTO:${mexcSymbol}_PERP`;
      const displaySymbol = mexcSymbol.replace(/_/g, '');
      const status = mapMexcStateToInstrumentStatus(item.state);
      const isPublicApiAvailable = item.apiAllowed !== false;
      const contractSizeNum = Number(item.contractSize);
      const contractSize = Number.isFinite(contractSizeNum) ? contractSizeNum : null;

      const isEligibleActivePerp = status === 'ACTIVE' && isPerpetual;

      const normalizationMetadata = {
        mexc_state: item.state ?? null,
        mexc_future_type: item.futureType ?? null,
        price_scale: item.priceScale ?? null,
        vol_scale: item.volScale ?? null,
        amount_scale: item.amountScale ?? null,
        price_unit: item.priceUnit ?? null,
        vol_unit: item.volUnit ?? null,
        max_leverage: item.maxLeverage ?? null,
      };

      if (isEligibleActivePerp) {
        if (seenActivePerpIds.has(instrumentId)) continue;
        seenActivePerpIds.add(instrumentId);

        activeIds.push(instrumentId);
        activeDisplaySymbols.push(displaySymbol);
        activeMexcSymbols.push(mexcSymbol);
        activeBaseAssets.push(baseAsset);
        activeQuoteAssets.push(quoteAsset);
        activeSettlementAssets.push(settlementAsset);
        activeContractSizes.push(contractSize);
        activePublicApis.push(isPublicApiAvailable);
        activeMetadataJsonList.push(JSON.stringify(normalizationMetadata));
      } else {
        inactiveIds.push(instrumentId);
        inactiveStatuses.push(status);
        inactivePublicApis.push(isPublicApiAvailable);
        inactiveMetadataJsonList.push(JSON.stringify(normalizationMetadata));
      }
    }

    if (activeIds.length > 0) {
      await pool.query(
        `
          INSERT INTO instruments (
            instrument_id,
            market_type,
            display_symbol,
            mexc_symbol,
            tiingo_symbol,
            twelvedata_symbol,
            base_asset,
            quote_asset,
            settlement_asset,
            contract_size,
            contract_type,
            is_perpetual,
            status,
            is_public_api_available,
            normalization_metadata,
            updated_at
          )
          SELECT
            u.instrument_id,
            'CRYPTO',
            u.display_symbol,
            u.mexc_symbol,
            NULL,
            NULL,
            u.base_asset,
            u.quote_asset,
            u.settlement_asset,
            u.contract_size,
            'PERPETUAL',
            TRUE,
            'ACTIVE',
            u.is_public_api_available,
            u.normalization_metadata::jsonb,
            NOW()
          FROM UNNEST(
            $1::varchar(64)[],
            $2::varchar(32)[],
            $3::varchar(64)[],
            $4::varchar(32)[],
            $5::varchar(32)[],
            $6::varchar(32)[],
            $7::numeric[],
            $8::boolean[],
            $9::text[]
          ) AS u(
            instrument_id,
            display_symbol,
            mexc_symbol,
            base_asset,
            quote_asset,
            settlement_asset,
            contract_size,
            is_public_api_available,
            normalization_metadata
          )
          ON CONFLICT (instrument_id) DO UPDATE SET
            display_symbol = EXCLUDED.display_symbol,
            mexc_symbol = EXCLUDED.mexc_symbol,
            base_asset = EXCLUDED.base_asset,
            quote_asset = EXCLUDED.quote_asset,
            settlement_asset = EXCLUDED.settlement_asset,
            contract_size = EXCLUDED.contract_size,
            contract_type = EXCLUDED.contract_type,
            is_perpetual = EXCLUDED.is_perpetual,
            status = EXCLUDED.status,
            is_public_api_available = EXCLUDED.is_public_api_available,
            normalization_metadata = EXCLUDED.normalization_metadata,
            updated_at = NOW()
        `,
        [
          activeIds,
          activeDisplaySymbols,
          activeMexcSymbols,
          activeBaseAssets,
          activeQuoteAssets,
          activeSettlementAssets,
          activeContractSizes,
          activePublicApis,
          activeMetadataJsonList,
        ]
      );
    }

    if (inactiveIds.length > 0) {
      await pool.query(
        `
          UPDATE instruments AS i
          SET
            status = u.status,
            is_public_api_available = u.is_public_api_available,
            normalization_metadata = u.normalization_metadata::jsonb,
            updated_at = NOW()
          FROM UNNEST(
            $1::varchar(64)[],
            $2::varchar(32)[],
            $3::boolean[],
            $4::text[]
          ) AS u(
            instrument_id,
            status,
            is_public_api_available,
            normalization_metadata
          )
          WHERE i.instrument_id = u.instrument_id AND i.market_type = 'CRYPTO'
        `,
        [inactiveIds, inactiveStatuses, inactivePublicApis, inactiveMetadataJsonList]
      );
    }

    // On every discovery run, any existing instruments row whose quote_asset is NOT in ALLOWED_QUOTE_ASSETS gets status 'INACTIVE'
    await pool.query(
      `
        UPDATE instruments
        SET
          status = 'INACTIVE',
          updated_at = NOW()
        WHERE NOT (quote_asset = ANY($1::varchar[]))
          AND status <> 'INACTIVE'
      `,
      [ALLOWED_QUOTE_ASSETS]
    );

    // Mark any previously stored CRYPTO rows missing from the current active MEXC perpetual list as INACTIVE
    if (seenActivePerpIds.size > 0) {
      await pool.query(
        `
          UPDATE instruments
          SET
            status = 'INACTIVE',
            updated_at = NOW()
          WHERE market_type = 'CRYPTO'
            AND status = 'ACTIVE'
            AND NOT (instrument_id = ANY($1::varchar[]))
        `,
        [Array.from(seenActivePerpIds)]
      );
    }

    await refreshActiveInstrumentsCache();

    await updateMexcComponentHealth('REST', 'HEALTHY', {
      lastUsableEventAt: new Date(),
      errorReason: null,
      diagnosticTrigger: 'discovery_success',
    });

    appendCollectorLog(
      'DISCOVERY_COMPLETED',
      `MEXC discovery completed: ${activeIds.length} eligible active perpetuals upserted.`
    );
  } catch (err) {
    const errorReason = err instanceof Error ? err.message : 'MEXC contract discovery failed';
    appendCollectorLog('DISCOVERY_ERROR', `MEXC discovery failed: ${errorReason}`, 'warn');
    try {
      await updateMexcComponentHealth('REST', 'UNAVAILABLE', {
        errorReason,
        diagnosticTrigger: 'discovery_failure',
      });
    } catch {
      // Ignore secondary DB error during health update
    }
  }
}

// ============================================================================
// Step 5.6 Production Live K-line WebSocket (4H, D, W, M) + Live 3M/6M/1Y Rollup
// ============================================================================

interface InMemoryFormingCandle {
  instrumentId: string;
  mexcSymbol: string;
  timeframe: BackfillTimeframe;
  interval: MexcKlineInterval;
  tSec: number;
  openTimeIso: string;
  closeTimeIso: string;
  o: number;
  h: number;
  l: number;
  c: number;
  q: number;
  a: number;
  source: 'MEXC';
  quality: 'HEALTHY' | 'DEGRADED';
  updatedAtMs: number;
  updatedAtIso: string;
}

interface KlineCloseEventRecord {
  seq: number;
  symbol: string;
  instrumentId: string;
  timeframe: BackfillTimeframe;
  interval: MexcKlineInterval;
  oldTSec: number;
  oldOpenTimeIso: string;
  newTSec: number;
  newOpenTimeIso: string;
  detectedAt: string;
  restConfirmedAt: string | null;
  status: 'QUEUED' | 'CONFIRMED' | 'PENDING_CONFIRM';
  attempts: number;
  mismatchFields: Array<{
    field: 'o' | 'h' | 'l' | 'c' | 'q' | 'a';
    wsPushValue: number;
    restValue: number | null;
  }> | 'none';
}

interface PendingConfirmEntry {
  symbol: string;
  instrumentId: string;
  timeframe: BackfillTimeframe;
  interval: MexcKlineInterval;
  oldTSec: number;
  oldOpenTimeIso: string;
  newTSec: number;
  detectedAt: string;
  failedAt: string;
  attempts: number;
  lastError: string | null;
}

interface KlineCloseRestConfirmTask {
  closeEventSeq: number;
  instrumentId: string;
  mexcSymbol: string;
  timeframe: BackfillTimeframe;
  interval: MexcKlineInterval;
  oldTSec: number;
  newTSec: number;
  boundaryMs: number;
  detectedAtIso: string;
  overdueRecovery?: boolean;
  lastPushedOld: {
    tSec: number;
    o: number;
    h: number;
    l: number;
    c: number;
    q: number;
    a: number;
  };
}

interface DerivedFormingRollupResult {
  timeframe: DerivedCalendarTimeframe;
  available: boolean;
  unavailableReason: string | null;
  periodOpenTimeIso: string;
  periodCloseTimeIso: string;
  openPrice: number | null;
  highPrice: number | null;
  lowPrice: number | null;
  closePrice: number | null;
  volumeContracts: number | null;
  turnoverUsd: number | null;
  completedMonthsCount: number;
  requiredMonthsCount: number;
  liveMonthIncluded: boolean;
  source: 'MEXC' | 'MIXED' | null;
}

const DIRECT_KLINE_COMPONENTS: ReadonlyArray<{
  component: 'KLINE_4H' | 'KLINE_D' | 'KLINE_W' | 'KLINE_M';
  timeframe: BackfillTimeframe;
  interval: MexcKlineInterval;
}> = [
    { component: 'KLINE_4H', timeframe: '4H', interval: 'Hour4' },
    { component: 'KLINE_D', timeframe: 'D', interval: 'Day1' },
    { component: 'KLINE_W', timeframe: 'W', interval: 'Week1' },
    { component: 'KLINE_M', timeframe: 'M', interval: 'Month1' },
  ];

// Tracked liquidity-qualified symbols (mexcSymbol, e.g. 'BTC_USDT')
const trackedKlineSymbols = new Set<string>();
// Currently subscribed pairs `${mexcSymbol}|${interval}`
const subscribedKlinePairs = new Set<string>();
// Outbound subscribe/unsubscribe pacing queue (25 messages/sec)
const klineWsOutboundQueue: Array<{
  method: 'sub.kline' | 'unsub.kline';
  param: { symbol: string; interval: MexcKlineInterval };
}> = [];
let klineTotalSubscribeSentCount = 0;
let klineTotalUnsubscribeSentCount = 0;

// In-memory forming candles keyed by `${mexcSymbol}|${timeframe}`
const inMemoryFormingCandles = new Map<string, InMemoryFormingCandle>();
// Track which `${mexcSymbol}|${timeframe}` pairs have already run their startup gap check
const startupGapCheckedKlinePairs = new Set<string>();
// Last push timestamp (epoch ms) per timeframe ('4H', 'D', 'W', 'M')
const klineLastPushMsByTimeframe = new Map<BackfillTimeframe, number>();
// Last push timestamp (epoch ms) per `${mexcSymbol}|${timeframe}`
const klineLastPushMsBySymbolTimeframe = new Map<string, number>();

// Close confirmation queue & history
let klineCloseEventSeq = 0;
const klineRecentCloseEvents: KlineCloseEventRecord[] = [];
const klinePendingConfirmByPair = new Map<string, PendingConfirmEntry>();
const klineCloseConfirmInFlightKeys = new Set<string>();
const candleConfirmationPendingEventKeys = new Set<string>();

function mapMexcIntervalToTimeframe(interval: string): BackfillTimeframe | null {
  switch (interval) {
    case 'Hour4':
      return '4H';
    case 'Day1':
      return 'D';
    case 'Week1':
      return 'W';
    case 'Month1':
      return 'M';
    default:
      return null;
  }
}

function mapTimeframeToKlineComponent(
  tf: BackfillTimeframe
): 'KLINE_4H' | 'KLINE_D' | 'KLINE_W' | 'KLINE_M' {
  switch (tf) {
    case '4H':
      return 'KLINE_4H';
    case 'D':
      return 'KLINE_D';
    case 'W':
      return 'KLINE_W';
    case 'M':
      return 'KLINE_M';
  }
}

function getPreviousPeriodOpenTimeSec(currentTSec: number, tf: BackfillTimeframe): number {
  switch (tf) {
    case '4H':
      return currentTSec - 14400;
    case 'D':
      return currentTSec - 86400;
    case 'W':
      return currentTSec - 604800;
    case 'M': {
      const d = new Date(currentTSec * 1000);
      return Math.floor(Date.UTC(d.getUTCFullYear(), d.getUTCMonth() - 1, 1, 0, 0, 0, 0) / 1000);
    }
  }
}

function startKlineWsOutboundPacer(): void {
  if (mexcKlineSubPacingTimer) return;
  mexcKlineSubPacingTimer = setInterval(() => {
    if (!collectorActive || !mexcKlineWs || mexcKlineWs.readyState !== WebSocket.OPEN) {
      return;
    }
    if (klineWsOutboundQueue.length === 0) {
      if (mexcKlineSubPacingTimer) {
        clearInterval(mexcKlineSubPacingTimer);
        mexcKlineSubPacingTimer = null;
      }
      return;
    }

    const batch = klineWsOutboundQueue.splice(0, KLINE_WS_SUB_PACING_PER_SEC);
    for (const msg of batch) {
      if (!mexcKlineWs || mexcKlineWs.readyState !== WebSocket.OPEN) {
        break;
      }
      const pairKey = `${msg.param.symbol}|${msg.param.interval}`;
      // Skip stale queued sub if symbol is no longer tracked, or stale unsub if re-tracked
      if (msg.method === 'sub.kline' && !trackedKlineSymbols.has(msg.param.symbol)) {
        continue;
      }
      if (msg.method === 'unsub.kline' && trackedKlineSymbols.has(msg.param.symbol)) {
        continue;
      }

      try {
        mexcKlineWs.send(JSON.stringify(msg));
        if (msg.method === 'sub.kline') {
          logKlineWsDiag('resubscribe', msg.param.interval, msg.param.symbol);
          subscribedKlinePairs.add(pairKey);
          klineTotalSubscribeSentCount += 1;
        } else {
          subscribedKlinePairs.delete(pairKey);
          klineTotalUnsubscribeSentCount += 1;
        }
      } catch {
        // Socket error/close handler will manage reconnect
        break;
      }
    }

    if (klineWsOutboundQueue.length === 0 && mexcKlineSubPacingTimer) {
      clearInterval(mexcKlineSubPacingTimer);
      mexcKlineSubPacingTimer = null;
    }
  }, 1000);
}

function syncKlineSubscriptions(qualifiedMexcSymbols: string[]): {
  addedSymbols: string[];
  removedSymbols: string[];
} {
  const desiredSet = new Set(qualifiedMexcSymbols);
  const addedSymbols: string[] = [];
  const removedSymbols: string[] = [];

  // 1. DIFF-ONLY: Unsubscribe removed symbols across all 4 intervals
  for (const existingSym of Array.from(trackedKlineSymbols)) {
    if (!desiredSet.has(existingSym)) {
      trackedKlineSymbols.delete(existingSym);
      removedSymbols.push(existingSym);

      for (const tf of BACKFILL_TIMEFRAMES) {
        inMemoryFormingCandles.delete(`${existingSym}|${tf}`);
        startupGapCheckedKlinePairs.delete(`${existingSym}|${tf}`);
        klineLastPushMsBySymbolTimeframe.delete(`${existingSym}|${tf}`);
      }

      for (const interval of MEXC_KLINE_INTERVALS) {
        subscribedKlinePairs.delete(`${existingSym}|${interval}`);
        if (mexcKlineWs && mexcKlineWs.readyState === WebSocket.OPEN) {
          klineWsOutboundQueue.push({
            method: 'unsub.kline',
            param: { symbol: existingSym, interval },
          });
        }
      }
    }
  }

  // 2. DIFF-ONLY: Subscribe newly added symbols across all 4 intervals
  for (const sym of desiredSet) {
    if (!trackedKlineSymbols.has(sym)) {
      trackedKlineSymbols.add(sym);
      addedSymbols.push(sym);

      if (mexcKlineWs && mexcKlineWs.readyState === WebSocket.OPEN) {
        for (const interval of MEXC_KLINE_INTERVALS) {
          klineWsOutboundQueue.push({
            method: 'sub.kline',
            param: { symbol: sym, interval },
          });
        }
      }
    }
  }

  appendCollectorLog(
    'KLINE_SUBSCRIPTIONS_SYNCED',
    `K-line subscriptions synced (diff-only): trackedSymbols=${trackedKlineSymbols.size}, added=${addedSymbols.length} (${addedSymbols.length * 4} pairs), removed=${removedSymbols.length} (${removedSymbols.length * 4} pairs)`
  );

  if (
    klineWsOutboundQueue.length > 0 &&
    mexcKlineWs &&
    mexcKlineWs.readyState === WebSocket.OPEN
  ) {
    startKlineWsOutboundPacer();
  }

  return { addedSymbols, removedSymbols };
}

const configuredKlineGapCheckConcurrency = Number(process.env.KLINE_GAP_CHECK_CONCURRENCY);
const KLINE_GAP_CHECK_CONCURRENCY = Number.isInteger(configuredKlineGapCheckConcurrency) &&
  configuredKlineGapCheckConcurrency >= 1 && configuredKlineGapCheckConcurrency <= 10
  ? configuredKlineGapCheckConcurrency
  : 3;
let klineGapCheckInFlight = 0;
let klineGapCheckQueueDepthMax = 0;
let klineGapCheckInFlightMax = 0;
const klineGapCheckQueue: Array<() => void> = [];

function recordKlineGapCheckConcurrency(): void {
  if (!RATE_DIAG_ENABLED) return;
  klineGapCheckQueueDepthMax = Math.max(klineGapCheckQueueDepthMax, klineGapCheckQueue.length);
  klineGapCheckInFlightMax = Math.max(klineGapCheckInFlightMax, klineGapCheckInFlight);
}

function acquireKlineGapCheckSlot(): Promise<void> {
  if (klineGapCheckInFlight < KLINE_GAP_CHECK_CONCURRENCY) {
    klineGapCheckInFlight += 1;
    recordKlineGapCheckConcurrency();
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    klineGapCheckQueue.push(resolve);
    recordKlineGapCheckConcurrency();
  });
}

function releaseKlineGapCheckSlot(): void {
  const next = klineGapCheckQueue.shift();
  if (next) {
    next();
  } else {
    klineGapCheckInFlight -= 1;
  }
}

async function checkKlineStartupGapAndCatchUp(
  meta: ActiveInstrumentMeta,
  tf: BackfillTimeframe,
  interval: MexcKlineInterval,
  currentTSec: number
): Promise<void> {
  if (!collectorActive) return;
  await acquireKlineGapCheckSlot();
  try {
    if (RATE_DIAG_ENABLED) recordPoolDiagTrackedCall('kline_gap_check', 'first_kline_push_per_symbol_timeframe', poolDiagCallSite(), meta.mexcSymbol, tf);
    const res = await pool.query<{ max_open_sec: string | null }>(
      `
        SELECT EXTRACT(EPOCH FROM MAX(candle_open_time))::bigint::text AS max_open_sec
        FROM candles
        WHERE instrument_id = $1::varchar(64)
          AND timeframe = $2::varchar(4)
          AND is_completed = TRUE
      `,
      [meta.instrumentId, tf]
    );
    const storedOpenSec = res.rows[0]?.max_open_sec ? Number(res.rows[0].max_open_sec) : null;
    const expectedOpenSec = getPreviousPeriodOpenTimeSec(currentTSec, tf);

    if (storedOpenSec !== null && storedOpenSec < expectedOpenSec) {
      appendCollectorLog(
        'GAP_DETECTED',
        `GAP_DETECTED symbol=${meta.mexcSymbol} interval=${interval} timeframe=${tf} stored_t=${storedOpenSec} (${new Date(storedOpenSec * 1000).toISOString()}) expected_t=${expectedOpenSec} (${new Date(expectedOpenSec * 1000).toISOString()}) current_t=${currentTSec}`,
        'warn'
      );
      await backfillInstrumentTimeframe(
        {
          instrumentId: meta.instrumentId,
          mexcSymbol: meta.mexcSymbol,
        },
        tf
      );
    } else if (storedOpenSec === null) {
      void enqueueQualifiedSymbolsForKlineBackfill([
        {
          instrumentId: meta.instrumentId,
          mexcSymbol: meta.mexcSymbol,
        },
      ]);
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown error';
    appendCollectorLog(
      'KLINE_STARTUP_GAP_CHECK_ERROR',
      `Startup gap check failed for ${meta.mexcSymbol} ${interval}: ${msg}`,
      'warn'
    );
  } finally {
    releaseKlineGapCheckSlot();
  }
}

interface ConfirmedRestCandle {
  tSec: number;
  o: number;
  h: number;
  l: number;
  c: number;
  q: number | null;
  a: number | null;
}

async function fetchMexcRestKlineRows(
  mexcSymbol: string,
  interval: MexcKlineInterval | 'Min60' | 'Min15' | 'Min5' | 'Min1',
  startTSec: number,
  endTSec: number
): Promise<ConfirmedRestCandle[]> {
  const params = new URLSearchParams({ interval, start: String(startTSec), end: String(endTSec) });
  const url = `${MEXC_CONTRACT_KLINE_BASE_URL}/${encodeURIComponent(mexcSymbol)}?${params.toString()}`;

  await acquireKlineRestRateLimitSlot();
  const response = await fetch(url, {
    headers: { Accept: 'application/json' },
    signal: AbortSignal.timeout(15000),
  });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  const payload = (await response.json()) as {
    success?: boolean;
    code?: number;
    message?: string;
    data?: {
      time?: number[];
      open?: Array<number | string>;
      high?: Array<number | string>;
      low?: Array<number | string>;
      close?: Array<number | string>;
      vol?: Array<number | string>;
      amount?: Array<number | string>;
    };
  };

  if (payload?.success === false || (payload?.code !== undefined && payload.code !== 0)) {
    throw new Error(payload?.message || `MEXC kline code ${payload?.code}`);
  }

  const data = payload?.data;
  const times = Array.isArray(data?.time) ? data.time : [];
  const opens = Array.isArray(data?.open) ? data.open : [];
  const highs = Array.isArray(data?.high) ? data.high : [];
  const lows = Array.isArray(data?.low) ? data.low : [];
  const closes = Array.isArray(data?.close) ? data.close : [];
  const vols = Array.isArray(data?.vol) ? data.vol : [];
  const amounts = Array.isArray(data?.amount) ? data.amount : [];

  const rows: ConfirmedRestCandle[] = [];
  for (let i = 0; i < times.length; i += 1) {
    const tSec = Number(times[i]);
    if (!Number.isFinite(tSec) || tSec < startTSec || tSec > endTSec) continue;
    const o = Number(opens[i]);
    const h = Number(highs[i]);
    const l = Number(lows[i]);
    const c = Number(closes[i]);
    const qNum = vols[i] !== undefined ? Number(vols[i]) : NaN;
    const aNum = amounts[i] !== undefined ? Number(amounts[i]) : NaN;
    if (
      !Number.isFinite(o) ||
      !Number.isFinite(h) ||
      !Number.isFinite(l) ||
      !Number.isFinite(c) ||
      h < l
    ) {
      continue;
    }
    rows.push({
      tSec,
      o,
      h,
      l,
      c,
      q: Number.isFinite(qNum) ? qNum : null,
      a: Number.isFinite(aNum) ? aNum : null,
    });
  }

  return rows.sort((a, b) => a.tSec - b.tSec);
}

async function fetchSingleMexcRestClosedCandle(
  mexcSymbol: string,
  interval: MexcKlineInterval,
  timeframe: BackfillTimeframe,
  targetTSec: number
): Promise<ConfirmedRestCandle | null> {
  const endTSec = Math.floor(computeCandleCloseTimeMs(targetTSec * 1000, timeframe) / 1000) - 1;
  const rows = await fetchMexcRestKlineRows(mexcSymbol, interval, targetTSec, endTSec);
  return rows.find((row) => row.tSec === targetTSec) ?? null;
}

async function fetchRecentPageClosedCandle(
  mexcSymbol: string,
  timeframe: BackfillTimeframe,
  targetTSec: number
): Promise<ConfirmedRestCandle | null> {
  const bars = await fetchMexcKlinePage(mexcSymbol, timeframe);
  const targetOpenMs = targetTSec * 1000;
  const bar = bars?.find((item) => item.openTimeMs === targetOpenMs);
  if (!bar) return null;
  return {
    tSec: targetTSec,
    o: bar.openPrice,
    h: bar.highPrice,
    l: bar.lowPrice,
    c: bar.closePrice,
    q: bar.volumeContracts,
    a: bar.turnoverUsd,
  };
}

async function fetchFourHourCandleFromHourlyBars(
  mexcSymbol: string,
  targetTSec: number
): Promise<ConfirmedRestCandle | null> {
  const hourSec = 60 * 60;
  const rows = await fetchMexcRestKlineRows(mexcSymbol, 'Min60', targetTSec, targetTSec + 4 * hourSec - 1);
  const byOpenTime = new Map(rows.map((row) => [row.tSec, row]));
  const hourlyBars = Array.from({ length: 4 }, (_, index) => byOpenTime.get(targetTSec + index * hourSec));
  if (hourlyBars.some((bar) => !bar)) return null;
  const bars = hourlyBars as ConfirmedRestCandle[];
  const quantities = bars.map((bar) => bar.q).filter((value): value is number => value !== null);
  const amounts = bars.map((bar) => bar.a).filter((value): value is number => value !== null);
  return {
    tSec: targetTSec,
    o: bars[0].o,
    h: Math.max(...bars.map((bar) => bar.h)),
    l: Math.min(...bars.map((bar) => bar.l)),
    c: bars[3].c,
    q: quantities.length === 4 ? quantities.reduce((sum, value) => sum + value, 0) : null,
    a: amounts.length === 4 ? amounts.reduce((sum, value) => sum + value, 0) : null,
  };
}

async function upsertConfirmedClosedCandleInTransaction(
  instrumentId: string,
  tf: BackfillTimeframe,
  openTimeMs: number,
  closeTimeMs: number,
  bar: {
    o: number;
    h: number;
    l: number;
    c: number;
    q: number | null;
    a: number | null;
  },
  source: 'MEXC' = 'MEXC'
): Promise<void> {
  const client = await connectWithLagDiagnostics();
  const removeClientErrorListener = attachScannerPgClientError(client);
  let releaseError: Error | undefined;
  try {
    await client.query('BEGIN');

    // 1. Upsert the confirmed closed candle (REST values win)
    const upsertRes = await client.query<{ candle_id: string }>(
      `
        INSERT INTO candles (
          instrument_id,
          timeframe,
          candle_open_time,
          candle_close_time,
          open_price,
          high_price,
          low_price,
          close_price,
          volume_contracts,
          turnover_usd,
          is_completed,
          is_reference_candle,
          source,
          is_reconciled_correction,
          updated_at
        )
        VALUES (
          $1::varchar(64),
          $2::varchar(4),
          $3::timestamptz,
          $4::timestamptz,
          $5::numeric,
          $6::numeric,
          $7::numeric,
          $8::numeric,
          $9::numeric,
          $10::numeric,
          TRUE,
          FALSE,
          $11::varchar(32),
          FALSE,
          NOW()
        )
        ON CONFLICT (instrument_id, timeframe, candle_open_time) DO UPDATE SET
          candle_close_time = EXCLUDED.candle_close_time,
          open_price = EXCLUDED.open_price,
          high_price = EXCLUDED.high_price,
          low_price = EXCLUDED.low_price,
          close_price = EXCLUDED.close_price,
          volume_contracts = EXCLUDED.volume_contracts,
          turnover_usd = EXCLUDED.turnover_usd,
          is_completed = TRUE,
          source = EXCLUDED.source,
          updated_at = NOW()
        WHERE candles.source = EXCLUDED.source
        RETURNING candle_id::text AS candle_id
      `,
      [
        instrumentId,
        tf,
        new Date(openTimeMs).toISOString(),
        new Date(closeTimeMs).toISOString(),
        bar.o,
        bar.h,
        bar.l,
        bar.c,
        bar.q,
        bar.a,
        source,
      ]
    );

    const confirmedCandleId = upsertRes.rows[0]?.candle_id;

    // 2. In the SAME transaction, clear is_reference_candle on the previous reference and set it on the newest completed candle
    await client.query(
      `
        WITH latest_completed AS (
          SELECT candle_id
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
            AND is_completed = TRUE
          ORDER BY candle_open_time DESC
          LIMIT 1
        )
        UPDATE candles AS c
        SET
          is_reference_candle = (c.candle_id = COALESCE((SELECT candle_id FROM latest_completed), $3::bigint)),
          updated_at = NOW()
        WHERE c.instrument_id = $1::varchar(64)
          AND c.timeframe = $2::varchar(4)
          AND c.is_reference_candle IS DISTINCT FROM (c.candle_id = COALESCE((SELECT candle_id FROM latest_completed), $3::bigint))
      `,
      [instrumentId, tf, confirmedCandleId ?? null]
    );

    // 3. Apply the retention cap: newest 500 closed candles for 4H, D, W; no cap for M
    if (tf !== 'M') {
      await client.query(
        `
          WITH ranked AS (
            SELECT
              candle_id,
              is_reference_candle,
              ROW_NUMBER() OVER (ORDER BY candle_open_time DESC) AS rn
            FROM candles
            WHERE instrument_id = $1::varchar(64)
              AND timeframe = $2::varchar(4)
          )
          DELETE FROM candles
          WHERE candle_id IN (
            SELECT candle_id
            FROM ranked
            WHERE rn > $3::int
              AND is_reference_candle = FALSE
          )
        `,
        [instrumentId, tf, KLINE_BACKFILL_MAX_CANDLES_4H_D_W]
      );
    }

    await client.query('COMMIT');
  } catch (err) {
    releaseError = err instanceof Error ? err : new Error(String(err));
    await client.query('ROLLBACK').catch(() => { });
    throw err;
  } finally {
    removeClientErrorListener();
    client.release(releaseError);
  }
}

function scheduleKlineCloseRestConfirmation(task: KlineCloseRestConfirmTask): void {
  const inflightKey = `${task.mexcSymbol}|${task.timeframe}|${task.oldTSec}`;
  if (task.overdueRecovery) {
    const eventPendingKey = candleConfirmationEventKey(task.instrumentId, task.timeframe, task.oldTSec);
    const isNewPendingKey = !candleConfirmationPendingEventKeys.has(eventPendingKey);
    candleConfirmationPendingEventKeys.add(eventPendingKey);
    if (isNewPendingKey) {
      for (const event of activeEventsById.values()) {
        if (
          event.instrument_id === task.instrumentId &&
          event.timeframe === task.timeframe &&
          Math.floor(new Date(event.forming_candle_open_time).getTime() / 1000) === task.oldTSec
        ) {
          broadcastScannerMessage('EVENT_UPDATED', {
            event_id: event.event_id,
            candle_confirmation_pending: true,
          });
        }
      }
    }
  }
  if (klineCloseConfirmInFlightKeys.has(inflightKey)) {
    return;
  }
  klineCloseConfirmInFlightKeys.add(inflightKey);

  void (async () => {
    try {
      // Queue REST confirmation to run no earlier than 30 s after the boundary
      const earliestRunMs = task.boundaryMs + KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS;
      const initialWaitMs = earliestRunMs - Date.now();
      if (initialWaitMs > 0) {
        await new Promise((r) => setTimeout(r, initialWaitMs));
      }

      const eventRecord = klineRecentCloseEvents.find((e) => e.seq === task.closeEventSeq);
      let lastError: string | null = null;

      for (let attempt = 1; attempt <= KLINE_CLOSE_REST_CONFIRM_MAX_TRIES; attempt += 1) {
        if (!collectorActive) {
          return;
        }
        if (eventRecord) {
          eventRecord.attempts = attempt;
        }

        try {
          let restBar: ConfirmedRestCandle | null = null;
          const confirmationErrors: string[] = [];
          try {
            restBar = await fetchSingleMexcRestClosedCandle(
              task.mexcSymbol,
              task.interval,
              task.timeframe,
              task.oldTSec
            );
          } catch (error) {
            confirmationErrors.push(`exact range: ${error instanceof Error ? error.message : String(error)}`);
          }
          let confirmationSource = 'exact range';
          if (!restBar) {
            try {
              restBar = await fetchRecentPageClosedCandle(task.mexcSymbol, task.timeframe, task.oldTSec);
              if (restBar) confirmationSource = 'recent candle page';
            } catch (error) {
              confirmationErrors.push(`recent candle page: ${error instanceof Error ? error.message : String(error)}`);
            }
          }
          if (!restBar && task.timeframe === '4H') {
            try {
              restBar = await fetchFourHourCandleFromHourlyBars(task.mexcSymbol, task.oldTSec);
              if (restBar) confirmationSource = 'four complete hourly candles';
            } catch (error) {
              confirmationErrors.push(`hourly fallback: ${error instanceof Error ? error.message : String(error)}`);
            }
          }

          if (!restBar) {
            const detail = confirmationErrors.length > 0 ? ` (${confirmationErrors.join('; ')})` : '';
            throw new Error(`No confirmed ${task.timeframe} candle returned for t=${task.oldTSec}${detail}`);
          }
          if (confirmationSource !== 'exact range') {
            appendCollectorLog(
              'KLINE_CLOSE_REST_FALLBACK',
              `Confirmed ${task.mexcSymbol} ${task.timeframe} candle t=${task.oldTSec} from ${confirmationSource}.`
            );
          }

          // Compare REST values with last pushed old candle values
          const mismatches: Array<{
            field: 'o' | 'h' | 'l' | 'c' | 'q' | 'a';
            wsPushValue: number;
            restValue: number | null;
          }> = [];

          const checks: Array<{
            field: 'o' | 'h' | 'l' | 'c' | 'q' | 'a';
            wsVal: number;
            restVal: number | null;
          }> = [
              { field: 'o', wsVal: task.lastPushedOld.o, restVal: restBar.o },
              { field: 'h', wsVal: task.lastPushedOld.h, restVal: restBar.h },
              { field: 'l', wsVal: task.lastPushedOld.l, restVal: restBar.l },
              { field: 'c', wsVal: task.lastPushedOld.c, restVal: restBar.c },
              { field: 'q', wsVal: task.lastPushedOld.q, restVal: restBar.q },
              { field: 'a', wsVal: task.lastPushedOld.a, restVal: restBar.a },
            ];

          for (const chk of checks) {
            if (
              chk.restVal === null ||
              Math.round((chk.wsVal - chk.restVal) * 1e8) / 1e8 !== 0
            ) {
              mismatches.push({
                field: chk.field,
                wsPushValue: chk.wsVal,
                restValue: chk.restVal,
              });
            }
          }

          if (mismatches.length > 0) {
            appendCollectorLog(
              'KLINE_CLOSE_REST_MISMATCH',
              `Close mismatch for ${task.mexcSymbol} ${task.interval} (t=${task.oldTSec}): REST wins over WS push. wsRaw=${JSON.stringify(task.lastPushedOld)} restRaw=${JSON.stringify(restBar)} diffs=${JSON.stringify(mismatches)}`,
              'warn'
            );
          }

          const openTimeMs = task.oldTSec * 1000;
          const closeTimeMs = computeCandleCloseTimeMs(openTimeMs, task.timeframe);

          await upsertConfirmedClosedCandleInTransaction(
            task.instrumentId,
            task.timeframe,
            openTimeMs,
            closeTimeMs,
            restBar
          );

          // Step 5.7 Rule 4: Resolve active events for the closed candle right after confirmed-candle + reference-move transaction commits
          await resolveActiveEventsForClosedCandleInTransaction(
            task.instrumentId,
            task.mexcSymbol,
            task.timeframe,
            new Date(openTimeMs).toISOString(),
            new Date(closeTimeMs).toISOString(),
            restBar.c,
            restBar.h,
            restBar.l
          );

          // Refresh reference candle cache and resume/catchup post-close detection
          await refreshReferenceCandleCacheForPair(task.instrumentId, task.timeframe);
          await resumeDetectionAndCatchUpAfterConfirm(
            task.instrumentId,
            task.mexcSymbol,
            task.timeframe
          );

          // Clear any prior PENDING_CONFIRM for this symbol+timeframe
          klinePendingConfirmByPair.delete(pendingCandleConfirmationKey(task.mexcSymbol, task.timeframe, task.oldTSec));
          candleConfirmationPendingEventKeys.delete(
            candleConfirmationEventKey(task.instrumentId, task.timeframe, task.oldTSec)
          );

          const confirmedAtIso = new Date().toISOString();
          if (eventRecord) {
            eventRecord.restConfirmedAt = confirmedAtIso;
            eventRecord.status = 'CONFIRMED';
            eventRecord.mismatchFields = mismatches.length > 0 ? mismatches : 'none';
          }

          // Rule 5: When a 3M/6M/1Y period ends, after its last month is confirmed, build and upsert
          // the closed derived candle with the EXISTING 5.5b function and move its reference in one transaction.
          if (task.timeframe === 'M') {
            await buildDerivedCalendarCandlesFromM(task.instrumentId);
            await resolveDerivedActiveEventsAfterMConfirm(
              task.instrumentId,
              task.mexcSymbol,
              closeTimeMs
            );
          }

          return;
        } catch (err) {
          lastError = err instanceof Error ? err.message : String(err);
          if (attempt < KLINE_CLOSE_REST_CONFIRM_MAX_TRIES) {
            await new Promise((r) => setTimeout(r, KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS));
          }
        }
      }

      // Failed after 3 tries: leave reference unchanged, mark pair PENDING_CONFIRM in memory, log it.
      // Never use pushed values as a closed candle.
      const failedAtIso = new Date().toISOString();
      if (eventRecord) {
        eventRecord.status = 'PENDING_CONFIRM';
      }
      const pendingKey = pendingCandleConfirmationKey(task.mexcSymbol, task.timeframe, task.oldTSec);
      klinePendingConfirmByPair.set(pendingKey, {
        symbol: task.mexcSymbol,
        instrumentId: task.instrumentId,
        timeframe: task.timeframe,
        interval: task.interval,
        oldTSec: task.oldTSec,
        oldOpenTimeIso: new Date(task.oldTSec * 1000).toISOString(),
        newTSec: task.newTSec,
        detectedAt: task.detectedAtIso,
        failedAt: failedAtIso,
        attempts: KLINE_CLOSE_REST_CONFIRM_MAX_TRIES,
        lastError,
      });
      candleConfirmationPendingEventKeys.add(
        candleConfirmationEventKey(task.instrumentId, task.timeframe, task.oldTSec)
      );

      appendCollectorLog(
        'KLINE_PENDING_CONFIRM',
        `PENDING_CONFIRM symbol=${task.mexcSymbol} interval=${task.interval} timeframe=${task.timeframe} old_t=${task.oldTSec} after ${KLINE_CLOSE_REST_CONFIRM_MAX_TRIES} tries (reference left unchanged, pushed values not stored): ${lastError ?? 'unknown error'}`,
        'warn'
      );
      const affectedEvents = Array.from(activeEventsById.values()).filter((event) =>
        event.instrument_id === task.instrumentId &&
        event.timeframe === task.timeframe &&
        Math.floor(new Date(event.forming_candle_open_time).getTime() / 1000) === task.oldTSec
      );
      for (const event of affectedEvents) {
        broadcastScannerMessage('EVENT_UPDATED', {
          event_id: event.event_id,
          candle_confirmation_pending: true,
        });
      }
    } finally {
      klineCloseConfirmInFlightKeys.delete(inflightKey);
    }
  })();
}

function evaluateKlineHealthStates(): void {
  if (!collectorActive) return;

  const wsOpen = Boolean(mexcKlineWs && mexcKlineWs.readyState === WebSocket.OPEN);
  const nowMs = Date.now();

  if (!wsOpen) {
    for (const item of DIRECT_KLINE_COMPONENTS) {
      void updateMexcComponentHealth(item.component, 'UNAVAILABLE', {
        errorReason: 'K-line WebSocket disconnected',
        providerSessionId: mexcKlineCurrentSessionId,
        diagnosticTrigger: 'kline_health_timer_disconnected',
      }).catch(() => { });
    }
    return;
  }

  for (const item of DIRECT_KLINE_COMPONENTS) {
    const lastPushMs = klineLastPushMsByTimeframe.get(item.timeframe) ?? null;
    if (lastPushMs === null || nowMs - lastPushMs > KLINE_INTERVAL_STALE_AFTER_MS) {
      void updateMexcComponentHealth(item.component, 'STALE', {
        lastUsableEventAt: lastPushMs !== null ? new Date(lastPushMs) : null,
        errorReason: `No push for ${item.interval} from any tracked symbol for ${KLINE_INTERVAL_STALE_AFTER_MS / 1000}s`,
        providerSessionId: mexcKlineCurrentSessionId,
        diagnosticTrigger: 'kline_health_timer_stale',
      }).catch(() => { });
    } else {
      void updateMexcComponentHealth(item.component, 'HEALTHY', {
        lastUsableEventAt: new Date(lastPushMs),
        errorReason: null,
        providerSessionId: mexcKlineCurrentSessionId,
        diagnosticTrigger: 'kline_health_timer_healthy',
      }).catch(() => { });
    }
  }
}

function clearMexcKlineWsTimers(): void {
  if (mexcKlinePingInterval) {
    clearInterval(mexcKlinePingInterval);
    mexcKlinePingInterval = null;
  }
  if (mexcKlineHealthEvalInterval) {
    clearInterval(mexcKlineHealthEvalInterval);
    mexcKlineHealthEvalInterval = null;
  }
  if (mexcKlineSubPacingTimer) {
    clearInterval(mexcKlineSubPacingTimer);
    mexcKlineSubPacingTimer = null;
  }
}

function scheduleMexcKlineWsReconnect(reason: string): void {
  clearMexcKlineWsTimers();
  klineWsOutboundQueue.length = 0;
  subscribedKlinePairs.clear();

  if (!collectorActive) return;
  if (mexcKlineReconnectTimeout) {
    return;
  }

  mexcKlineReconnectAttempts += 1;
  logKlineWsDiag('reconnect_scheduled', 'all', 'all', `reason=${reason}`);

  // Rule 6: Socket disconnected -> UNAVAILABLE
  for (const item of DIRECT_KLINE_COMPONENTS) {
    void updateMexcComponentHealth(item.component, 'UNAVAILABLE', {
      errorReason: reason,
      incrementReconnectCount: true,
      providerSessionId: mexcKlineCurrentSessionId,
      diagnosticTrigger: 'kline_reconnect',
    }).catch(() => { });
  }

  const delayMs = Math.min(
    MEXC_WS_BACKOFF_BASE_MS * Math.pow(2, mexcKlineReconnectAttempts - 1),
    MEXC_WS_BACKOFF_MAX_MS
  );

  appendCollectorLog(
    'KLINE_WS_RECONNECT_SCHEDULED',
    `MEXC KLINE_WS reconnect attempt #${mexcKlineReconnectAttempts} scheduled in ${delayMs}ms (${reason})`,
    'warn'
  );

  if (simulatedKlineWsDown) {
    return;
  }

  mexcKlineReconnectTimeout = setTimeout(() => {
    mexcKlineReconnectTimeout = null;
    connectMexcKlineWs();
  }, delayMs);
}

function connectMexcKlineWs(): void {
  if (!collectorActive || simulatedKlineWsDown) return;
  if (mexcKlineSessionCounter > 0) logKlineWsDiag('reconnect_attempt');

  clearMexcKlineWsTimers();
  klineWsOutboundQueue.length = 0;
  subscribedKlinePairs.clear();

  if (mexcKlineWs) {
    terminateWebSocketQuietly(mexcKlineWs);
    mexcKlineWs = null;
  }

  mexcKlineSessionCounter += 1;
  const sessionId = `mexc-kline-ws-${Date.now()}-${mexcKlineSessionCounter}`;
  mexcKlineCurrentSessionId = sessionId;

  let ws: WebSocket;
  try {
    ws = new WebSocket(MEXC_FUTURES_WS_URL);
    mexcKlineWs = ws;
  } catch (err) {
    const reason = err instanceof Error ? err.message : 'K-line WebSocket creation failed';
    logKlineWsDiag('error', 'all', 'all', `reason=${reason}`);
    appendCollectorLog('KLINE_WS_ERROR', `MEXC KLINE_WS creation error: ${reason}`, 'warn');
    scheduleMexcKlineWsReconnect(reason);
    return;
  }

  ws.on('open', () => {
    if (!collectorActive || mexcKlineCurrentSessionId !== sessionId) return;

    appendCollectorLog(
      'KLINE_WS_CONNECT',
      `MEXC KLINE_WS connected (${sessionId}, trackedSymbols=${trackedKlineSymbols.size})`
    );

    // Resubscribe everything on connect/reconnect at 25 subscriptions/sec
    klineWsOutboundQueue.length = 0;
    for (const sym of trackedKlineSymbols) {
      for (const interval of MEXC_KLINE_INTERVALS) {
        klineWsOutboundQueue.push({
          method: 'sub.kline',
          param: { symbol: sym, interval },
        });
      }
    }
    if (klineWsOutboundQueue.length > 0) {
      startKlineWsOutboundPacer();
    }

    mexcKlinePingInterval = setInterval(() => {
      if (ws.readyState === WebSocket.OPEN) {
        try {
          ws.send(JSON.stringify({ method: 'ping' }));
        } catch {
          // Handled by error/close events
        }
      }
    }, MEXC_PING_INTERVAL_MS);

    mexcKlineHealthEvalInterval = setInterval(() => {
      evaluateKlineHealthStates();
    }, 1000);
  });

  ws.on('message', (rawData) => {
    if (!collectorActive || mexcKlineCurrentSessionId !== sessionId) return;

    try {
      const parsed = JSON.parse(rawData.toString()) as {
        channel?: string;
        symbol?: string;
        data?: {
          symbol?: string;
          interval?: string;
          t?: number;
          o?: number;
          h?: number;
          l?: number;
          c?: number;
          q?: number;
          a?: number;
        };
      };

      if (parsed.channel !== 'push.kline' || !parsed.data || typeof parsed.data !== 'object') {
        return;
      }

      const rawSym =
        typeof parsed.data.symbol === 'string'
          ? parsed.data.symbol.trim()
          : typeof parsed.symbol === 'string'
            ? parsed.symbol.trim()
            : '';
      const rawInterval =
        typeof parsed.data.interval === 'string' ? parsed.data.interval.trim() : '';

      // Safety net: ignore any push for a symbol/interval we do not currently track
      if (!rawSym || isExcludedStockSymbol(rawSym) || !trackedKlineSymbols.has(rawSym)) {
        return;
      }
      const tf = mapMexcIntervalToTimeframe(rawInterval);
      if (!tf) {
        return;
      }
      const interval = rawInterval as MexcKlineInterval;
      const meta = activeInstrumentsByMexcSymbol.get(rawSym);
      if (!meta) {
        return;
      }

      // Use ONLY fields t (seconds, window start), o, h, l, c, q (volume, contracts), a (turnover, USDT).
      // IGNORE ro, rc, rh, rl.
      const tSec = Number(parsed.data.t);
      const o = Number(parsed.data.o);
      const h = Number(parsed.data.h);
      const l = Number(parsed.data.l);
      const c = Number(parsed.data.c);
      const q = Number(parsed.data.q);
      const a = Number(parsed.data.a);

      if (
        !Number.isFinite(tSec) ||
        tSec <= 0 ||
        !Number.isFinite(o) ||
        !Number.isFinite(h) ||
        !Number.isFinite(l) ||
        !Number.isFinite(c) ||
        h < l ||
        !Number.isFinite(q) ||
        !Number.isFinite(a)
      ) {
        return;
      }

      const nowMs = Date.now();
      const now = new Date(nowMs);
      const pairKey = `${rawSym}|${tf}`;

      klineLastPushMsByTimeframe.set(tf, nowMs);
      klineLastPushMsBySymbolTimeframe.set(pairKey, nowMs);

      const hadPriorFailure = mexcKlineReconnectAttempts > 0;
      if (hadPriorFailure) {
        mexcKlineReconnectAttempts = 0;
      }
      const componentName = mapTimeframeToKlineComponent(tf);
      void updateMexcComponentHealth(componentName, 'HEALTHY', {
        lastUsableEventAt: now,
        errorReason: null,
        resetReconnectCount: hadPriorFailure,
        providerSessionId: sessionId,
        diagnosticTrigger: 'kline_message',
      }).catch(() => { });

      // Startup gap check on the first push per symbol/interval
      if (
            startupEventReconciliationReady &&
            !startupGapCheckedKlinePairs.has(pairKey)
      ) {
        startupGapCheckedKlinePairs.add(pairKey);
        void checkKlineStartupGapAndCatchUp(meta, tf, interval, tSec);
      }

      const existingForming = inMemoryFormingCandles.get(pairKey);
      if (existingForming) {
        // Ignore any out-of-order older t
        if (tSec < existingForming.tSec) {
          return;
        }

        // Close detected when t advances for that symbol+interval
        if (tSec > existingForming.tSec) {
          // Step 5.7 Rule 3: PAUSE detection for this pair until REST confirmation moves the reference
          pauseCrossDetectionOnClose(meta.instrumentId, rawSym, tf, existingForming.tSec);

          const oldSnapshot = {
            tSec: existingForming.tSec,
            o: existingForming.o,
            h: existingForming.h,
            l: existingForming.l,
            c: existingForming.c,
            q: existingForming.q,
            a: existingForming.a,
          };
          const boundaryMs = computeCandleCloseTimeMs(existingForming.tSec * 1000, tf);
          const detectedAtIso = now.toISOString();

          klineCloseEventSeq += 1;
          const closeSeq = klineCloseEventSeq;
          klineRecentCloseEvents.push({
            seq: closeSeq,
            symbol: rawSym,
            instrumentId: meta.instrumentId,
            timeframe: tf,
            interval,
            oldTSec: existingForming.tSec,
            oldOpenTimeIso: existingForming.openTimeIso,
            newTSec: tSec,
            newOpenTimeIso: new Date(tSec * 1000).toISOString(),
            detectedAt: detectedAtIso,
            restConfirmedAt: null,
            status: 'QUEUED',
            attempts: 0,
            mismatchFields: 'none',
          });
          if (klineRecentCloseEvents.length > KLINE_CLOSE_EVENTS_RING_BUFFER_MAX) {
            klineRecentCloseEvents.splice(
              0,
              klineRecentCloseEvents.length - KLINE_CLOSE_EVENTS_RING_BUFFER_MAX
            );
          }

          scheduleKlineCloseRestConfirmation({
            closeEventSeq: closeSeq,
            instrumentId: meta.instrumentId,
            mexcSymbol: rawSym,
            timeframe: tf,
            interval,
            oldTSec: existingForming.tSec,
            newTSec: tSec,
            boundaryMs,
            detectedAtIso,
            lastPushedOld: oldSnapshot,
          });
        }
      }

      const openTimeMs = tSec * 1000;
      const closeTimeMs = computeCandleCloseTimeMs(openTimeMs, tf);
      inMemoryFormingCandles.set(pairKey, {
        instrumentId: meta.instrumentId,
        mexcSymbol: rawSym,
        timeframe: tf,
        interval,
        tSec,
        openTimeIso: new Date(openTimeMs).toISOString(),
        closeTimeIso: new Date(closeTimeMs).toISOString(),
        o,
        h,
        l,
        c,
        q,
        a,
        source: 'MEXC',
        quality: 'HEALTHY',
        updatedAtMs: nowMs,
        updatedAtIso: now.toISOString(),
      });
    } catch {
      // Ignore malformed message without crashing
    }
  });

  ws.on('error', (err) => {
    logKlineWsDiag('error', 'all', 'all', `reason=${err.message}`);
    if (!collectorActive || mexcKlineCurrentSessionId !== sessionId) return;
    const reason = err instanceof Error ? err.message : 'MEXC KLINE_WS socket error';
    appendCollectorLog('KLINE_WS_ERROR', `MEXC KLINE_WS error (${sessionId}): ${reason}`, 'warn');
  });

  ws.on('close', (code, reasonBuf) => {
    logKlineWsDiag('close', 'all', 'all', `code=${code} reason=${reasonBuf?.toString() ?? ''}`);
    if (!collectorActive || mexcKlineCurrentSessionId !== sessionId) return;
    const reasonText = reasonBuf ? reasonBuf.toString() : '';
    const reason = `MEXC KLINE_WS closed (code ${code}${reasonText ? `: ${reasonText}` : ''})`;
    appendCollectorLog('KLINE_WS_CLOSE', `${reason} (${sessionId})`, 'warn');
    scheduleMexcKlineWsReconnect(reason);
  });
}

async function computeLiveDerivedFormingCandles(
  instrumentId: string,
  mexcSymbol: string
): Promise<Record<DerivedCalendarTimeframe, DerivedFormingRollupResult>> {
  const liveM = inMemoryFormingCandles.get(`${mexcSymbol}|M`) ?? null;
  const refNowMs = liveM ? liveM.tSec * 1000 : Date.now();
  const refDate = new Date(refNowMs);
  const year = refDate.getUTCFullYear();
  const month = refDate.getUTCMonth();

  const configs: ReadonlyArray<{
    tf: DerivedCalendarTimeframe;
    spanMonths: number;
    startMonth: number;
  }> = [
      { tf: '3M', spanMonths: 3, startMonth: Math.floor(month / 3) * 3 },
      { tf: '6M', spanMonths: 6, startMonth: Math.floor(month / 6) * 6 },
      { tf: '1Y', spanMonths: 12, startMonth: 0 },
    ];

  const mRes = await pool.query<{
    open_ms: string;
    open_price: string;
    high_price: string;
    low_price: string;
    close_price: string;
    volume_contracts: string | null;
    turnover_usd: string | null;
    source: string;
  }>(
    `
      SELECT
        (EXTRACT(EPOCH FROM candle_open_time) * 1000)::bigint::text AS open_ms,
        open_price::text AS open_price,
        high_price::text AS high_price,
        low_price::text AS low_price,
        close_price::text AS close_price,
        volume_contracts::text AS volume_contracts,
        turnover_usd::text AS turnover_usd,
        source
      FROM candles
      WHERE instrument_id = $1::varchar(64)
        AND timeframe = 'M'
        AND is_completed = TRUE
      ORDER BY candle_open_time ASC
    `,
    [instrumentId]
  );

  const storedBars: StoredMonthlyCandleRow[] = mRes.rows.map((r) => ({
    openMs: Number(r.open_ms),
    openPrice: Number(r.open_price),
    highPrice: Number(r.high_price),
    lowPrice: Number(r.low_price),
    closePrice: Number(r.close_price),
    volumeContracts: r.volume_contracts !== null ? Number(r.volume_contracts) : null,
    turnoverUsd: r.turnover_usd !== null ? Number(r.turnover_usd) : null,
    source: r.source as StoredMonthlyCandleRow['source'],
  }));

  const firstStoredMOpenMs = storedBars.length > 0 ? storedBars[0].openMs : null;
  const storedByOpenMs = new Map<number, StoredMonthlyCandleRow>();
  for (const b of storedBars) {
    storedByOpenMs.set(b.openMs, b);
  }

  const out = {} as Record<DerivedCalendarTimeframe, DerivedFormingRollupResult>;

  for (const cfg of configs) {
    const periodOpenMs = Date.UTC(year, cfg.startMonth, 1, 0, 0, 0, 0);
    const periodCloseMs = Date.UTC(year, cfg.startMonth + cfg.spanMonths, 1, 0, 0, 0, 0);
    const currentMonthOpenMs = Date.UTC(year, month, 1, 0, 0, 0, 0);
    const requiredCompletedMonths = (year - new Date(periodOpenMs).getUTCFullYear()) * 12 +
      (month - new Date(periodOpenMs).getUTCMonth());

    if (!liveM || liveM.tSec * 1000 !== currentMonthOpenMs) {
      out[cfg.tf] = {
        timeframe: cfg.tf,
        available: false,
        unavailableReason: 'Live M forming candle for the current month is not yet in memory',
        periodOpenTimeIso: new Date(periodOpenMs).toISOString(),
        periodCloseTimeIso: new Date(periodCloseMs).toISOString(),
        openPrice: null,
        highPrice: null,
        lowPrice: null,
        closePrice: null,
        volumeContracts: null,
        turnoverUsd: null,
        completedMonthsCount: 0,
        requiredMonthsCount: cfg.spanMonths,
        liveMonthIncluded: false,
        source: null,
      };
      continue;
    }

    if (firstStoredMOpenMs === null) {
      out[cfg.tf] = {
        timeframe: cfg.tf,
        available: false,
        unavailableReason: 'No stored completed M candles for symbol',
        periodOpenTimeIso: new Date(periodOpenMs).toISOString(),
        periodCloseTimeIso: new Date(periodCloseMs).toISOString(),
        openPrice: null,
        highPrice: null,
        lowPrice: null,
        closePrice: null,
        volumeContracts: null,
        turnoverUsd: null,
        completedMonthsCount: 0,
        requiredMonthsCount: cfg.spanMonths,
        liveMonthIncluded: true,
        source: null,
      };
      continue;
    }

    const constituentBars: StoredMonthlyCandleRow[] = [];
    let missingPriorMonth = false;
    let containsFirstStoredM = false;

    for (let mOffset = 0; mOffset < requiredCompletedMonths; mOffset += 1) {
      const mOpenMs = Date.UTC(year, cfg.startMonth + mOffset, 1, 0, 0, 0, 0);
      if (mOpenMs === firstStoredMOpenMs) {
        containsFirstStoredM = true;
      }
      const storedBar = storedByOpenMs.get(mOpenMs);
      if (!storedBar) {
        missingPriorMonth = true;
        break;
      }
      constituentBars.push(storedBar);
    }

    if (currentMonthOpenMs === firstStoredMOpenMs) {
      containsFirstStoredM = true;
    }

    if (missingPriorMonth || containsFirstStoredM) {
      out[cfg.tf] = {
        timeframe: cfg.tf,
        available: false,
        unavailableReason: containsFirstStoredM
          ? 'Period contains the symbol’s first stored M candle (5.5b rule)'
          : 'Missing one or more completed constituent months in the current period (5.5b rule)',
        periodOpenTimeIso: new Date(periodOpenMs).toISOString(),
        periodCloseTimeIso: new Date(periodCloseMs).toISOString(),
        openPrice: null,
        highPrice: null,
        lowPrice: null,
        closePrice: null,
        volumeContracts: null,
        turnoverUsd: null,
        completedMonthsCount: constituentBars.length,
        requiredMonthsCount: cfg.spanMonths,
        liveMonthIncluded: true,
        source: null,
      };
      continue;
    }

    // Combine stored completed months of the current period + the live M candle in memory
    const allParts: StoredMonthlyCandleRow[] = [
      ...constituentBars,
      {
        openMs: currentMonthOpenMs,
        openPrice: liveM.o,
        highPrice: liveM.h,
        lowPrice: liveM.l,
        closePrice: liveM.c,
        volumeContracts: liveM.q,
        turnoverUsd: liveM.a,
        source: 'MEXC',
      },
    ];

    const openPrice = allParts[0].openPrice;
    const closePrice = allParts[allParts.length - 1].closePrice;
    let highPrice = allParts[0].highPrice;
    let lowPrice = allParts[0].lowPrice;
    let volSum = 0;
    let hasAllVols = true;
    let turnoverSum = 0;
    let hasAllTurnovers = true;
    for (const part of allParts) {
      if (part.highPrice > highPrice) highPrice = part.highPrice;
      if (part.lowPrice < lowPrice) lowPrice = part.lowPrice;
      if (part.volumeContracts !== null && Number.isFinite(part.volumeContracts)) {
        volSum += part.volumeContracts;
      } else {
        hasAllVols = false;
      }
      if (part.turnoverUsd !== null && Number.isFinite(part.turnoverUsd)) {
        turnoverSum += part.turnoverUsd;
      } else {
        hasAllTurnovers = false;
      }
    }

    const source = allParts.length > 0 ? 'MEXC' : null;

    out[cfg.tf] = {
      timeframe: cfg.tf,
      available: true,
      unavailableReason: null,
      periodOpenTimeIso: new Date(periodOpenMs).toISOString(),
      periodCloseTimeIso: new Date(periodCloseMs).toISOString(),
      openPrice,
      highPrice,
      lowPrice,
      closePrice,
      volumeContracts: hasAllVols ? Number(volSum.toFixed(8)) : null,
      turnoverUsd: hasAllTurnovers ? Number(turnoverSum.toFixed(4)) : null,
      completedMonthsCount: constituentBars.length,
      requiredMonthsCount: cfg.spanMonths,
      liveMonthIncluded: true,
      source,
    };
  }

  return out;
}

// ============================================================================
// Step 5.7 Live Cross Detector and Event Lifecycle (Crypto, All 7 Timeframes)
// ============================================================================

export type AllCandleTimeframe = (typeof ALL_CANDLE_TIMEFRAMES)[number];
const configuredEventUpdatedIntervalMs = Number(process.env.EVENT_UPDATED_WS_THROTTLE_MS);
const EVENT_UPDATED_WS_THROTTLE_MS = Number.isFinite(configuredEventUpdatedIntervalMs) &&
  configuredEventUpdatedIntervalMs >= 50 && configuredEventUpdatedIntervalMs <= 2000
  ? Math.round(configuredEventUpdatedIntervalMs)
  : 100;
const RATE_DIAG_ENABLED = process.env.RATE_DIAG === '1';
const PROBE_SUB_TICKER_ENABLED = process.env.PROBE_SUB_TICKER === '1';
let lastMexcTickerPushAtMs: number | null = null;
const tickerProbeWindows = new Map<string, { count: number; totalGapMs: number; gapCount: number; maxGapMs: number; lastAtMs: number | null }>();
const rateDiagEventLoop = RATE_DIAG_ENABLED ? monitorEventLoopDelay({ resolution: 20 }) : null;
rateDiagEventLoop?.enable();
const rateDiag = {
  tickerPushMessages: 0,
  tickerSymbols: new Set<string>(),
  tickerPushCounts: new Map<string, number>(),
  lastTickerPushAtMsBySymbol: new Map<string, number>(),
  tickerIntervalsMsBySymbol: new Map<string, { totalMs: number; count: number; maxMs: number }>(),
  changeChecks: 0,
  changed: 0,
  unchanged: 0,
  flushEligible: 0,
  flushBroadcast: 0,
  flushSkippedThrottle: 0,
  flushSkippedUnchanged: 0,
  receiveGapMs: { total: 0, count: 0, max: 0 },
  handlerStartGapMs: { total: 0, count: 0, max: 0 },
  handlerDurationMs: { total: 0, count: 0, max: 0 },
  lastFrameReceivedAt: null as number | null,
  lastHandlerStartedAt: null as number | null,
  neonConnectTimeouts: 0,
  frameDiagFrames: 0,
  frameDiagItemTotal: 0,
  frameDiagItemMin: null as number | null,
  frameDiagItemMax: 0,
  frameDiagBtcFrames: 0,
  frameDiagEthFrames: 0,
  frameDiagSymbols: new Set<string>(),
  frameDiagTurnover: new Map<string, number>(),
  frameDiagLastAppearanceMs: new Map<string, number>(),
  frameDiagGapsMs: new Map<string, { total: number; count: number; max: number }>(),
  frameDiagLastValues: new Map<string, string>(),
  frameDiagChanged: 0,
  frameDiagUnchanged: 0,
};

type PoolDiagSiteStats = { started: number; finished: number; totalMs: number; maxMs: number };
type PoolDiagTrackedStats = { count: number; symbols: Set<string>; timeframes: Set<string>; components: Set<string> };
type PoolDiagWindow = { sites: Map<string, PoolDiagSiteStats>; waitCount: number; waitTotalMs: number; waitMaxMs: number; tracked: Map<string, PoolDiagTrackedStats> };
const newPoolDiagWindow = (): PoolDiagWindow => ({ sites: new Map(), waitCount: 0, waitTotalMs: 0, waitMaxMs: 0, tracked: new Map() });
let poolDiagWindow = newPoolDiagWindow();

function poolDiagCallSite(): string {
  const frames = new Error().stack?.split('\n') ?? [];
  const frame = frames[3] ?? frames[2] ?? '';
  const match = frame.match(/server\.ts:(\d+):\d+/);
  return match ? `server.ts:${match[1]}` : 'server.ts:unknown';
}

function recordPoolDiagStart(site: string): void {
  const stats = poolDiagWindow.sites.get(site) ?? { started: 0, finished: 0, totalMs: 0, maxMs: 0 };
  stats.started += 1;
  poolDiagWindow.sites.set(site, stats);
}

function recordPoolDiagFinish(site: string, durationMs: number): void {
  const stats = poolDiagWindow.sites.get(site) ?? { started: 0, finished: 0, totalMs: 0, maxMs: 0 };
  stats.finished += 1;
  stats.totalMs += durationMs;
  stats.maxMs = Math.max(stats.maxMs, durationMs);
  poolDiagWindow.sites.set(site, stats);
}

function recordPoolDiagConnectionWait(waitMs: number): void {
  poolDiagWindow.waitCount += 1;
  poolDiagWindow.waitTotalMs += waitMs;
  poolDiagWindow.waitMaxMs = Math.max(poolDiagWindow.waitMaxMs, waitMs);
}

function recordPoolDiagTrackedCall(kind: string, trigger: string, caller: string, symbol?: string, timeframe?: string, component?: string): void {
  if (!RATE_DIAG_ENABLED) return;
  const key = `${kind}|${trigger}|${caller}`;
  const stats = poolDiagWindow.tracked.get(key) ?? { count: 0, symbols: new Set<string>(), timeframes: new Set<string>(), components: new Set<string>() };
  stats.count += 1;
  if (symbol) stats.symbols.add(symbol);
  if (timeframe) stats.timeframes.add(timeframe);
  if (component) stats.components.add(component);
  poolDiagWindow.tracked.set(key, stats);
}

function logKlineWsDiag(event: string, timeframe = 'all', symbol = 'all', details = ''): void {
  if (!RATE_DIAG_ENABLED) return;
  console.info(`[WsDiag] at=${new Date().toISOString()} event=${event} stream=KLINE_WS symbol=${symbol} timeframe=${timeframe} reconnect_count=${mexcKlineReconnectAttempts}${details ? ` ${details}` : ''}`);
}

const poolMethods = pool as unknown as { query: (...args: any[]) => any; connect: (...args: any[]) => any };
const originalPoolQuery = poolMethods.query.bind(pool);
poolMethods.query = (...args: any[]) => {
  if (!RATE_DIAG_ENABLED) return originalPoolQuery(...args);
  const site = poolDiagCallSite();
  const startedAt = performance.now();
  recordPoolDiagStart(site);
  const finish = () => recordPoolDiagFinish(site, performance.now() - startedAt);
  const callbackIndex = args.length - 1;
  if (typeof args[callbackIndex] === 'function') {
    const callback = args[callbackIndex];
    args[callbackIndex] = (...callbackArgs: any[]) => {
      finish();
      return callback(...callbackArgs);
    };
    return originalPoolQuery(...args);
  }
  const result = originalPoolQuery(...args);
  if (!result || typeof result.then !== 'function') {
    finish();
    return result;
  }
  return result.then((value: unknown) => {
    finish();
    return value;
  }, (error: unknown) => {
    finish();
    throw error;
  });
};

const originalPoolConnect = poolMethods.connect.bind(pool);
poolMethods.connect = (...args: any[]) => {
  if (!RATE_DIAG_ENABLED) return originalPoolConnect(...args);
  const startedAt = performance.now();
  const finish = () => recordPoolDiagConnectionWait(performance.now() - startedAt);
  const callbackIndex = args.length - 1;
  if (typeof args[callbackIndex] === 'function') {
    const callback = args[callbackIndex];
    args[callbackIndex] = (...callbackArgs: any[]) => {
      finish();
      return callback(...callbackArgs);
    };
    return originalPoolConnect(...args);
  }
  const result = originalPoolConnect(...args);
  return result.then((client: unknown) => {
    finish();
    return client;
  }, (error: unknown) => {
    finish();
    throw error;
  });
};

function recordLagDiagMetric(stats: { total: number; count: number; max: number }, value: number): void {
  stats.total += value;
  stats.count += 1;
  stats.max = Math.max(stats.max, value);
}

function logPoolDiagWindow(): void {
  const window = poolDiagWindow;
  poolDiagWindow = newPoolDiagWindow();
  const sites = Array.from(window.sites.entries()).map(([site, stats]) => ({
    site,
    started: stats.started,
    finished: stats.finished,
    avg_query_ms: stats.finished ? Number((stats.totalMs / stats.finished).toFixed(3)) : null,
    max_query_ms: stats.finished ? Number(stats.maxMs.toFixed(3)) : null,
    total_query_ms: Number(stats.totalMs.toFixed(3)),
  }));
  const top3 = [...sites].sort((a, b) => b.total_query_ms - a.total_query_ms).slice(0, 3);
  const connectionWait = {
    count: window.waitCount,
    avg_ms: window.waitCount ? Number((window.waitTotalMs / window.waitCount).toFixed(3)) : null,
    max_ms: window.waitCount ? Number(window.waitMaxMs.toFixed(3)) : null,
  };
  const tracked = Array.from(window.tracked.entries()).map(([key, stats]) => {
    const [kind, trigger, caller] = key.split('|');
    return { kind, trigger, caller, count: stats.count, symbols: Array.from(stats.symbols), timeframes: Array.from(stats.timeframes), components: Array.from(stats.components) };
  });
  const distinctSymbols = new Set(tracked.flatMap((item) => item.symbols)).size;
  const distinctComponents = new Set(tracked.flatMap((item) => item.components)).size;
  const klineGapConcurrency = { queue_depth_max: klineGapCheckQueueDepthMax, in_flight_max: klineGapCheckInFlightMax };
  console.info(`[PoolDiag] at=${new Date().toISOString()} window_s=5 queries=${JSON.stringify(sites)} connection_wait=${JSON.stringify(connectionWait)} pool=${JSON.stringify({ total: pool.totalCount, idle: pool.idleCount, waiting: pool.waitingCount })} top3_query_time=${JSON.stringify(top3)} tracked_calls=${JSON.stringify(tracked)} distinct_symbols=${distinctSymbols} distinct_components=${distinctComponents} kline_gap_concurrency=${JSON.stringify(klineGapConcurrency)}`);
  klineGapCheckQueueDepthMax = klineGapCheckQueue.length;
  klineGapCheckInFlightMax = klineGapCheckInFlight;
}

function logPriceWsFrameEvent(event: string, details = ''): void {
  if (!RATE_DIAG_ENABLED) return;
  const nowMs = Date.now();
  const sinceLastPushMs = lastMexcTickerPushAtMs === null ? null : nowMs - lastMexcTickerPushAtMs;
  console.info(`[LagDiag] price_ws_event=${event} at=${new Date(nowMs).toISOString()} since_last_push_tickers_ms=${sinceLastPushMs}${details ? ` ${details}` : ''}`);
}

function recordTickerProbeMessage(symbol: string, nowMs: number): void {
  if (!PROBE_SUB_TICKER_ENABLED) return;
  const stats = tickerProbeWindows.get(symbol) ?? { count: 0, totalGapMs: 0, gapCount: 0, maxGapMs: 0, lastAtMs: null };
  stats.count += 1;
  if (stats.lastAtMs !== null) {
    const gapMs = nowMs - stats.lastAtMs;
    stats.totalGapMs += gapMs;
    stats.gapCount += 1;
    stats.maxGapMs = Math.max(stats.maxGapMs, gapMs);
  }
  stats.lastAtMs = nowMs;
  tickerProbeWindows.set(symbol, stats);
}

function logTickerProbeWindow(): void {
  if (!PROBE_SUB_TICKER_ENABLED) return;
  const symbols = Array.from(tickerProbeWindows.entries()).map(([symbol, stats]) => ({
    symbol,
    count: stats.count,
    avg_gap_ms: stats.gapCount ? Number((stats.totalGapMs / stats.gapCount).toFixed(3)) : null,
    max_gap_ms: stats.gapCount ? Number(stats.maxGapMs.toFixed(3)) : null,
  }));
  console.info(`[TickerProbe] window_s=5 symbols=${JSON.stringify(symbols)}`);
  for (const stats of tickerProbeWindows.values()) {
    stats.count = 0;
    stats.totalGapMs = 0;
    stats.gapCount = 0;
    stats.maxGapMs = 0;
  }
}

if (PROBE_SUB_TICKER_ENABLED) setInterval(logTickerProbeWindow, 5000).unref();

async function connectWithLagDiagnostics(): Promise<PoolClient> {
  try {
    return await pool.connect();
  } catch (err) {
    const error = err as Error & { code?: string };
    if (RATE_DIAG_ENABLED && (error.code === 'ETIMEDOUT' || /connect.*timeout|timeout.*connect/i.test(error.message))) {
      rateDiag.neonConnectTimeouts += 1;
    }
    throw err;
  }
}

function recordRateDiagTickerPush(data: unknown[], nowMs: number): void {
  if (!RATE_DIAG_ENABLED) return;
  rateDiag.tickerPushMessages += 1;
  for (const item of data) {
    if (typeof item !== 'object' || item === null || !('symbol' in item) || typeof item.symbol !== 'string') continue;
    const symbol = item.symbol.trim();
    if (!symbol) continue;
    rateDiag.tickerSymbols.add(symbol);
    rateDiag.tickerPushCounts.set(symbol, (rateDiag.tickerPushCounts.get(symbol) ?? 0) + 1);
    const previousAtMs = rateDiag.lastTickerPushAtMsBySymbol.get(symbol);
    if (previousAtMs !== undefined) {
      const intervalMs = nowMs - previousAtMs;
      const stats = rateDiag.tickerIntervalsMsBySymbol.get(symbol) ?? { totalMs: 0, count: 0, maxMs: 0 };
      stats.totalMs += intervalMs;
      stats.count += 1;
      stats.maxMs = Math.max(stats.maxMs, intervalMs);
      rateDiag.tickerIntervalsMsBySymbol.set(symbol, stats);
    }
    rateDiag.lastTickerPushAtMsBySymbol.set(symbol, nowMs);
  }
}

function recordFrameDiagTickerPush(data: unknown[], nowMs: number): void {
  if (!RATE_DIAG_ENABLED) return;
  rateDiag.frameDiagFrames += 1;
  rateDiag.frameDiagItemTotal += data.length;
  rateDiag.frameDiagItemMin = rateDiag.frameDiagItemMin === null ? data.length : Math.min(rateDiag.frameDiagItemMin, data.length);
  rateDiag.frameDiagItemMax = Math.max(rateDiag.frameDiagItemMax, data.length);
  const symbolsInFrame = new Set<string>();
  for (const item of data) {
    if (typeof item !== 'object' || item === null || !('symbol' in item) || typeof item.symbol !== 'string') continue;
    const ticker = item as MexcTickerItem;
    const symbol = ticker.symbol?.trim() ?? '';
    if (!symbol) continue;
    symbolsInFrame.add(symbol);
    rateDiag.frameDiagSymbols.add(symbol);
    const turnover = Number(ticker.amount24);
    if (Number.isFinite(turnover)) rateDiag.frameDiagTurnover.set(symbol, turnover);
    const previousAtMs = rateDiag.frameDiagLastAppearanceMs.get(symbol);
    if (previousAtMs !== undefined) {
      const stats = rateDiag.frameDiagGapsMs.get(symbol) ?? { total: 0, count: 0, max: 0 };
      recordLagDiagMetric(stats, nowMs - previousAtMs);
      rateDiag.frameDiagGapsMs.set(symbol, stats);
    }
    rateDiag.frameDiagLastAppearanceMs.set(symbol, nowMs);
    const values = JSON.stringify([ticker.lastPrice, ticker.volume24, ticker.amount24, ticker.holdVol]);
    const previousValues = rateDiag.frameDiagLastValues.get(symbol);
    if (previousValues === undefined || previousValues !== values) rateDiag.frameDiagChanged += 1;
    else rateDiag.frameDiagUnchanged += 1;
    rateDiag.frameDiagLastValues.set(symbol, values);
  }
  if (symbolsInFrame.has('BTC_USDT')) rateDiag.frameDiagBtcFrames += 1;
  if (symbolsInFrame.has('ETH_USDT')) rateDiag.frameDiagEthFrames += 1;
}

function logRateDiagWindow(): void {
  if (!RATE_DIAG_ENABLED) return;
  logPoolDiagWindow();
  const intervalSeconds = (stats: { totalMs: number; count: number; maxMs: number } | undefined) => ({
    avg_s: stats && stats.count > 0 ? Number((stats.totalMs / stats.count / 1000).toFixed(3)) : null,
    max_s: stats && stats.count > 0 ? Number((stats.maxMs / 1000).toFixed(3)) : null,
  });
  const slowest = Array.from(rateDiag.tickerIntervalsMsBySymbol.entries())
    .sort((left, right) => right[1].maxMs - left[1].maxMs)
    .slice(0, 5)
    .map(([symbol, stats]) => ({ symbol, pushes: rateDiag.tickerPushCounts.get(symbol) ?? 0, ...intervalSeconds(stats) }));
  const targetSymbols = Object.fromEntries(['BTC_USDT', 'ETH_USDT', 'SOL_USDT'].map((symbol) => [
    symbol,
    { pushes: rateDiag.tickerPushCounts.get(symbol) ?? 0, ...intervalSeconds(rateDiag.tickerIntervalsMsBySymbol.get(symbol)) },
  ]));
  const metric = (stats: { total: number; count: number; max: number }) => ({ avg_ms: stats.count ? Number((stats.total / stats.count).toFixed(3)) : null, max_ms: stats.count ? Number(stats.max.toFixed(3)) : null });
  const eventLoop = rateDiagEventLoop ? { mean_ms: Number((rateDiagEventLoop.mean / 1e6).toFixed(3)), p99_ms: Number((rateDiagEventLoop.percentile(99) / 1e6).toFixed(3)), max_ms: Number((rateDiagEventLoop.max / 1e6).toFixed(3)) } : null;
  console.info(`[LagDiag] window_s=5 event_loop=${JSON.stringify(eventLoop)} receive_gap=${JSON.stringify(metric(rateDiag.receiveGapMs))} handler_start_gap=${JSON.stringify(metric(rateDiag.handlerStartGapMs))} handler_duration=${JSON.stringify(metric(rateDiag.handlerDurationMs))} pg_pool=${JSON.stringify({ total: pool.totalCount, idle: pool.idleCount, waiting: pool.waitingCount })} neon_connect_timeouts=${rateDiag.neonConnectTimeouts}`);
  const topTurnoverSymbols = Array.from(rateDiag.frameDiagTurnover.entries()).sort((a, b) => b[1] - a[1]).slice(0, 100);
  const topSymbolGaps = topTurnoverSymbols.map(([symbol, turnover]) => {
    const stats = rateDiag.frameDiagGapsMs.get(symbol);
    return { symbol, turnover, avg_gap_ms: stats?.count ? Number((stats.total / stats.count).toFixed(3)) : null, max_gap_ms: stats?.count ? Number(stats.max.toFixed(3)) : null };
  });
  const avgGapOver4s = topSymbolGaps.filter((item) => item.avg_gap_ms !== null && item.avg_gap_ms > 4000).length;
  console.info(`[FrameDiag] window_s=5 frames=${rateDiag.frameDiagFrames} items_per_frame=${JSON.stringify({ avg: rateDiag.frameDiagFrames ? Number((rateDiag.frameDiagItemTotal / rateDiag.frameDiagFrames).toFixed(3)) : null, min: rateDiag.frameDiagItemMin, max: rateDiag.frameDiagItemMax })} distinct_symbols=${rateDiag.frameDiagSymbols.size} btc_frame_share=${rateDiag.frameDiagFrames ? Number((rateDiag.frameDiagBtcFrames / rateDiag.frameDiagFrames).toFixed(3)) : null} eth_frame_share=${rateDiag.frameDiagFrames ? Number((rateDiag.frameDiagEthFrames / rateDiag.frameDiagFrames).toFixed(3)) : null} changed_items=${rateDiag.frameDiagChanged} unchanged_items=${rateDiag.frameDiagUnchanged} top_turnover_gaps=${JSON.stringify(topSymbolGaps)} avg_gap_over_4s_symbols=${avgGapOver4s}`);
  rateDiagEventLoop?.reset();
  rateDiag.receiveGapMs = { total: 0, count: 0, max: 0 };
  rateDiag.handlerStartGapMs = { total: 0, count: 0, max: 0 };
  rateDiag.handlerDurationMs = { total: 0, count: 0, max: 0 };
  rateDiag.lastFrameReceivedAt = null;
  rateDiag.lastHandlerStartedAt = null;
  rateDiag.neonConnectTimeouts = 0;
  rateDiag.frameDiagFrames = 0;
  rateDiag.frameDiagItemTotal = 0;
  rateDiag.frameDiagItemMin = null;
  rateDiag.frameDiagItemMax = 0;
  rateDiag.frameDiagBtcFrames = 0;
  rateDiag.frameDiagEthFrames = 0;
  rateDiag.frameDiagSymbols.clear();
  rateDiag.frameDiagTurnover.clear();
  rateDiag.frameDiagGapsMs.clear();
  rateDiag.frameDiagChanged = 0;
  rateDiag.frameDiagUnchanged = 0;

  rateDiag.tickerPushMessages = 0;
  rateDiag.tickerSymbols.clear();
  rateDiag.tickerPushCounts.clear();
  rateDiag.tickerIntervalsMsBySymbol.clear();
  rateDiag.changeChecks = 0;
  rateDiag.changed = 0;
  rateDiag.unchanged = 0;
  rateDiag.flushEligible = 0;
  rateDiag.flushBroadcast = 0;
  rateDiag.flushSkippedThrottle = 0;
  rateDiag.flushSkippedUnchanged = 0;
}

if (RATE_DIAG_ENABLED) setInterval(logRateDiagWindow, 5000).unref();
const CLUSTER_ENGINE_SETTINGS = Object.freeze({
  market: 'CRYPTO',
  mode: 'PERCENT',
  preset: 'STANDARD',
  levelTolerancePct: 0.25,
  radarDistancePct: 2,
});
const EVENT_UPDATED_DB_FLUSH_THROTTLE_MS = 10_000;
const OVERDUE_RESOLVER_INTERVAL_MS = 5 * 60 * 1000;
const OVERDUE_RESOLVER_THRESHOLD_MS = 3 * 60 * 1000;
const EVENT_RING_BUFFER_MAX = 50;

// Step 5.7 Rule 1 & Rule 7: Pure function for cross check and armed/unarmed state machine
// Step 5.7 Part 0: Distance calculation (UNVERIFIED in PRD for exact sign/formula)
// distance_abs = ABS(current_price - reference_level)
// distance_pct = distance_abs / reference_level * 100
// Step 5.7 Rule 4 & Rule 7: Pure function for HTF close outcome classification
interface CachedReferenceCandle {
  instrumentId: string;
  timeframe: AllCandleTimeframe;
  referenceCandleOpenTimeIso: string;
  referenceCandleCloseTimeIso: string;
  referenceCandleCloseTimeMs: number;
  referenceHigh: number;
  referenceLow: number;
}

interface CachedLiquiditySnapshotRow {
  turnover24hUsd: number;
  turnoverDeltaPct: number | null;
  turnoverDirection: 'up' | 'down' | 'flat' | null;
  openInterestUsd: number | null;
  openInterestContracts: number | null;
  openInterestDeltaPct: number | null;
  openInterestDirection: 'up' | 'down' | 'flat' | null;
  bidDepth10Usd: number | null;
  askDepth10Usd: number | null;
  isLiquidityQualified: boolean;
}

interface InMemoryActiveEvent {
  event_id: string;
  instrument_id: string;
  symbol: string;
  market_type: 'CRYPTO' | 'FOREX';
  timeframe: AllCandleTimeframe;
  reference_side: ReferenceSide;
  reference_candle_open_time: string;
  reference_level: string;
  reference_high: string;
  reference_low: string;
  forming_candle_open_time: string;
  trigger_price: string;
  current_price: string;
  distance_pct: string;
  distance_abs: string;
  event_type: null;
  lifecycle_state: 'LIVE_AWAITING_CLOSE';
  final_outcome: null;
  recross_count: number;
  detected_at: string;
  last_updated_at: string;
  resolved_at: null;
  turnover_24h_usd: string | null;
  open_interest_usd: string | null;
  open_interest_contracts: string | null;
  bid_depth_10_usd: string | null;
  ask_depth_10_usd: string | null;
  is_liquidity_qualified: boolean;
  scanner_relevance_score: string;
  source: 'MEXC' | 'TIINGO' | 'TWELVEDATA';
  timeframe_health: 'HEALTHY' | 'DEGRADED' | 'STALE' | 'RECOVERING' | 'UNAVAILABLE';
  data_quality: 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID';
  // Internal tracking fields for throttling & calculations
  _referenceLevelNum: number;
  _lastBroadcastCurrentPriceNum: number;
  _lastBroadcastDistancePct: string;
  _lastBroadcastDistanceAbs: string;
  _lastBroadcastRecrossCount: number;
  _lastBroadcastBidDepth10Usd: string | null;
  _lastBroadcastAskDepth10Usd: string | null;
  _lastBroadcastAtMs: number;
  _lastDbFlushAtMs: number;
  _dirtyForBroadcast: boolean;
  _dirtyForDbFlush: boolean;
}

interface DetectionRecord {
  seq: number;
  type: 'CREATED' | 'RECROSS' | 'CATCHUP' | 'SKIPPED_MISSING_DATA';
  timestamp: string;
  eventId: string | null;
  instrumentId: string;
  symbol: string;
  timeframe: AllCandleTimeframe;
  side: ReferenceSide;
  referenceLevel: number | null;
  triggerPrice: number | null;
  currentPrice: number | null;
  formingCandleOpenTime: string | null;
  recrossCount: number | null;
  missingField?: string;
}

interface ResolutionRecord {
  seq: number;
  timestamp: string;
  eventId: string;
  instrumentId: string;
  symbol: string;
  timeframe: AllCandleTimeframe;
  side: ReferenceSide;
  formingCandleOpenTime: string;
  formingCandleCloseTime: string;
  referenceLevel: number;
  closePrice: number;
  maxExcursionPrice: number | null;
  outcome: FinalEventOutcome;
}

// Reference candle cache keyed by `${instrumentId}|${timeframe}`
const referenceCandlesCache = new Map<string, CachedReferenceCandle>();
interface LiveClusterMember {
  instrument_id: string;
  symbol: string;
  timeframe: AllCandleTimeframe;
  reference_side: ReferenceSide;
  reference_level: number;
  reference_candle_close_time: string;
}

interface LiveCluster {
  cluster_id: string;
  cluster_status: 'ACTIVE';
  instrument_id: string;
  symbol: string;
  member_count: number;
  proximity_tolerance_pct: number;
  anchor_price_low: number;
  anchor_price_high: number;
  distance_to_price: number;
  current_price: number;
  members: LiveClusterMember[];
}

const liveClustersById = new Map<string, LiveCluster>();

function computeLiveClusters(): LiveCluster[] {
  const levelsByInstrument = new Map<string, LiveClusterMember[]>();
  for (const [instrumentId, ticker] of inMemoryTickers) {
    const price = ticker.lastPrice;
    if (!Number.isFinite(price) || price <= 0) continue;
    const members: LiveClusterMember[] = [];
    for (const timeframe of ALL_CANDLE_TIMEFRAMES) {
      const candle = referenceCandlesCache.get(`${instrumentId}|${timeframe}`);
      if (!candle) continue;
      members.push({
        instrument_id: instrumentId,
        symbol: ticker.mexcSymbol,
        timeframe,
        reference_side: 'HIGH',
        reference_level: candle.referenceHigh,
        reference_candle_close_time: candle.referenceCandleCloseTimeIso,
      });
      members.push({
        instrument_id: instrumentId,
        symbol: ticker.mexcSymbol,
        timeframe,
        reference_side: 'LOW',
        reference_level: candle.referenceLow,
        reference_candle_close_time: candle.referenceCandleCloseTimeIso,
      });
    }
    levelsByInstrument.set(instrumentId, members);
  }

  const clusters: LiveCluster[] = [];
  for (const [instrumentId, unsortedMembers] of levelsByInstrument) {
    const ticker = inMemoryTickers.get(instrumentId);
    if (!ticker) continue;
    const members = unsortedMembers
      .filter((member) => Number.isFinite(member.reference_level) && member.reference_level > 0)
      .sort((a, b) => a.reference_level - b.reference_level);
    let group: LiveClusterMember[] = [];
    const flushGroup = () => {
      if (group.length < 2) {
        group = [];
        return;
      }
      const low = group[0].reference_level;
      const high = group[group.length - 1].reference_level;
      const price = ticker.lastPrice;
      const distance = price >= low && price <= high
        ? 0
        : Math.min(...group.map((member) => Math.abs(price - member.reference_level)));
      if ((distance / price) * 100 > CLUSTER_ENGINE_SETTINGS.radarDistancePct) {
        group = [];
        return;
      }
      const stableMembers = [...group].sort((a, b) =>
        `${a.timeframe}|${a.reference_side}`.localeCompare(`${b.timeframe}|${b.reference_side}`)
      );
      const identity = stableMembers.map((member) => `${member.timeframe}|${member.reference_side}`).join(',');
      const clusterId = `cl_${crypto.createHash('sha1').update(`${instrumentId}|${identity}`).digest('hex').slice(0, 16)}`;
      clusters.push({
        cluster_id: clusterId,
        cluster_status: 'ACTIVE',
        instrument_id: instrumentId,
        symbol: ticker.mexcSymbol,
        member_count: stableMembers.length,
        proximity_tolerance_pct: CLUSTER_ENGINE_SETTINGS.levelTolerancePct,
        anchor_price_low: low,
        anchor_price_high: high,
        distance_to_price: distance,
        current_price: price,
        members: stableMembers,
      });
      group = [];
    };

    for (const member of members) {
      if (group.length === 0) {
        group.push(member);
        continue;
      }
      const previous = group[group.length - 1].reference_level;
      const pairDistancePct = ((member.reference_level - previous) / previous) * 100;
      if (pairDistancePct <= CLUSTER_ENGINE_SETTINGS.levelTolerancePct) {
        group.push(member);
      } else {
        flushGroup();
        group.push(member);
      }
    }
    flushGroup();
  }
  return clusters;
}

function flushLiveClusterBroadcasts(): void {
  const nextClusters = new Map(computeLiveClusters().map((cluster) => [cluster.cluster_id, cluster]));
  for (const [clusterId, cluster] of nextClusters) {
    const previous = liveClustersById.get(clusterId);
    if (!previous) {
      broadcastScannerMessage('CLUSTER_CREATED', cluster);
    } else if (JSON.stringify(previous) !== JSON.stringify(cluster)) {
      broadcastScannerMessage('CLUSTER_UPDATED', cluster);
    }
  }
  for (const clusterId of liveClustersById.keys()) {
    if (!nextClusters.has(clusterId)) {
      broadcastScannerMessage('CLUSTER_REMOVED', { cluster_id: clusterId });
    }
  }
  liveClustersById.clear();
  for (const [clusterId, cluster] of nextClusters) liveClustersById.set(clusterId, cluster);
}
// Latest liquidity snapshot cache keyed by `${instrumentId}`
const latestLiquiditySnapshotsByInstrument = new Map<string, CachedLiquiditySnapshotRow>();
// Armed/unarmed state keyed by `${instrumentId}|${timeframe}|${side}`
const crossDetectorStates = new Map<string, PureCrossDetectorState>();
// Paused pairs during post-close window keyed by `${instrumentId}|${timeframe}`
const pausedCrossDetectionPairs = new Map<
  string,
  { instrumentId: string; symbol: string; timeframe: AllCandleTimeframe; pausedAt: string; oldTSec: number }
>();
// Active events keyed by lifecycle key `${instrumentId}|${timeframe}|${formingCandleOpenTimeMs}|${side}`
const activeEventsByLifecycleKey = new Map<string, InMemoryActiveEvent>();
// Active events keyed by event_id
const activeEventsById = new Map<string, InMemoryActiveEvent>();
// In-flight creation guard keyed by lifecycle key
const activeEventCreationInFlight = new Set<string>();

let eventUpdateBroadcastInterval: NodeJS.Timeout | null = null;
let eventUpdateDbFlushInterval: NodeJS.Timeout | null = null;
let overdueResolverInterval: NodeJS.Timeout | null = null;

// Telemetry & counters for /api/v1/_test/events-live
let detectionSeq = 0;
const recentDetectionsBuffer: DetectionRecord[] = [];
let resolutionSeq = 0;
const recentResolutionsBuffer: ResolutionRecord[] = [];
let sameLevelResolutionCount = 0;

const eventBroadcastCounters = {
  created: 0,
  updated: 0,
  removed: 0,
  suppressedBy1sLimit: 0,
};

const eventDbWriteCounters = {
  createInserts: 0,
  recrossUpdates: 0,
  throttledPriceFlushes: 0,
  resolutionsCommitted: 0,
  onConflictHits: 0,
};

const overdueResolverState = {
  lastRunAt: null as string | null,
  lastCheckedActiveCount: 0,
  overdueFoundCountTotal: 0,
  resolvedFromDbCountTotal: 0,
  waitingForRestConfirmCountTotal: 0,
  lastRunResolvedEvents: [] as string[],
  lastRunWaitingEvents: [] as string[],
};

function makeLifecycleKey(
  instrumentId: string,
  timeframe: AllCandleTimeframe,
  formingOpenTimeIsoOrMs: string | number,
  side: ReferenceSide
): string {
  const openMs =
    typeof formingOpenTimeIsoOrMs === 'number'
      ? formingOpenTimeIsoOrMs
      : new Date(formingOpenTimeIsoOrMs).getTime();
  return `${instrumentId}|${timeframe}|${openMs}|${side}`;
}

function recordDetectionEvent(entry: Omit<DetectionRecord, 'seq'>): void {
  detectionSeq += 1;
  recentDetectionsBuffer.push({ seq: detectionSeq, ...entry });
  if (recentDetectionsBuffer.length > EVENT_RING_BUFFER_MAX) {
    recentDetectionsBuffer.splice(0, recentDetectionsBuffer.length - EVENT_RING_BUFFER_MAX);
  }
}

function recordResolutionEvent(entry: Omit<ResolutionRecord, 'seq'>): void {
  resolutionSeq += 1;
  recentResolutionsBuffer.push({ seq: resolutionSeq, ...entry });
  if (recentResolutionsBuffer.length > EVENT_RING_BUFFER_MAX) {
    recentResolutionsBuffer.splice(0, recentResolutionsBuffer.length - EVENT_RING_BUFFER_MAX);
  }
}

function stripInternalActiveEventFields(ev: InMemoryActiveEvent): Record<string, unknown> {
  return {
    event_id: ev.event_id,
    instrument_id: ev.instrument_id,
    symbol: ev.symbol,
    market_type: ev.market_type,
    timeframe: ev.timeframe,
    reference_side: ev.reference_side,
    reference_candle_open_time: ev.reference_candle_open_time,
    reference_level: ev.reference_level,
    reference_high: ev.reference_high,
    reference_low: ev.reference_low,
    forming_candle_open_time: ev.forming_candle_open_time,
    trigger_price: ev.trigger_price,
    current_price: ev.current_price,
    distance_pct: ev.distance_pct,
    distance_abs: ev.distance_abs,
    event_type: ev.event_type,
    lifecycle_state: ev.lifecycle_state,
    final_outcome: ev.final_outcome,
    recross_count: ev.recross_count,
    detected_at: ev.detected_at,
    last_updated_at: ev.last_updated_at,
    resolved_at: ev.resolved_at,
    turnover_24h_usd: ev.turnover_24h_usd,
    turnover_delta_pct: latestLiquiditySnapshotsByInstrument.get(ev.instrument_id)?.turnoverDeltaPct ?? null,
    turnover_direction: latestLiquiditySnapshotsByInstrument.get(ev.instrument_id)?.turnoverDirection ?? null,
    open_interest_usd: ev.open_interest_usd,
    open_interest_contracts: ev.open_interest_contracts,
    open_interest_delta_pct: latestLiquiditySnapshotsByInstrument.get(ev.instrument_id)?.openInterestDeltaPct ?? null,
    open_interest_direction: latestLiquiditySnapshotsByInstrument.get(ev.instrument_id)?.openInterestDirection ?? null,
    bid_depth_10_usd: ev.bid_depth_10_usd,
    ask_depth_10_usd: ev.ask_depth_10_usd,
    is_liquidity_qualified: ev.is_liquidity_qualified,
    scanner_relevance_score: ev.scanner_relevance_score,
    source: ev.source,
    timeframe_health: ev.timeframe_health,
    data_quality: ev.data_quality,
    candle_confirmation_pending: isCandleConfirmationPending(
      ev.instrument_id,
      ev.timeframe,
      ev.forming_candle_open_time
    ),
  };
}

function pendingCandleConfirmationKey(symbol: string, timeframe: BackfillTimeframe, openTimeSec: number): string {
  return `${symbol}|${timeframe}|${openTimeSec}`;
}

function candleConfirmationEventKey(instrumentId: string, timeframe: AllCandleTimeframe, openTimeSec: number): string {
  return `${instrumentId}|${timeframe}|${openTimeSec}`;
}

function isCandleConfirmationPending(
  instrumentId: string,
  timeframe: BackfillTimeframe | AllCandleTimeframe,
  formingOpenTime: string | Date
): boolean {
  const formingOpenMs = new Date(formingOpenTime).getTime();
  if (!Number.isFinite(formingOpenMs)) return false;
  const formingOpenSec = Math.floor(formingOpenMs / 1000);
  if (candleConfirmationPendingEventKeys.has(candleConfirmationEventKey(instrumentId, timeframe, formingOpenSec))) {
    return true;
  }
  for (const pending of klinePendingConfirmByPair.values()) {
    if (
      pending.instrumentId === instrumentId &&
      pending.timeframe === timeframe &&
      pending.oldTSec === formingOpenSec
    ) return true;
  }
  return false;
}

function computeExpectedCloseTimeMsForAnyTimeframe(
  openTimeMs: number,
  tf: AllCandleTimeframe
): number {
  if (tf === '4H' || tf === 'D' || tf === 'W' || tf === 'M') {
    return computeCandleCloseTimeMs(openTimeMs, tf);
  }
  const d = new Date(openTimeMs);
  const year = d.getUTCFullYear();
  const month = d.getUTCMonth();
  const spanMonths = tf === '3M' ? 3 : tf === '6M' ? 6 : 12;
  return Date.UTC(year, month + spanMonths, 1, 0, 0, 0, 0);
}

function getKlineComponentForAnyTimeframe(tf: AllCandleTimeframe): string {
  return `KLINE_${tf}`;
}

async function loadLatestLiquiditySnapshotsIntoCache(): Promise<void> {
  const thresholdSettings = await readScannerThresholdSettings();
  const res = await pool.query<{
    instrument_id: string;
    mexc_symbol: string | null;
    turnover_24h_usd: string | null;
    volume_24h_contracts: string;
    open_interest_usd: string | null;
    raw_hold_vol: string | null;
    previous_raw_hold_vol: string | null;
    previous_turnover_24h_usd: string | null;
    bid_depth_10_usd: string | null;
    ask_depth_10_usd: string | null;
  }>(
    `
      WITH latest_run AS (
        SELECT MAX(snapshot_time) AS snapshot_time
        FROM liquidity_snapshots
      )
      SELECT
        ls.instrument_id,
        i.mexc_symbol,
        ls.turnover_24h_usd::text AS turnover_24h_usd,
        ls.volume_24h_contracts::text AS volume_24h_contracts,
        ls.open_interest_usd::text AS open_interest_usd,
        ls.raw_hold_vol::text AS raw_hold_vol,
         previous.raw_hold_vol::text AS previous_raw_hold_vol,
         previous.turnover_24h_usd::text AS previous_turnover_24h_usd,
        ls.bid_depth_10_usd::text AS bid_depth_10_usd,
        ls.ask_depth_10_usd::text AS ask_depth_10_usd
      FROM liquidity_snapshots ls
      JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
      LEFT JOIN LATERAL (
         SELECT prior.raw_hold_vol, prior.turnover_24h_usd
        FROM liquidity_snapshots prior
        WHERE prior.instrument_id = ls.instrument_id
          AND prior.snapshot_time < ls.snapshot_time
        ORDER BY prior.snapshot_time DESC
        LIMIT 1
      ) previous ON TRUE
      JOIN instruments i ON i.instrument_id = ls.instrument_id
      WHERE i.status = 'ACTIVE'
        AND i.is_public_api_available = TRUE
        AND i.mexc_symbol IS NOT NULL
    `
  );

  for (const row of res.rows) {
    const bidDepth10Usd = row.bid_depth_10_usd !== null ? Number(row.bid_depth_10_usd) : null;
    const askDepth10Usd = row.ask_depth_10_usd !== null ? Number(row.ask_depth_10_usd) : null;
    const liquidityAmountUsd = bidDepth10Usd !== null && askDepth10Usd !== null
      ? bidDepth10Usd + askDepth10Usd
      : null;
    const turnover24hUsd = row.turnover_24h_usd !== null
      ? Number(row.turnover_24h_usd)
      : Number(row.volume_24h_contracts);
    const isQual = qualifiesByScannerThresholds(thresholdSettings, {
      liquidityAmountUsd,
      openInterestUsd: row.open_interest_usd !== null ? Number(row.open_interest_usd) : null,
      turnover24hUsd: Number.isFinite(turnover24hUsd) ? turnover24hUsd : null,
    });
    const oiTrend = calculateOpenInterestTrend(
      row.previous_raw_hold_vol !== null ? Number(row.previous_raw_hold_vol) : null,
      row.raw_hold_vol !== null ? Number(row.raw_hold_vol) : null
    );
    const turnoverTrend = calculateMetricTrend(
      row.previous_turnover_24h_usd !== null ? Number(row.previous_turnover_24h_usd) : null,
      Number.isFinite(turnover24hUsd) ? turnover24hUsd : null
    );
    latestLiquiditySnapshotsByInstrument.set(row.instrument_id, {
      turnover24hUsd,
      turnoverDeltaPct: turnoverTrend.deltaPct,
      turnoverDirection: turnoverTrend.direction,
      openInterestUsd: row.open_interest_usd !== null ? Number(row.open_interest_usd) : null,
      openInterestContracts: row.raw_hold_vol !== null ? Number(row.raw_hold_vol) : null,
      openInterestDeltaPct: oiTrend.deltaPct,
      openInterestDirection: oiTrend.direction,
      bidDepth10Usd,
      askDepth10Usd,
      isLiquidityQualified: isQual,
    });
  }
}

async function syncKlineSubscriptionsFromLatestSnapshotOnBootstrap(enqueueBackfill = true): Promise<number> {
  const res = await pool.query<{
    instrument_id: string;
    mexc_symbol: string;
    open_interest_usd: string | null;
    turnover_24h_usd: string | null;
  }>(
    `
      WITH latest_run AS (
        SELECT MAX(snapshot_time) AS snapshot_time
        FROM liquidity_snapshots
      )
      SELECT
        i.instrument_id,
        i.mexc_symbol,
        ls.open_interest_usd::text AS open_interest_usd,
        ls.turnover_24h_usd::text AS turnover_24h_usd
      FROM liquidity_snapshots ls
      JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
      JOIN instruments i ON i.instrument_id = ls.instrument_id
      WHERE i.market_type = 'CRYPTO'
        AND i.status = 'ACTIVE'
        AND i.is_perpetual = TRUE
        AND i.quote_asset = ANY($1::varchar[])
        AND i.mexc_symbol IS NOT NULL
    `,
    [ALLOWED_QUOTE_ASSETS]
  );
  const candidates = res.rows.map((row) => ({
    instrumentId: row.instrument_id,
    mexcSymbol: row.mexc_symbol,
    isPerpetual: true,
  }));
  const selected = selectTrackedKlineCandidates(candidates);
  syncKlineSubscriptions(selected.map((candidate) => candidate.mexcSymbol));
  if (enqueueBackfill) {
    void enqueueQualifiedSymbolsForKlineBackfill(selected.map(({ instrumentId, mexcSymbol }) => ({ instrumentId, mexcSymbol })));
  }
  return selected.length;
}

async function loadAllReferenceCandlesIntoCache(): Promise<void> {
  const res = await pool.query<{
    instrument_id: string;
    timeframe: AllCandleTimeframe;
    candle_open_time: Date;
    candle_close_time: Date;
    high_price: string;
    low_price: string;
  }>(
    `
      SELECT
        instrument_id,
        timeframe,
        candle_open_time,
        candle_close_time,
        high_price::text AS high_price,
        low_price::text AS low_price
      FROM candles
      WHERE is_reference_candle = TRUE
        AND is_completed = TRUE
    `
  );

  const nextMap = new Map<string, CachedReferenceCandle>();
  for (const row of res.rows) {
    const highNum = Number(row.high_price);
    const lowNum = Number(row.low_price);
    if (!Number.isFinite(highNum) || !Number.isFinite(lowNum)) continue;
    const openIso = new Date(row.candle_open_time).toISOString();
    const closeDate = new Date(row.candle_close_time);
    const closeIso = closeDate.toISOString();
    const closeMs = closeDate.getTime();
    const key = `${row.instrument_id}|${row.timeframe}`;
    nextMap.set(key, {
      instrumentId: row.instrument_id,
      timeframe: row.timeframe,
      referenceCandleOpenTimeIso: openIso,
      referenceCandleCloseTimeIso: closeIso,
      referenceCandleCloseTimeMs: closeMs,
      referenceHigh: highNum,
      referenceLow: lowNum,
    });
  }

  referenceCandlesCache.clear();
  for (const [k, v] of nextMap.entries()) {
    referenceCandlesCache.set(k, v);
  }
}

async function refreshReferenceCandleCacheForPair(
  instrumentId: string,
  timeframe: AllCandleTimeframe
): Promise<CachedReferenceCandle | null> {
  const key = `${instrumentId}|${timeframe}`;
  try {
    const res = await pool.query<{
      candle_open_time: Date;
      candle_close_time: Date;
      high_price: string;
      low_price: string;
    }>(
      `
        SELECT
          candle_open_time,
          candle_close_time,
          high_price::text AS high_price,
          low_price::text AS low_price
        FROM candles
        WHERE instrument_id = $1::varchar(64)
          AND timeframe = $2::varchar(4)
          AND is_reference_candle = TRUE
          AND is_completed = TRUE
        ORDER BY candle_open_time DESC
        LIMIT 1
      `,
      [instrumentId, timeframe]
    );

    const row = res.rows[0];
    if (!row) {
      referenceCandlesCache.delete(key);
      crossDetectorStates.delete(`${instrumentId}|${timeframe}|HIGH`);
      crossDetectorStates.delete(`${instrumentId}|${timeframe}|LOW`);
      return null;
    }

    const highNum = Number(row.high_price);
    const lowNum = Number(row.low_price);
    const openIso = new Date(row.candle_open_time).toISOString();
    const closeDate = new Date(row.candle_close_time);
    const closeIso = closeDate.toISOString();
    const closeMs = closeDate.getTime();

    const prev = referenceCandlesCache.get(key);
    const nextEntry: CachedReferenceCandle = {
      instrumentId,
      timeframe,
      referenceCandleOpenTimeIso: openIso,
      referenceCandleCloseTimeIso: closeIso,
      referenceCandleCloseTimeMs: closeMs,
      referenceHigh: highNum,
      referenceLow: lowNum,
    };
    referenceCandlesCache.set(key, nextEntry);

    // If reference candle moved, reset armed states to UNARMED for the new reference period
    if (!prev || prev.referenceCandleCloseTimeMs !== closeMs) {
      crossDetectorStates.set(`${instrumentId}|${timeframe}|HIGH`, {
        armed: false,
        lastTickPrice: null,
      });
      crossDetectorStates.set(`${instrumentId}|${timeframe}|LOW`, {
        armed: false,
        lastTickPrice: null,
      });
    }

    return nextEntry;
  } catch {
    return referenceCandlesCache.get(key) ?? null;
  }
}

function getExpectedLatestCalendarCandleCloseMs(
  nowMs: number,
  timeframe: DerivedCalendarTimeframe
): number {
  const date = new Date(nowMs);
  const year = date.getUTCFullYear();
  const month = date.getUTCMonth();
  switch (timeframe) {
    case '3M':
      return Date.UTC(year, Math.floor(month / 3) * 3, 1);
    case '6M':
      return Date.UTC(year, Math.floor(month / 6) * 6, 1);
    case '1Y':
      return Date.UTC(year, 0, 1);
  }
}

async function refreshExpiredReferenceCandlesForScan(
  candidate: BackfillCandidate,
  nowMs: number,
  scanStats: { runId: string; fetched: number; skippedFresh: number },
  latestDerivedOnly = false
): Promise<Map<AllCandleTimeframe, string>> {
  const failures = new Map<AllCandleTimeframe, string>();
  let monthlyReferenceRefreshed = false;

  for (const timeframe of BACKFILL_TIMEFRAMES) {
    const key = `${candidate.instrumentId}|${timeframe}`;
    const expectedCloseMs = getExpectedLatestClosedCandleCloseMs(nowMs, timeframe);
    const cached = referenceCandlesCache.get(key);
    if (cached && cached.referenceCandleCloseTimeMs >= expectedCloseMs) {
      scanStats.skippedFresh += 1;
      noHistoryYetByInstrumentTimeframe.delete(key);
      continue;
    }
    if (!cached && !shouldRecheckNoHistoryTimeframe(key, timeframe, nowMs)) {
      continue;
    }

    const expectedOpenSec = getPreviousPeriodOpenTimeSec(
      Math.floor(expectedCloseMs / 1000),
      timeframe
    );
    const bars = await fetchMexcKlinePage(
      candidate.mexcSymbol,
      timeframe,
      expectedOpenSec,
      Math.floor(expectedCloseMs / 1000),
      { runId: scanStats.runId, symbol: candidate.mexcSymbol }
    );
    if (bars === null) {
      failures.set(timeframe, lastMexcKlineError ?? `MEXC ${timeframe} candle fetch failed`);
      continue;
    }
    scanStats.fetched += 1;

    const referenceBar = bars.find(
      (bar) => bar.openTimeMs === expectedOpenSec * 1000 && bar.closeTimeMs === expectedCloseMs
    );
    if (!referenceBar) {
      if (bars.length === 0) {
        noHistoryYetByInstrumentTimeframe.set(key, {
          lastCheckedAtMs: nowMs,
          boundaryCheckedMs: expectedCloseMs,
        });
      }
      continue;
    }

    try {
      await upsertCandlesAndMarkReference(candidate.instrumentId, timeframe, [referenceBar]);
      noHistoryYetByInstrumentTimeframe.delete(key);
      if (timeframe === 'M') monthlyReferenceRefreshed = true;
    } catch (err) {
      failures.set(timeframe, err instanceof Error ? err.message : String(err));
    }
  }

  const staleDerivedTimeframes = DERIVED_CALENDAR_TIMEFRAMES.filter((timeframe) => {
    const cached = referenceCandlesCache.get(`${candidate.instrumentId}|${timeframe}`);
    return !cached || cached.referenceCandleCloseTimeMs < getExpectedLatestCalendarCandleCloseMs(nowMs, timeframe);
  });
  if (monthlyReferenceRefreshed || staleDerivedTimeframes.length > 0) {
    const monthlyError = failures.get('M');
    if (monthlyError) {
      for (const timeframe of staleDerivedTimeframes) {
        failures.set(timeframe, `Monthly reference refresh failed: ${monthlyError}`);
      }
    } else {
      try {
        if (latestDerivedOnly) {
          await refreshLatestDerivedReferenceCandlesFromM(candidate.instrumentId, nowMs);
        } else {
          await buildDerivedCalendarCandlesFromM(candidate.instrumentId);
        }
      } catch (err) {
        const message = err instanceof Error ? err.message : String(err);
        for (const timeframe of staleDerivedTimeframes) failures.set(timeframe, message);
      }
    }
  }

  return failures;
}

async function refreshTrackedReferenceCandlesForStartup(): Promise<void> {
  const candidates = Array.from(activeInstrumentsByMexcSymbol.values())
    .filter((meta) => trackedKlineSymbols.has(meta.mexcSymbol) && !isExcludedStockSymbol(meta.mexcSymbol))
    .map((meta) => ({ instrumentId: meta.instrumentId, mexcSymbol: meta.mexcSymbol, isPerpetual: true }));
  const nowMs = Date.now();
  const stats = { runId: `startup-reference-${nowMs}`, fetched: 0, skippedFresh: 0 };
  let nextIndex = 0;
  let refreshed = 0;
  let failed = 0;

  const workers = Array.from({ length: 6 }, async () => {
    while (collectorActive && nextIndex < candidates.length) {
      const candidate = candidates[nextIndex++];
      if (!candidate) continue;
      try {
        const failures = await refreshExpiredReferenceCandlesForScan(candidate, nowMs, stats, true);
        if (failures.size > 0) failed += failures.size;
        else refreshed += 1;
      } catch (error) {
        failed += 1;
        console.warn(`[Bootstrap] reference refresh failed symbol=${candidate.mexcSymbol}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }
  });
  await Promise.all(workers);
  if (!collectorActive) {
    throw new Error('Collector lock lost during startup reference reconciliation');
  }
  await loadAllReferenceCandlesIntoCache();
  appendCollectorLog(
    'STARTUP_REFERENCE_CANDLES_RECONCILED',
    `Startup reference refresh complete symbols=${candidates.length} refreshed=${refreshed} failures=${failed} rest_requests=${stats.fetched} cached_fresh=${stats.skippedFresh}.`
  );
  console.info(`[Bootstrap] current reference candles reconciled symbols=${candidates.length} refreshed=${refreshed} failures=${failed} rest_requests=${stats.fetched} cached_fresh=${stats.skippedFresh}`);
}

function eventMatchesCurrentReferenceCandle(event: {
  instrument_id: string;
  timeframe: AllCandleTimeframe;
  reference_side: ReferenceSide;
  reference_candle_open_time: Date | string;
  forming_candle_open_time: Date | string;
  reference_level?: string | number;
  reference_high?: string | number;
  reference_low?: string | number;
}): boolean {
  const reference = referenceCandlesCache.get(`${event.instrument_id}|${event.timeframe}`);
  if (!reference || !isReferenceCandleCurrent(reference, event.timeframe, Date.now())) return false;
  const expectedLevel = event.reference_side === 'HIGH' ? reference.referenceHigh : reference.referenceLow;
  return new Date(event.reference_candle_open_time).getTime() === Date.parse(reference.referenceCandleOpenTimeIso) &&
    new Date(event.forming_candle_open_time).getTime() === reference.referenceCandleCloseTimeMs &&
    (event.reference_high === undefined || Number(event.reference_high) === reference.referenceHigh) &&
    (event.reference_low === undefined || Number(event.reference_low) === reference.referenceLow) &&
    (event.reference_level === undefined || Number(event.reference_level) === expectedLevel);
}

function isReferenceCandleCurrent(
  reference: CachedReferenceCandle,
  timeframe: AllCandleTimeframe,
  nowMs: number
): boolean {
  const expectedCloseMs = timeframe === '3M' || timeframe === '6M' || timeframe === '1Y'
    ? getExpectedLatestCalendarCandleCloseMs(nowMs, timeframe)
    : getExpectedLatestClosedCandleCloseMs(nowMs, timeframe);
  return reference.referenceCandleCloseTimeMs === expectedCloseMs;
}

async function loadActiveEventsFromDbOnStartup(): Promise<void> {
  // Rule 1: After a restart: reload active_events into memory first; all symbols start UNARMED and arm on the first inside tick.
  crossDetectorStates.clear();
  activeEventsByLifecycleKey.clear();
  activeEventsById.clear();

  const res = await pool.query<{
    event_id: string;
    instrument_id: string;
    symbol: string;
    market_type: 'CRYPTO' | 'FOREX';
    timeframe: AllCandleTimeframe;
    reference_side: ReferenceSide;
    reference_candle_open_time: Date;
    reference_level: string;
    reference_high: string;
    reference_low: string;
    forming_candle_open_time: Date;
    trigger_price: string;
    current_price: string;
    distance_pct: string;
    distance_abs: string;
    event_type: null;
    lifecycle_state: 'LIVE_AWAITING_CLOSE';
    final_outcome: null;
    recross_count: number;
    detected_at: Date;
    last_updated_at: Date;
    resolved_at: null;
    turnover_24h_usd: string | null;
    open_interest_usd: string | null;
    open_interest_contracts: string | null;
    bid_depth_10_usd: string | null;
    ask_depth_10_usd: string | null;
    is_liquidity_qualified: boolean;
    scanner_relevance_score: string;
    source: 'MEXC' | 'TIINGO' | 'TWELVEDATA';
    timeframe_health: 'HEALTHY' | 'DEGRADED' | 'STALE' | 'RECOVERING' | 'UNAVAILABLE';
    data_quality: 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID';
  }>(
    `
      SELECT
        active_events.event_id,
        active_events.instrument_id,
        instruments.display_symbol AS symbol,
        active_events.market_type,
        timeframe,
        reference_side,
        reference_candle_open_time,
        reference_level::text AS reference_level,
        reference_high::text AS reference_high,
        reference_low::text AS reference_low,
        forming_candle_open_time,
        trigger_price::text AS trigger_price,
        current_price::text AS current_price,
        distance_pct::text AS distance_pct,
        distance_abs::text AS distance_abs,
        event_type,
        lifecycle_state,
        final_outcome,
        recross_count,
        detected_at,
        last_updated_at,
        resolved_at,
        turnover_24h_usd::text AS turnover_24h_usd,
        open_interest_usd::text AS open_interest_usd,
        open_interest_contracts::text AS open_interest_contracts,
        bid_depth_10_usd::text AS bid_depth_10_usd,
        ask_depth_10_usd::text AS ask_depth_10_usd,
        is_liquidity_qualified,
        scanner_relevance_score::text AS scanner_relevance_score,
        source,
        timeframe_health,
        data_quality
      FROM active_events
      JOIN instruments ON instruments.instrument_id = active_events.instrument_id
    `
  );

  const nowMs = Date.now();
  let skippedStaleReferenceEvents = 0;
  for (const row of res.rows) {
    if (!eventMatchesCurrentReferenceCandle(row)) {
      skippedStaleReferenceEvents += 1;
      continue;
    }
    const formingOpenIso = new Date(row.forming_candle_open_time).toISOString();
    const refOpenIso = new Date(row.reference_candle_open_time).toISOString();
    const detectedIso = new Date(row.detected_at).toISOString();
    const updatedIso = new Date(row.last_updated_at).toISOString();
    const curPriceNum = Number(row.current_price);
    const refLevelNum = Number(row.reference_level);

    const memEvent: InMemoryActiveEvent = {
      event_id: row.event_id,
      instrument_id: row.instrument_id,
      symbol: row.symbol,
      market_type: row.market_type,
      timeframe: row.timeframe,
      reference_side: row.reference_side,
      reference_candle_open_time: refOpenIso,
      reference_level: row.reference_level,
      reference_high: row.reference_high,
      reference_low: row.reference_low,
      forming_candle_open_time: formingOpenIso,
      trigger_price: row.trigger_price,
      current_price: row.current_price,
      distance_pct: row.distance_pct,
      distance_abs: row.distance_abs,
      event_type: null,
      lifecycle_state: 'LIVE_AWAITING_CLOSE',
      final_outcome: null,
      recross_count: Number(row.recross_count),
      detected_at: detectedIso,
      last_updated_at: updatedIso,
      resolved_at: null,
      turnover_24h_usd: row.turnover_24h_usd,
      open_interest_usd: row.open_interest_usd,
      open_interest_contracts: row.open_interest_contracts,
      bid_depth_10_usd: row.bid_depth_10_usd,
      ask_depth_10_usd: row.ask_depth_10_usd,
      is_liquidity_qualified: Boolean(row.is_liquidity_qualified),
      scanner_relevance_score: row.scanner_relevance_score,
      source: row.source,
      timeframe_health: row.timeframe_health,
      data_quality: row.data_quality,
      _referenceLevelNum: refLevelNum,
      _lastBroadcastCurrentPriceNum: curPriceNum,
      _lastBroadcastDistancePct: row.distance_pct,
      _lastBroadcastDistanceAbs: row.distance_abs,
      _lastBroadcastRecrossCount: Number(row.recross_count),
      _lastBroadcastBidDepth10Usd: row.bid_depth_10_usd,
      _lastBroadcastAskDepth10Usd: row.ask_depth_10_usd,
      _lastBroadcastAtMs: nowMs,
      _lastDbFlushAtMs: nowMs,
      _dirtyForBroadcast: false,
      _dirtyForDbFlush: false,
    };

    const lKey = makeLifecycleKey(
      row.instrument_id,
      row.timeframe,
      formingOpenIso,
      row.reference_side
    );
    activeEventsByLifecycleKey.set(lKey, memEvent);
    activeEventsById.set(row.event_id, memEvent);
  }

  appendCollectorLog(
    'ACTIVE_EVENTS_RELOADED',
    `Reloaded ${activeEventsById.size} current-reference active_events on startup; skipped ${skippedStaleReferenceEvents} stale-reference rows (all symbols start UNARMED).`
  );
}

function computePriceDataQuality(
  tickerUpdatedAt: Date | undefined,
  nowMs: number
): 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID' | null {
  if (!tickerUpdatedAt) {
    return null;
  }
  const priceWsHealth = cachedMexcHealthByComponent.get('PRICE_WS')?.health_state;
  if (priceWsHealth === 'RECOVERING') {
    return 'RECOVERING';
  }
  if (priceWsHealth === 'UNAVAILABLE') {
    return 'DISCONNECTED';
  }
  const ageMs = nowMs - tickerUpdatedAt.getTime();
  return ageMs <= MEXC_PRICE_WS_STALE_MS ? 'FRESH' : 'STALE';
}

async function createActiveEventAndBroadcast(params: {
  meta: ActiveInstrumentMeta;
  timeframe: AllCandleTimeframe;
  side: ReferenceSide;
  refCandle: CachedReferenceCandle;
  triggerPrice: number;
  currentPrice: number;
  now: Date;
  detectionSource: 'LIVE_TICK' | 'CATCHUP';
}): Promise<void> {
  const {
    meta,
    timeframe,
    side,
    refCandle,
    triggerPrice,
    currentPrice,
    now,
    detectionSource,
  } = params;

  const formingOpenIso = refCandle.referenceCandleCloseTimeIso;
  const lKey = makeLifecycleKey(
    meta.instrumentId,
    timeframe,
    refCandle.referenceCandleCloseTimeMs,
    side
  );

  if (activeEventsByLifecycleKey.has(lKey) || activeEventCreationInFlight.has(lKey)) {
    return;
  }

  const nowMs = now.getTime();
  const referenceLevel = side === 'HIGH' ? refCandle.referenceHigh : refCandle.referenceLow;

  // Validate required NOT NULL values (Rule 2: If a required NOT NULL value is unavailable, do NOT invent it:
  // skip creating the event, log EVENT_SKIPPED_MISSING_DATA with symbol/timeframe/field, and report it.)
  const klineComponent = getKlineComponentForAnyTimeframe(timeframe);
  const klineHealthRow = cachedMexcHealthByComponent.get(klineComponent);
  const timeframeHealth = klineHealthRow?.health_state as
    | 'HEALTHY'
    | 'DEGRADED'
    | 'STALE'
    | 'RECOVERING'
    | 'UNAVAILABLE'
    | undefined;

  if (!timeframeHealth) {
    appendCollectorLog(
      'EVENT_SKIPPED_MISSING_DATA',
      `EVENT_SKIPPED_MISSING_DATA symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side} field=timeframe_health`,
      'warn'
    );
    recordDetectionEvent({
      type: 'SKIPPED_MISSING_DATA',
      timestamp: now.toISOString(),
      eventId: null,
      instrumentId: meta.instrumentId,
      symbol: meta.mexcSymbol,
      timeframe,
      side,
      referenceLevel,
      triggerPrice,
      currentPrice,
      formingCandleOpenTime: formingOpenIso,
      recrossCount: null,
      missingField: 'timeframe_health',
    });
    return;
  }

  const ticker = inMemoryTickers.get(meta.instrumentId);
  const dataQuality = computePriceDataQuality(ticker?.updatedAt, nowMs);
  if (!dataQuality) {
    appendCollectorLog(
      'EVENT_SKIPPED_MISSING_DATA',
      `EVENT_SKIPPED_MISSING_DATA symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side} field=data_quality`,
      'warn'
    );
    recordDetectionEvent({
      type: 'SKIPPED_MISSING_DATA',
      timestamp: now.toISOString(),
      eventId: null,
      instrumentId: meta.instrumentId,
      symbol: meta.mexcSymbol,
      timeframe,
      side,
      referenceLevel,
      triggerPrice,
      currentPrice,
      formingCandleOpenTime: formingOpenIso,
      recrossCount: null,
      missingField: 'data_quality',
    });
    return;
  }

  const liqSnap = latestLiquiditySnapshotsByInstrument.get(meta.instrumentId);
  if (!liqSnap) {
    appendCollectorLog(
      'EVENT_SKIPPED_MISSING_DATA',
      `EVENT_SKIPPED_MISSING_DATA symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side} field=liquidity_snapshot`,
      'warn'
    );
    recordDetectionEvent({
      type: 'SKIPPED_MISSING_DATA',
      timestamp: now.toISOString(),
      eventId: null,
      instrumentId: meta.instrumentId,
      symbol: meta.mexcSymbol,
      timeframe,
      side,
      referenceLevel,
      triggerPrice,
      currentPrice,
      formingCandleOpenTime: formingOpenIso,
      recrossCount: null,
      missingField: 'liquidity_snapshot',
    });
    return;
  }

  if (
    !Number.isFinite(referenceLevel) ||
    referenceLevel <= 0 ||
    !Number.isFinite(triggerPrice) ||
    !Number.isFinite(currentPrice)
  ) {
    appendCollectorLog(
      'EVENT_SKIPPED_MISSING_DATA',
      `EVENT_SKIPPED_MISSING_DATA symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side} field=price_or_reference_level`,
      'warn'
    );
    recordDetectionEvent({
      type: 'SKIPPED_MISSING_DATA',
      timestamp: now.toISOString(),
      eventId: null,
      instrumentId: meta.instrumentId,
      symbol: meta.mexcSymbol,
      timeframe,
      side,
      referenceLevel: Number.isFinite(referenceLevel) ? referenceLevel : null,
      triggerPrice: Number.isFinite(triggerPrice) ? triggerPrice : null,
      currentPrice: Number.isFinite(currentPrice) ? currentPrice : null,
      formingCandleOpenTime: formingOpenIso,
      recrossCount: null,
      missingField: 'price_or_reference_level',
    });
    return;
  }

  activeEventCreationInFlight.add(lKey);
  try {
    const eventId = crypto.randomUUID();
    const { distanceAbs, distancePct } = computeEventDistancePure(currentPrice, referenceLevel);
    const detectedAtIso = now.toISOString();

    const insertRes = await retryActiveEventInsert(() => pool.query<{
      event_id: string;
      instrument_id: string;
      market_type: 'CRYPTO' | 'FOREX';
      timeframe: AllCandleTimeframe;
      reference_side: ReferenceSide;
      reference_candle_open_time: Date;
      reference_level: string;
      reference_high: string;
      reference_low: string;
      forming_candle_open_time: Date;
      trigger_price: string;
      current_price: string;
      distance_pct: string;
      distance_abs: string;
      event_type: null;
      lifecycle_state: 'LIVE_AWAITING_CLOSE';
      final_outcome: null;
      recross_count: number;
      detected_at: Date;
      last_updated_at: Date;
      resolved_at: null;
      turnover_24h_usd: string | null;
      open_interest_usd: string | null;
      open_interest_contracts: string | null;
      bid_depth_10_usd: string | null;
      ask_depth_10_usd: string | null;
      is_liquidity_qualified: boolean;
      scanner_relevance_score: string;
      source: 'MEXC' | 'TIINGO' | 'TWELVEDATA';
      timeframe_health: 'HEALTHY' | 'DEGRADED' | 'STALE' | 'RECOVERING' | 'UNAVAILABLE';
      data_quality: 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID';
    }>(
      `
        INSERT INTO active_events (
          event_id,
          instrument_id,
          market_type,
          timeframe,
          reference_side,
          reference_candle_open_time,
          reference_level,
          reference_high,
          reference_low,
          forming_candle_open_time,
          trigger_price,
          current_price,
          distance_pct,
          distance_abs,
          event_type,
          lifecycle_state,
          final_outcome,
          recross_count,
          detected_at,
          last_updated_at,
          resolved_at,
          turnover_24h_usd,
          open_interest_usd,
          open_interest_contracts,
          bid_depth_10_usd,
          ask_depth_10_usd,
          is_liquidity_qualified,
          scanner_relevance_score,
          source,
          timeframe_health,
          data_quality
        )
        VALUES (
          $1::uuid,
          $2::varchar(64),
          'CRYPTO',
          $3::varchar(4),
          $4::varchar(4),
          $5::timestamptz,
          $6::numeric,
          $7::numeric,
          $8::numeric,
          $9::timestamptz,
          $10::numeric,
          $11::numeric,
          $12::numeric,
          $13::numeric,
          NULL,
          'LIVE_AWAITING_CLOSE',
          NULL,
          0,
          $14::timestamptz,
          $14::timestamptz,
          NULL,
          $15::numeric,
          $16::numeric,
          $17::numeric,
          $18::numeric,
          $19::numeric,
          TRUE,
          0,
          'MEXC',
          $20::varchar(16),
          $21::varchar(16)
        )
        ON CONFLICT ON CONSTRAINT uq_active_events_lifecycle DO NOTHING
        RETURNING
          event_id,
          instrument_id,
          market_type,
          timeframe,
          reference_side,
          reference_candle_open_time,
          reference_level::text AS reference_level,
          reference_high::text AS reference_high,
          reference_low::text AS reference_low,
          forming_candle_open_time,
          trigger_price::text AS trigger_price,
          current_price::text AS current_price,
          distance_pct::text AS distance_pct,
          distance_abs::text AS distance_abs,
          event_type,
          lifecycle_state,
          final_outcome,
          recross_count,
          detected_at,
          last_updated_at,
          resolved_at,
          turnover_24h_usd::text AS turnover_24h_usd,
          open_interest_usd::text AS open_interest_usd,
          open_interest_contracts::text AS open_interest_contracts,
          bid_depth_10_usd::text AS bid_depth_10_usd,
          ask_depth_10_usd::text AS ask_depth_10_usd,
          is_liquidity_qualified,
          scanner_relevance_score::text AS scanner_relevance_score,
          source,
          timeframe_health,
          data_quality
      `,
      [
        eventId,
        meta.instrumentId,
        timeframe,
        side,
        refCandle.referenceCandleOpenTimeIso,
        referenceLevel,
        refCandle.referenceHigh,
        refCandle.referenceLow,
        formingOpenIso,
        triggerPrice,
        currentPrice,
        distancePct,
        distanceAbs,
        detectedAtIso,
        liqSnap.turnover24hUsd,
        liqSnap.openInterestUsd,
        liqSnap.openInterestContracts,
        liqSnap.bidDepth10Usd,
        liqSnap.askDepth10Usd,
        timeframeHealth,
        dataQuality,
      ]
    ));

    if (insertRes.rows.length === 0) {
      eventDbWriteCounters.onConflictHits += 1;
      appendCollectorLog(
        'EVENT_CREATE_ON_CONFLICT',
        `ON CONFLICT uq_active_events_lifecycle fired for symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side} forming_open=${formingOpenIso}`,
        'warn'
      );
      return;
    }

    eventDbWriteCounters.createInserts += 1;
    const row = insertRes.rows[0];
    const memEvent: InMemoryActiveEvent = {
      event_id: row.event_id,
      instrument_id: row.instrument_id,
      symbol: meta.displaySymbol,
      market_type: row.market_type,
      timeframe: row.timeframe,
      reference_side: row.reference_side,
      reference_candle_open_time: new Date(row.reference_candle_open_time).toISOString(),
      reference_level: row.reference_level,
      reference_high: row.reference_high,
      reference_low: row.reference_low,
      forming_candle_open_time: new Date(row.forming_candle_open_time).toISOString(),
      trigger_price: row.trigger_price,
      current_price: row.current_price,
      distance_pct: row.distance_pct,
      distance_abs: row.distance_abs,
      event_type: null,
      lifecycle_state: 'LIVE_AWAITING_CLOSE',
      final_outcome: null,
      recross_count: Number(row.recross_count),
      detected_at: new Date(row.detected_at).toISOString(),
      last_updated_at: new Date(row.last_updated_at).toISOString(),
      resolved_at: null,
      turnover_24h_usd: row.turnover_24h_usd,
      open_interest_usd: row.open_interest_usd,
      open_interest_contracts: row.open_interest_contracts,
      bid_depth_10_usd: row.bid_depth_10_usd,
      ask_depth_10_usd: row.ask_depth_10_usd,
      is_liquidity_qualified: Boolean(row.is_liquidity_qualified),
      scanner_relevance_score: row.scanner_relevance_score,
      source: row.source,
      timeframe_health: row.timeframe_health,
      data_quality: row.data_quality,
      _referenceLevelNum: referenceLevel,
      _lastBroadcastCurrentPriceNum: currentPrice,
      _lastBroadcastDistancePct: row.distance_pct,
      _lastBroadcastDistanceAbs: row.distance_abs,
      _lastBroadcastRecrossCount: 0,
      _lastBroadcastBidDepth10Usd: row.bid_depth_10_usd,
      _lastBroadcastAskDepth10Usd: row.ask_depth_10_usd,
      _lastBroadcastAtMs: nowMs,
      _lastDbFlushAtMs: nowMs,
      _dirtyForBroadcast: false,
      _dirtyForDbFlush: false,
    };

    activeEventsByLifecycleKey.set(lKey, memEvent);
    activeEventsById.set(memEvent.event_id, memEvent);
    syncMexcDealSubscriptions();

    // Rule 6: EVENT_CREATED immediately on creation (full row)
    broadcastScannerMessage('EVENT_CREATED', stripInternalActiveEventFields(memEvent));
    eventBroadcastCounters.created += 1;

    recordDetectionEvent({
      type: detectionSource === 'CATCHUP' ? 'CATCHUP' : 'CREATED',
      timestamp: detectedAtIso,
      eventId: memEvent.event_id,
      instrumentId: meta.instrumentId,
      symbol: meta.mexcSymbol,
      timeframe,
      side,
      referenceLevel,
      triggerPrice,
      currentPrice,
      formingCandleOpenTime: formingOpenIso,
      recrossCount: 0,
    });

    appendCollectorLog(
      detectionSource === 'CATCHUP' ? 'EVENT_CREATED_CATCHUP' : 'EVENT_CREATED',
      `${detectionSource === 'CATCHUP' ? 'CATCHUP ' : ''}EVENT_CREATED id=${memEvent.event_id} symbol=${meta.mexcSymbol} tf=${timeframe} side=${side} level=${referenceLevel} trigger=${triggerPrice} forming_open=${formingOpenIso}`
    );
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    appendCollectorLog(
      'EVENT_CREATE_ERROR',
      `Failed to create active_event for ${meta.mexcSymbol} ${timeframe} ${side}: ${msg}`,
      'warn'
    );
  } finally {
    activeEventCreationInFlight.delete(lKey);
  }
}

async function incrementEventRecrossInDb(
  memEvent: InMemoryActiveEvent,
  symbol: string,
  newPrice: number,
  now: Date
): Promise<void> {
  const { distanceAbs, distancePct } = computeEventDistancePure(
    newPrice,
    memEvent._referenceLevelNum
  );
  const nowIso = now.toISOString();
  const nowMs = now.getTime();

  memEvent.recross_count += 1;
  memEvent.current_price = String(newPrice);
  memEvent.distance_abs = distanceAbs.toFixed(10);
  memEvent.distance_pct = distancePct.toFixed(4);
  memEvent.last_updated_at = nowIso;
  memEvent._dirtyForBroadcast = true;
  priceDiagLastDirtyAtMsByEventId.set(memEvent.event_id, nowMs);
  memEvent._dirtyForDbFlush = true;

  recordDetectionEvent({
    type: 'RECROSS',
    timestamp: nowIso,
    eventId: memEvent.event_id,
    instrumentId: memEvent.instrument_id,
    symbol,
    timeframe: memEvent.timeframe,
    side: memEvent.reference_side,
    referenceLevel: memEvent._referenceLevelNum,
    triggerPrice: Number(memEvent.trigger_price),
    currentPrice: newPrice,
    formingCandleOpenTime: memEvent.forming_candle_open_time,
    recrossCount: memEvent.recross_count,
  });

  eventDbWriteCounters.recrossUpdates += 1;
}

function updateActiveEventPriceInMemory(
  memEvent: InMemoryActiveEvent,
  newPrice: number,
  now: Date
): boolean {
  const { distanceAbs, distancePct } = computeEventDistancePure(
    newPrice,
    memEvent._referenceLevelNum
  );
  const nextCurrentPriceStr = String(newPrice);
  const nextDistPctStr = distancePct.toFixed(4);
  const nextDistAbsStr = distanceAbs.toFixed(10);

  if (RATE_DIAG_ENABLED) rateDiag.changeChecks += 1;
  if (
    memEvent.current_price !== nextCurrentPriceStr ||
    memEvent.distance_pct !== nextDistPctStr ||
    memEvent.distance_abs !== nextDistAbsStr
  ) {
    if (RATE_DIAG_ENABLED) rateDiag.changed += 1;
    const nowMs = now.getTime();
    if (
      nowMs - memEvent._lastBroadcastAtMs < EVENT_UPDATED_WS_THROTTLE_MS &&
      memEvent._dirtyForBroadcast
    ) {
      eventBroadcastCounters.suppressedBy1sLimit += 1;
    }
    memEvent.current_price = nextCurrentPriceStr;
    memEvent.distance_pct = nextDistPctStr;
    memEvent.distance_abs = nextDistAbsStr;
    memEvent.last_updated_at = now.toISOString();
    memEvent._dirtyForBroadcast = true;
    priceDiagLastDirtyAtMsByEventId.set(memEvent.event_id, nowMs);
    memEvent._dirtyForDbFlush = true;
    return true;
  } else {
    if (RATE_DIAG_ENABLED) rateDiag.unchanged += 1;
    return false;
  }
}

// Step 5.7 Rule 1 & Rule 2: Called on every live PRICE_WS tick
async function seedAlreadyCrossedReferenceLevels(timeframes: readonly AllCandleTimeframe[]): Promise<void> {
  const startedAtMs = Date.now();
  const seededAt = new Date();
  const seededAtMs = seededAt.getTime();
  const counters = {
    instrumentsTotal: activeInstrumentsByMexcSymbol.size,
    skipUntracked: 0,
    skipNoTicker: 0,
    skipNoRefCandle: 0,
    skipCandleClosed: 0,
    skipAlreadyActive: 0,
    skipNotCrossed: 0,
    createAttempted: 0,
  };
  const rowsWrittenByTimeframe = new Map<AllCandleTimeframe, number>();
  for (const timeframe of timeframes) rowsWrittenByTimeframe.set(timeframe, 0);
  for (const meta of activeInstrumentsByMexcSymbol.values()) {
    if (isExcludedStockSymbol(meta.mexcSymbol)) continue;
    if (!trackedKlineSymbols.has(meta.mexcSymbol)) { counters.skipUntracked += 1; continue; }
    const ticker = inMemoryTickers.get(meta.instrumentId);
    if (!ticker || !Number.isFinite(ticker.lastPrice)) { counters.skipNoTicker += 1; continue; }

    for (const timeframe of timeframes) {
      const refCandle = referenceCandlesCache.get(`${meta.instrumentId}|${timeframe}`);
      if (!refCandle) { counters.skipNoRefCandle += 1; continue; }
      if (!isReferenceCandleCurrent(refCandle, timeframe, seededAtMs)) {
        counters.skipNoRefCandle += 1;
        continue;
      }
      const formingCloseMs = computeExpectedCloseTimeMsForAnyTimeframe(
        refCandle.referenceCandleCloseTimeMs,
        timeframe
      );
      if (seededAtMs >= formingCloseMs) { counters.skipCandleClosed += 1; continue; }

      for (const side of ['HIGH', 'LOW'] as const) {
        const lifecycleKey = makeLifecycleKey(
          meta.instrumentId,
          timeframe,
          refCandle.referenceCandleCloseTimeMs,
          side
        );
        if (activeEventsByLifecycleKey.has(lifecycleKey) || activeEventCreationInFlight.has(lifecycleKey)) {
          counters.skipAlreadyActive += 1;
          continue;
        }

        const referenceLevel = side === 'HIGH' ? refCandle.referenceHigh : refCandle.referenceLow;

        let recoveredCrossAt: number | null = null;
        try {
          const recovered = await findFirstMin1CrossAge(
            meta.mexcSymbol,
            timeframe,
            refCandle.referenceCandleCloseTimeMs,
            refCandle.referenceHigh,
            refCandle.referenceLow,
            seededAtMs
          );
          recoveredCrossAt = side === 'HIGH' ? recovered.high : recovered.low;
        } catch (error) {
          console.warn(`[Seed] Min1 recovery failed symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side}: ${error instanceof Error ? error.message : String(error)}`);
        }
        if (recoveredCrossAt === null) {
          counters.skipNotCrossed += 1;
          console.warn(`[Seed] skipped without Min1 crossing candle symbol=${meta.mexcSymbol} timeframe=${timeframe} side=${side}`);
        } else {
          counters.createAttempted += 1;
          await createActiveEventAndBroadcast({
            meta,
            timeframe,
            side,
            refCandle,
            triggerPrice: ticker.lastPrice,
            currentPrice: ticker.lastPrice,
            now: new Date(recoveredCrossAt),
            detectionSource: 'CATCHUP',
          });
        }
        if (activeEventsByLifecycleKey.has(lifecycleKey)) {
          rowsWrittenByTimeframe.set(timeframe, (rowsWrittenByTimeframe.get(timeframe) ?? 0) + 1);
        }
      }
    }
  }
  for (const timeframe of timeframes) {
    console.log(`[Seed] timeframe=${timeframe} rows_written=${rowsWrittenByTimeframe.get(timeframe) ?? 0}`);
  }
  console.log(`[Seed] done ${Object.entries(counters).map(([name, value]) => `${name}=${value}`).join(' ')} ms=${Date.now() - startedAtMs}`);
}

function onPriceTickForCrossDetection(
  meta: ActiveInstrumentMeta,
  newPrice: number,
  now: Date
): void {
  if (!collectorActive) {
    priceDiagReasonTotals.collector_inactive += 1;
    logPriceDiag('price_update_reasons', 1, JSON.stringify(priceDiagReasonTotals));
    return;
  }
  if (isExcludedStockSymbol(meta.mexcSymbol)) {
    priceDiagReasonTotals.symbol_excluded += 1;
    logPriceDiag('price_update_reasons', 1, JSON.stringify(priceDiagReasonTotals));
    return;
  }
  // Update any existing active events for this instrument (even if symbol later left liquidity set)
  let matchingActiveEvents = 0;
  let missingReferenceCandle = false;
  let anyPriceValueChanged = false;
  for (const tf of ALL_CANDLE_TIMEFRAMES) {
    const refCandle = referenceCandlesCache.get(`${meta.instrumentId}|${tf}`);
    if (!refCandle) {
      missingReferenceCandle = true;
      continue;
    }
    for (const side of ['HIGH', 'LOW'] as const) {
      const lKey = makeLifecycleKey(
        meta.instrumentId,
        tf,
        refCandle.referenceCandleCloseTimeMs,
        side
      );
      const existingEv = activeEventsByLifecycleKey.get(lKey);
      if (existingEv) {
        matchingActiveEvents += 1;
        anyPriceValueChanged = updateActiveEventPriceInMemory(existingEv, newPrice, now) || anyPriceValueChanged;
      }
    }
  }
  if (missingReferenceCandle) priceDiagReasonTotals.no_ref_candle += 1;
  if (matchingActiveEvents === 0) priceDiagReasonTotals.no_active_event += 1;
  else if (anyPriceValueChanged) priceDiagReasonTotals.dirty_set += 1;
  else priceDiagReasonTotals.value_unchanged += 1;
  logPriceDiag('price_update_reasons', 1, JSON.stringify(priceDiagReasonTotals));

  // Existing active events can keep displaying live prices while startup reconciliation
  // seeds any missing events. Keep new cross detection gated until reconciliation is done.
  if (!startupEventReconciliationReady) return;

  // Scope: liquidity-qualified symbols (the same tracked set as 5.6)
  if (!trackedKlineSymbols.has(meta.mexcSymbol)) {
    return;
  }

  const nowMs = now.getTime();

  for (const tf of ALL_CANDLE_TIMEFRAMES) {
    const pairKey = `${meta.instrumentId}|${tf}`;
    // Rule 3: If paused during post-close window, skip cross detection until REST confirmation moves reference
    if (pausedCrossDetectionPairs.has(pairKey)) {
      continue;
    }

    const refCandle = referenceCandlesCache.get(pairKey);
    if (!refCandle) {
      continue;
    }

    // Safety guard: if current time is already at or past the forming candle's close boundary,
    // do not create new events against the old reference candle before the rollover/reference move completes.
    const formingCloseMs = computeExpectedCloseTimeMsForAnyTimeframe(
      refCandle.referenceCandleCloseTimeMs,
      tf
    );
    if (nowMs >= formingCloseMs) {
      continue;
    }

    for (const side of ['HIGH', 'LOW'] as const) {
      const stateKey = `${meta.instrumentId}|${tf}|${side}`;
      const prevState = crossDetectorStates.get(stateKey) ?? {
        armed: false,
        lastTickPrice: null,
      };
      const referenceLevel =
        side === 'HIGH' ? refCandle.referenceHigh : refCandle.referenceLow;
      const lKey = makeLifecycleKey(
        meta.instrumentId,
        tf,
        refCandle.referenceCandleCloseTimeMs,
        side
      );
      const existingEvent = activeEventsByLifecycleKey.get(lKey);

      const checkOut = evaluateTickCrossPure({
        side,
        referenceLevel,
        prevState,
        newPrice,
        hasActiveEvent: Boolean(existingEvent),
        currentRecrossCount: existingEvent?.recross_count ?? 0,
      });

      crossDetectorStates.set(stateKey, checkOut.nextState);

      if (checkOut.crossed) {
        if (checkOut.action === 'CREATE_EVENT' && !existingEvent) {
          void createActiveEventAndBroadcast({
            meta,
            timeframe: tf,
            side,
            refCandle,
            triggerPrice: newPrice,
            currentPrice: newPrice,
            now,
            detectionSource: 'LIVE_TICK',
          });
        } else if (checkOut.action === 'INCREMENT_RECROSS' && existingEvent) {
          void incrementEventRecrossInDb(existingEvent, meta.mexcSymbol, newPrice, now);
        }
      }
    }
  }
}

// Step 5.7 Rule 3: Pause detection when a close is detected (t advanced)
function pauseCrossDetectionOnClose(
  instrumentId: string,
  mexcSymbol: string,
  tf: BackfillTimeframe,
  oldTSec: number
): void {
  const pausedAt = new Date().toISOString();
  pausedCrossDetectionPairs.set(`${instrumentId}|${tf}`, {
    instrumentId,
    symbol: mexcSymbol,
    timeframe: tf,
    pausedAt,
    oldTSec,
  });
  crossDetectorStates.set(`${instrumentId}|${tf}|HIGH`, { armed: false, lastTickPrice: null });
  crossDetectorStates.set(`${instrumentId}|${tf}|LOW`, { armed: false, lastTickPrice: null });

  // If M closed at a 3M/6M/1Y boundary, also pause those derived timeframes until M confirm + derived build completes
  if (tf === 'M') {
    const closeTimeMs = computeCandleCloseTimeMs(oldTSec * 1000, 'M');
    const closeDate = new Date(closeTimeMs);
    const month = closeDate.getUTCMonth(); // 0..11
    if (month % 3 === 0) {
      pausedCrossDetectionPairs.set(`${instrumentId}|3M`, {
        instrumentId,
        symbol: mexcSymbol,
        timeframe: '3M',
        pausedAt,
        oldTSec,
      });
      crossDetectorStates.set(`${instrumentId}|3M|HIGH`, { armed: false, lastTickPrice: null });
      crossDetectorStates.set(`${instrumentId}|3M|LOW`, { armed: false, lastTickPrice: null });
    }
    if (month % 6 === 0) {
      pausedCrossDetectionPairs.set(`${instrumentId}|6M`, {
        instrumentId,
        symbol: mexcSymbol,
        timeframe: '6M',
        pausedAt,
        oldTSec,
      });
      crossDetectorStates.set(`${instrumentId}|6M|HIGH`, { armed: false, lastTickPrice: null });
      crossDetectorStates.set(`${instrumentId}|6M|LOW`, { armed: false, lastTickPrice: null });
    }
    if (month === 0) {
      pausedCrossDetectionPairs.set(`${instrumentId}|1Y`, {
        instrumentId,
        symbol: mexcSymbol,
        timeframe: '1Y',
        pausedAt,
        oldTSec,
      });
      crossDetectorStates.set(`${instrumentId}|1Y|HIGH`, { armed: false, lastTickPrice: null });
      crossDetectorStates.set(`${instrumentId}|1Y|LOW`, { armed: false, lastTickPrice: null });
    }
  }
}

// Step 5.7 Rule 3: Resume detection after REST confirmation moves reference, performing catch-up from in-memory forming candle high/low
async function resumeDetectionAndCatchUpAfterConfirm(
  instrumentId: string,
  mexcSymbol: string,
  tf: AllCandleTimeframe
): Promise<void> {
  const pairKey = `${instrumentId}|${tf}`;
  const meta = activeInstrumentsByMexcSymbol.get(mexcSymbol);
  const refCandle = referenceCandlesCache.get(pairKey);

  try {
    if (!meta || !refCandle || !trackedKlineSymbols.has(mexcSymbol)) {
      return;
    }

    let formingHigh: number | null = null;
    let formingLow: number | null = null;

    if (tf === '4H' || tf === 'D' || tf === 'W' || tf === 'M') {
      const forming = inMemoryFormingCandles.get(`${mexcSymbol}|${tf}`);
      if (forming && forming.tSec * 1000 === refCandle.referenceCandleCloseTimeMs) {
        formingHigh = forming.h;
        formingLow = forming.l;
      }
    } else {
      const derivedRollups = await computeLiveDerivedFormingCandles(instrumentId, mexcSymbol);
      const rollup = derivedRollups[tf];
      if (
        rollup &&
        rollup.available &&
        new Date(rollup.periodOpenTimeIso).getTime() === refCandle.referenceCandleCloseTimeMs &&
        rollup.highPrice !== null &&
        rollup.lowPrice !== null
      ) {
        formingHigh = rollup.highPrice;
        formingLow = rollup.lowPrice;
      }
    }

    const ticker = inMemoryTickers.get(instrumentId);
    const now = new Date();
    let catchupDetectedAt: { high: number | null; low: number | null } = { high: null, low: null };
    if (
      (formingHigh !== null && formingHigh > refCandle.referenceHigh) ||
      (formingLow !== null && formingLow < refCandle.referenceLow)
    ) {
      try {
        catchupDetectedAt = await findFirstMin1CrossAge(
          mexcSymbol,
          tf,
          refCandle.referenceCandleCloseTimeMs,
          refCandle.referenceHigh,
          refCandle.referenceLow,
          now.getTime()
        );
      } catch (error) {
        console.warn(`[Catchup] Min1 timestamp lookup failed symbol=${mexcSymbol} timeframe=${tf}: ${error instanceof Error ? error.message : String(error)}`);
      }
    }

    if (formingHigh !== null && formingLow !== null) {
      if (formingHigh > refCandle.referenceHigh) {
        const highLKey = makeLifecycleKey(
          instrumentId,
          tf,
          refCandle.referenceCandleCloseTimeMs,
          'HIGH'
        );
        if (!activeEventsByLifecycleKey.has(highLKey) && catchupDetectedAt.high !== null) {
          const curPrice = ticker ? ticker.lastPrice : formingHigh;
          await createActiveEventAndBroadcast({
            meta,
            timeframe: tf,
            side: 'HIGH',
            refCandle,
            triggerPrice: formingHigh,
            currentPrice: curPrice,
            now: new Date(catchupDetectedAt.high),
            detectionSource: 'CATCHUP',
          });
        } else if (!activeEventsByLifecycleKey.has(highLKey)) {
          console.warn(`[Catchup] skipped without exact Min1 timestamp symbol=${mexcSymbol} timeframe=${tf} side=HIGH`);
        }
      }

      if (formingLow < refCandle.referenceLow) {
        const lowLKey = makeLifecycleKey(
          instrumentId,
          tf,
          refCandle.referenceCandleCloseTimeMs,
          'LOW'
        );
        if (!activeEventsByLifecycleKey.has(lowLKey) && catchupDetectedAt.low !== null) {
          const curPrice = ticker ? ticker.lastPrice : formingLow;
          await createActiveEventAndBroadcast({
            meta,
            timeframe: tf,
            side: 'LOW',
            refCandle,
            triggerPrice: formingLow,
            currentPrice: curPrice,
            now: new Date(catchupDetectedAt.low),
            detectionSource: 'CATCHUP',
          });
        } else if (!activeEventsByLifecycleKey.has(lowLKey)) {
          console.warn(`[Catchup] skipped without exact Min1 timestamp symbol=${mexcSymbol} timeframe=${tf} side=LOW`);
        }
      }
    }

    // Resume normal armed/unarmed logic (starts UNARMED and arms on next inside tick)
    crossDetectorStates.set(`${instrumentId}|${tf}|HIGH`, {
      armed: false,
      lastTickPrice: null,
    });
    crossDetectorStates.set(`${instrumentId}|${tf}|LOW`, {
      armed: false,
      lastTickPrice: null,
    });
  } finally {
    pausedCrossDetectionPairs.delete(pairKey);
  }
}

// Step 5.7 Rule 4: Resolution at HTF close in its own database transaction
async function resolveActiveEventsForClosedCandleInTransaction(
  instrumentId: string,
  mexcSymbol: string,
  timeframe: AllCandleTimeframe,
  closedCandleOpenTimeIso: string,
  closedCandleCloseTimeIso: string,
  closePrice: number,
  highPrice: number,
  lowPrice: number
): Promise<number> {
  const client = await connectWithLagDiagnostics();
  const removeClientErrorListener = attachScannerPgClientError(client);
  const postCommitBroadcasts: Array<{
    eventId: string;
    lifecycleKey: string;
    side: ReferenceSide;
    referenceLevel: number;
    outcome: FinalEventOutcome;
    maxExcursionPrice: number | null;
  }> = [];

  try {
    await client.query('BEGIN');

    const activeRes = await client.query<{
      event_id: string;
      instrument_id: string;
      market_type: 'CRYPTO' | 'FOREX';
      timeframe: AllCandleTimeframe;
      reference_side: ReferenceSide;
      reference_candle_open_time: Date;
      reference_level: string;
      reference_high: string;
      reference_low: string;
      forming_candle_open_time: Date;
      trigger_price: string;
      recross_count: number;
      detected_at: Date;
      turnover_24h_usd: string | null;
      open_interest_usd: string | null;
      open_interest_contracts: string | null;
      bid_depth_10_usd: string | null;
      ask_depth_10_usd: string | null;
      is_liquidity_qualified: boolean;
      source: string;
      data_quality: string;
    }>(
      `
        SELECT
          event_id,
          instrument_id,
          market_type,
          timeframe,
          reference_side,
          reference_candle_open_time,
          reference_level::text AS reference_level,
          reference_high::text AS reference_high,
          reference_low::text AS reference_low,
          forming_candle_open_time,
          trigger_price::text AS trigger_price,
          recross_count,
          detected_at,
          turnover_24h_usd::text AS turnover_24h_usd,
          open_interest_usd::text AS open_interest_usd,
          open_interest_contracts::text AS open_interest_contracts,
          bid_depth_10_usd::text AS bid_depth_10_usd,
          ask_depth_10_usd::text AS ask_depth_10_usd,
          is_liquidity_qualified,
          source,
          data_quality
        FROM active_events
        WHERE instrument_id = $1::varchar(64)
          AND timeframe = $2::varchar(4)
          AND forming_candle_open_time = $3::timestamptz
        FOR UPDATE
      `,
      [instrumentId, timeframe, closedCandleOpenTimeIso]
    );

    if (activeRes.rows.length === 0) {
      await client.query('COMMIT');
      return 0;
    }

    const resolvedAtIso = new Date().toISOString();

    for (const row of activeRes.rows) {
      const refLevelNum = Number(row.reference_level);
      const outcome = classifyEventOutcomePure(row.reference_side, refLevelNum, closePrice);
      const lKey = makeLifecycleKey(
        row.instrument_id,
        row.timeframe,
        new Date(row.forming_candle_open_time).getTime(),
        row.reference_side
      );

      if (outcome === 'SAME_LEVEL') {
        await client.query(`DELETE FROM active_events WHERE event_id = $1::uuid`, [row.event_id]);
        postCommitBroadcasts.push({
          eventId: row.event_id,
          lifecycleKey: lKey,
          side: row.reference_side,
          referenceLevel: refLevelNum,
          outcome: 'SAME_LEVEL',
          maxExcursionPrice: null,
        });
      } else {
        const maxExcursionPrice = row.reference_side === 'HIGH' ? highPrice : lowPrice;
        const { distanceAbs, distancePct } = computeEventDistancePure(closePrice, refLevelNum);

        await client.query(
          `
            INSERT INTO event_history (
              event_id,
              instrument_id,
              market_type,
              timeframe,
              reference_side,
              reference_candle_open_time,
              reference_level,
              reference_high,
              reference_low,
              event_candle_open_time,
              event_candle_close_time,
              trigger_price,
              close_price,
              max_excursion_price,
              final_distance_pct,
              final_distance_abs,
              event_type,
              lifecycle_state,
              final_outcome,
              recross_count,
              detected_at,
              resolved_at,
              recorded_at,
              turnover_24h_usd_at_event,
              open_interest_usd_at_event,
              open_interest_contracts_at_event,
              bid_depth_10_usd_at_event,
              ask_depth_10_usd_at_event,
              qualified_at_detection,
              source,
              data_quality_at_event
            )
            VALUES (
              $1::uuid,
              $2::varchar(64),
              $3::varchar(16),
              $4::varchar(4),
              $5::varchar(4),
              $6::timestamptz,
              $7::numeric,
              $8::numeric,
              $9::numeric,
              $10::timestamptz,
              $11::timestamptz,
              $12::numeric,
              $13::numeric,
              $14::numeric,
              $15::numeric,
              $16::numeric,
              $17::varchar(16),
              NULL,
              $17::varchar(16),
              $18::int,
              $19::timestamptz,
              $20::timestamptz,
              NOW(),
              $21::numeric,
              $22::numeric,
              $23::numeric,
              $24::numeric,
              $25::numeric,
              $26::boolean,
              $27::varchar(32),
              $28::varchar(16)
            )
            ON CONFLICT (event_id) DO NOTHING
          `,
          [
            row.event_id,
            row.instrument_id,
            row.market_type,
            row.timeframe,
            row.reference_side,
            new Date(row.reference_candle_open_time).toISOString(),
            row.reference_level,
            row.reference_high,
            row.reference_low,
            new Date(row.forming_candle_open_time).toISOString(),
            closedCandleCloseTimeIso,
            row.trigger_price,
            closePrice,
            maxExcursionPrice,
            distancePct,
            distanceAbs,
            outcome,
            row.recross_count,
            new Date(row.detected_at).toISOString(),
            resolvedAtIso,
            row.turnover_24h_usd,
            row.open_interest_usd,
            row.open_interest_contracts,
            row.bid_depth_10_usd,
            row.ask_depth_10_usd,
            row.is_liquidity_qualified,
            row.source,
            row.data_quality,
          ]
        );

        await client.query(`DELETE FROM active_events WHERE event_id = $1::uuid`, [row.event_id]);

        postCommitBroadcasts.push({
          eventId: row.event_id,
          lifecycleKey: lKey,
          side: row.reference_side,
          referenceLevel: refLevelNum,
          outcome,
          maxExcursionPrice,
        });
      }
    }

    await client.query('COMMIT');
    eventDbWriteCounters.resolutionsCommitted += postCommitBroadcasts.length;
  } catch (err) {
    await client.query('ROLLBACK').catch(() => { });
    throw err;
  } finally {
    removeClientErrorListener();
    client.release();
  }

  const nowIso = new Date().toISOString();
  for (const item of postCommitBroadcasts) {
    activeEventsByLifecycleKey.delete(item.lifecycleKey);
    activeEventsById.delete(item.eventId);
    syncMexcDealSubscriptions();

    if (item.outcome === 'SAME_LEVEL') {
      sameLevelResolutionCount += 1;
      appendCollectorLog(
        'EVENT_SAME_LEVEL',
        `EVENT_SAME_LEVEL instrument=${instrumentId} symbol=${mexcSymbol} timeframe=${timeframe} side=${item.side} level=${item.referenceLevel} close=${closePrice}`
      );
      broadcastScannerMessage('EVENT_REMOVED', {
        event_id: item.eventId,
        instrument_id: instrumentId,
        timeframe,
        reference_side: item.side,
        reason: 'SAME_LEVEL',
        final_outcome: null,
        reference_level: item.referenceLevel,
        close_price: closePrice,
        resolved_at: nowIso,
      });
    } else {
      appendCollectorLog(
        'EVENT_RESOLVED',
        `EVENT_RESOLVED id=${item.eventId} instrument=${instrumentId} symbol=${mexcSymbol} timeframe=${timeframe} side=${item.side} outcome="${item.outcome}" level=${item.referenceLevel} close=${closePrice}`
      );
      broadcastScannerMessage('EVENT_REMOVED', {
        event_id: item.eventId,
        instrument_id: instrumentId,
        timeframe,
        reference_side: item.side,
        reason: item.outcome,
        final_outcome: item.outcome,
        event_type: item.outcome,
        reference_level: item.referenceLevel,
        close_price: closePrice,
        resolved_at: nowIso,
      });
    }

    eventBroadcastCounters.removed += 1;
    recordResolutionEvent({
      timestamp: nowIso,
      eventId: item.eventId,
      instrumentId,
      symbol: mexcSymbol,
      timeframe,
      side: item.side,
      formingCandleOpenTime: closedCandleOpenTimeIso,
      formingCandleCloseTime: closedCandleCloseTimeIso,
      referenceLevel: item.referenceLevel,
      closePrice,
      maxExcursionPrice: item.maxExcursionPrice,
      outcome: item.outcome,
    });
  }

  return postCommitBroadcasts.length;
}

async function resolveDerivedActiveEventsAfterMConfirm(
  instrumentId: string,
  mexcSymbol: string,
  closedMCloseTimeMs: number
): Promise<void> {
  for (const dTf of DERIVED_CALENDAR_TIMEFRAMES) {
    try {
      const closedDerivedRes = await pool.query<{
        candle_open_time: Date;
        candle_close_time: Date;
        close_price: string;
        high_price: string;
        low_price: string;
      }>(
        `
          SELECT
            candle_open_time,
            candle_close_time,
            close_price::text AS close_price,
            high_price::text AS high_price,
            low_price::text AS low_price
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
            AND is_completed = TRUE
            AND candle_close_time = $3::timestamptz
          LIMIT 1
        `,
        [instrumentId, dTf, new Date(closedMCloseTimeMs).toISOString()]
      );

      const dBar = closedDerivedRes.rows[0];
      if (dBar) {
        await resolveActiveEventsForClosedCandleInTransaction(
          instrumentId,
          mexcSymbol,
          dTf,
          new Date(dBar.candle_open_time).toISOString(),
          new Date(dBar.candle_close_time).toISOString(),
          Number(dBar.close_price),
          Number(dBar.high_price),
          Number(dBar.low_price)
        );
      }

      await refreshReferenceCandleCacheForPair(instrumentId, dTf);
      if (pausedCrossDetectionPairs.has(`${instrumentId}|${dTf}`)) {
        await resumeDetectionAndCatchUpAfterConfirm(instrumentId, mexcSymbol, dTf);
      }
    } catch (err) {
      const msg = err instanceof Error ? err.message : String(err);
      appendCollectorLog(
        'DERIVED_EVENT_RESOLVE_ERROR',
        `Error resolving derived ${dTf} events for ${mexcSymbol}: ${msg}`,
        'warn'
      );
    }
  }
}

// Step 5.7 Rule 6: Broadcast EVENT_UPDATED at the configured per-event cadence, only when something changed
function flushThrottledEventBroadcasts(): void {
  if (!collectorActive) {
    const dirtyCount = Array.from(activeEventsById.values()).filter((ev) => ev._dirtyForBroadcast).length;
    logPriceDiag('event_flush', 1, `dirty=${dirtyCount} activeEventsByLifecycleKey=${activeEventsByLifecycleKey.size} collectorActive=false broadcast_sent=0`);
    logFixedSymbolPriceDiag();
    return;
  }
  const nowMs = Date.now();
  let dirtyFound = 0;
  let messagesBuilt = 0;
  let broadcastSentCount = 0;

  for (const ev of activeEventsById.values()) {
    if (!ev._dirtyForBroadcast) continue;
    dirtyFound += 1;
    if (nowMs - ev._lastBroadcastAtMs < EVENT_UPDATED_WS_THROTTLE_MS) {
      if (RATE_DIAG_ENABLED) rateDiag.flushSkippedThrottle += 1;
      continue;
    }
    if (RATE_DIAG_ENABLED) rateDiag.flushEligible += 1;

    const changedSinceLastBroadcast =
      ev.distance_pct !== ev._lastBroadcastDistancePct ||
      ev.distance_abs !== ev._lastBroadcastDistanceAbs ||
      ev.recross_count !== ev._lastBroadcastRecrossCount ||
      Number(ev.current_price) !== ev._lastBroadcastCurrentPriceNum ||
      ev.bid_depth_10_usd !== ev._lastBroadcastBidDepth10Usd ||
      ev.ask_depth_10_usd !== ev._lastBroadcastAskDepth10Usd;

    ev._dirtyForBroadcast = false;
    if (!changedSinceLastBroadcast) {
      if (RATE_DIAG_ENABLED) rateDiag.flushSkippedUnchanged += 1;
      continue;
    }

    ev._lastBroadcastAtMs = nowMs;
    ev._lastBroadcastCurrentPriceNum = Number(ev.current_price);
    ev._lastBroadcastDistancePct = ev.distance_pct;
    ev._lastBroadcastDistanceAbs = ev.distance_abs;
    ev._lastBroadcastRecrossCount = ev.recross_count;
    ev._lastBroadcastBidDepth10Usd = ev.bid_depth_10_usd;
    ev._lastBroadcastAskDepth10Usd = ev.ask_depth_10_usd;

    messagesBuilt += 1;
    if (RATE_DIAG_ENABLED) rateDiag.flushBroadcast += 1;
    broadcastSentCount += broadcastScannerMessage('EVENT_UPDATED', {
      event_id: ev.event_id,
      instrument_id: ev.instrument_id,
      symbol: ev.symbol,
      timeframe: ev.timeframe,
      reference_side: ev.reference_side,
      lifecycle_state: ev.lifecycle_state,
      current_price: ev.current_price,
      distance_pct: ev.distance_pct,
      distance_abs: ev.distance_abs,
      recross_count: ev.recross_count,
      bid_depth_10_usd: ev.bid_depth_10_usd,
      ask_depth_10_usd: ev.ask_depth_10_usd,
      is_liquidity_qualified: ev.is_liquidity_qualified,
      last_updated_at: ev.last_updated_at,
      candle_confirmation_pending: isCandleConfirmationPending(
        ev.instrument_id,
        ev.timeframe,
        ev.forming_candle_open_time
      ),
    });
    eventBroadcastCounters.updated += 1;
  }
  logPriceDiag('event_flush', 1, `dirty=${dirtyFound} activeEventsByLifecycleKey=${activeEventsByLifecycleKey.size} collectorActive=true messages_built=${messagesBuilt} broadcast_sent=${broadcastSentCount}`);
  logFixedSymbolPriceDiag();
}

// Step 5.7 Rule 6: Throttled DB flush of current_price/distance at most once per 10s per event
let dbFlushInFlight = false;
async function flushThrottledEventDbUpdates(): Promise<void> {
  if (!collectorActive || dbFlushInFlight) return;
  dbFlushInFlight = true;

  try {
    const nowMs = Date.now();
    const toFlush: InMemoryActiveEvent[] = [];

    for (const ev of activeEventsById.values()) {
      if (!ev._dirtyForDbFlush) continue;
      if (nowMs - ev._lastDbFlushAtMs >= EVENT_UPDATED_DB_FLUSH_THROTTLE_MS) {
        toFlush.push(ev);
      }
    }

    if (toFlush.length === 0) return;

    const eventIds: string[] = [];
    const curPrices: string[] = [];
    const distPcts: string[] = [];
    const distAbsList: string[] = [];
    const updatedAts: string[] = [];
    const recrossCounts: number[] = [];

    const batchSize = 100;
    for (let offset = 0; offset < toFlush.length; offset += batchSize) {
      const batch = toFlush.slice(offset, offset + batchSize);
      eventIds.length = 0; curPrices.length = 0; distPcts.length = 0;
      distAbsList.length = 0; updatedAts.length = 0; recrossCounts.length = 0;
      for (const ev of batch) {
        eventIds.push(ev.event_id); curPrices.push(ev.current_price);
        distPcts.push(ev.distance_pct); distAbsList.push(ev.distance_abs);
        updatedAts.push(ev.last_updated_at); recrossCounts.push(ev.recross_count);
      }

      await pool.query(
      `
        UPDATE active_events AS ae
        SET
          current_price = u.current_price,
          distance_pct = u.distance_pct,
          distance_abs = u.distance_abs,
          last_updated_at = u.last_updated_at,
          recross_count = u.recross_count
        FROM UNNEST(
          $1::uuid[],
          $2::numeric[],
          $3::numeric[],
          $4::numeric[],
          $5::timestamptz[],
          $6::int[]
        ) AS u(
          event_id,
          current_price,
          distance_pct,
          distance_abs,
          last_updated_at,
          recross_count
        )
        WHERE ae.event_id = u.event_id
      `,
      [eventIds, curPrices, distPcts, distAbsList, updatedAts, recrossCounts]
      );
      for (const ev of batch) {
        ev._dirtyForDbFlush = false;
        ev._lastDbFlushAtMs = nowMs;
      }
    }

    eventDbWriteCounters.throttledPriceFlushes += toFlush.length;
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    appendCollectorLog(
      'EVENT_DB_FLUSH_ERROR',
      `Failed throttled active_events DB flush: ${msg}`,
      'warn'
    );
  } finally {
    dbFlushInFlight = false;
  }
}

// Step 5.7 Rule 5: Overdue resolver (every 5 minutes, find active events whose forming candle close time is > 3 minutes in the past)
let overdueResolverRunning = false;
async function runOverdueEventResolver(): Promise<void> {
  if (!collectorActive || overdueResolverRunning) return;
  overdueResolverRunning = true;

  try {
    const nowMs = Date.now();
    overdueResolverState.lastRunAt = new Date(nowMs).toISOString();
    overdueResolverState.lastRunResolvedEvents = [];
    overdueResolverState.lastRunWaitingEvents = [];

    const activeRes = await pool.query<{
      event_id: string;
      instrument_id: string;
      timeframe: AllCandleTimeframe;
      reference_side: ReferenceSide;
      forming_candle_open_time: Date;
      mexc_symbol: string | null;
    }>(
      `
        SELECT
          ae.event_id,
          ae.instrument_id,
          ae.timeframe,
          ae.reference_side,
          ae.forming_candle_open_time,
          i.mexc_symbol
        FROM active_events ae
        LEFT JOIN instruments i ON i.instrument_id = ae.instrument_id
      `
    );

    overdueResolverState.lastCheckedActiveCount = activeRes.rows.length;
    if (activeRes.rows.length === 0) return;

    // Group overdue events by (instrument_id, timeframe, forming_candle_open_time)
    const overdueGroups = new Map<
      string,
      {
        instrumentId: string;
        mexcSymbol: string;
        timeframe: AllCandleTimeframe;
        formingOpenMs: number;
        formingOpenIso: string;
        formingCloseMs: number;
        formingCloseIso: string;
        eventIds: string[];
      }
    >();

    for (const row of activeRes.rows) {
      const openMs = new Date(row.forming_candle_open_time).getTime();
      const closeMs = computeExpectedCloseTimeMsForAnyTimeframe(openMs, row.timeframe);
      if (nowMs - closeMs <= OVERDUE_RESOLVER_THRESHOLD_MS) {
        continue;
      }

      const gKey = `${row.instrument_id}|${row.timeframe}|${openMs}`;
      const mexcSym =
        row.mexc_symbol ?? row.instrument_id.replace(/^CRYPTO:/, '').replace(/_PERP$/, '');
      const existing = overdueGroups.get(gKey);
      if (existing) {
        existing.eventIds.push(row.event_id);
      } else {
        overdueGroups.set(gKey, {
          instrumentId: row.instrument_id,
          mexcSymbol: mexcSym,
          timeframe: row.timeframe,
          formingOpenMs: openMs,
          formingOpenIso: new Date(openMs).toISOString(),
          formingCloseMs: closeMs,
          formingCloseIso: new Date(closeMs).toISOString(),
          eventIds: [row.event_id],
        });
      }
    }

    for (const grp of overdueGroups.values()) {
      overdueResolverState.overdueFoundCountTotal += grp.eventIds.length;

      // Check if the closed candle is already in the candles table
      const candleRes = await pool.query<{
        candle_open_time: Date;
        candle_close_time: Date;
        close_price: string;
        high_price: string;
        low_price: string;
      }>(
        `
          SELECT
            candle_open_time,
            candle_close_time,
            close_price::text AS close_price,
            high_price::text AS high_price,
            low_price::text AS low_price
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
            AND candle_open_time = $3::timestamptz
            AND is_completed = TRUE
          LIMIT 1
        `,
        [grp.instrumentId, grp.timeframe, grp.formingOpenIso]
      );

      const closedCandle = candleRes.rows[0];
      if (closedCandle) {
        const resolvedCount = await resolveActiveEventsForClosedCandleInTransaction(
          grp.instrumentId,
          grp.mexcSymbol,
          grp.timeframe,
          new Date(closedCandle.candle_open_time).toISOString(),
          new Date(closedCandle.candle_close_time).toISOString(),
          Number(closedCandle.close_price),
          Number(closedCandle.high_price),
          Number(closedCandle.low_price)
        );
        await refreshReferenceCandleCacheForPair(grp.instrumentId, grp.timeframe);
        overdueResolverState.resolvedFromDbCountTotal += resolvedCount;
        for (const eid of grp.eventIds) {
          overdueResolverState.lastRunResolvedEvents.push(eid);
        }
        appendCollectorLog(
          'EVENT_OVERDUE_RESOLVED',
          `EVENT_OVERDUE_RESOLVED instrument=${grp.instrumentId} symbol=${grp.mexcSymbol} timeframe=${grp.timeframe} forming_open=${grp.formingOpenIso} resolvedCount=${resolvedCount}`
        );
      } else {
        overdueResolverState.waitingForRestConfirmCountTotal += grp.eventIds.length;
        for (const eid of grp.eventIds) {
          overdueResolverState.lastRunWaitingEvents.push(eid);
        }
        appendCollectorLog(
          'EVENT_OVERDUE_WAITING',
          `EVENT_OVERDUE_WAITING instrument=${grp.instrumentId} symbol=${grp.mexcSymbol} timeframe=${grp.timeframe} forming_open=${grp.formingOpenIso} close=${grp.formingCloseIso} (enqueuing REST close confirmation)`
        );

        if (
          grp.timeframe === '4H' ||
          grp.timeframe === 'D' ||
          grp.timeframe === 'W' ||
          grp.timeframe === 'M'
        ) {
          const interval = mapTimeframeToMexcInterval(grp.timeframe);
          const oldTSec = Math.floor(grp.formingOpenMs / 1000);
          const newTSec = Math.floor(grp.formingCloseMs / 1000);
          klineCloseEventSeq += 1;
          scheduleKlineCloseRestConfirmation({
            closeEventSeq: klineCloseEventSeq,
            instrumentId: grp.instrumentId,
            mexcSymbol: grp.mexcSymbol,
            timeframe: grp.timeframe,
            interval,
            oldTSec,
            newTSec,
            boundaryMs: grp.formingCloseMs,
            detectedAtIso: new Date().toISOString(),
            overdueRecovery: true,
            lastPushedOld: {
              tSec: oldTSec,
              o: 0,
              h: 0,
              l: 0,
              c: 0,
              q: 0,
              a: 0,
            },
          });
        } else {
          // Derived timeframe (3M/6M/1Y): rebuild from stored M candles and resolve if available
          await buildDerivedCalendarCandlesFromM(grp.instrumentId);
          await resolveDerivedActiveEventsAfterMConfirm(
            grp.instrumentId,
            grp.mexcSymbol,
            grp.formingCloseMs
          );
        }
      }
    }
  } catch (err) {
    const msg = err instanceof Error ? err.message : String(err);
    appendCollectorLog(
      'EVENT_OVERDUE_RESOLVER_ERROR',
      `Overdue event resolver failed: ${msg}`,
      'warn'
    );
  } finally {
    overdueResolverRunning = false;
  }
}

function startEventLifecycleTimers(): void {
  stopEventLifecycleTimers();
  syncMexcDealSubscriptions();
  eventUpdateBroadcastInterval = setInterval(() => {
    if (Date.now() - lastMexcDealSubscriptionSyncAtMs >= 1000) syncMexcDealSubscriptions();
    flushThrottledEventBroadcasts();
    flushLiveClusterBroadcasts();
  }, EVENT_UPDATED_WS_THROTTLE_MS);

  eventUpdateDbFlushInterval = setInterval(() => {
    void flushThrottledEventDbUpdates();
  }, EVENT_UPDATED_DB_FLUSH_THROTTLE_MS);

  overdueResolverInterval = setInterval(() => {
    void runOverdueEventResolver();
  }, OVERDUE_RESOLVER_INTERVAL_MS);
}

function stopEventLifecycleTimers(): void {
  if (eventUpdateBroadcastInterval) {
    clearInterval(eventUpdateBroadcastInterval);
    eventUpdateBroadcastInterval = null;
  }
  if (eventUpdateDbFlushInterval) {
    clearInterval(eventUpdateDbFlushInterval);
    eventUpdateDbFlushInterval = null;
  }
  if (overdueResolverInterval) {
    clearInterval(overdueResolverInterval);
    overdueResolverInterval = null;
  }
}

async function ensureMexcStartupHealthRowsAndMarkWsUnavailable(reason: string): Promise<void> {
  if (!process.env.DATABASE_URL) {
    return;
  }
  try {
    for (const item of INITIAL_MEXC_COMPONENTS) {
      const insertHealthResult = await pool.query(
        `
          INSERT INTO provider_health (
            provider,
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason
          )
          SELECT
            $1::varchar(32),
            $2::varchar(32),
            $3::varchar(4),
            'UNAVAILABLE',
            NULL,
            NULL,
            0,
            NULL
          WHERE NOT EXISTS (
            SELECT 1
            FROM provider_health
            WHERE provider = $1::varchar(32) AND component = $2::varchar(32)
          )
          RETURNING
            health_id,
            provider,
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
        `,
        ['MEXC', item.component, item.timeframe]
      );

      if (insertHealthResult.rows.length > 0) {
        broadcastScannerMessage('PROVIDER_STATUS_CHANGED', insertHealthResult.rows[0]);
      }
    }

    await Promise.all([
      updateMexcComponentHealth('PRICE_WS', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
      updateMexcComponentHealth('DEPTH_WS', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
      updateMexcComponentHealth('KLINE_4H', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
      updateMexcComponentHealth('KLINE_D', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
      updateMexcComponentHealth('KLINE_W', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
      updateMexcComponentHealth('KLINE_M', 'UNAVAILABLE', {
        errorReason: reason,
        diagnosticTrigger: 'startup_health_reset',
      }),
    ]);
    await syncDerivedCalendarKlinesHealthFromM();
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Unknown DB error';
    appendCollectorLog(
      'STARTUP_HEALTH_RESET_ERROR',
      `Failed to set PRICE_WS and DEPTH_WS to UNAVAILABLE on startup: ${msg}`,
      'warn'
    );
  }
}

async function stopCollectorRuntime(reason: string, releaseAdvisoryLock: boolean): Promise<void> {
  const wasActive = collectorActive;
  collectorActive = false;

  appendCollectorLog(
    'COLLECTOR_STOP',
    `Stopping collector runtime (wasActive=${wasActive}, releaseAdvisoryLock=${releaseAdvisoryLock}, reason=${reason})`,
    'warn'
  );

  stopEventLifecycleTimers();

  if (collectorLockKeepaliveInterval) {
    clearInterval(collectorLockKeepaliveInterval);
    collectorLockKeepaliveInterval = null;
  }
  if (contractDiscoveryInterval) {
    clearInterval(contractDiscoveryInterval);
    contractDiscoveryInterval = null;
  }
  if (liquiditySnapshotInterval) {
    clearInterval(liquiditySnapshotInterval);
    liquiditySnapshotInterval = null;
  }
  if (derivedHtfBoundaryTimeout) {
    clearTimeout(derivedHtfBoundaryTimeout);
    derivedHtfBoundaryTimeout = null;
  }

  clearMexcPriceWsTimers();
  if (mexcPriceReconnectTimeout) {
    clearTimeout(mexcPriceReconnectTimeout);
    mexcPriceReconnectTimeout = null;
  }
  mexcPriceCurrentSessionId = null;
  if (mexcPriceWs) {
    terminateWebSocketQuietly(mexcPriceWs);
    mexcPriceWs = null;
  }
  if (priceDiagInterval) {
    clearInterval(priceDiagInterval);
    priceDiagInterval = null;
  }

  clearMexcDepthWsTimers();
  if (mexcDepthReconnectTimeout) {
    clearTimeout(mexcDepthReconnectTimeout);
    mexcDepthReconnectTimeout = null;
  }
  mexcDepthCurrentSessionId = null;
  if (mexcDepthWs) {
    terminateWebSocketQuietly(mexcDepthWs);
    mexcDepthWs = null;
  }

  clearMexcKlineWsTimers();
  if (mexcKlineReconnectTimeout) {
    clearTimeout(mexcKlineReconnectTimeout);
    mexcKlineReconnectTimeout = null;
  }
  mexcKlineCurrentSessionId = null;
  if (mexcKlineWs) {
    terminateWebSocketQuietly(mexcKlineWs);
    mexcKlineWs = null;
  }

  subscribedDepthSymbols.clear();
  inMemoryOrderBooks.clear();
  depthRecoveryQueue.length = 0;
  depthRecoveryQueuedSymbols.clear();
  klineBackfillQueue.length = 0;
  klineBackfillQueuedInstruments.clear();
  trackedKlineSymbols.clear();
  subscribedKlinePairs.clear();
  klineWsOutboundQueue.length = 0;
  inMemoryFormingCandles.clear();
  startupGapCheckedKlinePairs.clear();
  klineLastPushMsByTimeframe.clear();
  klineLastPushMsBySymbolTimeframe.clear();
  referenceCandlesCache.clear();
  crossDetectorStates.clear();
  pausedCrossDetectionPairs.clear();
  activeEventsByLifecycleKey.clear();
  activeEventsById.clear();
  activeEventCreationInFlight.clear();

  if (collectorLockClient) {
    const client = collectorLockClient;
    collectorLockClient = null;
    try {
      client.removeAllListeners();
    } catch {
      // Ignore
    }
    if (releaseAdvisoryLock) {
      try {
        await client.query('SELECT pg_advisory_unlock($1)', [COLLECTOR_LOCK_ID]);
      } catch {
        // Ignore
      }
    }
    try {
      client.release(true);
    } catch {
      // Ignore
    }
  }

  if (wasActive) {
    try {
      await Promise.all([
        updateMexcComponentHealth('PRICE_WS', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
        updateMexcComponentHealth('DEPTH_WS', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
        updateMexcComponentHealth('KLINE_4H', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
        updateMexcComponentHealth('KLINE_D', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
        updateMexcComponentHealth('KLINE_W', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
        updateMexcComponentHealth('KLINE_M', 'UNAVAILABLE', {
          errorReason: reason,
          diagnosticTrigger: 'collector_shutdown',
        }),
      ]);
    } catch {
      // Ignore DB error during collector stop health update
    }
  }
}

function handleCollectorLockClientLost(reason: string): void {
  if (collectorShuttingDown) {
    return;
  }
  appendCollectorLog(
    'LOCK_LOST',
    `Lock client lost (${reason}); stopping collector and re-acquiring lock...`,
    'warn'
  );
  void (async () => {
    await stopCollectorRuntime(`Collector lock lost: ${reason}`, false);
    // If bootstrap is still unwinding, its catch/finally path schedules the
    // retry. Calling bootstrap here would be ignored by its in-progress guard.
    if (!collectorShuttingDown && !collectorBootstrapping) {
      await bootstrapCollector();
    }
  })();
}

async function acquireCollectorSingletonLock(): Promise<PoolClient | null> {
  if (!collectorLockConnectionString) {
    appendCollectorLog(
      'LOCK_CONFIG_MISSING',
      'No DATABASE_URL configured. Standby/in-memory mode active; singleton lock skipped.'
    );
    return null;
  }

  const fastMaxAttempts = Math.floor(
    COLLECTOR_LOCK_RETRY_MAX_MS / COLLECTOR_LOCK_RETRY_INTERVAL_MS
  );

  let attempt = 0;
  while (!collectorShuttingDown) {
    attempt += 1;
    const isFastWindow = attempt <= fastMaxAttempts;
    const retryIntervalMs = isFastWindow
      ? COLLECTOR_LOCK_RETRY_INTERVAL_MS
      : COLLECTOR_LOCK_BACKGROUND_RETRY_INTERVAL_MS;
    const phaseLabel = isFastWindow
      ? `fast-retry ${attempt}/${fastMaxAttempts}`
      : `background-retry #${attempt}`;

    let client: PoolClient | null = null;
    try {
      client = await collectorLockPool.connect();
      const lockResult = await client.query<{ acquired: boolean }>(
        'SELECT pg_try_advisory_lock($1) AS acquired',
        [COLLECTOR_LOCK_ID]
      );
      const acquired = Boolean(lockResult.rows[0]?.acquired);

      if (acquired) {
        appendCollectorLog(
          'LOCK_ACQUIRED',
          `Singleton lock (${COLLECTOR_LOCK_ID}) acquired on ${phaseLabel} (direct non-pooled connection).`
        );
        return client;
      }

      client.release();
      client = null;
      appendCollectorLog(
        'LOCK_ATTEMPT',
        `Singleton lock (${COLLECTOR_LOCK_ID}) ${phaseLabel} not acquired; retrying in ${retryIntervalMs / 1000}s...`
      );
    } catch (err) {
      if (client) {
        try {
          client.release(true);
        } catch {
          // Ignore
        }
        client = null;
      }
      const msg = err instanceof Error ? err.message : 'Database connection error';
      appendCollectorLog(
        'LOCK_ATTEMPT_ERROR',
        `Singleton lock (${COLLECTOR_LOCK_ID}) ${phaseLabel} failed (${msg}); retrying in ${retryIntervalMs / 1000}s...`,
        'warn'
      );
    }

    if (attempt === fastMaxAttempts && !collectorShuttingDown) {
      appendCollectorLog(
        'LOCK_BACKGROUND_MODE',
        `Fast-retry window (${COLLECTOR_LOCK_RETRY_MAX_MS / 1000}s) elapsed for lock (${COLLECTOR_LOCK_ID}); continuing background retries every ${COLLECTOR_LOCK_BACKGROUND_RETRY_INTERVAL_MS / 1000}s indefinitely.`
      );
    }

    if (!collectorShuttingDown) {
      await new Promise((r) => setTimeout(r, retryIntervalMs));
    }
  }

  return null;
}

async function bootstrapCollector(): Promise<void> {
  const bootstrapStartedAtMs = Date.now();
  console.log(`[Bootstrap] entry collectorActive=${collectorActive} collectorBootstrapping=${collectorBootstrapping} collectorShuttingDown=${collectorShuttingDown}`);
  if (collectorActive) {
    console.log('[PriceDiag] connect_not_called reason=bootstrap_collector_active');
    console.log(`[Bootstrap] early-return reason=active collectorActive=${collectorActive} collectorBootstrapping=${collectorBootstrapping} collectorShuttingDown=${collectorShuttingDown}`);
    return;
  }
  if (collectorBootstrapping) {
    console.log('[PriceDiag] connect_not_called reason=bootstrap_already_running');
    console.log(`[Bootstrap] early-return reason=bootstrapping collectorActive=${collectorActive} collectorBootstrapping=${collectorBootstrapping} collectorShuttingDown=${collectorShuttingDown}`);
    return;
  }
  if (collectorShuttingDown) {
    console.log('[PriceDiag] connect_not_called reason=collector_shutting_down');
    console.log(`[Bootstrap] early-return reason=shutting down collectorActive=${collectorActive} collectorBootstrapping=${collectorBootstrapping} collectorShuttingDown=${collectorShuttingDown}`);
    return;
  }

  startupEventReconciliationReady = false;
  collectorBootstrapping = true;
  appendCollectorLog('COLLECTOR_BOOTSTRAP_START', 'Starting collector bootstrap...');
  console.log('[Bootstrap] COLLECTOR_BOOTSTRAP_START Starting collector bootstrap...');

  try {
    // Requirement 2: On every startup, before the lock is acquired, set PRICE_WS and DEPTH_WS to UNAVAILABLE
    // in provider_health (broadcast PROVIDER_STATUS_CHANGED only on change), so a stale HEALTHY from a dead
    // process is never left behind.
    console.log(`[Bootstrap] step=ensureMexcStartupHealthRowsAndMarkWsUnavailable phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await ensureMexcStartupHealthRowsAndMarkWsUnavailable(
      'Collector starting up (awaiting singleton lock)'
    );
    console.log(`[Bootstrap] step=ensureMexcStartupHealthRowsAndMarkWsUnavailable phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);


    console.log(`[Bootstrap] step=acquireCollectorSingletonLock phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    const client = await acquireCollectorSingletonLock();
    console.log(`[Bootstrap] step=acquireCollectorSingletonLock phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    if (!client) {
      console.log('[PriceDiag] connect_not_called reason=collector_lock_not_acquired');
      return;
    }

    collectorLockClient = client;
    collectorActive = true;
    startPriceDiagInterval();
    appendCollectorLog('COLLECTOR_START', 'Collector active and holding singleton lock.');
    console.log('[Bootstrap] COLLECTOR_START Collector active and holding singleton lock.');

    let lockLostTriggered = false;
    const onLockClientLost = (reason: string) => {
      if (lockLostTriggered) return;
      lockLostTriggered = true;
      handleCollectorLockClientLost(reason);
    };

    client.on('error', (err) => {
      const msg = err instanceof Error ? err.message : 'Lock client error';
      onLockClientLost(msg);
    });
    client.on('end', () => {
      onLockClientLost('Lock client connection ended');
    });

    if (collectorLockKeepaliveInterval) {
      clearInterval(collectorLockKeepaliveInterval);
    }
    collectorLockKeepaliveInterval = setInterval(() => {
      if (!collectorActive || !collectorLockClient) return;
      void collectorLockClient.query('SELECT 1').catch((err) => {
        const msg = err instanceof Error ? err.message : 'Keepalive SELECT 1 failed';
        appendCollectorLog('KEEPALIVE_FAILURE', `Lock client keepalive failed: ${msg}`, 'warn');
        onLockClientLost(msg);
      });
    }, COLLECTOR_LOCK_KEEPALIVE_INTERVAL_MS);

    // Quality bootstrap (PRD Section 15)
    console.log(`[Bootstrap] step=dataQualityBootstrap phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    const insertQualityResult = await pool.query(
      `
        INSERT INTO data_quality_history (
          instrument_id,
          timeframe,
          quality_state,
          previous_quality_state,
          source,
          reason,
          reconciliation_status,
          resolved_at
        )
        SELECT
          NULL,
          NULL,
          'DISCONNECTED',
          NULL,
          'MEXC',
          NULL,
          NULL,
          NULL
        WHERE NOT EXISTS (
          SELECT 1
          FROM data_quality_history
        )
        RETURNING
          quality_id,
          instrument_id,
          timeframe,
          quality_state,
          previous_quality_state,
          source,
          reason,
          reconciliation_status,
          transitioned_at,
          resolved_at
      `
    );
    console.log(`[Bootstrap] step=dataQualityBootstrap phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);

    if (insertQualityResult.rows.length > 0) {
      broadcastScannerMessage('DATA_QUALITY_CHANGED', insertQualityResult.rows[0]);
    }

    console.log(`[Bootstrap] step=refreshActiveInstrumentsCache phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await refreshActiveInstrumentsCache();
    console.log(`[Bootstrap] step=refreshActiveInstrumentsCache phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    if (activeInstrumentsByMexcSymbol.size === 0) {
      console.log(`[Bootstrap] step=runMexcContractDiscovery phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
      await runMexcContractDiscovery();
      console.log(`[Bootstrap] step=runMexcContractDiscovery phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    } else {
      // Run full discovery in background if cache already populated from DB
      void runMexcContractDiscovery();
    }

    if (contractDiscoveryInterval) {
      clearInterval(contractDiscoveryInterval);
    }
    contractDiscoveryInterval = setInterval(() => {
      void runMexcContractDiscovery();
    }, CONTRACT_DISCOVERY_INTERVAL_MS);

    // Step 5.7 Rule 1: Reload active_events into memory first, load latest liquidity snapshot & reference candles
    console.log(`[Bootstrap] step=loadLatestLiquiditySnapshotsIntoCache phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await loadLatestLiquiditySnapshotsIntoCache();
    console.log(`[Bootstrap] step=loadLatestLiquiditySnapshotsIntoCache phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    console.log(`[Bootstrap] step=loadAllReferenceCandlesIntoCache phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await loadAllReferenceCandlesIntoCache();
    console.log(`[Bootstrap] step=loadAllReferenceCandlesIntoCache phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    console.log(`[Bootstrap] step=syncKlineSubscriptionsFromLatestSnapshotOnBootstrap phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await syncKlineSubscriptionsFromLatestSnapshotOnBootstrap(false);
    console.log(`[Bootstrap] step=syncKlineSubscriptionsFromLatestSnapshotOnBootstrap phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    console.log(`[Bootstrap] step=fetchMexcBulkRestTickers phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await fetchMexcBulkRestTickers();
    console.log(`[Bootstrap] step=fetchMexcBulkRestTickers phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    console.log(`[PriceDiag] connect_call source=bootstrap collectorActive=${collectorActive}`);
    connectMexcPriceWs();
    connectMexcDepthWs();
    connectMexcKlineWs();

    const initialTopDepthSymbols = Array.from(inMemoryTickers.values())
      .sort((a, b) => b.amount24 - a.amount24)
      .slice(0, MAX_DEPTH_SUBSCRIBED_SYMBOLS)
      .map((t) => t.mexcSymbol);
    console.log(`[Bootstrap] step=syncDepthSubscriptions phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await syncDepthSubscriptions(initialTopDepthSymbols);
    console.log(`[Bootstrap] step=syncDepthSubscriptions phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);

    console.log(`[Bootstrap] step=refreshTrackedReferenceCandlesForStartup phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await refreshTrackedReferenceCandlesForStartup();
    console.log(`[Bootstrap] step=refreshTrackedReferenceCandlesForStartup phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    if (!collectorActive) throw new Error('Collector lock lost during startup reference reconciliation');
    console.log(`[Bootstrap] step=loadActiveEventsFromDbOnStartup phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await loadActiveEventsFromDbOnStartup();
    console.log(`[Bootstrap] step=loadActiveEventsFromDbOnStartup phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    startEventLifecycleTimers();
    // Start overdue event recovery once active events and reference candles are ready;
    // the later derived-calendar rebuild can take several minutes across all symbols.
    void runOverdueEventResolver();

    // Step 5.9 Startup gap reconciliation run (PRD / Q-5.9.2a-3): once collectors and the tracked list are ready
    if (!collectorActive) {
      console.log('[GapReconcile] Startup background gap reconciliation run skipped: collector is not active');
    } else if (isGapReconcileInProgress) {
      console.log('[GapReconcile] Startup background gap reconciliation run skipped: run already in progress');
    } else {
      console.log('[GapReconcile] Starting startup background gap reconciliation run');
      appendCollectorLog('GAP_RECONCILE_STARTUP', 'Startup background gap reconciliation run initiated.');
      console.log('[Bootstrap] GAP_RECONCILE_STARTUP Startup background gap reconciliation run initiated.');
      void runGapReconciliation()
        .then((res) => {
          const msg = `Startup background gap run completed: detected ${res.detection.detectedCount}, repaired ${res.repair.repairedGapsCount}`;
          console.log(`[GapReconcile] ${msg}`);
          appendCollectorLog('GAP_RECONCILE_STARTUP_DONE', msg);
        })
        .catch((err) => {
          const msg = `Startup background gap run skipped or failed: ${err instanceof Error ? err.message : String(err)
            }`;
          console.log(`[GapReconcile] ${msg}`);
          appendCollectorLog('GAP_RECONCILE_STARTUP_ERROR', msg, 'warn');
        });
    }

    console.log(`[Bootstrap] step=seedAlreadyCrossedReferenceLevels timeframes=4H,D,W,M phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await seedAlreadyCrossedReferenceLevels(['4H', 'D', 'W', 'M']);
    console.log(`[Bootstrap] step=seedAlreadyCrossedReferenceLevels timeframes=4H,D,W,M phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);

    scheduleNextDerivedCalendarBoundaryRun();

    // Register 1-minute snapshot timer immediately so OI and turnover readings refresh once per minute
    if (liquiditySnapshotInterval) {
      clearInterval(liquiditySnapshotInterval);
    }
    liquiditySnapshotInterval = setInterval(() => {
      void writeLiquiditySnapshots();
    }, LIQUIDITY_SNAPSHOT_INTERVAL_MS);

    console.log(`[Bootstrap] step=writeLiquiditySnapshots phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await writeLiquiditySnapshots();
    console.log(`[Bootstrap] step=writeLiquiditySnapshots phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    console.log(`[Bootstrap] step=seedAlreadyCrossedReferenceLevels timeframes=3M,6M,1Y phase=before elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    await seedAlreadyCrossedReferenceLevels(['3M', '6M', '1Y']);
    console.log(`[Bootstrap] step=seedAlreadyCrossedReferenceLevels timeframes=3M,6M,1Y phase=after elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    if (!collectorActive) throw new Error('Collector lock lost during startup event reconciliation');
    startupEventReconciliationReady = true;
    console.log(`[Bootstrap] current-reference event reconciliation ready elapsed_ms=${Date.now() - bootstrapStartedAtMs}`);
    void buildDerivedCalendarCandlesForAllStoredM('startup-background');
    void enqueueQualifiedSymbolsForKlineBackfill(
      Array.from(activeInstrumentsByMexcSymbol.values())
        .filter((meta) => trackedKlineSymbols.has(meta.mexcSymbol) && !isExcludedStockSymbol(meta.mexcSymbol))
        .map((meta) => ({ instrumentId: meta.instrumentId, mexcSymbol: meta.mexcSymbol }))
    );
  } catch (err) {
    const msg = err instanceof Error ? err.message : 'Bootstrap error';
    console.log(`[PriceDiag] connect_not_reached reason=bootstrap_failed detail=${msg}`);
    console.error(`[Bootstrap] caught error: ${msg}`);
    appendCollectorLog('COLLECTOR_BOOTSTRAP_ERROR', `Bootstrap failed (${msg}).`, 'warn');
    await stopCollectorRuntime(`Collector bootstrap error: ${msg}`, true);
    if (!collectorShuttingDown) {
      setTimeout(() => {
        if (!collectorShuttingDown) {
          void bootstrapCollector();
        }
      }, COLLECTOR_LOCK_BACKGROUND_RETRY_INTERVAL_MS);
    }
  } finally {
    collectorBootstrapping = false;
  }
}

async function shutdownCollector(): Promise<void> {
  collectorShuttingDown = true;
  appendCollectorLog('COLLECTOR_SHUTDOWN', 'Process shutting down; stopping collector...');
  await stopCollectorRuntime('Collector process shutting down', true);
}

process.once('SIGTERM', () => {
  void shutdownCollector().finally(() => process.exit(0));
});
process.once('SIGINT', () => {
  void shutdownCollector().finally(() => process.exit(0));
});
process.once('SIGHUP', () => {
  void shutdownCollector().finally(() => process.exit(0));
});

async function startServer() {
  const app = express();
  app.use(express.json());

  if (process.env.DATABASE_URL) {
    try {
      await ensureScannerThresholdSettingsStorage();
      scannerThresholdSettingsReady = true;
    } catch (error) {
      console.error('[Settings] Failed to initialize threshold storage:', error);
    }
  }

  async function sendAuthoritativeScannerState(
    res: express.Response,
    extraPayload?: Record<string, unknown>,
    currentPriceOverrides?: Map<string, number>,
    marketType?: 'FOREX' | 'CRYPTO',
    includeAuxiliaryState = true,
  ) {
    try {
      const fastCryptoState = marketType === 'CRYPTO' && !includeAuxiliaryState;
      const historyJoin = includeAuxiliaryState ? `
            LEFT JOIN LATERAL (
              SELECT event_type, resolved_at FROM event_history
              WHERE instrument_id = ae.instrument_id AND timeframe = ae.timeframe
              ORDER BY resolved_at DESC NULLS LAST, detected_at DESC LIMIT 1
            ) history ON TRUE
          ` : '';
      const latestOutcomeColumns = includeAuxiliaryState
        ? 'history.event_type AS latest_event_outcome, history.resolved_at AS latest_event_resolved_at'
        : 'NULL::text AS latest_event_outcome, NULL::timestamptz AS latest_event_resolved_at';
      const currentReferenceJoin = fastCryptoState ? `
            JOIN candles current_ref ON current_ref.instrument_id = ae.instrument_id
              AND current_ref.timeframe = ae.timeframe
              AND current_ref.is_reference_candle = TRUE
              AND current_ref.candle_open_time = ae.reference_candle_open_time
              AND current_ref.candle_close_time = ae.forming_candle_open_time
              AND current_ref.high_price = ae.reference_high
              AND current_ref.low_price = ae.reference_low
              AND CASE WHEN ae.reference_side = 'HIGH'
                THEN current_ref.high_price ELSE current_ref.low_price END = ae.reference_level
          ` : '';
      const eventColumns = fastCryptoState ? `
              ae.event_id, ae.instrument_id, i.display_symbol AS symbol, i.quote_asset,
              ae.market_type, ae.timeframe, ae.reference_side,
              ae.reference_candle_open_time, ae.reference_level, ae.forming_candle_open_time,
              ae.trigger_price, ae.current_price, ae.distance_pct, ae.distance_abs,
              ae.event_type, ae.lifecycle_state, ae.recross_count,
              ae.detected_at, ae.last_updated_at, ae.turnover_24h_usd, ae.open_interest_usd,
              ae.source, ae.timeframe_health,
              ${latestOutcomeColumns}
          ` : `
              ae.event_id, ae.instrument_id, i.display_symbol AS symbol, i.quote_asset,
              ae.market_type, ae.timeframe, ae.reference_side,
              ae.reference_candle_open_time, ae.reference_level,
              ae.reference_high, ae.reference_low, ae.forming_candle_open_time,
              ae.trigger_price, ae.current_price, ae.distance_pct, ae.distance_abs,
              ae.event_type, ae.lifecycle_state, ae.final_outcome, ae.recross_count,
              ae.detected_at, ae.last_updated_at, ae.resolved_at,
              ae.turnover_24h_usd, ae.open_interest_usd, ae.open_interest_contracts,
              ae.bid_depth_10_usd, ae.ask_depth_10_usd, ae.is_liquidity_qualified,
              ae.scanner_relevance_score, ae.source, ae.timeframe_health,
              ae.data_quality,
              ${latestOutcomeColumns}
          `;
      const [eventsResult, providersResult, dataQualityResult] = await Promise.all([
        pool.query(`
          SELECT
              ${eventColumns}
            FROM active_events ae
            JOIN instruments i ON i.instrument_id = ae.instrument_id
            ${currentReferenceJoin}
            ${historyJoin}
          ${marketType ? 'WHERE ae.market_type = $1' : ''}
          ORDER BY detected_at DESC
        `, marketType ? [marketType] : []),
        includeAuxiliaryState ? pool.query(`
          SELECT DISTINCT ON (provider, component)
            health_id,
            provider,
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
          FROM provider_health
          ORDER BY provider, component, recorded_at DESC
        `) : Promise.resolve({ rows: [] }),
        includeAuxiliaryState ? pool.query(`
          SELECT DISTINCT ON (instrument_id, timeframe)
            quality_id,
            instrument_id,
            timeframe,
            quality_state,
            previous_quality_state,
            source,
            reason,
            reconciliation_status,
            transitioned_at,
            resolved_at
          FROM data_quality_history
          ORDER BY instrument_id NULLS FIRST, timeframe NULLS FIRST, transitioned_at DESC
        `) : Promise.resolve({ rows: [] }),
      ]);

      const clusters = computeLiveClusters();
      // FX recovery maintains and validates its own reference candles. The
      // shared in-memory cache is populated by the main scanner startup path
      // and can lag behind FX reference recovery, which would hide valid
      // persisted Forex events from the FX scanner endpoint.
      const currentReferenceEvents = marketType === 'FOREX'
        ? eventsResult.rows
        : eventsResult.rows.filter((event: any) => eventMatchesCurrentReferenceCandle(event));

      res.json({
        events: currentReferenceEvents.map((event: any) => {
          const oiSnapshot = latestLiquiditySnapshotsByInstrument.get(event.instrument_id);
          return {
            ...event,
            current_price: currentPriceOverrides?.get(event.instrument_id) ?? event.current_price,
            ...(oiSnapshot ? {
              turnover_24h_usd: oiSnapshot.turnover24hUsd,
              turnover_delta_pct: oiSnapshot.turnoverDeltaPct,
              turnover_direction: oiSnapshot.turnoverDirection,
              open_interest_usd: oiSnapshot.openInterestUsd,
              open_interest_contracts: oiSnapshot.openInterestContracts,
              open_interest_delta_pct: oiSnapshot.openInterestDeltaPct,
              open_interest_direction: oiSnapshot.openInterestDirection,
            } : {}),
            age: event.detected_at,
            candle_confirmation_pending: isCandleConfirmationPending(
              event.instrument_id,
              event.timeframe,
              event.forming_candle_open_time
            ),
          };
        }),
        clusters,
        providers: providersResult.rows,
        dataQuality: dataQualityResult.rows,
        scanner: {
          utcTime: new Date().toISOString(),
          status: 'ok',
        },
        config: {},
        ...(extraPayload ?? {}),
      });
    } catch (error) {
      console.error('[Scanner] Failed to load authoritative scanner state:', error instanceof Error ? error.message : String(error));
      res.status(503).json({
        events: [],
        clusters: [],
        providers: [],
        dataQuality: [],
        scanner: {
          utcTime: new Date().toISOString(),
          status: 'down',
        },
        config: {},
        ...(extraPayload ?? {}),
      });
    }
  }



  // Initial scanner state endpoint (PRD Sections 17.6, 19.3, 39)
  app.get('/api/v1/scanner/state', async (_req, res) => {
    const startedAt = Date.now();
    console.info('[Scanner] state_request_start', { at: new Date(startedAt).toISOString() });
    await sendAuthoritativeScannerState(res, undefined, undefined, 'CRYPTO', false);
    console.info('[Scanner] state_request_end', { ms: Date.now() - startedAt, status: res.statusCode });
  });

  app.get('/api/v1/fx/scanner/state', async (_req, res) => {
    const livePrices = new Map(
      getFxInstrumentCatalog().flatMap((instrument) => {
        const quote = getLatestFxQuote(instrument.instrumentId);
        return quote ? [[instrument.instrumentId, quote.midPrice] as const] : [];
      }),
    );
    await sendAuthoritativeScannerState(res, { feedHealth: getTiingoFxFeedSnapshot() }, livePrices, 'FOREX');
  });

  app.get('/api/v1/fx/feed-health', (_req, res) => {
    res.json(getTiingoFxFeedSnapshot());
  });

  app.post('/api/v1/scanner/refresh', async (_req, res) => {
    try {
      const response = await fetch(MEXC_CONTRACT_TICKER_URL, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(15000),
      });
      if (!response.ok) throw new Error(`MEXC contract/ticker returned HTTP ${response.status}`);

      const payload = await response.json() as {
        success?: boolean;
        code?: number;
        message?: string;
        data?: MexcTickerItem[] | MexcTickerItem;
      };
      if (payload.success === false || (payload.code !== undefined && payload.code !== 0)) {
        throw new Error(payload.message || `MEXC contract/ticker code ${payload.code}`);
      }
      const tickers = Array.isArray(payload.data) ? payload.data : payload.data ? [payload.data] : [];
      if (tickers.length === 0) throw new Error('MEXC contract/ticker returned no ticker rows');

      const currentPriceOverrides = new Map<string, number>();
      for (const ticker of tickers) {
        const symbol = typeof ticker.symbol === 'string' ? ticker.symbol.trim() : '';
        const meta = activeInstrumentsByMexcSymbol.get(symbol);
        const lastPrice = Number(ticker.lastPrice);
        if (meta && Number.isFinite(lastPrice)) currentPriceOverrides.set(meta.instrumentId, lastPrice);
      }

      await sendAuthoritativeScannerState(res, {
        statusRefresh: { updatedAt: new Date().toISOString(), updatedSymbols: currentPriceOverrides.size },
      }, currentPriceOverrides);
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.warn(`[Scanner] Manual status refresh failed: ${message}`);
      res.status(502).json({ error: `Status refresh failed: ${message}` });
    }
  });

  app.get('/api/v1/scanner/thresholds', async (_req, res) => {
    if (!scannerThresholdSettingsReady) {
      return res.status(503).json({ error: 'Threshold settings storage is unavailable.' });
    }
    try {
      const result = await pool.query<{
        liquidity_threshold: string | null;
        oi_threshold: string | null;
        turnover_threshold: string | null;
      }>(`
        SELECT liquidity_threshold::text, oi_threshold::text, turnover_threshold::text
        FROM scanner_settings
        WHERE setting_id = 1
      `);
      const row = result.rows[0];
      if (!row) return res.status(503).json({ error: 'Threshold settings row is unavailable.' });
      return res.json({
        liquidityThreshold: row.liquidity_threshold === null ? null : Number(row.liquidity_threshold),
        oiThreshold: row.oi_threshold === null ? null : Number(row.oi_threshold),
        turnoverThreshold: row.turnover_threshold === null ? null : Number(row.turnover_threshold),
      });
    } catch (error) {
      console.error('[Settings] Threshold settings read failed:', error);
      return res.status(503).json({ error: 'Threshold settings could not be read.' });
    }
  });

  app.put('/api/v1/scanner/thresholds', async (req, res) => {
    if (!scannerThresholdSettingsReady) {
      return res.status(503).json({ error: 'Threshold settings storage is unavailable.' });
    }
    const body = req.body as Record<string, unknown> | null;
    const fieldNames = ['liquidityThreshold', 'oiThreshold', 'turnoverThreshold'] as const;
    if (
      !body || typeof body !== 'object' || Array.isArray(body) ||
      Object.keys(body).length !== fieldNames.length ||
      !fieldNames.every((field) => Object.prototype.hasOwnProperty.call(body, field))
    ) {
      return res.status(400).json({ error: 'Provide exactly liquidityThreshold, oiThreshold, and turnoverThreshold.' });
    }

    const values = fieldNames.map((field) => parseThresholdSetting(body[field]));
    if (values.some((entry) => !entry.valid)) {
      return res.status(400).json({ error: 'Each threshold must be blank, null, or a positive finite number.' });
    }

    try {
      const result = await pool.query<{
        liquidity_threshold: string | null;
        oi_threshold: string | null;
        turnover_threshold: string | null;
      }>(`
        INSERT INTO scanner_settings (
          setting_id, liquidity_threshold, oi_threshold, turnover_threshold
        ) VALUES (1, $1, $2, $3)
        ON CONFLICT (setting_id) DO UPDATE SET
          liquidity_threshold = EXCLUDED.liquidity_threshold,
          oi_threshold = EXCLUDED.oi_threshold,
          turnover_threshold = EXCLUDED.turnover_threshold,
          updated_at = NOW()
        RETURNING liquidity_threshold::text, oi_threshold::text, turnover_threshold::text
      `, values.map((entry) => entry.value));
      const row = result.rows[0];
      return res.json({
        liquidityThreshold: row.liquidity_threshold === null ? null : Number(row.liquidity_threshold),
        oiThreshold: row.oi_threshold === null ? null : Number(row.oi_threshold),
        turnoverThreshold: row.turnover_threshold === null ? null : Number(row.turnover_threshold),
      });
    } catch (error) {
      console.error('[Settings] Threshold settings write failed:', error);
      return res.status(503).json({ error: 'Threshold settings could not be saved.' });
    }
  });


  // Reconciliation / manual refresh endpoint (PRD Sections 17.6, 22.3, 39)
  app.post('/api/v1/scanner/reconcile', async (req, res) => {
    if (req.query.simulateRecoveryTimeframe || req.body?.simulateRecoveryTimeframe) {
      const tf = String(req.query.simulateRecoveryTimeframe || req.body?.simulateRecoveryTimeframe).toUpperCase() as BackfillTimeframe;
      const comp = mapTimeframeToKlineComponent(tf);
      const cached = cachedMexcHealthByComponent.get(comp);
      if (cached) {
        cached.health_state = 'UNAVAILABLE';
      }
      await updateMexcComponentHealth(comp, 'HEALTHY', {
        errorReason: null,
        providerSessionId: mexcKlineCurrentSessionId,
        diagnosticTrigger: 'manual_reconcile_api',
      });
      res.json({ ok: true, simulatedRecovery: { component: comp, timeframe: tf } });
      return;
    }

    const nowMs = Date.now();
    let reconcileStatus: {
      started: boolean;
      inFlight: boolean;
      cooldown: boolean;
      cooldownRemainingSec?: number;
      message: string;
    };

    if (!collectorActive) {
      reconcileStatus = {
        started: false,
        inFlight: false,
        cooldown: false,
        message: 'Collector is not active',
      };
    } else if (isGapReconcileInProgress) {
      reconcileStatus = {
        started: false,
        inFlight: true,
        cooldown: false,
        message: 'Gap reconciliation is already in progress',
      };
    } else if (nowMs - lastGapReconcileCompletedAtMs < GAP_RECONCILE_RUN_COOLDOWN_MS) {
      const remainingSec = Math.ceil(
        (GAP_RECONCILE_RUN_COOLDOWN_MS - (nowMs - lastGapReconcileCompletedAtMs)) / 1000
      );
      reconcileStatus = {
        started: false,
        inFlight: false,
        cooldown: true,
        cooldownRemainingSec: remainingSec,
        message: `Gap reconciliation is on cooldown (${remainingSec}s remaining)`,
      };
    } else {
      reconcileStatus = {
        started: true,
        inFlight: false,
        cooldown: false,
        message: 'Gap reconciliation started in background',
      };
      void runGapReconciliation().catch((err) => {
        console.log(
          `[GapReconcile] Background reconcile run failed: ${err instanceof Error ? err.message : String(err)
          }`
        );
      });
    }

    await sendAuthoritativeScannerState(res, { reconcile: reconcileStatus });
  });

  // Step 5.9.2c Test-only route to simulate MEXC K-line WebSocket down (remove in 5.11)
  app.post('/api/v1/_test/kline-ws-down', (req, res) => {
    const { on } = req.body || {};
    if (typeof on !== 'boolean') {
      return res.status(400).json({ error: 'Body must contain "on": boolean' });
    }
    simulatedKlineWsDown = on;
    if (simulatedKlineWsDown) {
      if (mexcKlineReconnectTimeout) {
        clearTimeout(mexcKlineReconnectTimeout);
        mexcKlineReconnectTimeout = null;
      }
      if (mexcKlineWs) {
        try {
          mexcKlineWs.close(1000, 'simulated-kline-ws-down');
        } catch {
          try {
            mexcKlineWs.terminate();
          } catch { }
        }
      }
    } else {
      mexcKlineReconnectAttempts = 0;
      connectMexcKlineWs();
    }
    return res.json({
      simulatedKlineWsDown,
      testOnly: true,
    });
  });

  // Event history endpoint (PRD Sections 17.6, 18.7, 18.12, 39)
  app.get('/api/v1/events/history', async (req, res) => {
    const ALLOWED_TIMEFRAMES = ['1Y', '6M', '3M', 'M', 'W', 'D', '4H'] as const;
    const ALLOWED_MARKET_TYPES = ['FOREX', 'CRYPTO'] as const;
    const ALLOWED_EVENT_TYPES = ['HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP'] as const;
    const ALLOWED_REFERENCE_SIDES = ['HIGH', 'LOW'] as const;
    const DEFAULT_LIMIT = 50;
    const MAX_LIMIT = 200;

    let limit = DEFAULT_LIMIT;
    if (req.query.limit !== undefined) {
      const parsedLimit = Number(req.query.limit);
      if (!Number.isInteger(parsedLimit) || parsedLimit < 1 || parsedLimit > MAX_LIMIT) {
        res.status(400).json({
          error: `Invalid limit. Must be an integer between 1 and ${MAX_LIMIT}.`,
        });
        return;
      }
      limit = parsedLimit;
    }

    let offset = 0;
    if (req.query.offset !== undefined) {
      const parsedOffset = Number(req.query.offset);
      if (!Number.isInteger(parsedOffset) || parsedOffset < 0) {
        res.status(400).json({
          error: 'Invalid offset. Must be a non-negative integer.',
        });
        return;
      }
      offset = parsedOffset;
    }

    const whereClauses: string[] = [];
    const values: unknown[] = [];

    if (req.query.instrument_id !== undefined) {
      if (
        typeof req.query.instrument_id !== 'string' ||
        req.query.instrument_id.trim().length === 0 ||
        req.query.instrument_id.length > 64
      ) {
        res.status(400).json({
          error: 'Invalid instrument_id. Must be a non-empty string up to 64 characters.',
        });
        return;
      }
      values.push(req.query.instrument_id.trim());
      whereClauses.push(`instrument_id = $${values.length}`);
    }

    if (req.query.timeframe !== undefined) {
      if (
        typeof req.query.timeframe !== 'string' ||
        !ALLOWED_TIMEFRAMES.includes(req.query.timeframe as (typeof ALLOWED_TIMEFRAMES)[number])
      ) {
        res.status(400).json({
          error: `Invalid timeframe. Must be one of: ${ALLOWED_TIMEFRAMES.join(', ')}.`,
        });
        return;
      }
      values.push(req.query.timeframe);
      whereClauses.push(`timeframe = $${values.length}`);
    }

    if (req.query.market_type !== undefined) {
      if (
        typeof req.query.market_type !== 'string' ||
        !ALLOWED_MARKET_TYPES.includes(req.query.market_type as (typeof ALLOWED_MARKET_TYPES)[number])
      ) {
        res.status(400).json({
          error: `Invalid market_type. Must be one of: ${ALLOWED_MARKET_TYPES.join(', ')}.`,
        });
        return;
      }
      values.push(req.query.market_type);
      whereClauses.push(`market_type = $${values.length}`);
    }

    if (req.query.event_type !== undefined) {
      if (
        typeof req.query.event_type !== 'string' ||
        !ALLOWED_EVENT_TYPES.includes(req.query.event_type as (typeof ALLOWED_EVENT_TYPES)[number])
      ) {
        res.status(400).json({
          error: `Invalid event_type. Must be one of: ${ALLOWED_EVENT_TYPES.join(', ')}.`,
        });
        return;
      }
      values.push(req.query.event_type);
      whereClauses.push(`event_type = $${values.length}`);
    }

    if (req.query.reference_side !== undefined) {
      if (
        typeof req.query.reference_side !== 'string' ||
        !ALLOWED_REFERENCE_SIDES.includes(
          req.query.reference_side as (typeof ALLOWED_REFERENCE_SIDES)[number]
        )
      ) {
        res.status(400).json({
          error: `Invalid reference_side. Must be one of: ${ALLOWED_REFERENCE_SIDES.join(', ')}.`,
        });
        return;
      }
      values.push(req.query.reference_side);
      whereClauses.push(`reference_side = $${values.length}`);
    }

    const whereSql = whereClauses.length > 0 ? `WHERE ${whereClauses.join(' AND ')}` : '';

    try {
      const countResult = await pool.query<{ total: string }>(
        `SELECT COUNT(*)::text AS total FROM event_history ${whereSql}`,
        values
      );
      const total = Number(countResult.rows[0]?.total ?? 0);

      const itemsValues = [...values, limit, offset];
      const itemsResult = await pool.query(
        `
          SELECT
            history_id,
            event_id,
            instrument_id,
            market_type,
            timeframe,
            reference_side,
            reference_candle_open_time,
            reference_level,
            reference_high,
            reference_low,
            event_candle_open_time,
            event_candle_close_time,
            trigger_price,
            close_price,
            max_excursion_price,
            final_distance_pct,
            final_distance_abs,
            event_type,
            lifecycle_state,
            final_outcome,
            recross_count,
            detected_at,
            resolved_at,
            recorded_at,
            turnover_24h_usd_at_event,
            open_interest_usd_at_event,
            open_interest_contracts_at_event,
            bid_depth_10_usd_at_event,
            ask_depth_10_usd_at_event,
            qualified_at_detection,
            source,
            data_quality_at_event
          FROM event_history
          ${whereSql}
          ORDER BY detected_at DESC, history_id DESC
          LIMIT $${values.length + 1} OFFSET $${values.length + 2}
        `,
        itemsValues
      );

      res.json({
        items: itemsResult.rows,
        total,
        limit,
        offset,
      });
    } catch {
      res.status(503).json({
        items: [],
        total: 0,
        limit,
        offset,
      });
    }
  });

  // Historical/live candles endpoint (PRD Sections 11.1, 11.2, 17.6, 26.5, 36, 39)
  app.get('/api/v1/candles', async (req, res) => {
    const ALLOWED_TIMEFRAMES = ['1Y', '6M', '3M', 'M', 'W', 'D', '4H', '1H', '15m', '5m', '1m'] as const;
    const CHART_ONLY_INTERVALS: Record<string, { interval: 'Min60' | 'Min15' | 'Min5' | 'Min1'; seconds: number; fxResample: string }> = {
      '1H': { interval: 'Min60', seconds: 60 * 60, fxResample: '1hour' },
      '15m': { interval: 'Min15', seconds: 15 * 60, fxResample: '15min' },
      '5m': { interval: 'Min5', seconds: 5 * 60, fxResample: '5min' },
      '1m': { interval: 'Min1', seconds: 60, fxResample: '1min' },
    };
    const DEFAULT_LIMIT = 500;
    const MAX_LIMIT = 1000;

    if (
      typeof req.query.instrument_id !== 'string' ||
      req.query.instrument_id.trim().length === 0 ||
      req.query.instrument_id.length > 64
    ) {
      res.status(400).json({
        error: 'Missing or invalid instrument_id. Must be a non-empty string up to 64 characters.',
      });
      return;
    }
    const instrumentId = req.query.instrument_id.trim();

    if (
      typeof req.query.timeframe !== 'string' ||
      !ALLOWED_TIMEFRAMES.includes(req.query.timeframe as (typeof ALLOWED_TIMEFRAMES)[number])
    ) {
      res.status(400).json({
        error: `Missing or invalid timeframe. Must be one of: ${ALLOWED_TIMEFRAMES.join(', ')}.`,
      });
      return;
    }
    const timeframe = req.query.timeframe;

    let limit = DEFAULT_LIMIT;
    if (req.query.limit !== undefined) {
      const parsedLimit = Number(req.query.limit);
      if (!Number.isInteger(parsedLimit) || parsedLimit < 1 || parsedLimit > MAX_LIMIT) {
        res.status(400).json({
          error: `Invalid limit. Must be an integer between 1 and ${MAX_LIMIT}.`,
        });
        return;
      }
      limit = parsedLimit;
    }

    try {
      const chartOnlyInterval = CHART_ONLY_INTERVALS[timeframe];
      if (chartOnlyInterval) {
        const instrumentResult = await pool.query<{ mexc_symbol: string | null; market_type: string; tiingo_symbol: string | null }>(
          `SELECT mexc_symbol, market_type, tiingo_symbol FROM instruments WHERE instrument_id = $1 LIMIT 1`,
          [instrumentId]
        );
        const instrument = instrumentResult.rows[0];
        if (instrument?.market_type === 'FOREX') {
          const fxInstrument = getFxInstrumentCatalog().find((item) => item.instrumentId === instrumentId);
          if (!fxInstrument || !instrument.tiingo_symbol) {
            res.status(404).json({ instrument_id: instrumentId, timeframe, candles: [] });
            return;
          }

          const now = Date.now();
          const cacheKey = `${instrumentId}|${timeframe}|${req.query.anchor_time ?? 'live'}`;
          const cached = fxChartCandleCache.get(cacheKey);
          if (cached && cached.expiresAt > now) {
            res.json({ instrument_id: instrumentId, timeframe, candles: cached.candles });
            return;
          }

          const rawAnchorTime = typeof req.query.anchor_time === 'string' ? Date.parse(req.query.anchor_time) : NaN;
          const anchorMs = Number.isFinite(rawAnchorTime) ? rawAnchorTime : null;
          const barsBeforeAnchor = Math.floor(limit / 5);
          const startMs = anchorMs !== null
            ? Math.max(0, anchorMs - chartOnlyInterval.seconds * barsBeforeAnchor * 1000)
            : now - chartOnlyInterval.seconds * limit * 1000;
          const endMs = anchorMs !== null
            ? Math.min(now, anchorMs + chartOnlyInterval.seconds * (limit - barsBeforeAnchor) * 1000)
            : now;
          const history = await fetchTiingoFxHistory(
            fxInstrument,
            new Date(startMs),
            new Date(endMs),
            { pool, resampleFreq: chartOnlyInterval.fxResample },
          );
          const candles = history
            .filter((bar) => bar.timeMs >= startMs && bar.timeMs <= endMs)
            .slice(-limit)
            .map((bar) => ({
              candle_open_time: new Date(bar.timeMs).toISOString(),
              open_price: bar.open,
              high_price: bar.high,
              low_price: bar.low,
              close_price: bar.close,
              is_completed: true,
            }));
          fxChartCandleCache.set(cacheKey, { expiresAt: now + 10_000, candles });
          res.json({ instrument_id: instrumentId, timeframe, candles });
          return;
        }

        if (!instrument || instrument.market_type !== 'CRYPTO' || !instrument.mexc_symbol) {
          res.status(404).json({ instrument_id: instrumentId, timeframe, candles: [] });
          return;
        }

        const nowTSec = Math.floor(Date.now() / 1000);
        const rawAnchorTime = typeof req.query.anchor_time === 'string' ? Date.parse(req.query.anchor_time) : NaN;
        const anchorTSec = Number.isFinite(rawAnchorTime) ? Math.floor(rawAnchorTime / 1000) : null;
        const barsBeforeAnchor = Math.floor(limit / 5);
        const startTSec = anchorTSec !== null
          ? Math.max(0, anchorTSec - chartOnlyInterval.seconds * barsBeforeAnchor)
          : nowTSec - chartOnlyInterval.seconds * limit;
        const endTSec = anchorTSec !== null
          ? Math.max(startTSec, Math.min(nowTSec, anchorTSec + chartOnlyInterval.seconds * (limit - barsBeforeAnchor)))
          : nowTSec;
        const rows = await fetchMexcRestKlineRows(
          instrument.mexc_symbol,
          chartOnlyInterval.interval,
          startTSec,
          endTSec
        );
        res.json({
          instrument_id: instrumentId,
          timeframe,
          candles: rows.map((candle) => ({
            candle_open_time: new Date(candle.tSec * 1000).toISOString(),
            open_price: candle.o,
            high_price: candle.h,
            low_price: candle.l,
            close_price: candle.c,
            volume_contracts: candle.q,
            turnover_usd: candle.a,
            is_completed: candle.tSec + chartOnlyInterval.seconds <= endTSec,
          })),
        });
        return;
      }

      const result = await pool.query(
        `
          SELECT
            candle_id,
            instrument_id,
            timeframe,
            candle_open_time,
            candle_close_time,
            open_price,
            high_price,
            low_price,
            close_price,
            volume_contracts,
            turnover_usd,
            is_completed,
            is_reference_candle,
            source,
            is_reconciled_correction,
            created_at,
            updated_at
          FROM (
            SELECT
              candle_id,
              instrument_id,
              timeframe,
              candle_open_time,
              candle_close_time,
              open_price,
              high_price,
              low_price,
              close_price,
              volume_contracts,
              turnover_usd,
              is_completed,
              is_reference_candle,
              source,
              is_reconciled_correction,
              created_at,
              updated_at
            FROM candles
            WHERE instrument_id = $1 AND timeframe = $2
            ORDER BY candle_open_time DESC
            LIMIT $3
          ) AS recent_candles
          ORDER BY candle_open_time ASC
        `,
        [instrumentId, timeframe, limit]
      );

      res.json({
        instrument_id: instrumentId,
        timeframe,
        candles: result.rows,
      });
    } catch {
      res.status(503).json({
        instrument_id: instrumentId,
        timeframe,
        candles: [],
      });
    }
  });

  // ============================================================================
  // TEMPORARY TEST ROUTE (Remove after Step 5.2 verification)
  // ============================================================================
  app.get('/api/v1/_test/instruments', async (_req, res) => {
    try {
      const [totalResult, byMarketResult, byStatusResult, byQuoteAssetResult, byContractTypeResult, byIsPerpetualResult, sampleResult] = await Promise.all([
        pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM instruments'),
        pool.query<{ market_type: string; count: string }>('SELECT market_type, COUNT(*)::text AS count FROM instruments GROUP BY market_type ORDER BY market_type'),
        pool.query<{ status: string; count: string }>('SELECT status, COUNT(*)::text AS count FROM instruments GROUP BY status ORDER BY status'),
        pool.query<{ quote_asset: string; count: string }>('SELECT quote_asset, COUNT(*)::text AS count FROM instruments GROUP BY quote_asset ORDER BY quote_asset'),
        pool.query<{ contract_type: string; count: string }>('SELECT contract_type, COUNT(*)::text AS count FROM instruments GROUP BY contract_type ORDER BY contract_type'),
        pool.query<{ is_perpetual: boolean; count: string }>('SELECT is_perpetual, COUNT(*)::text AS count FROM instruments GROUP BY is_perpetual ORDER BY is_perpetual'),
        pool.query(`SELECT instrument_id, market_type, display_symbol, mexc_symbol, tiingo_symbol, twelvedata_symbol, base_asset, quote_asset, settlement_asset, contract_size, contract_type, is_perpetual, status, is_public_api_available, normalization_metadata, discovered_at, updated_at FROM instruments ORDER BY instrument_id ASC LIMIT 3`),
      ]);
      const countByMarketType: Record<string, number> = {};
      for (const row of byMarketResult.rows) countByMarketType[row.market_type] = Number(row.count);
      const status: Record<string, number> = {};
      for (const row of byStatusResult.rows) status[row.status] = Number(row.count);
      const quote_asset: Record<string, number> = {};
      for (const row of byQuoteAssetResult.rows) quote_asset[row.quote_asset] = Number(row.count);
      const contract_type: Record<string, number> = {};
      for (const row of byContractTypeResult.rows) contract_type[row.contract_type] = Number(row.count);
      const is_perpetual: Record<string, number> = {};
      for (const row of byIsPerpetualResult.rows) is_perpetual[String(row.is_perpetual)] = Number(row.count);
      res.json({ total: Number(totalResult.rows[0]?.count ?? 0), countByMarketType, status, quote_asset, contract_type, is_perpetual, samples: sampleResult.rows });
    } catch {
      res.status(503).json({ total: 0, countByMarketType: {}, status: {}, quote_asset: {}, contract_type: {}, is_perpetual: {}, samples: [] });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/liquidity (Remove after verification)
  // ============================================================================
  app.get('/api/v1/_test/liquidity', async (_req, res) => {
    try {
      const [
        totalSnapshotsResult,
        batchStatsResult,
        duplicateRowsResult,
        latestTimeResult,
        priceWsHealthResult,
        recentRunsResult,
      ] = await Promise.all([
        pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM liquidity_snapshots'),
        pool.query<{
          distinct_runs: string;
          oldest_time: string | null;
        }>(
          `
            SELECT
              COUNT(DISTINCT snapshot_time)::text AS distinct_runs,
              MIN(snapshot_time)::text AS oldest_time
            FROM liquidity_snapshots
          `
        ),
        pool.query<{ duplicate_count: string }>(
          `
            SELECT COALESCE(SUM(dup_cnt - 1), 0)::text AS duplicate_count
            FROM (
              SELECT COUNT(*) AS dup_cnt
              FROM liquidity_snapshots
              GROUP BY instrument_id, snapshot_time
              HAVING COUNT(*) > 1
            ) d
          `
        ),
        pool.query<{ latest_time: string | null }>(
          'SELECT MAX(snapshot_time)::text AS latest_time FROM liquidity_snapshots'
        ),
        pool.query(
          `
            SELECT
              health_id,
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason,
              recorded_at
            FROM provider_health
            WHERE provider = 'MEXC' AND component = 'PRICE_WS'
            ORDER BY recorded_at DESC
            LIMIT 1
          `
        ),
        pool.query<{
          snapshot_time: string;
          epoch_ms: string;
          row_count: string;
        }>(
          `
            SELECT
              snapshot_time::text AS snapshot_time,
              (EXTRACT(EPOCH FROM snapshot_time) * 1000)::bigint::text AS epoch_ms,
              COUNT(*)::text AS row_count
            FROM liquidity_snapshots
            GROUP BY snapshot_time
            ORDER BY snapshot_time DESC
            LIMIT 30
          `
        ),
      ]);

      // Build chronological list of last 30 runs (oldest -> newest) with gapSeconds from previous run
      const chronologicalRuns = [...recentRunsResult.rows].reverse();
      const snapshotRunsLast30: Array<{
        snapshot_time: string;
        rowCount: number;
        gapSecondsFromPrevious: number | null;
      }> = [];
      const gapsOver330Seconds: Array<{
        previous_snapshot_time: string;
        snapshot_time: string;
        gapSeconds: number;
      }> = [];

      for (let i = 0; i < chronologicalRuns.length; i += 1) {
        const current = chronologicalRuns[i];
        const prev = i > 0 ? chronologicalRuns[i - 1] : null;
        let gapSeconds: number | null = null;
        if (prev) {
          gapSeconds =
            Math.round(((Number(current.epoch_ms) - Number(prev.epoch_ms)) / 1000) * 1000) / 1000;
          if (gapSeconds > 330) {
            gapsOver330Seconds.push({
              previous_snapshot_time: prev.snapshot_time,
              snapshot_time: current.snapshot_time,
              gapSeconds,
            });
          }
        }
        snapshotRunsLast30.push({
          snapshot_time: current.snapshot_time,
          rowCount: Number(current.row_count),
          gapSecondsFromPrevious: gapSeconds,
        });
      }

      const latestSnapshotTime = latestTimeResult.rows[0]?.latest_time ?? null;

      let latestSnapshotBatchRowCount = 0;
      let qualifiedCount = 0;
      let notQualifiedCount = 0;
      let samples: unknown[] = [];

      if (latestSnapshotTime) {
        const [qualCountsResult, btcSampleResult, topSamplesResult] = await Promise.all([
          pool.query<{ total_rows: string; qualified: string; not_qualified: string }>(
            `
            SELECT
                COUNT(*)::text AS total_rows,
                COUNT(*) FILTER (
                WHERE ${scannerThresholdQualificationSql('ls')}
                )::text AS qualified,
                COUNT(*) FILTER (
                WHERE NOT (${scannerThresholdQualificationSql('ls')})
                )::text AS not_qualified
            FROM liquidity_snapshots ls
              WHERE snapshot_time = $1::timestamptz
            `,
            [latestSnapshotTime]
          ),
          pool.query(
            `
              SELECT
                snapshot_id,
                instrument_id,
                snapshot_time,
                volume_24h_contracts,
                turnover_24h_usd,
                raw_hold_vol,
                open_interest_usd,
                bid_depth_10_usd,
                ask_depth_10_usd,
                spread_bps,
                is_depth_subscribed,
                is_orderbook_fresh,
                passes_default_safety,
                passes_default_turnover,
                passes_default_oi,
                source
              FROM liquidity_snapshots
              WHERE snapshot_time = $1::timestamptz
                AND instrument_id = 'CRYPTO:BTC_USDT_PERP'
              LIMIT 1
            `,
            [latestSnapshotTime]
          ),
          pool.query(
            `
              SELECT
                snapshot_id,
                instrument_id,
                snapshot_time,
                volume_24h_contracts,
                turnover_24h_usd,
                raw_hold_vol,
                open_interest_usd,
                bid_depth_10_usd,
                ask_depth_10_usd,
                spread_bps,
                is_depth_subscribed,
                is_orderbook_fresh,
                passes_default_safety,
                passes_default_turnover,
                passes_default_oi,
                source
              FROM liquidity_snapshots
              WHERE snapshot_time = $1::timestamptz
                AND instrument_id <> 'CRYPTO:BTC_USDT_PERP'
              ORDER BY turnover_24h_usd DESC
              LIMIT 3
            `,
            [latestSnapshotTime]
          ),
        ]);

        latestSnapshotBatchRowCount = Number(qualCountsResult.rows[0]?.total_rows ?? 0);
        qualifiedCount = Number(qualCountsResult.rows[0]?.qualified ?? 0);
        notQualifiedCount = Number(qualCountsResult.rows[0]?.not_qualified ?? 0);

        const combinedSamples = [
          ...btcSampleResult.rows,
          ...topSamplesResult.rows,
        ];
        samples = combinedSamples.slice(0, 3);
      }

      const btcMeta = activeInstrumentsByMexcSymbol.get('BTC_USDT');
      const btcTicker = btcMeta ? inMemoryTickers.get(btcMeta.instrumentId) : undefined;
      const btcSnapshotRow = (samples as Array<Record<string, unknown>>).find(
        (row) => row.instrument_id === 'CRYPTO:BTC_USDT_PERP'
      );
      const btcLiveOiUsd =
        btcMeta && btcTicker
          ? computeMonetaryOpenInterestUsd(
            btcTicker.holdVol,
            btcMeta.contractSize,
            btcTicker.lastPrice
          )
          : null;

      res.json({
        livePriceInstrumentsCount: inMemoryTickers.size,
        liquiditySnapshotsCount: Number(totalSnapshotsResult.rows[0]?.count ?? 0),
        duplicateCount: Number(duplicateRowsResult.rows[0]?.duplicate_count ?? 0),
        distinctSnapshotRunCount: Number(batchStatsResult.rows[0]?.distinct_runs ?? 0),
        oldestSnapshotTime: batchStatsResult.rows[0]?.oldest_time ?? null,
        latestSnapshotTime,
        latestSnapshotBatchRowCount,
        qualifiedCount,
        notQualifiedCount,
        snapshotRunsLast30,
        gapsOver330Seconds,
        priceWsState: priceWsHealthResult.rows[0] ?? null,
        btcSample: {
          instrument_id: 'CRYPTO:BTC_USDT_PERP',
          mexc_symbol: 'BTC_USDT',
          price: btcTicker?.lastPrice ?? null,
          turnover_24h_usd:
            btcSnapshotRow?.turnover_24h_usd ?? btcTicker?.amount24 ?? null,
          open_interest_usd:
            btcSnapshotRow?.open_interest_usd ?? btcLiveOiUsd ?? null,
        },
        samples,
      });
    } catch {
      res.status(503).json({
        livePriceInstrumentsCount: inMemoryTickers.size,
        liquiditySnapshotsCount: 0,
        duplicateCount: 0,
        distinctSnapshotRunCount: 0,
        oldestSnapshotTime: null,
        latestSnapshotTime: null,
        latestSnapshotBatchRowCount: 0,
        qualifiedCount: 0,
        notQualifiedCount: 0,
        snapshotRunsLast30: [],
        gapsOver330Seconds: [],
        priceWsState: null,
        btcSample: null,
        samples: [],
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/liquidity
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/btc-history (Remove after verification)
  // ============================================================================
  app.get('/api/v1/_test/btc-history', async (_req, res) => {
    const TARGET_SYMBOLS = [
      { mexcSymbol: 'BTC_USDT', instrumentId: 'CRYPTO:BTC_USDT_PERP' },
      { mexcSymbol: 'ZEC_USDT', instrumentId: 'CRYPTO:ZEC_USDT_PERP' },
      { mexcSymbol: 'ETH_USDT', instrumentId: 'CRYPTO:ETH_USDT_PERP' },
    ] as const;

    try {
      const historyResult = await pool.query<{
        instrument_id: string;
        snapshot_time: string;
        volume_24h_contracts: string;
        turnover_24h_usd: string;
      }>(
        `
          SELECT
            instrument_id,
            snapshot_time::text AS snapshot_time,
            volume_24h_contracts::text AS volume_24h_contracts,
            turnover_24h_usd::text AS turnover_24h_usd
          FROM liquidity_snapshots
          WHERE instrument_id = ANY($1::text[])
          ORDER BY instrument_id ASC, snapshot_time ASC
        `,
        [TARGET_SYMBOLS.map((s) => s.instrumentId)]
      );

      const historyBySymbol: Record<
        string,
        Array<{
          snapshot_time: string;
          volume_24h_contracts: string;
          turnover_24h_usd: string;
        }>
      > = {
        BTC_USDT: [],
        ZEC_USDT: [],
        ETH_USDT: [],
      };

      const symbolByInstrumentId = new Map<string, string>(
        TARGET_SYMBOLS.map((s) => [s.instrumentId, s.mexcSymbol])
      );

      for (const row of historyResult.rows) {
        const sym = symbolByInstrumentId.get(row.instrument_id);
        if (sym && historyBySymbol[sym]) {
          historyBySymbol[sym].push({
            snapshot_time: row.snapshot_time,
            volume_24h_contracts: row.volume_24h_contracts,
            turnover_24h_usd: row.turnover_24h_usd,
          });
        }
      }

      const liveComparison: Record<string, unknown> = {};
      await Promise.all(
        TARGET_SYMBOLS.map(async ({ mexcSymbol, instrumentId }) => {
          let mexcLiveRest: {
            lastPrice: number | null;
            volume24: number | null;
            amount24: number | null;
          } | null = null;

          try {
            const response = await fetch(
              `https://contract.mexc.com/api/v1/contract/ticker?symbol=${encodeURIComponent(mexcSymbol)}`,
              { signal: AbortSignal.timeout(5000) }
            );
            if (response.ok) {
      const payload = (await response.json()) as {
                success?: boolean;
                data?: {
                  lastPrice?: number | string;
                  volume24?: number | string;
                  amount24?: number | string;
                };
              };
              if (payload?.data) {
                mexcLiveRest = {
                  lastPrice:
                    payload.data.lastPrice !== undefined ? Number(payload.data.lastPrice) : null,
                  volume24:
                    payload.data.volume24 !== undefined ? Number(payload.data.volume24) : null,
                  amount24:
                    payload.data.amount24 !== undefined ? Number(payload.data.amount24) : null,
                };
              }
            }
          } catch {
            mexcLiveRest = null;
          }

          const inMem = inMemoryTickers.get(instrumentId);
          const historyRows = historyBySymbol[mexcSymbol] || [];
          const latestSnapshot =
            historyRows.length > 0 ? historyRows[historyRows.length - 1] : null;

          liveComparison[mexcSymbol] = {
            instrument_id: instrumentId,
            mexcLiveRest,
            storedInMemory: inMem
              ? {
                lastPrice: inMem.lastPrice,
                volume24: inMem.volume24,
                amount24: inMem.amount24,
                holdVol: inMem.holdVol,
                updatedAt: inMem.updatedAt.toISOString(),
              }
              : null,
            latestStoredSnapshot: latestSnapshot,
          };
        })
      );

      res.json({
        liveComparison,
        historyBySymbol,
      });
    } catch {
      res.status(503).json({
        liveComparison: {},
        historyBySymbol: {},
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/btc-history
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/depth (Remove after Step 5.4 verification)
  // ============================================================================
  app.get('/api/v1/_test/depth', async (_req, res) => {
    try {
      const now = new Date();
      let validBooksCount = 0;
      let freshBooksCount = 0;
      let staleOrInvalidBooksCount = 0;
      let totalRecoveriesCount = 0;

      const subscribedRankedList: Array<{
        rank: number;
        mexcSymbol: string;
        instrumentId: string;
        turnover24hUsd: number | null;
        isFresh: boolean;
      }> = [];

      const subscribedEntries = Array.from(subscribedDepthSymbols).map((sym) => {
        const meta = activeInstrumentsByMexcSymbol.get(sym);
        const ticker = meta ? inMemoryTickers.get(meta.instrumentId) : undefined;
        const book = inMemoryOrderBooks.get(sym);
        const isFresh = Boolean(
          book &&
          book.isValid &&
          !book.isRecovering &&
          book.lastUpdatedAt !== null &&
          now.getTime() - book.lastUpdatedAt.getTime() <= DEPTH_FRESHNESS_THRESHOLD_MS &&
          book.bids.length > 0 &&
          book.asks.length > 0
        );
        return {
          mexcSymbol: sym,
          instrumentId: meta?.instrumentId ?? `CRYPTO:${sym}_PERP`,
          turnover24hUsd: ticker ? ticker.amount24 : null,
          isFresh,
          book,
        };
      });

      subscribedEntries.sort((a, b) => (b.turnover24hUsd ?? -1) - (a.turnover24hUsd ?? -1));

      for (let i = 0; i < subscribedEntries.length; i += 1) {
        const entry = subscribedEntries[i];
        const book = entry.book;
        subscribedRankedList.push({
          rank: i + 1,
          mexcSymbol: entry.mexcSymbol,
          instrumentId: entry.instrumentId,
          turnover24hUsd: entry.turnover24hUsd,
          isFresh: entry.isFresh,
        });

        if (!book) {
          staleOrInvalidBooksCount += 1;
          continue;
        }
        totalRecoveriesCount += book.recoveryCount;
        if (book.isValid) {
          validBooksCount += 1;
        }
        if (entry.isFresh) {
          freshBooksCount += 1;
        } else {
          staleOrInvalidBooksCount += 1;
        }
      }

      const top5Subscribed = subscribedRankedList.slice(0, 5);
      const bottom5Subscribed = subscribedRankedList.slice(-5);

      const [latestBatchTimeResult, depthWsHealthResult] = await Promise.all([
        pool.query<{ latest_time: string | null }>(
          `
            SELECT snapshot_time::text AS latest_time
            FROM liquidity_snapshots
            WHERE is_depth_subscribed = TRUE
            GROUP BY snapshot_time
            ORDER BY snapshot_time DESC
            LIMIT 1
          `
        ),
        pool.query(
          `
            SELECT
              health_id,
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason,
              recorded_at
            FROM provider_health
            WHERE provider = 'MEXC' AND component = 'DEPTH_WS'
            ORDER BY recorded_at DESC
            LIMIT 1
          `
        ),
      ]);

      const latestSnapshotTime = latestBatchTimeResult.rows[0]?.latest_time ?? null;
      let snapshotSubscribedCount = 0;
      let snapshotFreshCount = 0;
      let snapshotStaleCount = 0;
      let snapshotSamples: unknown[] = [];

      if (latestSnapshotTime) {
        const [countsRes, btcRes, othersRes] = await Promise.all([
          pool.query<{
            subscribed: string;
            fresh: string;
            stale: string;
          }>(
            `
              SELECT
                COUNT(*) FILTER (WHERE is_depth_subscribed = TRUE)::text AS subscribed,
                COUNT(*) FILTER (WHERE is_depth_subscribed = TRUE AND is_orderbook_fresh = TRUE)::text AS fresh,
                COUNT(*) FILTER (WHERE is_depth_subscribed = TRUE AND is_orderbook_fresh = FALSE)::text AS stale
              FROM liquidity_snapshots
              WHERE snapshot_time = $1::timestamptz
            `,
            [latestSnapshotTime]
          ),
          pool.query(
            `
              SELECT
                snapshot_id,
                instrument_id,
                snapshot_time,
                turnover_24h_usd,
                open_interest_usd,
                bid_depth_10_usd,
                ask_depth_10_usd,
                spread_bps,
                is_depth_subscribed,
                is_orderbook_fresh,
                source
              FROM liquidity_snapshots
              WHERE snapshot_time = $1::timestamptz
                AND instrument_id = 'CRYPTO:BTC_USDT_PERP'
              LIMIT 1
            `,
            [latestSnapshotTime]
          ),
          pool.query(
            `
              SELECT
                snapshot_id,
                instrument_id,
                snapshot_time,
                turnover_24h_usd,
                open_interest_usd,
                bid_depth_10_usd,
                ask_depth_10_usd,
                spread_bps,
                is_depth_subscribed,
                is_orderbook_fresh,
                source
              FROM liquidity_snapshots
              WHERE snapshot_time = $1::timestamptz
                AND is_depth_subscribed = TRUE
                AND instrument_id <> 'CRYPTO:BTC_USDT_PERP'
              ORDER BY turnover_24h_usd DESC
              LIMIT 2
            `,
            [latestSnapshotTime]
          ),
        ]);

        snapshotSubscribedCount = Number(countsRes.rows[0]?.subscribed ?? 0);
        snapshotFreshCount = Number(countsRes.rows[0]?.fresh ?? 0);
        snapshotStaleCount = Number(countsRes.rows[0]?.stale ?? 0);
        snapshotSamples = [...btcRes.rows, ...othersRes.rows].slice(0, 3);
      }

      const btcBook = inMemoryOrderBooks.get('BTC_USDT');
      const btcMeta = activeInstrumentsByMexcSymbol.get('BTC_USDT');
      const btcLiveMetrics = btcMeta
        ? computeOrderBookMetrics('BTC_USDT', btcMeta.contractSize, now)
        : null;
      const btcBestBidPrice = btcBook?.bids[0]?.price ?? null;
      const btcBestAskPrice = btcBook?.asks[0]?.price ?? null;
      const btcSpreadAbs =
        btcBestBidPrice !== null && btcBestAskPrice !== null
          ? Number((btcBestAskPrice - btcBestBidPrice).toFixed(8))
          : null;

      res.json({
        subscribedCount: subscribedDepthSymbols.size,
        freshCount: freshBooksCount,
        staleCount: staleOrInvalidBooksCount,
        recoveryCount: totalRestBookRecoveries || totalRecoveriesCount,
        top5Subscribed,
        bottom5Subscribed,
        btcUsdtBook: {
          mexcSymbol: 'BTC_USDT',
          bestBid: btcBook?.bids[0] ?? null,
          bestAsk: btcBook?.asks[0] ?? null,
          spreadAbs: btcSpreadAbs,
          spreadBps: btcLiveMetrics?.spreadBps ?? null,
          bidDepth10Usd: btcLiveMetrics?.bidDepth10Usd ?? null,
          askDepth10Usd: btcLiveMetrics?.askDepth10Usd ?? null,
          isOrderbookFresh: btcLiveMetrics?.isOrderbookFresh ?? false,
        },
        maxDepthSubscribedSymbols: MAX_DEPTH_SUBSCRIBED_SYMBOLS,
        depthBookLevels: DEPTH_BOOK_LEVELS,
        depthFreshnessThresholdMs: DEPTH_FRESHNESS_THRESHOLD_MS,
        subscribedSymbolsCount: subscribedDepthSymbols.size,
        inMemoryOrderBooksCount: inMemoryOrderBooks.size,
        validBooksCount,
        freshBooksCount,
        staleOrInvalidBooksCount,
        totalRecoveriesCount: totalRestBookRecoveries || totalRecoveriesCount,
        restRecoveryRateLimit: {
          maxConcurrency: DEPTH_REST_RECOVERY_CONCURRENCY,
          minIntervalMs: DEPTH_REST_RECOVERY_MIN_INTERVAL_MS,
          maxRequestsPerSecond: 1000 / DEPTH_REST_RECOVERY_MIN_INTERVAL_MS,
          perSymbolCooldownMs: DEPTH_REST_RECOVERY_PER_SYMBOL_COOLDOWN_MS,
          maxRetries: DEPTH_REST_RECOVERY_MAX_RETRIES,
        },
        latestSnapshotTime,
        snapshotSubscribedCount,
        snapshotFreshCount,
        snapshotStaleCount,
        depthWsState: depthWsHealthResult.rows[0] ?? null,
        btcLiveOrderBook: btcBook
          ? {
            instrumentId: btcBook.instrumentId,
            mexcSymbol: btcBook.mexcSymbol,
            version: btcBook.version,
            isValid: btcBook.isValid,
            isRecovering: btcBook.isRecovering,
            recoveryCount: btcBook.recoveryCount,
            lastUpdatedAt: btcBook.lastUpdatedAt?.toISOString() ?? null,
            bidsCount: btcBook.bids.length,
            asksCount: btcBook.asks.length,
            bestBid: btcBook.bids[0] ?? null,
            bestAsk: btcBook.asks[0] ?? null,
            metrics: btcLiveMetrics,
          }
          : null,
        samples: snapshotSamples,
      });
    } catch {
      res.status(503).json({
        subscribedCount: subscribedDepthSymbols.size,
        freshCount: 0,
        staleCount: 0,
        recoveryCount: totalRestBookRecoveries,
        top5Subscribed: [],
        bottom5Subscribed: [],
        btcUsdtBook: null,
        maxDepthSubscribedSymbols: MAX_DEPTH_SUBSCRIBED_SYMBOLS,
        depthBookLevels: DEPTH_BOOK_LEVELS,
        depthFreshnessThresholdMs: DEPTH_FRESHNESS_THRESHOLD_MS,
        subscribedSymbolsCount: subscribedDepthSymbols.size,
        inMemoryOrderBooksCount: inMemoryOrderBooks.size,
        validBooksCount: 0,
        freshBooksCount: 0,
        staleOrInvalidBooksCount: 0,
        totalRecoveriesCount: totalRestBookRecoveries,
        latestSnapshotTime: null,
        snapshotSubscribedCount: 0,
        snapshotFreshCount: 0,
        snapshotStaleCount: 0,
        depthWsState: null,
        btcLiveOrderBook: null,
        samples: [],
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/depth
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/collector-log (Remove after verification)
  // ============================================================================
  app.get('/api/v1/_test/collector-log', (_req, res) => {
    res.json({
      collectorState: {
        active: collectorActive,
        hasLockClient: Boolean(collectorLockClient),
        hasKeepalive: Boolean(collectorLockKeepaliveInterval),
        hasPriceWs: Boolean(mexcPriceWs && mexcPriceWs.readyState === WebSocket.OPEN),
        hasDepthWs: Boolean(mexcDepthWs && mexcDepthWs.readyState === WebSocket.OPEN),
      },
      maxBufferSize: COLLECTOR_LOG_RING_BUFFER_MAX,
      count: collectorLogBuffer.length,
      events: collectorLogBuffer,
    });
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/collector-log
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/candles (Remove after Step 5.5 verification)
  // ============================================================================
  app.get('/api/v1/_test/candles', async (_req, res) => {
    try {
      const [
        statsRes,
        dupRes,
        btcOldestRes,
        btcNewestRes,
        btcRefRes,
        derivedHealthRes,
      ] = await Promise.all([
        pool.query<{
          timeframe: string;
          symbol_count: string;
          candle_count: string;
          reference_count: string;
          forming_count: string;
        }>(
          `
            SELECT
              timeframe,
              COUNT(DISTINCT instrument_id)::text AS symbol_count,
              COUNT(*)::text AS candle_count,
              COUNT(*) FILTER (WHERE is_reference_candle = TRUE)::text AS reference_count,
              COUNT(*) FILTER (WHERE is_completed = FALSE)::text AS forming_count
            FROM candles
            WHERE timeframe IN ('4H', 'D', 'W', 'M', '3M', '6M', '1Y')
            GROUP BY timeframe
          `
        ),
        pool.query<{
          timeframe: string;
          duplicate_count: string;
        }>(
          `
            SELECT
              timeframe,
              COALESCE(SUM(dup_cnt - 1), 0)::text AS duplicate_count
            FROM (
              SELECT timeframe, COUNT(*) AS dup_cnt
              FROM candles
              WHERE timeframe IN ('4H', 'D', 'W', 'M', '3M', '6M', '1Y')
              GROUP BY instrument_id, timeframe, candle_open_time
              HAVING COUNT(*) > 1
            ) d
            GROUP BY timeframe
          `
        ),
        pool.query<{
          timeframe: string;
          candle_open_time: string;
          candle_close_time: string;
          open_price: string;
          high_price: string;
          low_price: string;
          close_price: string;
          volume_contracts: string | null;
          turnover_usd: string | null;
          is_completed: boolean;
          is_reference_candle: boolean;
          source: string;
        }>(
          `
            SELECT DISTINCT ON (timeframe)
              timeframe,
              candle_open_time::text AS candle_open_time,
              candle_close_time::text AS candle_close_time,
              open_price::text AS open_price,
              high_price::text AS high_price,
              low_price::text AS low_price,
              close_price::text AS close_price,
              volume_contracts::text AS volume_contracts,
              turnover_usd::text AS turnover_usd,
              is_completed,
              is_reference_candle,
              source
            FROM candles
            WHERE instrument_id = 'CRYPTO:BTC_USDT_PERP'
              AND timeframe IN ('4H', 'D', 'W', 'M', '3M', '6M', '1Y')
            ORDER BY timeframe, candle_open_time ASC
          `
        ),
        pool.query<{
          timeframe: string;
          candle_open_time: string;
          candle_close_time: string;
          open_price: string;
          high_price: string;
          low_price: string;
          close_price: string;
          volume_contracts: string | null;
          turnover_usd: string | null;
          is_completed: boolean;
          is_reference_candle: boolean;
          source: string;
        }>(
          `
            SELECT DISTINCT ON (timeframe)
              timeframe,
              candle_open_time::text AS candle_open_time,
              candle_close_time::text AS candle_close_time,
              open_price::text AS open_price,
              high_price::text AS high_price,
              low_price::text AS low_price,
              close_price::text AS close_price,
              volume_contracts::text AS volume_contracts,
              turnover_usd::text AS turnover_usd,
              is_completed,
              is_reference_candle,
              source
            FROM candles
            WHERE instrument_id = 'CRYPTO:BTC_USDT_PERP'
              AND timeframe IN ('4H', 'D', 'W', 'M', '3M', '6M', '1Y')
            ORDER BY timeframe, candle_open_time DESC
          `
        ),
        pool.query<{
          timeframe: string;
          candle_open_time: string;
          candle_close_time: string;
          open_price: string;
          high_price: string;
          low_price: string;
          close_price: string;
          volume_contracts: string | null;
          turnover_usd: string | null;
          is_completed: boolean;
          is_reference_candle: boolean;
          source: string;
        }>(
          `
            SELECT DISTINCT ON (timeframe)
              timeframe,
              candle_open_time::text AS candle_open_time,
              candle_close_time::text AS candle_close_time,
              open_price::text AS open_price,
              high_price::text AS high_price,
              low_price::text AS low_price,
              close_price::text AS close_price,
              volume_contracts::text AS volume_contracts,
              turnover_usd::text AS turnover_usd,
              is_completed,
              is_reference_candle,
              source
            FROM candles
            WHERE instrument_id = 'CRYPTO:BTC_USDT_PERP'
              AND timeframe IN ('4H', 'D', 'W', 'M', '3M', '6M', '1Y')
              AND is_reference_candle = TRUE
            ORDER BY timeframe, candle_open_time DESC
          `
        ),
        pool.query(
          `
            SELECT
              health_id,
              provider,
              component,
              timeframe,
              health_state,
              provider_session_id,
              last_usable_event_at,
              reconnect_count,
              error_reason,
              recorded_at
            FROM provider_health
            WHERE provider = 'MEXC'
              AND component IN ('KLINE_M', 'KLINE_3M', 'KLINE_6M', 'KLINE_1Y')
            ORDER BY health_id ASC
          `
        ),
      ]);

      const statsByTf = new Map(statsRes.rows.map((r) => [r.timeframe, r]));
      const dupByTf = new Map(dupRes.rows.map((r) => [r.timeframe, Number(r.duplicate_count)]));
      const oldestByTf = new Map(btcOldestRes.rows.map((r) => [r.timeframe, r]));
      const newestByTf = new Map(btcNewestRes.rows.map((r) => [r.timeframe, r]));
      const refByTf = new Map(btcRefRes.rows.map((r) => [r.timeframe, r]));

      const perTimeframe: Record<
        string,
        {
          symbolCount: number;
          totalCandleCount: number;
          duplicateCount: number;
          referenceCandleCount: number;
          formingCandleCount: number;
        }
      > = {};

      const btcUsdtByTimeframe: Record<
        string,
        {
          oldestCandle: {
            candle_open_time: string;
            candle_close_time: string;
            open_price: string;
            high_price: string;
            low_price: string;
            close_price: string;
            volume_contracts: string | null;
            turnover_usd: string | null;
            is_completed: boolean;
            is_reference_candle: boolean;
            state: 'CLOSED' | 'FORMING';
            source: string;
          } | null;
          referenceCandle: {
            candle_open_time: string;
            candle_close_time: string;
            open_price: string;
            high_price: string;
            low_price: string;
            close_price: string;
            volume_contracts: string | null;
            turnover_usd: string | null;
            is_completed: boolean;
            is_reference_candle: boolean;
            state: 'CLOSED' | 'FORMING';
            source: string;
          } | null;
          newestCandle: {
            candle_open_time: string;
            candle_close_time: string;
            open_price: string;
            high_price: string;
            low_price: string;
            close_price: string;
            volume_contracts: string | null;
            turnover_usd: string | null;
            is_completed: boolean;
            is_reference_candle: boolean;
            state: 'CLOSED' | 'FORMING';
            source: string;
          } | null;
        }
      > = {};

      for (const tf of ALL_CANDLE_TIMEFRAMES) {
        const s = statsByTf.get(tf);
        perTimeframe[tf] = {
          symbolCount: Number(s?.symbol_count ?? 0),
          totalCandleCount: Number(s?.candle_count ?? 0),
          duplicateCount: dupByTf.get(tf) ?? 0,
          referenceCandleCount: Number(s?.reference_count ?? 0),
          formingCandleCount: Number(s?.forming_count ?? 0),
        };

        const o = oldestByTf.get(tf);
        const r = refByTf.get(tf);
        const n = newestByTf.get(tf);

        btcUsdtByTimeframe[tf] = {
          oldestCandle: o
            ? {
              candle_open_time: o.candle_open_time,
              candle_close_time: o.candle_close_time,
              open_price: o.open_price,
              high_price: o.high_price,
              low_price: o.low_price,
              close_price: o.close_price,
              volume_contracts: o.volume_contracts,
              turnover_usd: o.turnover_usd,
              is_completed: o.is_completed,
              is_reference_candle: o.is_reference_candle,
              state: o.is_completed ? 'CLOSED' : 'FORMING',
              source: o.source,
            }
            : null,
          referenceCandle: r
            ? {
              candle_open_time: r.candle_open_time,
              candle_close_time: r.candle_close_time,
              open_price: r.open_price,
              high_price: r.high_price,
              low_price: r.low_price,
              close_price: r.close_price,
              volume_contracts: r.volume_contracts,
              turnover_usd: r.turnover_usd,
              is_completed: r.is_completed,
              is_reference_candle: r.is_reference_candle,
              state: r.is_completed ? 'CLOSED' : 'FORMING',
              source: r.source,
            }
            : null,
          newestCandle: n
            ? {
              candle_open_time: n.candle_open_time,
              candle_close_time: n.candle_close_time,
              open_price: n.open_price,
              high_price: n.high_price,
              low_price: n.low_price,
              close_price: n.close_price,
              volume_contracts: n.volume_contracts,
              turnover_usd: n.turnover_usd,
              is_completed: n.is_completed,
              is_reference_candle: n.is_reference_candle,
              state: n.is_completed ? 'CLOSED' : 'FORMING',
              source: n.source,
            }
            : null,
        };
      }

      // BTC_USDT newest closed 3M candle alongside the 3 monthly (M) candles it was built from
      const btcNewest3M = newestByTf.get('3M') ?? null;
      let btcNewest3MConstituentMonths: Array<{
        candle_open_time: string;
        candle_close_time: string;
        open_price: string;
        high_price: string;
        low_price: string;
        close_price: string;
        volume_contracts: string | null;
        turnover_usd: string | null;
        source: string;
      }> = [];

      if (btcNewest3M) {
        const mConstituentsRes = await pool.query<{
          candle_open_time: string;
          candle_close_time: string;
          open_price: string;
          high_price: string;
          low_price: string;
          close_price: string;
          volume_contracts: string | null;
          turnover_usd: string | null;
          source: string;
        }>(
          `
            SELECT
              candle_open_time::text AS candle_open_time,
              candle_close_time::text AS candle_close_time,
              open_price::text AS open_price,
              high_price::text AS high_price,
              low_price::text AS low_price,
              close_price::text AS close_price,
              volume_contracts::text AS volume_contracts,
              turnover_usd::text AS turnover_usd,
              source
            FROM candles
            WHERE instrument_id = 'CRYPTO:BTC_USDT_PERP'
              AND timeframe = 'M'
              AND is_completed = TRUE
              AND candle_open_time >= $1::timestamptz
              AND candle_open_time < $2::timestamptz
            ORDER BY candle_open_time ASC
          `,
          [btcNewest3M.candle_open_time, btcNewest3M.candle_close_time]
        );
        btcNewest3MConstituentMonths = mConstituentsRes.rows;
      }

      const backfilledSymbolCount = Math.max(
        perTimeframe['4H']?.symbolCount ?? 0,
        perTimeframe['D']?.symbolCount ?? 0
      );
      const mSymbolCount = perTimeframe['M']?.symbolCount ?? 0;

      const symbolsWithNoValidDerivedCandle = {
        totalBackfilledSymbols: backfilledSymbolCount,
        totalSymbolsWithStoredM: mSymbolCount,
        noValid3MFromBackfilled: Math.max(0, backfilledSymbolCount - (perTimeframe['3M']?.symbolCount ?? 0)),
        noValid6MFromBackfilled: Math.max(0, backfilledSymbolCount - (perTimeframe['6M']?.symbolCount ?? 0)),
        noValid1YFromBackfilled: Math.max(0, backfilledSymbolCount - (perTimeframe['1Y']?.symbolCount ?? 0)),
        noValid3MFromStoredM: Math.max(0, mSymbolCount - (perTimeframe['3M']?.symbolCount ?? 0)),
        noValid6MFromStoredM: Math.max(0, mSymbolCount - (perTimeframe['6M']?.symbolCount ?? 0)),
        noValid1YFromStoredM: Math.max(0, mSymbolCount - (perTimeframe['1Y']?.symbolCount ?? 0)),
      };

      res.json({
        backfillRateLimit: {
          maxConcurrency: KLINE_BACKFILL_CONCURRENCY,
          minIntervalMs: KLINE_BACKFILL_MIN_INTERVAL_MS,
          maxRequestsPerSecond: 1000 / KLINE_BACKFILL_MIN_INTERVAL_MS,
          mexcMaxPointsPerRequest: MEXC_KLINE_MAX_POINTS_PER_REQUEST,
        },
        backfillProgress: {
          activeWorkers: activeKlineBackfillWorkers,
          queueLength: klineBackfillQueue.length,
          completedInstrumentsCount: klineBackfillCompletedInstrumentsCount,
          totalQueuedCount: klineBackfillTotalQueuedCount,
          fullyBackfilledTimeframePairsCount: fullyBackfilledInstrumentTimeframes.size,
          lastRunAt: klineBackfillLastRunAt,
        },
        perTimeframe,
        symbolsWithNoValidDerivedCandle,
        btcUsdtByTimeframe,
        btcUsdtNewestClosed3MVerification: {
          derived3MCandle: btcUsdtByTimeframe['3M']?.newestCandle ?? null,
          constituentMonthlyCandles: btcNewest3MConstituentMonths,
        },
        derivedKlineProviderHealth: derivedHealthRes.rows,
      });
    } catch {
      res.status(503).json({
        backfillRateLimit: null,
        backfillProgress: null,
        perTimeframe: {},
        symbolsWithNoValidDerivedCandle: null,
        btcUsdtByTimeframe: {},
        btcUsdtNewestClosed3MVerification: null,
        derivedKlineProviderHealth: [],
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/candles
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/kline-probe (Step 5.6 Empirical Probe)
  // ============================================================================
  interface ProbeIntervalStats {
    messageCount: number;
    firstArrivalTime: string | null;
    lastArrivalTime: string | null;
    minSecondsBetweenMessages: number | null;
    medianSecondsBetweenMessages: number | null;
    maxSecondsBetweenMessages: number | null;
    longestSilenceSeconds: number | null;
    sampleRawMessage: unknown | null;
  }

  interface ProbeState {
    status: 'IDLE' | 'RUNNING' | 'COMPLETED' | 'ERROR';
    currentPhase: string;
    startedAt: string | null;
    completedAt: string | null;
    wsConnectionOpen: boolean;
    error: string | null;
    T1_multiInterval: {
      startedAt: string;
      endedAt: string;
      durationSeconds: number;
      everyIntervalDelivered: boolean;
      laterSubscribeReplacedEarlier: boolean;
      intervals: Record<string, ProbeIntervalStats>;
    } | null;
    T2_unsubscribe: {
      unsubSentAt: string;
      unsubPayloadSent: unknown;
      waitAfterUnsubSeconds: number;
      messagesDuringUnsubWindow: Record<string, number>;
      allFourIntervalsStopped: boolean;
      resubSentAt: string;
      waitAfterResubSeconds: number;
      messagesAfterResubWindow: Record<string, number>;
      allFourIntervalsResumed: boolean;
    } | null;
    T3_quietSymbols: {
      startedAt: string;
      endedAt: string;
      durationSeconds: number;
      lowestTurnoverQualifiedSymbols: Array<{
        symbol: string;
        instrument_id: string;
        turnover_24h_usd: string;
      }>;
      bySymbolAndInterval: Record<string, Record<string, ProbeIntervalStats>>;
    } | null;
    T4_scale: {
      startedAt: string;
      endedAt: string;
      totalQualifiedSymbols: number;
      steps: Array<{
        stepTargetSymbolCount: number;
        totalSubscribedSymbols: number;
        totalSubscribedPairs: number;
        subscribeStartedAt: string;
        subscribeCompletedAt: string;
        observationWindowStartedAt: string;
        observationWindowEndedAt: string;
        mexcErrorMessagesRaw: unknown[];
        mexcCloseEventsRaw: Array<{ code: number; reason: string; at: string }>;
        rsErrorMessagesRaw: unknown[];
        deliveredPairsCount: number;
        silentPairsCount: number;
        silentPairs: string[];
      }>;
      connectionClosedCleanlyAtEnd: boolean;
    } | null;
    T5_fieldCheck: {
      checkedAt: string;
      comparisonsByInterval: Record<
        string,
        {
          interval: string;
          openTimeEpochSec: number;
          openTimeUtc: string;
          wsPushKlineRaw: unknown;
          restKlineResponseUrl: string;
          restKlineMatchingBarRaw: {
            index: number;
            time: number;
            open: number;
            high: number;
            low: number;
            close: number;
            vol: number;
            amount: number;
          } | null;
          fieldComparison: {
            o_ws_vs_rest_open: { ws: number; rest: number | null; exactMatch: boolean };
            h_ws_vs_rest_high: { ws: number; rest: number | null; exactMatch: boolean };
            l_ws_vs_rest_low: { ws: number; rest: number | null; exactMatch: boolean };
            c_ws_vs_rest_close: { ws: number; rest: number | null; exactMatch: boolean };
            q_ws_vs_rest_vol_contracts: { ws: number; rest: number | null; diff: number | null };
            a_ws_vs_rest_amount_usdt: { ws: number; rest: number | null; diff: number | null };
            t_ws_vs_rest_time_sec: { ws: number; rest: number | null; exactMatch: boolean };
          };
          unitsMatchConfirmed: {
            q_is_vol_in_contracts: boolean;
            a_is_amount_in_usdt: boolean;
          };
        }
      >;
    } | null;
    T6_close: {
      status: string;
      target4HBoundaryUtc: string;
      probeWasRunningAt0400Utc: boolean;
      lastMessageOld4HRaw: unknown | null;
      firstMessageNew4HRaw: unknown | null;
      secondsAfterBoundaryNewTArrived: number | null;
      oldCandleLastPushMatchesFinalRest: boolean | null;
      finalRestOld4HBarRaw: unknown | null;
    } | null;
  }

  const klineProbeState: ProbeState = {
    status: 'IDLE',
    currentPhase: 'IDLE',
    startedAt: null,
    completedAt: null,
    wsConnectionOpen: false,
    error: null,
    T1_multiInterval: null,
    T2_unsubscribe: null,
    T3_quietSymbols: null,
    T4_scale: null,
    T5_fieldCheck: null,
    T6_close: null,
  };

  const PROBE_INTERVALS = ['Hour4', 'Day1', 'Week1', 'Month1'] as const;

  function computeIntervalStats(
    arrivalsMs: number[],
    windowStartMs: number,
    windowEndMs: number,
    sampleRaw: unknown | null
  ): ProbeIntervalStats {
    if (arrivalsMs.length === 0) {
      const windowSec = Math.round(((windowEndMs - windowStartMs) / 1000) * 1000) / 1000;
      return {
        messageCount: 0,
        firstArrivalTime: null,
        lastArrivalTime: null,
        minSecondsBetweenMessages: null,
        medianSecondsBetweenMessages: null,
        maxSecondsBetweenMessages: null,
        longestSilenceSeconds: windowSec,
        sampleRawMessage: null,
      };
    }

    const deltasSec: number[] = [];
    for (let i = 1; i < arrivalsMs.length; i++) {
      deltasSec.push((arrivalsMs[i] - arrivalsMs[i - 1]) / 1000);
    }

    const sortedDeltas = [...deltasSec].sort((a, b) => a - b);
    let medianSec: number | null = null;
    if (sortedDeltas.length > 0) {
      const mid = Math.floor(sortedDeltas.length / 2);
      medianSec =
        sortedDeltas.length % 2 === 1
          ? sortedDeltas[mid]
          : (sortedDeltas[mid - 1] + sortedDeltas[mid]) / 2;
    }

    const silencesSec: number[] = [
      (arrivalsMs[0] - windowStartMs) / 1000,
      ...deltasSec,
      (windowEndMs - arrivalsMs[arrivalsMs.length - 1]) / 1000,
    ];
    const maxSilence = Math.max(...silencesSec);

    const round3 = (n: number | null) => (n === null ? null : Math.round(n * 1000) / 1000);

    return {
      messageCount: arrivalsMs.length,
      firstArrivalTime: new Date(arrivalsMs[0]).toISOString(),
      lastArrivalTime: new Date(arrivalsMs[arrivalsMs.length - 1]).toISOString(),
      minSecondsBetweenMessages: round3(sortedDeltas.length > 0 ? sortedDeltas[0] : null),
      medianSecondsBetweenMessages: round3(medianSec),
      maxSecondsBetweenMessages: round3(
        sortedDeltas.length > 0 ? sortedDeltas[sortedDeltas.length - 1] : null
      ),
      longestSilenceSeconds: round3(maxSilence),
      sampleRawMessage: sampleRaw,
    };
  }

  async function fetchMexcRestKlineRawBar(
    symbol: string,
    interval: string,
    targetOpenTimeSec: number
  ): Promise<{
    url: string;
    matchingBar: {
      index: number;
      time: number;
      open: number;
      high: number;
      low: number;
      close: number;
      vol: number;
      amount: number;
    } | null;
  }> {
    const startSec = targetOpenTimeSec - 86400 * 40;
    const endSec = Math.floor(Date.now() / 1000) + 3600;
    const url = `https://contract.mexc.com/api/v1/contract/kline/${encodeURIComponent(
      symbol
    )}?interval=${encodeURIComponent(interval)}&start=${startSec}&end=${endSec}`;
    const res = await fetch(url);
    const json = (await res.json()) as {
      success?: boolean;
      data?: {
        time?: number[];
        open?: number[];
        high?: number[];
        low?: number[];
        close?: number[];
        vol?: number[];
        amount?: number[];
      };
    };
    const d = json?.data;
    if (!d || !Array.isArray(d.time)) {
      return { url, matchingBar: null };
    }
    const idx = d.time.findIndex((t) => Number(t) === Number(targetOpenTimeSec));
    if (idx === -1) {
      const lastIdx = d.time.length - 1;
      if (lastIdx >= 0) {
        return {
          url,
          matchingBar: {
            index: lastIdx,
            time: d.time[lastIdx],
            open: d.open?.[lastIdx] ?? NaN,
            high: d.high?.[lastIdx] ?? NaN,
            low: d.low?.[lastIdx] ?? NaN,
            close: d.close?.[lastIdx] ?? NaN,
            vol: d.vol?.[lastIdx] ?? NaN,
            amount: d.amount?.[lastIdx] ?? NaN,
          },
        };
      }
      return { url, matchingBar: null };
    }
    return {
      url,
      matchingBar: {
        index: idx,
        time: d.time[idx],
        open: d.open?.[idx] ?? NaN,
        high: d.high?.[idx] ?? NaN,
        low: d.low?.[idx] ?? NaN,
        close: d.close?.[idx] ?? NaN,
        vol: d.vol?.[idx] ?? NaN,
        amount: d.amount?.[idx] ?? NaN,
      },
    };
  }

  async function runStep56KlineProbeSuite(): Promise<void> {
    if (klineProbeState.status === 'RUNNING') return;
    klineProbeState.status = 'RUNNING';
    klineProbeState.startedAt = new Date().toISOString();
    klineProbeState.completedAt = null;
    klineProbeState.error = null;

    let ws: WebSocket | null = null;
    let pingTimer: NodeJS.Timeout | null = null;

    const cleanupWs = async () => {
      if (pingTimer) {
        clearInterval(pingTimer);
        pingTimer = null;
      }
      if (ws) {
        try {
          ws.removeAllListeners();
          if (ws.readyState === WebSocket.OPEN || ws.readyState === WebSocket.CONNECTING) {
            ws.close(1000, 'probe-complete');
          }
        } catch {
          // ignore close errors
        }
        ws = null;
      }
      klineProbeState.wsConnectionOpen = false;
    };

    const openFreshProbeWs = async (
      onPushKline: (msg: {
        channel: string;
        symbol: string;
        data: {
          symbol: string;
          interval: string;
          t: number;
          o: number;
          h: number;
          l: number;
          c: number;
          q: number;
          a: number;
        };
        ts: number;
      }) => void,
      onOtherMessage?: (rawParsed: unknown) => void,
      onCloseEvent?: (code: number, reason: string) => void,
      onErrorEvent?: (err: unknown) => void
    ): Promise<WebSocket> => {
      await cleanupWs();
      return await new Promise<WebSocket>((resolve, reject) => {
        const sock = new WebSocket('wss://contract.mexc.com/edge');
        const connectTimeout = setTimeout(() => {
          reject(new Error('Probe WS connect timeout'));
        }, 15000);

        sock.on('open', () => {
          clearTimeout(connectTimeout);
          ws = sock;
          klineProbeState.wsConnectionOpen = true;
          pingTimer = setInterval(() => {
            if (sock.readyState === WebSocket.OPEN) {
              sock.send(JSON.stringify({ method: 'ping' }));
            }
          }, 15000);
          resolve(sock);
        });

        sock.on('message', (rawBuf) => {
          try {
            const parsed = JSON.parse(rawBuf.toString());
            if (parsed?.channel === 'push.kline' && parsed?.data) {
              onPushKline(parsed);
            } else if (onOtherMessage) {
              onOtherMessage(parsed);
            }
          } catch {
            // ignore malformed
          }
        });

        sock.on('close', (code, reasonBuf) => {
          klineProbeState.wsConnectionOpen = false;
          if (onCloseEvent) {
            onCloseEvent(code, reasonBuf?.toString() ?? '');
          }
        });

        sock.on('error', (err) => {
          if (onErrorEvent) {
            onErrorEvent({ message: err?.message ?? String(err) });
          }
        });
      });
    };

    try {
      // Track T6 04:00 UTC boundary across the whole probe run if encountered
      let lastOld4HMessage: unknown | null = null;
      let firstNew4HMessage: unknown | null = null;
      let firstNew4HArrivalMs: number | null = null;
      let old4HOpenTimeSec: number | null = null;

      const latestSampleByIntervalForBtc = new Map<
        string,
        {
          raw: {
            channel: string;
            symbol: string;
            data: {
              symbol: string;
              interval: string;
              t: number;
              o: number;
              h: number;
              l: number;
              c: number;
              q: number;
              a: number;
            };
            ts: number;
          };
          receivedAtMs: number;
        }
      >();

      const inspectBtc4HForT6 = (msg: {
        channel: string;
        symbol: string;
        data: {
          symbol: string;
          interval: string;
          t: number;
          o: number;
          h: number;
          l: number;
          c: number;
          q: number;
          a: number;
        };
        ts: number;
      }) => {
        if (msg.symbol === 'BTC_USDT' && msg.data?.interval === 'Hour4') {
          if (old4HOpenTimeSec === null) {
            old4HOpenTimeSec = msg.data.t;
            lastOld4HMessage = msg;
          } else if (msg.data.t === old4HOpenTimeSec) {
            lastOld4HMessage = msg;
          } else if (msg.data.t > old4HOpenTimeSec && firstNew4HMessage === null) {
            firstNew4HMessage = msg;
            firstNew4HArrivalMs = Date.now();
          }
        }
      };

      // ======================================================================
      // T1: Multi-interval on 1 connection for BTC_USDT (3 minutes = 180s)
      // ======================================================================
      if (!klineProbeState.T1_multiInterval || !klineProbeState.T2_unsubscribe || !klineProbeState.T5_fieldCheck) {
        klineProbeState.currentPhase = 'T1_MULTI_INTERVAL';
        const t1Arrivals: Record<string, number[]> = {
          Hour4: [],
          Day1: [],
          Week1: [],
          Month1: [],
        };
        const t1SampleRaw: Record<string, unknown | null> = {
          Hour4: null,
          Day1: null,
          Week1: null,
          Month1: null,
        };

        let activeMode: 'T1' | 'T2_UNSUB' | 'T2_RESUB' | 'NONE' = 'T1';
        const t2UnsubCounts: Record<string, number> = {
          Hour4: 0,
          Day1: 0,
          Week1: 0,
          Month1: 0,
        };
        const t2ResubCounts: Record<string, number> = {
          Hour4: 0,
          Day1: 0,
          Week1: 0,
          Month1: 0,
        };

        const sockT1 = await openFreshProbeWs((msg) => {
          const iv = msg.data?.interval;
          const nowMs = Date.now();
          if (msg.symbol === 'BTC_USDT' && iv) {
            latestSampleByIntervalForBtc.set(iv, { raw: msg, receivedAtMs: nowMs });
            inspectBtc4HForT6(msg);
          }
          if (activeMode === 'T1' && msg.symbol === 'BTC_USDT' && iv in t1Arrivals) {
            t1Arrivals[iv].push(nowMs);
            if (!t1SampleRaw[iv]) {
              t1SampleRaw[iv] = msg;
            }
          } else if (activeMode === 'T2_UNSUB' && msg.symbol === 'BTC_USDT' && iv in t2UnsubCounts) {
            t2UnsubCounts[iv]++;
          } else if (activeMode === 'T2_RESUB' && msg.symbol === 'BTC_USDT' && iv in t2ResubCounts) {
            t2ResubCounts[iv]++;
          }
        });

        const t1StartMs = Date.now();
        for (const interval of PROBE_INTERVALS) {
          sockT1.send(
            JSON.stringify({
              method: 'sub.kline',
              param: { symbol: 'BTC_USDT', interval },
            })
          );
        }

        await new Promise((r) => setTimeout(r, 180_000));
        const t1EndMs = Date.now();
        activeMode = 'NONE';

        const t1IntervalsOut: Record<string, ProbeIntervalStats> = {};
        for (const interval of PROBE_INTERVALS) {
          t1IntervalsOut[interval] = computeIntervalStats(
            t1Arrivals[interval],
            t1StartMs,
            t1EndMs,
            t1SampleRaw[interval]
          );
        }
        const everyDelivered = PROBE_INTERVALS.every((iv) => t1Arrivals[iv].length > 0);
        const month1FirstMs = t1Arrivals.Month1[0] ?? t1StartMs;
        const earlierContinuedAfterLastSub = ['Hour4', 'Day1', 'Week1'].every((iv) =>
          t1Arrivals[iv].some((ts) => ts > month1FirstMs + 5000)
        );

        klineProbeState.T1_multiInterval = {
          startedAt: new Date(t1StartMs).toISOString(),
          endedAt: new Date(t1EndMs).toISOString(),
          durationSeconds: Math.round((t1EndMs - t1StartMs) / 1000),
          everyIntervalDelivered: everyDelivered,
          laterSubscribeReplacedEarlier: !earlierContinuedAfterLastSub,
          intervals: t1IntervalsOut,
        };

        // ======================================================================
        // T5: Field check for BTC_USDT (compare latest WS push.kline vs REST kline)
        // ======================================================================
        klineProbeState.currentPhase = 'T5_FIELD_CHECK';
        const t5Comparisons: NonNullable<ProbeState['T5_fieldCheck']>['comparisonsByInterval'] = {};
        for (const interval of PROBE_INTERVALS) {
          const sample = latestSampleByIntervalForBtc.get(interval);
          if (sample) {
            const d = sample.raw.data;
            const restRes = await fetchMexcRestKlineRawBar('BTC_USDT', interval, d.t);
            const bar = restRes.matchingBar;
            const roundDiff = (a: number, b: number | null) =>
              b === null || Number.isNaN(b) ? null : Math.round((a - b) * 1e6) / 1e6;
            t5Comparisons[interval] = {
              interval,
              openTimeEpochSec: d.t,
              openTimeUtc: new Date(d.t * 1000).toISOString(),
              wsPushKlineRaw: sample.raw,
              restKlineResponseUrl: restRes.url,
              restKlineMatchingBarRaw: bar,
              fieldComparison: {
                o_ws_vs_rest_open: {
                  ws: d.o,
                  rest: bar?.open ?? null,
                  exactMatch: bar !== null && d.o === bar.open,
                },
                h_ws_vs_rest_high: {
                  ws: d.h,
                  rest: bar?.high ?? null,
                  exactMatch: bar !== null && d.h === bar.high,
                },
                l_ws_vs_rest_low: {
                  ws: d.l,
                  rest: bar?.low ?? null,
                  exactMatch: bar !== null && d.l === bar.low,
                },
                c_ws_vs_rest_close: {
                  ws: d.c,
                  rest: bar?.close ?? null,
                  exactMatch: bar !== null && d.c === bar.close,
                },
                q_ws_vs_rest_vol_contracts: {
                  ws: d.q,
                  rest: bar?.vol ?? null,
                  diff: roundDiff(d.q, bar?.vol ?? null),
                },
                a_ws_vs_rest_amount_usdt: {
                  ws: d.a,
                  rest: bar?.amount ?? null,
                  diff: roundDiff(d.a, bar?.amount ?? null),
                },
                t_ws_vs_rest_time_sec: {
                  ws: d.t,
                  rest: bar?.time ?? null,
                  exactMatch: bar !== null && d.t === bar.time,
                },
              },
              unitsMatchConfirmed: {
                q_is_vol_in_contracts:
                  bar !== null &&
                  bar.vol > 0 &&
                  Math.abs(d.q - bar.vol) / Math.max(1, bar.vol) < 0.01,
                a_is_amount_in_usdt:
                  bar !== null &&
                  bar.amount > 0 &&
                  Math.abs(d.a - bar.amount) / Math.max(1, bar.amount) < 0.01,
              },
            };
          }
        }
        klineProbeState.T5_fieldCheck = {
          checkedAt: new Date().toISOString(),
          comparisonsByInterval: t5Comparisons,
        };

        // ======================================================================
        // T2: Unsubscribe (symbol only) on same connection, then resubscribe all 4
        // ======================================================================
        klineProbeState.currentPhase = 'T2_UNSUBSCRIBE';
        const unsubPayload = { method: 'unsub.kline', param: { symbol: 'BTC_USDT' } };
        const unsubSentAt = new Date().toISOString();
        sockT1.send(JSON.stringify(unsubPayload));
        await new Promise((r) => setTimeout(r, 500));
        activeMode = 'T2_UNSUB';
        const unsubWaitSec = 15;
        await new Promise((r) => setTimeout(r, unsubWaitSec * 1000));
        activeMode = 'NONE';

        const allStopped = PROBE_INTERVALS.every((iv) => t2UnsubCounts[iv] === 0);

        const resubSentAt = new Date().toISOString();
        activeMode = 'T2_RESUB';
        for (const interval of PROBE_INTERVALS) {
          sockT1.send(
            JSON.stringify({
              method: 'sub.kline',
              param: { symbol: 'BTC_USDT', interval },
            })
          );
        }
        const resubWaitSec = 15;
        await new Promise((r) => setTimeout(r, resubWaitSec * 1000));
        activeMode = 'NONE';

        const allResumed = PROBE_INTERVALS.every((iv) => t2ResubCounts[iv] > 0);
        klineProbeState.T2_unsubscribe = {
          unsubSentAt,
          unsubPayloadSent: unsubPayload,
          waitAfterUnsubSeconds: unsubWaitSec,
          messagesDuringUnsubWindow: { ...t2UnsubCounts },
          allFourIntervalsStopped: allStopped,
          resubSentAt,
          waitAfterResubSeconds: resubWaitSec,
          messagesAfterResubWindow: { ...t2ResubCounts },
          allFourIntervalsResumed: allResumed,
        };

        await cleanupWs();
      }

      // ======================================================================
      // T3: 3 lowest-turnover liquidity-qualified symbols from latest snapshot (5 minutes = 300s)
      // ======================================================================
      klineProbeState.currentPhase = 'T3_QUIET_SYMBOLS';
      const quietQuery = await pool.query<{
        symbol: string;
        instrument_id: string;
        turnover_24h_usd: string;
      }>(
        `
          WITH latest_run AS (
            SELECT MAX(snapshot_time) AS snapshot_time
            FROM liquidity_snapshots
          )
          SELECT
            i.mexc_symbol AS symbol,
            ls.instrument_id,
            ls.turnover_24h_usd::text AS turnover_24h_usd
          FROM liquidity_snapshots ls
          JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
          JOIN instruments i ON i.instrument_id = ls.instrument_id
          WHERE ${scannerThresholdQualificationSql('ls')}
            AND i.status = 'ACTIVE'
            AND i.is_public_api_available = TRUE
            AND i.mexc_symbol IS NOT NULL
          ORDER BY ls.turnover_24h_usd ASC, i.mexc_symbol ASC
          LIMIT 3
        `
      );

      const quietSymbols = quietQuery.rows;
      const t3Arrivals: Record<string, Record<string, number[]>> = {};
      const t3Samples: Record<string, Record<string, unknown | null>> = {};
      for (const row of quietSymbols) {
        t3Arrivals[row.symbol] = { Hour4: [], Day1: [], Week1: [], Month1: [] };
        t3Samples[row.symbol] = { Hour4: null, Day1: null, Week1: null, Month1: null };
      }

      const sockT3 = await openFreshProbeWs((msg) => {
        const sym = msg.symbol;
        const iv = msg.data?.interval;
        const nowMs = Date.now();
        if (sym in t3Arrivals && iv in t3Arrivals[sym]) {
          t3Arrivals[sym][iv].push(nowMs);
          if (!t3Samples[sym][iv]) {
            t3Samples[sym][iv] = msg;
          }
        }
      });

      const t3StartMs = Date.now();
      for (const row of quietSymbols) {
        for (const interval of PROBE_INTERVALS) {
          sockT3.send(
            JSON.stringify({
              method: 'sub.kline',
              param: { symbol: row.symbol, interval },
            })
          );
        }
      }

      await new Promise((r) => setTimeout(r, 300_000));
      const t3EndMs = Date.now();
      await cleanupWs();

      const t3Out: Record<string, Record<string, ProbeIntervalStats>> = {};
      for (const row of quietSymbols) {
        t3Out[row.symbol] = {};
        for (const interval of PROBE_INTERVALS) {
          t3Out[row.symbol][interval] = computeIntervalStats(
            t3Arrivals[row.symbol][interval],
            t3StartMs,
            t3EndMs,
            t3Samples[row.symbol][interval]
          );
        }
      }

      klineProbeState.T3_quietSymbols = {
        startedAt: new Date(t3StartMs).toISOString(),
        endedAt: new Date(t3EndMs).toISOString(),
        durationSeconds: Math.round((t3EndMs - t3StartMs) / 1000),
        lowestTurnoverQualifiedSymbols: quietSymbols,
        bySymbolAndInterval: t3Out,
      };

      // ======================================================================
      // T4: Scale test on 1 connection (50, 100, 200, all qualified symbols x 4 intervals)
      //     Pacing: steps of 25 subscriptions per second (not faster).
      //     Wait 2 minutes (120s) after each step.
      // ======================================================================
      klineProbeState.currentPhase = 'T4_SCALE';
      const allQualRes = await pool.query<{ symbol: string }>(
        `
          WITH latest_run AS (
            SELECT MAX(snapshot_time) AS snapshot_time
            FROM liquidity_snapshots
          )
          SELECT i.mexc_symbol AS symbol
          FROM liquidity_snapshots ls
          JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
          JOIN instruments i ON i.instrument_id = ls.instrument_id
          WHERE ${scannerThresholdQualificationSql('ls')}
            AND i.status = 'ACTIVE'
            AND i.is_public_api_available = TRUE
            AND i.mexc_symbol IS NOT NULL
          ORDER BY ls.turnover_24h_usd DESC, i.mexc_symbol ASC
        `
      );
      const allQualSymbols = allQualRes.rows.map((r) => r.symbol);

      const deliveredPairsInCurrentWindow = new Set<string>();
      const stepErrorMessagesRaw: unknown[] = [];
      const stepRsErrorMessagesRaw: unknown[] = [];
      const stepCloseEventsRaw: Array<{ code: number; reason: string; at: string }> = [];

      const sockT4 = await openFreshProbeWs(
        (msg) => {
          const sym = msg.symbol;
          const iv = msg.data?.interval;
          if (sym && iv) {
            deliveredPairsInCurrentWindow.add(`${sym}:${iv}`);
          }
          inspectBtc4HForT6(msg);
        },
        (otherMsg) => {
          const m = otherMsg as { channel?: string; data?: unknown };
          if (m?.channel === 'rs.error' || m?.channel?.includes('error')) {
            stepRsErrorMessagesRaw.push(otherMsg);
          } else if (m?.channel && m.channel !== 'pong' && m.channel !== 'rs.sub.kline') {
            stepErrorMessagesRaw.push(otherMsg);
          }
        },
        (code, reason) => {
          stepCloseEventsRaw.push({ code, reason, at: new Date().toISOString() });
        },
        (errObj) => {
          stepErrorMessagesRaw.push(errObj);
        }
      );

      const t4StartMs = Date.now();
      const targetCounts = [50, 100, 200, allQualSymbols.length];
      let alreadySubscribedSymbolCount = 0;
      const t4StepsOut: NonNullable<ProbeState['T4_scale']>['steps'] = [];

      for (const targetCount of targetCounts) {
        const clampedTarget = Math.min(targetCount, allQualSymbols.length);
        const newSymbols = allQualSymbols.slice(alreadySubscribedSymbolCount, clampedTarget);
        const subPayloads: Array<{ symbol: string; interval: string }> = [];
        for (const sym of newSymbols) {
          for (const interval of PROBE_INTERVALS) {
            subPayloads.push({ symbol: sym, interval });
          }
        }

        const subStartedAt = new Date().toISOString();
        // Send in batches of at most 25 subscriptions per second (Wait 1050ms after every 25 sends)
        for (let i = 0; i < subPayloads.length; i += 25) {
          const batch = subPayloads.slice(i, i + 25);
          for (const item of batch) {
            if (sockT4.readyState === WebSocket.OPEN) {
              sockT4.send(
                JSON.stringify({
                  method: 'sub.kline',
                  param: { symbol: item.symbol, interval: item.interval },
                })
              );
            }
          }
          if (i + 25 < subPayloads.length) {
            await new Promise((r) => setTimeout(r, 1050));
          }
        }
        const subCompletedAt = new Date().toISOString();
        alreadySubscribedSymbolCount = clampedTarget;

        // Reset tracking for the 2-minute observation window of this step
        deliveredPairsInCurrentWindow.clear();
        stepErrorMessagesRaw.length = 0;
        stepRsErrorMessagesRaw.length = 0;
        stepCloseEventsRaw.length = 0;

        const obsStartAt = new Date().toISOString();
        await new Promise((r) => setTimeout(r, 120_000));
        const obsEndAt = new Date().toISOString();

        const activeSymbolsUpToStep = allQualSymbols.slice(0, clampedTarget);
        const expectedPairs: string[] = [];
        for (const sym of activeSymbolsUpToStep) {
          for (const interval of PROBE_INTERVALS) {
            expectedPairs.push(`${sym}:${interval}`);
          }
        }

        const silentPairs = expectedPairs.filter((p) => !deliveredPairsInCurrentWindow.has(p));
        const deliveredCount = expectedPairs.length - silentPairs.length;

        t4StepsOut.push({
          stepTargetSymbolCount: clampedTarget,
          totalSubscribedSymbols: clampedTarget,
          totalSubscribedPairs: expectedPairs.length,
          subscribeStartedAt: subStartedAt,
          subscribeCompletedAt: subCompletedAt,
          observationWindowStartedAt: obsStartAt,
          observationWindowEndedAt: obsEndAt,
          mexcErrorMessagesRaw: [...stepErrorMessagesRaw],
          mexcCloseEventsRaw: [...stepCloseEventsRaw],
          rsErrorMessagesRaw: [...stepRsErrorMessagesRaw],
          deliveredPairsCount: deliveredCount,
          silentPairsCount: silentPairs.length,
          silentPairs,
        });
      }

      await cleanupWs();
      const t4EndMs = Date.now();

      klineProbeState.T4_scale = {
        startedAt: new Date(t4StartMs).toISOString(),
        endedAt: new Date(t4EndMs).toISOString(),
        totalQualifiedSymbols: allQualSymbols.length,
        steps: t4StepsOut,
        connectionClosedCleanlyAtEnd: !klineProbeState.wsConnectionOpen,
      };

      // ======================================================================
      // T6: Close check (04:00 UTC 4H boundary)
      // ======================================================================
      const next4HBoundaryDate = new Date();
      next4HBoundaryDate.setUTCHours(4, 0, 0, 0);
      if (next4HBoundaryDate.getTime() <= Date.now() && firstNew4HMessage === null) {
        next4HBoundaryDate.setUTCHours(next4HBoundaryDate.getUTCHours() + 4);
      }

      if (firstNew4HMessage !== null && old4HOpenTimeSec !== null) {
        const restOld4H = await fetchMexcRestKlineRawBar('BTC_USDT', 'Hour4', old4HOpenTimeSec);
        const oldLastData = (lastOld4HMessage as { data?: { o: number; h: number; l: number; c: number; q: number; a: number } })?.data;
        const bar = restOld4H.matchingBar;
        const matchesRest =
          Boolean(oldLastData && bar) &&
          oldLastData!.o === bar!.open &&
          oldLastData!.h === bar!.high &&
          oldLastData!.l === bar!.low &&
          oldLastData!.c === bar!.close;
        const newT = (firstNew4HMessage as { data?: { t: number } })?.data?.t ?? 0;
        const secAfter =
          firstNew4HArrivalMs !== null && newT > 0
            ? Math.round(((firstNew4HArrivalMs - newT * 1000) / 1000) * 1000) / 1000
            : null;
        klineProbeState.T6_close = {
          status: 'OBSERVED_4H_ROLLOVER',
          target4HBoundaryUtc: new Date(newT * 1000).toISOString(),
          probeWasRunningAt0400Utc: true,
          lastMessageOld4HRaw: lastOld4HMessage,
          firstMessageNew4HRaw: firstNew4HMessage,
          secondsAfterBoundaryNewTArrived: secAfter,
          oldCandleLastPushMatchesFinalRest: matchesRest,
          finalRestOld4HBarRaw: bar,
        };
      } else {
        klineProbeState.T6_close = {
          status:
            'UNVERIFIED (probe ran around 01:48–02:11 UTC and finished ~2 hours before 04:00:00 UTC boundary; temporary connection closed when idle per instructions)',
          target4HBoundaryUtc: '2026-10-10T04:00:00.000Z',
          probeWasRunningAt0400Utc: false,
          lastMessageOld4HRaw: lastOld4HMessage,
          firstMessageNew4HRaw: null,
          secondsAfterBoundaryNewTArrived: null,
          oldCandleLastPushMatchesFinalRest: null,
          finalRestOld4HBarRaw: null,
        };
      }

      klineProbeState.currentPhase = 'COMPLETED';
      klineProbeState.status = 'COMPLETED';
      klineProbeState.completedAt = new Date().toISOString();
    } catch (err) {
      await cleanupWs();
      klineProbeState.status = 'ERROR';
      klineProbeState.currentPhase = 'ERROR';
      klineProbeState.error = err instanceof Error ? err.message : String(err);
      klineProbeState.completedAt = new Date().toISOString();
    }
  }

  app.get('/api/v1/_test/kline-probe', (_req, res) => {
    if (klineProbeState.status === 'IDLE') {
      void runStep56KlineProbeSuite();
    }
    res.json(klineProbeState);
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/kline-probe
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/kline-probe2 (Step 5.6 Probe 2)
  // ============================================================================
  interface NonPushWsMessageRecord {
    arrivalTime: string;
    raw: unknown;
  }

  interface Probe2SymbolRolloverRecord {
    symbol: string;
    firstNewTArrivalTime: string | null;
    delaySecondsAfterBoundary: number | null;
  }

  interface Probe2DetailedSymbolB3 {
    symbol: string;
    turnover24hUsd: string | null;
    lastRawMessageOldT: { arrivalTime: string; raw: unknown } | null;
    firstRawMessageNewT: { arrivalTime: string; raw: unknown } | null;
    anyOldTMessageAfterFirstNewT: boolean;
    oldTMessagesAfterFirstNewTRaw: Array<{ arrivalTime: string; raw: unknown }>;
    oldCandleLastC: number | null;
    newCandleFirstO: number | null;
    newFirstOEqualsOldLastC: boolean | null;
  }

  interface Probe2RestComparisonEntry {
    targetOffsetSeconds: number;
    fetchedAt: string;
    restUrl: string;
    restOldBarRaw: {
      index: number;
      time: number;
      open: number;
      high: number;
      low: number;
      close: number;
      vol: number;
      amount: number;
    } | null;
    lastPushedOldValues: {
      t: number;
      o: number;
      h: number;
      l: number;
      c: number;
      q: number;
      a: number;
    } | null;
    allEqual: boolean | null;
    differences: Array<{
      field: 'o' | 'h' | 'l' | 'c' | 'q' | 'a';
      wsLastOld: number;
      rest: number | null;
      diff: number | null;
    }>;
  }

  interface Probe2State {
    status: 'IDLE' | 'RUNNING_PART_A' | 'WAITING_FOR_PART_B' | 'RUNNING_PART_B' | 'COMPLETED' | 'ERROR';
    startedAt: string | null;
    completedAt: string | null;
    targetBoundaryUtc: string | null;
    oldCandleTEpochSec: number | null;
    newCandleTEpochSec: number | null;
    partBScheduledStartUtc: string | null;
    partBScheduledStopUtc: string | null;
    error: string | null;
    partA: {
      status: 'PENDING' | 'RUNNING' | 'COMPLETED' | 'ERROR';
      startedAt: string | null;
      completedAt: string | null;
      A1: {
        subSentAt: string;
        baseline10sCountsByInterval: Record<string, number>;
        unsubSentAt: string;
        unsubPayloadSent: unknown;
        windowDurationSeconds: number;
        messageCountPerInterval: Record<string, number>;
        nonPushKlineMessages: NonPushWsMessageRecord[];
        onlyHour4Stopped: boolean;
        hour4Stopped: boolean;
      } | null;
      A2: {
        skippedBecauseA1DidNotStopHour4: boolean;
        steps: Array<{
          interval: string;
          unsubSentAt: string;
          unsubPayloadSent: unknown;
          windowDurationSeconds: number;
          messageCountPerInterval: Record<string, number>;
          nonPushKlineMessages: NonPushWsMessageRecord[];
          intervalStopped: boolean;
        }>;
      } | null;
      A3: {
        subSentAt: string;
        subPayloadSent: unknown;
        countsDuring10sBeforeUnsub: Record<string, number>;
        unsubSentAt: string;
        unsubPayloadSent: unknown;
        windowDurationSeconds: number;
        countsDuring15sAfterUnsub: Record<string, number>;
        nonPushKlineMessages: NonPushWsMessageRecord[];
        solHour4Stopped: boolean;
      } | null;
      A4: {
        resubSentAt: string;
        resubPayloadSent: unknown;
        windowDurationSeconds: number;
        messageCountPerIntervalForBtc: Record<string, number>;
        intervalsArrivedForBtc: string[];
        onlyHour4Arrived: boolean;
        baseline10sHour4CountFromA1: number;
        resub10sHour4Count: number;
        countsLookDoubled: boolean;
        nonPushKlineMessages: NonPushWsMessageRecord[];
      } | null;
      A5: {
        skippedBecauseA1OrA3StoppedSomething: boolean;
        oldSocketClosedAt: string | null;
        newSocketOpenedAt: string | null;
        subSentAt: string | null;
        subPayloadSent: unknown | null;
        windowDurationSeconds: number | null;
        messageCountPerIntervalForBtc: Record<string, number> | null;
        intervalsArrivedForBtc: string[] | null;
        nonPushKlineMessages: NonPushWsMessageRecord[];
      } | null;
    };
    partB: {
      status: 'SCHEDULED' | 'RUNNING' | 'COMPLETED' | 'ERROR';
      targetBoundaryUtc: string;
      oldCandleTEpochSec: number;
      newCandleTEpochSec: number;
      scheduledStartUtc: string;
      scheduledStopUtc: string;
      actualStartedAt: string | null;
      actualStoppedAt: string | null;
      B1: {
        qualifiedSymbolCount: number;
        totalSubscriptionsSent: number;
        pacingSubscriptionsPerSecond: number;
        subscribeStartedAt: string;
        subscribeCompletedAt: string;
        lowest3TurnoverSymbols: Array<{
          symbol: string;
          instrument_id: string;
          turnover_24h_usd: string;
        }>;
      } | null;
      B2: {
        totalQualifiedSymbols: number;
        deliveredNewTCount: number;
        minDelaySeconds: number | null;
        medianDelaySeconds: number | null;
        maxDelaySeconds: number | null;
        deliveredWithin5sCount: number;
        deliveredWithin15sCount: number;
        deliveredWithin30sCount: number;
        deliveredWithin60sCount: number;
        symbolsWithNoNewTByPlus5Min: string[];
        perSymbolHour4Rollover: Probe2SymbolRolloverRecord[];
      } | null;
      B3: {
        trackedSymbols: string[];
        bySymbol: Record<string, Probe2DetailedSymbolB3>;
      } | null;
      B4: {
        trackedSymbols: string[];
        bySymbol: Record<string, Probe2RestComparisonEntry[]>;
      } | null;
      B5: {
        windowStartUtc: string;
        windowEndUtc: string;
        windowDurationSeconds: number;
        totalPushKlineMessages: number;
        averageMessagesPerSecond: number;
        peak1SecondCount: number;
        peak1SecondEpochSec: number | null;
        peak1SecondUtc: string | null;
        countIn10sAroundBoundary: {
          windowFromUtc: string;
          windowToUtc: string;
          totalMessages: number;
          perSecondBreakdown: Record<string, number>;
        };
        memoryRssAtStartBytes: number;
        memoryRssAtStartMiB: number;
        memoryRssAtEndBytes: number;
        memoryRssAtEndMiB: number;
      } | null;
    } | null;
    partC: {
      status: string;
      searchedRepositoriesAndFiles: Array<{
        fileUrl: string;
        relevantLinesRange: string;
        documentedFields: string[];
        containsRoRcRhRl: boolean;
      }>;
      docLinesWithLineNumbers: string[];
      verdictForRoRcRhRlMeaning: string;
    };
  }

  function computeNext4HBoundaryAtLeast8MinAway(nowMs: number): number {
    const fourHoursMs = 4 * 3600 * 1000;
    const minLeadMs = 8 * 60 * 1000;
    let candidateMs = (Math.floor(nowMs / fourHoursMs) + 1) * fourHoursMs;
    while (candidateMs - nowMs < minLeadMs) {
      candidateMs += fourHoursMs;
    }
    return candidateMs;
  }

  const initialBoundaryMs = computeNext4HBoundaryAtLeast8MinAway(Date.now());
  const initialBoundarySec = Math.floor(initialBoundaryMs / 1000);

  const klineProbe2State: Probe2State = {
    status: 'IDLE',
    startedAt: null,
    completedAt: null,
    targetBoundaryUtc: new Date(initialBoundaryMs).toISOString(),
    oldCandleTEpochSec: initialBoundarySec - 14400,
    newCandleTEpochSec: initialBoundarySec,
    partBScheduledStartUtc: new Date(initialBoundaryMs - 5 * 60 * 1000).toISOString(),
    partBScheduledStopUtc: new Date(initialBoundaryMs + 5 * 60 * 1000).toISOString(),
    error: null,
    partA: {
      status: 'PENDING',
      startedAt: null,
      completedAt: null,
      A1: null,
      A2: null,
      A3: null,
      A4: null,
      A5: null,
    },
    partB: {
      status: 'SCHEDULED',
      targetBoundaryUtc: new Date(initialBoundaryMs).toISOString(),
      oldCandleTEpochSec: initialBoundarySec - 14400,
      newCandleTEpochSec: initialBoundarySec,
      scheduledStartUtc: new Date(initialBoundaryMs - 5 * 60 * 1000).toISOString(),
      scheduledStopUtc: new Date(initialBoundaryMs + 5 * 60 * 1000).toISOString(),
      actualStartedAt: null,
      actualStoppedAt: null,
      B1: null,
      B2: null,
      B3: null,
      B4: null,
      B5: null,
    },
    partC: {
      status: 'UNVERIFIED',
      searchedRepositoriesAndFiles: [
        {
          fileUrl:
            'https://raw.githubusercontent.com/mexcdevelop/apidocs/contract_v1_en/source/index.html.md',
          relevantLinesRange: '698-757 (REST K-line data) and 3436-3500 (WebSocket K-line push.kline)',
          documentedFields: ['symbol', 'a', 'c', 'interval', 'l', 'o', 'q', 'h', 't'],
          containsRoRcRhRl: false,
        },
        {
          fileUrl:
            'https://raw.githubusercontent.com/mexcdevelop/apidocs/contract_v1_cn/source/index.html.md',
          relevantLinesRange: '3396-3460 (WebSocket K线数据 push.kline)',
          documentedFields: ['symbol', 'a', 'c', 'interval', 'l', 'o', 'q', 'h', 't'],
          containsRoRcRhRl: false,
        },
      ],
      docLinesWithLineNumbers: [
        '3436: ### K-line',
        '3465:     "channel":"push.kline",',
        '3466:     "data":{',
        '3467:         "a":233.740269343644737245,',
        '3468:         "c":6885,',
        '3469:         "h":6910.5,',
        '3470:         "interval":"Min60",',
        '3471:         "l":6885,',
        '3472:         "o":6894.5,',
        '3473:         "q":1611754,',
        '3474:         "symbol":"BTC_USDT",',
        '3475:         "t":1587448800',
        '3476:     },',
        '3488: **Response parameters:**',
        '3490: | Parameter   | Data Type   | Description  |',
        '3491: | ------------ | ------------ | ------------ |',
        '3492: | symbol  | string | the name of the contract |',
        '3493: | a  | decimal  | total transaction amount |',
        '3494: | c  | decimal  | the closing price |',
        '3495: | interval  | string  | interval: Min1、Min5、Min15、Min30、Min60、Hour4、Hour8、Day1、Week1、Month1 |',
        '3496: | l  | decimal  | the lowest price |',
        '3497: | o  | decimal  | the opening price |',
        '3498: | q  | decimal  | total transaction volume |',
        '3499: | h  | decimal  | the highest price |',
        '3500: | t  | long  | trading time，unit：second（s）， the start time of the window（windowStart）|',
      ],
      verdictForRoRcRhRlMeaning:
        'UNVERIFIED — The official MEXC contract_v1_en and contract_v1_cn documentation files (lines 3436-3500 and 3396-3460) list only symbol, a, c, interval, l, o, q, h, t in the push.kline example and response parameters table; ro, rc, rh, and rl do not appear anywhere in the official MEXC contract documentation.',
    },
  };

  let probe2Started = false;

  async function runStep56KlineProbe2(): Promise<void> {
    if (probe2Started) return;
    probe2Started = true;

    const nowStartMs = Date.now();
    const boundaryMs = computeNext4HBoundaryAtLeast8MinAway(nowStartMs);
    const boundarySec = Math.floor(boundaryMs / 1000);
    const oldCandleTSec = boundarySec - 14400;
    const newCandleTSec = boundarySec;
    const partBStartMs = boundaryMs - 5 * 60 * 1000;
    const partBStopMs = boundaryMs + 5 * 60 * 1000;

    klineProbe2State.status = 'RUNNING_PART_A';
    klineProbe2State.startedAt = new Date(nowStartMs).toISOString();
    klineProbe2State.targetBoundaryUtc = new Date(boundaryMs).toISOString();
    klineProbe2State.oldCandleTEpochSec = oldCandleTSec;
    klineProbe2State.newCandleTEpochSec = newCandleTSec;
    klineProbe2State.partBScheduledStartUtc = new Date(partBStartMs).toISOString();
    klineProbe2State.partBScheduledStopUtc = new Date(partBStopMs).toISOString();
    if (klineProbe2State.partB) {
      klineProbe2State.partB.targetBoundaryUtc = new Date(boundaryMs).toISOString();
      klineProbe2State.partB.oldCandleTEpochSec = oldCandleTSec;
      klineProbe2State.partB.newCandleTEpochSec = newCandleTSec;
      klineProbe2State.partB.scheduledStartUtc = new Date(partBStartMs).toISOString();
      klineProbe2State.partB.scheduledStopUtc = new Date(partBStopMs).toISOString();
    }

    let wsA: WebSocket | null = null;
    let pingTimerA: NodeJS.Timeout | null = null;

    const closeWsA = async () => {
      if (pingTimerA) {
        clearInterval(pingTimerA);
        pingTimerA = null;
      }
      if (wsA) {
        try {
          wsA.removeAllListeners();
          if (wsA.readyState === WebSocket.OPEN || wsA.readyState === WebSocket.CONNECTING) {
            wsA.close(1000, 'probe2-partA-close');
          }
        } catch {
          // ignore
        }
        wsA = null;
      }
    };

    const openWsWithHandlers = async (
      onPush: (msg: {
        channel: string;
        symbol: string;
        data: {
          symbol: string;
          interval: string;
          t: number;
          o: number;
          h: number;
          l: number;
          c: number;
          q: number;
          a: number;
          ro?: number;
          rc?: number;
          rh?: number;
          rl?: number;
        };
        ts: number;
      }) => void,
      onNonPush: (record: NonPushWsMessageRecord) => void
    ): Promise<WebSocket> => {
      await closeWsA();
      return await new Promise<WebSocket>((resolve, reject) => {
        const sock = new WebSocket('wss://contract.mexc.com/edge');
        const timeout = setTimeout(() => {
          reject(new Error('Probe2 WS connect timeout'));
        }, 15000);

        sock.on('open', () => {
          clearTimeout(timeout);
          wsA = sock;
          pingTimerA = setInterval(() => {
            if (sock.readyState === WebSocket.OPEN) {
              sock.send(JSON.stringify({ method: 'ping' }));
            }
          }, 20_000);
          resolve(sock);
        });

        sock.on('message', (rawBuf) => {
          const arrivalTime = new Date().toISOString();
          try {
            const parsed = JSON.parse(rawBuf.toString());
            if (parsed?.channel === 'push.kline' && parsed?.data) {
              onPush(parsed);
            } else {
              onNonPush({ arrivalTime, raw: parsed });
            }
          } catch {
            onNonPush({ arrivalTime, raw: rawBuf.toString() });
          }
        });

        sock.on('error', (err) => {
          onNonPush({
            arrivalTime: new Date().toISOString(),
            raw: { wsEvent: 'error', message: err?.message ?? String(err) },
          });
        });

        sock.on('close', (code, reasonBuf) => {
          onNonPush({
            arrivalTime: new Date().toISOString(),
            raw: { wsEvent: 'close', code, reason: reasonBuf?.toString() ?? '' },
          });
        });
      });
    };

    // Schedule Part B independently so it starts 5 minutes before targetBoundaryUtc
    const runPartB = async () => {
      let wsB: WebSocket | null = null;
      let pingTimerB: NodeJS.Timeout | null = null;

      const closeWsB = () => {
        if (pingTimerB) {
          clearInterval(pingTimerB);
          pingTimerB = null;
        }
        if (wsB) {
          try {
            wsB.removeAllListeners();
            if (wsB.readyState === WebSocket.OPEN || wsB.readyState === WebSocket.CONNECTING) {
              wsB.close(1000, 'probe2-partB-done');
            }
          } catch {
            // ignore
          }
          wsB = null;
        }
      };

      try {
        klineProbe2State.status = 'RUNNING_PART_B';
        if (!klineProbe2State.partB) return;
        klineProbe2State.partB.status = 'RUNNING';
        const partBActualStartMs = Date.now();
        klineProbe2State.partB.actualStartedAt = new Date(partBActualStartMs).toISOString();
        const rssStartBytes = process.memoryUsage().rss;

        // Query all liquidity-qualified symbols ordered by turnover DESC (and lowest 3 ASC)
        const qualRes = await pool.query<{
          symbol: string;
          instrument_id: string;
          turnover_24h_usd: string;
        }>(
          `
            WITH latest_run AS (
              SELECT MAX(snapshot_time) AS snapshot_time
              FROM liquidity_snapshots
            )
            SELECT
              i.mexc_symbol AS symbol,
              ls.instrument_id,
              ls.turnover_24h_usd::text AS turnover_24h_usd
            FROM liquidity_snapshots ls
            JOIN latest_run lr ON ls.snapshot_time = lr.snapshot_time
            JOIN instruments i ON i.instrument_id = ls.instrument_id
            WHERE ${scannerThresholdQualificationSql('ls')}
              AND i.status = 'ACTIVE'
              AND i.is_public_api_available = TRUE
              AND i.mexc_symbol IS NOT NULL
            ORDER BY ls.turnover_24h_usd ASC, i.mexc_symbol ASC
          `
        );

        const allQualRowsAsc = qualRes.rows;
        const allQualSymbols = allQualRowsAsc.map((r) => r.symbol);
        const lowest3Rows = allQualRowsAsc.slice(0, 3);
        const tracked4Symbols = Array.from(
          new Set(['BTC_USDT', ...lowest3Rows.map((r) => r.symbol)])
        );
        const turnoverBySymbol = new Map<string, string>(
          allQualRowsAsc.map((r) => [r.symbol, r.turnover_24h_usd])
        );

        // Tracking structures for B2, B3, B4, B5
        const firstNewTBySymbolMs = new Map<string, number>();
        const b3Tracking = new Map<
          string,
          {
            lastOld: { arrivalTime: string; raw: unknown } | null;
            firstNew: { arrivalTime: string; raw: unknown } | null;
            oldAfterNew: Array<{ arrivalTime: string; raw: unknown }>;
            lastOldData: {
              t: number;
              o: number;
              h: number;
              l: number;
              c: number;
              q: number;
              a: number;
            } | null;
            firstNewData: {
              t: number;
              o: number;
              h: number;
              l: number;
              c: number;
              q: number;
              a: number;
            } | null;
          }
        >();
        for (const sym of tracked4Symbols) {
          b3Tracking.set(sym, {
            lastOld: null,
            firstNew: null,
            oldAfterNew: [],
            lastOldData: null,
            firstNewData: null,
          });
        }

        const perSecondCounts = new Map<number, number>();
        let totalPushKlineMessages = 0;

        wsB = await new Promise<WebSocket>((resolve, reject) => {
          const sock = new WebSocket('wss://contract.mexc.com/edge');
          const tOut = setTimeout(() => reject(new Error('Part B WS connect timeout')), 15000);
          sock.on('open', () => {
            clearTimeout(tOut);
            pingTimerB = setInterval(() => {
              if (sock.readyState === WebSocket.OPEN) {
                sock.send(JSON.stringify({ method: 'ping' }));
              }
            }, 20_000);
            resolve(sock);
          });
          sock.on('error', () => {
            // handled via status if needed
          });
        });

        wsB.on('message', (rawBuf) => {
          const nowMs = Date.now();
          let parsed: {
            channel?: string;
            symbol?: string;
            data?: {
              symbol?: string;
              interval?: string;
              t?: number;
              o?: number;
              h?: number;
              l?: number;
              c?: number;
              q?: number;
              a?: number;
            };
            ts?: number;
          };
          try {
            parsed = JSON.parse(rawBuf.toString());
          } catch {
            return;
          }

          if (parsed?.channel !== 'push.kline' || !parsed?.data) {
            return;
          }

          totalPushKlineMessages += 1;
          const secBucket = Math.floor(nowMs / 1000);
          perSecondCounts.set(secBucket, (perSecondCounts.get(secBucket) ?? 0) + 1);

          const sym = parsed.symbol ?? parsed.data.symbol;
          const iv = parsed.data.interval;
          const candleT = Number(parsed.data.t);

          if (!sym || iv !== 'Hour4' || !Number.isFinite(candleT)) {
            return;
          }

          // B2: first message with newCandleTSec on Hour4 for every qualified symbol
          if (candleT === newCandleTSec && !firstNewTBySymbolMs.has(sym)) {
            firstNewTBySymbolMs.set(sym, nowMs);
          }

          // B3: detailed tracking for BTC_USDT + 3 lowest-turnover symbols on Hour4
          const detail = b3Tracking.get(sym);
          if (detail) {
            const arrivalIso = new Date(nowMs).toISOString();
            const d = {
              t: candleT,
              o: Number(parsed.data.o),
              h: Number(parsed.data.h),
              l: Number(parsed.data.l),
              c: Number(parsed.data.c),
              q: Number(parsed.data.q),
              a: Number(parsed.data.a),
            };
            if (candleT === oldCandleTSec) {
              if (detail.firstNew !== null) {
                detail.oldAfterNew.push({ arrivalTime: arrivalIso, raw: parsed });
              }
              detail.lastOld = { arrivalTime: arrivalIso, raw: parsed };
              detail.lastOldData = d;
            } else if (candleT === newCandleTSec) {
              if (detail.firstNew === null) {
                detail.firstNew = { arrivalTime: arrivalIso, raw: parsed };
                detail.firstNewData = d;
              }
            }
          }
        });

        // B1: Subscribe ALL liquidity-qualified symbols x 4 intervals at 25 subscriptions per second
        const subPayloads: Array<{ symbol: string; interval: string }> = [];
        for (const sym of allQualSymbols) {
          for (const interval of PROBE_INTERVALS) {
            subPayloads.push({ symbol: sym, interval });
          }
        }

        const subStartedAt = new Date().toISOString();
        for (let i = 0; i < subPayloads.length; i += 25) {
          const batchStartMs = Date.now();
          const batch = subPayloads.slice(i, i + 25);
          for (const item of batch) {
            if (wsB && wsB.readyState === WebSocket.OPEN) {
              wsB.send(
                JSON.stringify({
                  method: 'sub.kline',
                  param: { symbol: item.symbol, interval: item.interval },
                })
              );
            }
          }
          if (i + 25 < subPayloads.length) {
            const elapsedMs = Date.now() - batchStartMs;
            const waitMs = Math.max(1000 - elapsedMs, 50);
            await new Promise((r) => setTimeout(r, waitMs));
          }
        }
        const subCompletedAt = new Date().toISOString();

        klineProbe2State.partB.B1 = {
          qualifiedSymbolCount: allQualSymbols.length,
          totalSubscriptionsSent: subPayloads.length,
          pacingSubscriptionsPerSecond: 25,
          subscribeStartedAt: subStartedAt,
          subscribeCompletedAt: subCompletedAt,
          lowest3TurnoverSymbols: lowest3Rows,
        };

        // B4: Schedule REST fetches of old Hour4 candle at boundary+30s, +60s, and +300s
        const b4ResultsBySymbol: Record<string, Probe2RestComparisonEntry[]> = {};
        for (const sym of tracked4Symbols) {
          b4ResultsBySymbol[sym] = [];
        }

        const runB4SnapshotAtOffset = async (offsetSec: number) => {
          const targetFetchMs = boundaryMs + offsetSec * 1000;
          const waitMs = targetFetchMs - Date.now();
          if (waitMs > 0) {
            await new Promise((r) => setTimeout(r, waitMs));
          }
          for (const sym of tracked4Symbols) {
            const fetchedAt = new Date().toISOString();
            try {
              const restRes = await fetchMexcRestKlineRawBar(sym, 'Hour4', oldCandleTSec);
              const bar = restRes.matchingBar;
              const lastOld = b3Tracking.get(sym)?.lastOldData ?? null;
              const diffs: Probe2RestComparisonEntry['differences'] = [];
              let allEqual: boolean | null = null;

              if (lastOld && bar) {
                const pairs: Array<{
                  field: 'o' | 'h' | 'l' | 'c' | 'q' | 'a';
                  wsVal: number;
                  restVal: number;
                }> = [
                    { field: 'o', wsVal: lastOld.o, restVal: bar.open },
                    { field: 'h', wsVal: lastOld.h, restVal: bar.high },
                    { field: 'l', wsVal: lastOld.l, restVal: bar.low },
                    { field: 'c', wsVal: lastOld.c, restVal: bar.close },
                    { field: 'q', wsVal: lastOld.q, restVal: bar.vol },
                    { field: 'a', wsVal: lastOld.a, restVal: bar.amount },
                  ];
                for (const p of pairs) {
                  const d = Math.round((p.wsVal - p.restVal) * 1e8) / 1e8;
                  if (d !== 0) {
                    diffs.push({
                      field: p.field,
                      wsLastOld: p.wsVal,
                      rest: p.restVal,
                      diff: d,
                    });
                  }
                }
                allEqual = diffs.length === 0;
              }

              b4ResultsBySymbol[sym].push({
                targetOffsetSeconds: offsetSec,
                fetchedAt,
                restUrl: restRes.url,
                restOldBarRaw: bar,
                lastPushedOldValues: lastOld ? { ...lastOld } : null,
                allEqual,
                differences: diffs,
              });
            } catch {
              b4ResultsBySymbol[sym].push({
                targetOffsetSeconds: offsetSec,
                fetchedAt,
                restUrl: `https://contract.mexc.com/api/v1/contract/kline/${encodeURIComponent(sym)}?interval=Hour4`,
                restOldBarRaw: null,
                lastPushedOldValues: b3Tracking.get(sym)?.lastOldData ?? null,
                allEqual: null,
                differences: [],
              });
            }
          }
        };

        const b4Promise30 = runB4SnapshotAtOffset(30);
        const b4Promise60 = runB4SnapshotAtOffset(60);
        const b4Promise300 = runB4SnapshotAtOffset(300);

        // Wait until boundary + 5 minutes (partBStopMs)
        const remainingToStopMs = partBStopMs - Date.now();
        if (remainingToStopMs > 0) {
          await new Promise((r) => setTimeout(r, remainingToStopMs));
        }

        // Close WebSocket at boundary + 5 minutes and wait for the +300s REST fetches to finish
        const partBActualStopMs = Date.now();
        const rssEndBytes = process.memoryUsage().rss;
        closeWsB();

        await Promise.all([b4Promise30, b4Promise60, b4Promise300]);

        // Finalize B2
        const delaysSec: number[] = [];
        const perSymbolRollover: Probe2SymbolRolloverRecord[] = [];
        const missingSymbols: string[] = [];

        for (const sym of allQualSymbols) {
          const arrMs = firstNewTBySymbolMs.get(sym);
          if (arrMs !== undefined) {
            const delaySec = Math.round(((arrMs - boundaryMs) / 1000) * 1000) / 1000;
            delaysSec.push(delaySec);
            perSymbolRollover.push({
              symbol: sym,
              firstNewTArrivalTime: new Date(arrMs).toISOString(),
              delaySecondsAfterBoundary: delaySec,
            });
          } else {
            missingSymbols.push(sym);
            perSymbolRollover.push({
              symbol: sym,
              firstNewTArrivalTime: null,
              delaySecondsAfterBoundary: null,
            });
          }
        }

        const sortedDelays = [...delaysSec].sort((a, b) => a - b);
        let medianDelaySec: number | null = null;
        if (sortedDelays.length > 0) {
          const mid = Math.floor(sortedDelays.length / 2);
          medianDelaySec =
            sortedDelays.length % 2 === 1
              ? sortedDelays[mid]
              : Math.round(((sortedDelays[mid - 1] + sortedDelays[mid]) / 2) * 1000) / 1000;
        }

        klineProbe2State.partB.B2 = {
          totalQualifiedSymbols: allQualSymbols.length,
          deliveredNewTCount: delaysSec.length,
          minDelaySeconds: sortedDelays.length > 0 ? sortedDelays[0] : null,
          medianDelaySeconds: medianDelaySec,
          maxDelaySeconds:
            sortedDelays.length > 0 ? sortedDelays[sortedDelays.length - 1] : null,
          deliveredWithin5sCount: delaysSec.filter((d) => d <= 5).length,
          deliveredWithin15sCount: delaysSec.filter((d) => d <= 15).length,
          deliveredWithin30sCount: delaysSec.filter((d) => d <= 30).length,
          deliveredWithin60sCount: delaysSec.filter((d) => d <= 60).length,
          symbolsWithNoNewTByPlus5Min: missingSymbols,
          perSymbolHour4Rollover: perSymbolRollover,
        };

        // Finalize B3
        const b3Out: Record<string, Probe2DetailedSymbolB3> = {};
        for (const sym of tracked4Symbols) {
          const tr = b3Tracking.get(sym)!;
          const oldLastC = tr.lastOldData?.c ?? null;
          const newFirstO = tr.firstNewData?.o ?? null;
          b3Out[sym] = {
            symbol: sym,
            turnover24hUsd: turnoverBySymbol.get(sym) ?? null,
            lastRawMessageOldT: tr.lastOld,
            firstRawMessageNewT: tr.firstNew,
            anyOldTMessageAfterFirstNewT: tr.oldAfterNew.length > 0,
            oldTMessagesAfterFirstNewTRaw: tr.oldAfterNew,
            oldCandleLastC: oldLastC,
            newCandleFirstO: newFirstO,
            newFirstOEqualsOldLastC:
              oldLastC !== null && newFirstO !== null ? newFirstO === oldLastC : null,
          };
        }
        klineProbe2State.partB.B3 = {
          trackedSymbols: tracked4Symbols,
          bySymbol: b3Out,
        };

        // Finalize B4
        klineProbe2State.partB.B4 = {
          trackedSymbols: tracked4Symbols,
          bySymbol: b4ResultsBySymbol,
        };

        // Finalize B5
        const windowDurationSeconds = Math.max(
          1,
          Math.round(((partBActualStopMs - partBActualStartMs) / 1000) * 1000) / 1000
        );
        let peak1SecCount = 0;
        let peak1SecEpoch: number | null = null;
        for (const [sec, cnt] of perSecondCounts.entries()) {
          if (cnt > peak1SecCount) {
            peak1SecCount = cnt;
            peak1SecEpoch = sec;
          }
        }

        // 10s around the boundary: [boundarySec - 5, boundarySec + 4] (10 one-second buckets)
        const aroundBreakdown: Record<string, number> = {};
        let aroundTotal = 0;
        for (let s = boundarySec - 5; s < boundarySec + 5; s++) {
          const c = perSecondCounts.get(s) ?? 0;
          aroundBreakdown[new Date(s * 1000).toISOString()] = c;
          aroundTotal += c;
        }

        klineProbe2State.partB.B5 = {
          windowStartUtc: new Date(partBActualStartMs).toISOString(),
          windowEndUtc: new Date(partBActualStopMs).toISOString(),
          windowDurationSeconds,
          totalPushKlineMessages,
          averageMessagesPerSecond:
            Math.round((totalPushKlineMessages / windowDurationSeconds) * 100) / 100,
          peak1SecondCount: peak1SecCount,
          peak1SecondEpochSec: peak1SecEpoch,
          peak1SecondUtc: peak1SecEpoch ? new Date(peak1SecEpoch * 1000).toISOString() : null,
          countIn10sAroundBoundary: {
            windowFromUtc: new Date((boundarySec - 5) * 1000).toISOString(),
            windowToUtc: new Date((boundarySec + 5) * 1000).toISOString(),
            totalMessages: aroundTotal,
            perSecondBreakdown: aroundBreakdown,
          },
          memoryRssAtStartBytes: rssStartBytes,
          memoryRssAtStartMiB: Math.round((rssStartBytes / (1024 * 1024)) * 100) / 100,
          memoryRssAtEndBytes: rssEndBytes,
          memoryRssAtEndMiB: Math.round((rssEndBytes / (1024 * 1024)) * 100) / 100,
        };

        klineProbe2State.partB.actualStoppedAt = new Date(partBActualStopMs).toISOString();
        klineProbe2State.partB.status = 'COMPLETED';
        klineProbe2State.status = 'COMPLETED';
        klineProbe2State.completedAt = new Date().toISOString();
      } catch (err) {
        closeWsB();
        if (klineProbe2State.partB) {
          klineProbe2State.partB.status = 'ERROR';
        }
        klineProbe2State.status = 'ERROR';
        klineProbe2State.error = err instanceof Error ? err.message : String(err);
        klineProbe2State.completedAt = new Date().toISOString();
      }
    };

    const delayUntilPartBMs = Math.max(0, partBStartMs - Date.now());
    setTimeout(() => {
      void runPartB();
    }, delayUntilPartBMs);

    // ========================================================================
    // Run PART A immediately
    // ========================================================================
    try {
      klineProbe2State.partA.status = 'RUNNING';
      klineProbe2State.partA.startedAt = new Date().toISOString();

      let currentPushCollector: ((msg: {
        channel: string;
        symbol: string;
        data: {
          symbol: string;
          interval: string;
          t: number;
          o: number;
          h: number;
          l: number;
          c: number;
          q: number;
          a: number;
        };
        ts: number;
      }) => void) | null = null;

      let currentNonPushCollector: ((rec: NonPushWsMessageRecord) => void) | null = null;

      const sockA = await openWsWithHandlers(
        (msg) => {
          if (currentPushCollector) currentPushCollector(msg);
        },
        (rec) => {
          if (currentNonPushCollector) currentNonPushCollector(rec);
        }
      );

      // ----------------------------------------------------------------------
      // A1: Subscribe BTC_USDT on Hour4, Day1, Week1, Month1. Wait 10 s.
      // Send {"method":"unsub.kline","param":{"symbol":"BTC_USDT","interval":"Hour4"}}.
      // Wait 15 s. Report message count per interval in that window and EVERY non-push.kline message.
      // ----------------------------------------------------------------------
      const a1BaselineCounts: Record<string, number> = {
        Hour4: 0,
        Day1: 0,
        Week1: 0,
        Month1: 0,
      };
      const a1WindowCounts: Record<string, number> = {
        Hour4: 0,
        Day1: 0,
        Week1: 0,
        Month1: 0,
      };
      const a1NonPush: NonPushWsMessageRecord[] = [];

      currentPushCollector = (msg) => {
        if (msg.symbol === 'BTC_USDT' && msg.data?.interval in a1BaselineCounts) {
          a1BaselineCounts[msg.data.interval] += 1;
        }
      };
      currentNonPushCollector = (rec) => {
        a1NonPush.push(rec);
      };

      const a1SubSentAt = new Date().toISOString();
      for (const interval of PROBE_INTERVALS) {
        sockA.send(
          JSON.stringify({
            method: 'sub.kline',
            param: { symbol: 'BTC_USDT', interval },
          })
        );
      }

      await new Promise((r) => setTimeout(r, 10_000));

      // Switch collector to 15s post-unsub window and record all non-push messages from unsub onwards
      const a1PostUnsubNonPush: NonPushWsMessageRecord[] = [];
      currentPushCollector = (msg) => {
        if (msg.symbol === 'BTC_USDT' && msg.data?.interval in a1WindowCounts) {
          a1WindowCounts[msg.data.interval] += 1;
        }
      };
      currentNonPushCollector = (rec) => {
        a1PostUnsubNonPush.push(rec);
      };

      const a1UnsubPayload = {
        method: 'unsub.kline',
        param: { symbol: 'BTC_USDT', interval: 'Hour4' },
      };
      const a1UnsubSentAt = new Date().toISOString();
      sockA.send(JSON.stringify(a1UnsubPayload));

      await new Promise((r) => setTimeout(r, 15_000));
      currentPushCollector = null;
      currentNonPushCollector = null;

      const hour4StoppedInA1 = a1WindowCounts.Hour4 === 0;
      const otherThreeContinuedInA1 =
        a1WindowCounts.Day1 > 0 && a1WindowCounts.Week1 > 0 && a1WindowCounts.Month1 > 0;

      klineProbe2State.partA.A1 = {
        subSentAt: a1SubSentAt,
        baseline10sCountsByInterval: { ...a1BaselineCounts },
        unsubSentAt: a1UnsubSentAt,
        unsubPayloadSent: a1UnsubPayload,
        windowDurationSeconds: 15,
        messageCountPerInterval: { ...a1WindowCounts },
        nonPushKlineMessages: [...a1NonPush, ...a1PostUnsubNonPush],
        onlyHour4Stopped: hour4StoppedInA1 && otherThreeContinuedInA1,
        hour4Stopped: hour4StoppedInA1,
      };

      // ----------------------------------------------------------------------
      // A2: Only if A1 stopped Hour4: unsubscribe Day1, Week1 and Month1 the same way,
      // one at a time, 15 s each. Report counts.
      // ----------------------------------------------------------------------
      if (hour4StoppedInA1) {
        const a2Steps: NonNullable<Probe2State['partA']['A2']>['steps'] = [];
        for (const intervalToUnsub of ['Day1', 'Week1', 'Month1'] as const) {
          const stepCounts: Record<string, number> = {
            Hour4: 0,
            Day1: 0,
            Week1: 0,
            Month1: 0,
          };
          const stepNonPush: NonPushWsMessageRecord[] = [];
          currentPushCollector = (msg) => {
            if (msg.symbol === 'BTC_USDT' && msg.data?.interval in stepCounts) {
              stepCounts[msg.data.interval] += 1;
            }
          };
          currentNonPushCollector = (rec) => {
            stepNonPush.push(rec);
          };

          const payload = {
            method: 'unsub.kline',
            param: { symbol: 'BTC_USDT', interval: intervalToUnsub },
          };
          const sentAt = new Date().toISOString();
          sockA.send(JSON.stringify(payload));

          await new Promise((r) => setTimeout(r, 15_000));
          currentPushCollector = null;
          currentNonPushCollector = null;

          a2Steps.push({
            interval: intervalToUnsub,
            unsubSentAt: sentAt,
            unsubPayloadSent: payload,
            windowDurationSeconds: 15,
            messageCountPerInterval: { ...stepCounts },
            nonPushKlineMessages: stepNonPush,
            intervalStopped: stepCounts[intervalToUnsub] === 0,
          });
        }
        klineProbe2State.partA.A2 = {
          skippedBecauseA1DidNotStopHour4: false,
          steps: a2Steps,
        };
      } else {
        klineProbe2State.partA.A2 = {
          skippedBecauseA1DidNotStopHour4: true,
          steps: [],
        };
      }

      // ----------------------------------------------------------------------
      // A3: Subscribe SOL_USDT on Hour4 ONLY. Wait 10 s.
      // Send the documented symbol-only unsub. Wait 15 s. Report counts and raw replies.
      // ----------------------------------------------------------------------
      const a3PreUnsubCounts: Record<string, number> = {
        SOL_USDT_Hour4: 0,
        BTC_USDT_Hour4: 0,
        BTC_USDT_Day1: 0,
        BTC_USDT_Week1: 0,
        BTC_USDT_Month1: 0,
      };
      const a3PostUnsubCounts: Record<string, number> = {
        SOL_USDT_Hour4: 0,
        BTC_USDT_Hour4: 0,
        BTC_USDT_Day1: 0,
        BTC_USDT_Week1: 0,
        BTC_USDT_Month1: 0,
      };
      const a3NonPush: NonPushWsMessageRecord[] = [];

      currentPushCollector = (msg) => {
        const key = `${msg.symbol}_${msg.data?.interval}`;
        a3PreUnsubCounts[key] = (a3PreUnsubCounts[key] ?? 0) + 1;
      };
      currentNonPushCollector = (rec) => {
        a3NonPush.push(rec);
      };

      const a3SubPayload = {
        method: 'sub.kline',
        param: { symbol: 'SOL_USDT', interval: 'Hour4' },
      };
      const a3SubSentAt = new Date().toISOString();
      sockA.send(JSON.stringify(a3SubPayload));

      await new Promise((r) => setTimeout(r, 10_000));

      currentPushCollector = (msg) => {
        const key = `${msg.symbol}_${msg.data?.interval}`;
        a3PostUnsubCounts[key] = (a3PostUnsubCounts[key] ?? 0) + 1;
      };

      const a3UnsubPayload = {
        method: 'unsub.kline',
        param: { symbol: 'SOL_USDT' },
      };
      const a3UnsubSentAt = new Date().toISOString();
      sockA.send(JSON.stringify(a3UnsubPayload));

      await new Promise((r) => setTimeout(r, 15_000));
      currentPushCollector = null;
      currentNonPushCollector = null;

      const solHour4StoppedInA3 = a3PostUnsubCounts.SOL_USDT_Hour4 === 0;
      klineProbe2State.partA.A3 = {
        subSentAt: a3SubSentAt,
        subPayloadSent: a3SubPayload,
        countsDuring10sBeforeUnsub: { ...a3PreUnsubCounts },
        unsubSentAt: a3UnsubSentAt,
        unsubPayloadSent: a3UnsubPayload,
        windowDurationSeconds: 15,
        countsDuring15sAfterUnsub: { ...a3PostUnsubCounts },
        nonPushKlineMessages: a3NonPush,
        solHour4Stopped: solHour4StoppedInA3,
      };

      // ----------------------------------------------------------------------
      // A4: Resubscribe BTC_USDT on Hour4 only. Wait 10 s.
      // Report which intervals arrive and whether the counts look doubled.
      // ----------------------------------------------------------------------
      const a4CountsBtc: Record<string, number> = {
        Hour4: 0,
        Day1: 0,
        Week1: 0,
        Month1: 0,
      };
      const a4NonPush: NonPushWsMessageRecord[] = [];
      currentPushCollector = (msg) => {
        if (msg.symbol === 'BTC_USDT' && msg.data?.interval in a4CountsBtc) {
          a4CountsBtc[msg.data.interval] += 1;
        }
      };
      currentNonPushCollector = (rec) => {
        a4NonPush.push(rec);
      };

      const a4ResubPayload = {
        method: 'sub.kline',
        param: { symbol: 'BTC_USDT', interval: 'Hour4' },
      };
      const a4ResubSentAt = new Date().toISOString();
      sockA.send(JSON.stringify(a4ResubPayload));

      await new Promise((r) => setTimeout(r, 10_000));
      currentPushCollector = null;
      currentNonPushCollector = null;

      const a4ArrivedIntervals = PROBE_INTERVALS.filter((iv) => a4CountsBtc[iv] > 0);
      const a4OnlyHour4 =
        a4ArrivedIntervals.length === 1 && a4ArrivedIntervals[0] === 'Hour4';
      const a4LooksDoubled =
        a1BaselineCounts.Hour4 > 0 && a4CountsBtc.Hour4 >= a1BaselineCounts.Hour4 * 1.75;

      klineProbe2State.partA.A4 = {
        resubSentAt: a4ResubSentAt,
        resubPayloadSent: a4ResubPayload,
        windowDurationSeconds: 10,
        messageCountPerIntervalForBtc: { ...a4CountsBtc },
        intervalsArrivedForBtc: a4ArrivedIntervals,
        onlyHour4Arrived: a4OnlyHour4,
        baseline10sHour4CountFromA1: a1BaselineCounts.Hour4,
        resub10sHour4Count: a4CountsBtc.Hour4,
        countsLookDoubled: a4LooksDoubled,
        nonPushKlineMessages: a4NonPush,
      };

      // ----------------------------------------------------------------------
      // A5: Only if A1 and A3 both failed to stop anything: close the socket,
      // open a new one, subscribe BTC_USDT on Hour4 only for 10 s, report which intervals arrive.
      // ----------------------------------------------------------------------
      if (!hour4StoppedInA1 && !solHour4StoppedInA3) {
        const oldClosedAt = new Date().toISOString();
        await closeWsA();

        const a5CountsBtc: Record<string, number> = {
          Hour4: 0,
          Day1: 0,
          Week1: 0,
          Month1: 0,
        };
        const a5NonPush: NonPushWsMessageRecord[] = [];

        const sockA5 = await openWsWithHandlers(
          (msg) => {
            if (msg.symbol === 'BTC_USDT' && msg.data?.interval in a5CountsBtc) {
              a5CountsBtc[msg.data.interval] += 1;
            }
          },
          (rec) => {
            a5NonPush.push(rec);
          }
        );
        const newOpenedAt = new Date().toISOString();
        const a5SubPayload = {
          method: 'sub.kline',
          param: { symbol: 'BTC_USDT', interval: 'Hour4' },
        };
        const a5SubSentAt = new Date().toISOString();
        sockA5.send(JSON.stringify(a5SubPayload));

        await new Promise((r) => setTimeout(r, 10_000));
        await closeWsA();

        const a5Arrived = PROBE_INTERVALS.filter((iv) => a5CountsBtc[iv] > 0);
        klineProbe2State.partA.A5 = {
          skippedBecauseA1OrA3StoppedSomething: false,
          oldSocketClosedAt: oldClosedAt,
          newSocketOpenedAt: newOpenedAt,
          subSentAt: a5SubSentAt,
          subPayloadSent: a5SubPayload,
          windowDurationSeconds: 10,
          messageCountPerIntervalForBtc: { ...a5CountsBtc },
          intervalsArrivedForBtc: a5Arrived,
          nonPushKlineMessages: a5NonPush,
        };
      } else {
        await closeWsA();
        klineProbe2State.partA.A5 = {
          skippedBecauseA1OrA3StoppedSomething: true,
          oldSocketClosedAt: null,
          newSocketOpenedAt: null,
          subSentAt: null,
          subPayloadSent: null,
          windowDurationSeconds: null,
          messageCountPerIntervalForBtc: null,
          intervalsArrivedForBtc: null,
          nonPushKlineMessages: [],
        };
      }

      klineProbe2State.partA.completedAt = new Date().toISOString();
      klineProbe2State.partA.status = 'COMPLETED';
      if (klineProbe2State.status === 'RUNNING_PART_A') {
        klineProbe2State.status = 'WAITING_FOR_PART_B';
      }
    } catch (err) {
      await closeWsA();
      klineProbe2State.partA.status = 'ERROR';
      klineProbe2State.partA.completedAt = new Date().toISOString();
      klineProbe2State.error = err instanceof Error ? err.message : String(err);
    }
  }

  app.get('/api/v1/_test/kline-probe2', (_req, res) => {
    if (!probe2Started) {
      void runStep56KlineProbe2();
    }
    res.json(klineProbe2State);
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/kline-probe2
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: GET /api/v1/_test/klines-live (Step 5.6 Production)
  // ============================================================================
  app.get('/api/v1/_test/klines-live', async (_req, res) => {
    try {
      const nowMs = Date.now();
      const wsReadyState = mexcKlineWs ? mexcKlineWs.readyState : null;
      const wsReadyStateLabel =
        wsReadyState === WebSocket.OPEN
          ? 'OPEN'
          : wsReadyState === WebSocket.CONNECTING
            ? 'CONNECTING'
            : wsReadyState === WebSocket.CLOSING
              ? 'CLOSING'
              : wsReadyState === WebSocket.CLOSED
                ? 'CLOSED'
                : 'NULL';

      const subscribedPairsByInterval: Record<BackfillTimeframe, number> = {
        '4H': 0,
        D: 0,
        W: 0,
        M: 0,
      };
      for (const pairKey of subscribedKlinePairs) {
        const [, interval] = pairKey.split('|') as [string, MexcKlineInterval];
        const tf = mapMexcIntervalToTimeframe(interval);
        if (tf && tf in subscribedPairsByInterval) {
          subscribedPairsByInterval[tf] += 1;
        }
      }

      const lastPushTimePerInterval: Record<
        BackfillTimeframe,
        {
          lastPushIso: string | null;
          ageMs: number | null;
          ageSeconds: number | null;
        }
      > = {
        '4H': { lastPushIso: null, ageMs: null, ageSeconds: null },
        D: { lastPushIso: null, ageMs: null, ageSeconds: null },
        W: { lastPushIso: null, ageMs: null, ageSeconds: null },
        M: { lastPushIso: null, ageMs: null, ageSeconds: null },
      };

      const staleSymbolCountsPerInterval: Record<
        BackfillTimeframe,
        {
          staleCount: number;
          neverPushedCount: number;
          activeFreshCount: number;
          staleSymbolsSample: string[];
        }
      > = {
        '4H': { staleCount: 0, neverPushedCount: 0, activeFreshCount: 0, staleSymbolsSample: [] },
        D: { staleCount: 0, neverPushedCount: 0, activeFreshCount: 0, staleSymbolsSample: [] },
        W: { staleCount: 0, neverPushedCount: 0, activeFreshCount: 0, staleSymbolsSample: [] },
        M: { staleCount: 0, neverPushedCount: 0, activeFreshCount: 0, staleSymbolsSample: [] },
      };

      for (const tf of BACKFILL_TIMEFRAMES) {
        const lastTfMs = klineLastPushMsByTimeframe.get(tf) ?? null;
        if (lastTfMs !== null) {
          const ageMs = Math.max(0, nowMs - lastTfMs);
          lastPushTimePerInterval[tf] = {
            lastPushIso: new Date(lastTfMs).toISOString(),
            ageMs,
            ageSeconds: Math.round((ageMs / 1000) * 1000) / 1000,
          };
        }

        let staleCount = 0;
        let neverPushedCount = 0;
        let activeFreshCount = 0;
        const staleSample: string[] = [];

        for (const sym of trackedKlineSymbols) {
          const lastSymMs = klineLastPushMsBySymbolTimeframe.get(`${sym}|${tf}`);
          if (lastSymMs === undefined) {
            neverPushedCount += 1;
            staleCount += 1;
            if (staleSample.length < 20) staleSample.push(sym);
          } else if (nowMs - lastSymMs > KLINE_SYMBOL_STALE_AFTER_MS) {
            staleCount += 1;
            if (staleSample.length < 20) staleSample.push(sym);
          } else {
            activeFreshCount += 1;
          }
        }

        staleSymbolCountsPerInterval[tf] = {
          staleCount,
          neverPushedCount,
          activeFreshCount,
          staleSymbolsSample: staleSample,
        };
      }

      // BTC_USDT forming candles for 4H, D, W, M, 3M, 6M, 1Y
      const btcMeta = activeInstrumentsByMexcSymbol.get('BTC_USDT');
      const btcInstrumentId = btcMeta?.instrumentId ?? 'CRYPTO:BTC_USDT_PERP';
      const btcFormingDirect: Record<BackfillTimeframe, InMemoryFormingCandle | null> = {
        '4H': inMemoryFormingCandles.get('BTC_USDT|4H') ?? null,
        D: inMemoryFormingCandles.get('BTC_USDT|D') ?? null,
        W: inMemoryFormingCandles.get('BTC_USDT|W') ?? null,
        M: inMemoryFormingCandles.get('BTC_USDT|M') ?? null,
      };
      const btcFormingDerived = await computeLiveDerivedFormingCandles(
        btcInstrumentId,
        'BTC_USDT'
      );

      // Health status of all 7 KLINE rows plus PRICE_WS and DEPTH_WS
      const healthRes = await pool.query<{
        component: string;
        timeframe: string | null;
        health_state: string;
        provider_session_id: string | null;
        last_usable_event_at: string | null;
        reconnect_count: number;
        error_reason: string | null;
        recorded_at: string;
      }>(
        `
          SELECT
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
          FROM provider_health
          WHERE provider = 'MEXC'
            AND component IN (
              'KLINE_4H',
              'KLINE_D',
              'KLINE_W',
              'KLINE_M',
              'KLINE_3M',
              'KLINE_6M',
              'KLINE_1Y',
              'PRICE_WS',
              'DEPTH_WS'
            )
          ORDER BY component ASC
        `
      );

      const healthByComponent: Record<string, (typeof healthRes.rows)[number]> = {};
      for (const row of healthRes.rows) {
        healthByComponent[row.component] = row;
      }

      // Lock status
      const pgLocksRes = await pool.query<{
        locktype: string;
        objid: number;
        granted: boolean;
        pid: number;
      }>(
        `
          SELECT locktype, objid::int AS objid, granted, pid
          FROM pg_locks
          WHERE locktype = 'advisory' AND objid = $1
        `,
        [COLLECTOR_LOCK_ID]
      );

      const mem = process.memoryUsage();

      res.json({
        nowUtc: new Date(nowMs).toISOString(),
        socketState: {
          readyState: wsReadyState,
          readyStateLabel: wsReadyStateLabel,
          sessionId: mexcKlineCurrentSessionId,
          reconnectAttempts: mexcKlineReconnectAttempts,
          sessionCounter: mexcKlineSessionCounter,
          outboundQueueLength: klineWsOutboundQueue.length,
        },
        subscriptions: {
          trackedSymbolCount: trackedKlineSymbols.size,
          subscribedPairCountTotal: subscribedKlinePairs.size,
          expectedPairCountTotal: trackedKlineSymbols.size * 4,
          subscribedPairsPerInterval: subscribedPairsByInterval,
          subscribeCountSinceStart: klineTotalSubscribeSentCount,
          unsubscribeCountSinceStart: klineTotalUnsubscribeSentCount,
        },
        lastPushTimePerInterval,
        staleSymbolCounts: {
          thresholdSeconds: KLINE_SYMBOL_STALE_AFTER_MS / 1000,
          intervalStaleThresholdSeconds: KLINE_INTERVAL_STALE_AFTER_MS / 1000,
          byInterval: staleSymbolCountsPerInterval,
        },
        formingCandlesInMemoryCount: inMemoryFormingCandles.size,
        closeEventsCountTotal: klineCloseEventSeq,
        last50CloseEvents: klineRecentCloseEvents.slice(-50),
        pendingConfirmations: {
          activeQueueCount: klineCloseConfirmInFlightKeys.size,
          failedAfter3RetriesCount: klinePendingConfirmByPair.size,
          failedPairs: Array.from(klinePendingConfirmByPair.values()),
        },
        btcUsdtFormingCandles: {
          '4H': btcFormingDirect['4H'],
          D: btcFormingDirect.D,
          W: btcFormingDirect.W,
          M: btcFormingDirect.M,
          '3M': btcFormingDerived['3M'],
          '6M': btcFormingDerived['6M'],
          '1Y': btcFormingDerived['1Y'],
        },
        healthStatus: healthByComponent,
        lockStatus: {
          collectorActive,
          collectorBootstrapping,
          collectorLockHeldInProcess: Boolean(collectorLockClient),
          pgAdvisoryLockRows: pgLocksRes.rows,
        },
        memory: {
          rssBytes: mem.rss,
          rssMiB: Math.round((mem.rss / (1024 * 1024)) * 100) / 100,
          heapUsedMiB: Math.round((mem.heapUsed / (1024 * 1024)) * 100) / 100,
        },
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: GET /api/v1/_test/klines-live
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTES: Step 5.7 (/api/v1/_test/events-live & /api/v1/_test/events-selftest)
  // ============================================================================
  app.get('/api/v1/_test/events-live', async (_req, res) => {
    try {
      const nowMs = Date.now();

      // Counts of active events by timeframe and side (from in-memory activeEventsById)
      const activeCountsByTimeframeAndSide: Record<
        AllCandleTimeframe,
        { HIGH: number; LOW: number; total: number }
      > = {
        '4H': { HIGH: 0, LOW: 0, total: 0 },
        D: { HIGH: 0, LOW: 0, total: 0 },
        W: { HIGH: 0, LOW: 0, total: 0 },
        M: { HIGH: 0, LOW: 0, total: 0 },
        '3M': { HIGH: 0, LOW: 0, total: 0 },
        '6M': { HIGH: 0, LOW: 0, total: 0 },
        '1Y': { HIGH: 0, LOW: 0, total: 0 },
      };

      for (const ev of activeEventsById.values()) {
        const bucket = activeCountsByTimeframeAndSide[ev.timeframe];
        if (bucket) {
          bucket[ev.reference_side] += 1;
          bucket.total += 1;
        }
      }

      // Armed / unarmed counts across tracked symbols that have a cached reference candle
      let armedCountTotal = 0;
      let unarmedCountTotal = 0;
      const armedUnarmedByTimeframe: Record<
        AllCandleTimeframe,
        {
          HIGH: { armed: number; unarmed: number };
          LOW: { armed: number; unarmed: number };
        }
      > = {
        '4H': { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        D: { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        W: { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        M: { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        '3M': { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        '6M': { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
        '1Y': { HIGH: { armed: 0, unarmed: 0 }, LOW: { armed: 0, unarmed: 0 } },
      };

      for (const sym of trackedKlineSymbols) {
        const meta = activeInstrumentsByMexcSymbol.get(sym);
        if (!meta) continue;
        for (const tf of ALL_CANDLE_TIMEFRAMES) {
          const refKey = `${meta.instrumentId}|${tf}`;
          if (!referenceCandlesCache.has(refKey)) continue;
          for (const side of ['HIGH', 'LOW'] as const) {
            const st = crossDetectorStates.get(`${meta.instrumentId}|${tf}|${side}`);
            if (st?.armed) {
              armedCountTotal += 1;
              armedUnarmedByTimeframe[tf][side].armed += 1;
            } else {
              unarmedCountTotal += 1;
              armedUnarmedByTimeframe[tf][side].unarmed += 1;
            }
          }
        }
      }

      // Health status of PRICE_WS, DEPTH_WS, and all 7 KLINE_* rows
      const healthRes = await pool.query<{
        component: string;
        timeframe: string | null;
        health_state: string;
        provider_session_id: string | null;
        last_usable_event_at: string | null;
        reconnect_count: number;
        error_reason: string | null;
        recorded_at: string;
      }>(
        `
          SELECT
            component,
            timeframe,
            health_state,
            provider_session_id,
            last_usable_event_at,
            reconnect_count,
            error_reason,
            recorded_at
          FROM provider_health
          WHERE provider = 'MEXC'
            AND component IN (
              'PRICE_WS',
              'DEPTH_WS',
              'KLINE_4H',
              'KLINE_D',
              'KLINE_W',
              'KLINE_M',
              'KLINE_3M',
              'KLINE_6M',
              'KLINE_1Y'
            )
          ORDER BY component ASC
        `
      );

      const healthByComponent: Record<string, (typeof healthRes.rows)[number]> = {};
      for (const row of healthRes.rows) {
        healthByComponent[row.component] = row;
      }

      // Lock status
      const pgLocksRes = await pool.query<{
        locktype: string;
        objid: number;
        granted: boolean;
        pid: number;
      }>(
        `
          SELECT locktype, objid::int AS objid, granted, pid
          FROM pg_locks
          WHERE locktype = 'advisory' AND objid = $1
        `,
        [COLLECTOR_LOCK_ID]
      );

      const mem = process.memoryUsage();

      res.json({
        nowUtc: new Date(nowMs).toISOString(),
        trackedSymbolCount: trackedKlineSymbols.size,
        referenceCandlesCachedCount: referenceCandlesCache.size,
        activeEventsTotalInMemory: activeEventsById.size,
        activeEventsByTimeframeAndSide: activeCountsByTimeframeAndSide,
        armedUnarmedCounts: {
          armedTotal: armedCountTotal,
          unarmedTotal: unarmedCountTotal,
          byTimeframe: armedUnarmedByTimeframe,
        },
        pausedPairsCount: pausedCrossDetectionPairs.size,
        pausedPairs: Array.from(pausedCrossDetectionPairs.values()),
        last50Detections: recentDetectionsBuffer.slice(-50),
        last50Resolutions: recentResolutionsBuffer.slice(-50),
        sameLevelCount: sameLevelResolutionCount,
        overdueResolverState: { ...overdueResolverState },
        broadcastCounters: { ...eventBroadcastCounters },
        priceFeedDiagnostics: {
          subscribedDealSymbols: subscribedDealSymbols.size,
          dealSubscriptionAcks: mexcDealSubscriptionAckCount,
          dealSubscriptionErrors: mexcDealSubscriptionErrorCount,
          dealMessages: mexcDealMessageCount,
          lastDealMessageAt: mexcDealLastMessageAt,
        },
        dbWriteCounters: { ...eventDbWriteCounters },
        onConflictHits: eventDbWriteCounters.onConflictHits,
        healthStatus: healthByComponent,
        lockStatus: {
          collectorActive,
          collectorBootstrapping,
          collectorLockHeldInProcess: Boolean(collectorLockClient),
          pgAdvisoryLockRows: pgLocksRes.rows,
        },
        rss: {
          rssBytes: mem.rss,
          rssMiB: Math.round((mem.rss / (1024 * 1024)) * 100) / 100,
          heapUsedMiB: Math.round((mem.heapUsed / (1024 * 1024)) * 100) / 100,
        },
      });
    } catch (err) {
      res.status(500).json({
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });

  app.get('/api/v1/_test/events-selftest', (_req, res) => {
    interface SelfTestCase {
      caseId: string;
      description: string;
      input: unknown;
      expected: unknown;
      actual: unknown;
      pass: boolean;
    }

    const cases: SelfTestCase[] = [];

    // Case 1: HIGH cross up (inside tick arms -> tick above reference_high triggers CREATE_EVENT)
    {
      const s0: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      const step1 = evaluateTickCrossPure({
        side: 'HIGH',
        referenceLevel: 100,
        prevState: s0,
        newPrice: 99.5,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const step2 = evaluateTickCrossPure({
        side: 'HIGH',
        referenceLevel: 100,
        prevState: step1.nextState,
        newPrice: 100.25,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const expected = {
        step1Armed: true,
        step1Crossed: false,
        step1Action: 'NONE',
        step2Armed: false,
        step2Crossed: true,
        step2Action: 'CREATE_EVENT',
        step2NextRecrossCount: 0,
      };
      const actual = {
        step1Armed: step1.nextState.armed,
        step1Crossed: step1.crossed,
        step1Action: step1.action,
        step2Armed: step2.nextState.armed,
        step2Crossed: step2.crossed,
        step2Action: step2.action,
        step2NextRecrossCount: step2.nextRecrossCount,
      };
      cases.push({
        caseId: '1_HIGH_CROSS_UP',
        description: 'HIGH cross up: inside tick (99.5 <= 100) arms, next tick (100.25 > 100) crosses and creates event',
        input: { side: 'HIGH', referenceLevel: 100, ticks: [99.5, 100.25] },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 2: LOW cross down (inside tick arms -> tick below reference_low triggers CREATE_EVENT)
    {
      const s0: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      const step1 = evaluateTickCrossPure({
        side: 'LOW',
        referenceLevel: 50,
        prevState: s0,
        newPrice: 50.5,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const step2 = evaluateTickCrossPure({
        side: 'LOW',
        referenceLevel: 50,
        prevState: step1.nextState,
        newPrice: 49.8,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const expected = {
        step1Armed: true,
        step1Crossed: false,
        step1Action: 'NONE',
        step2Armed: false,
        step2Crossed: true,
        step2Action: 'CREATE_EVENT',
        step2NextRecrossCount: 0,
      };
      const actual = {
        step1Armed: step1.nextState.armed,
        step1Crossed: step1.crossed,
        step1Action: step1.action,
        step2Armed: step2.nextState.armed,
        step2Crossed: step2.crossed,
        step2Action: step2.action,
        step2NextRecrossCount: step2.nextRecrossCount,
      };
      cases.push({
        caseId: '2_LOW_CROSS_DOWN',
        description: 'LOW cross down: inside tick (50.5 >= 50) arms, next tick (49.8 < 50) crosses and creates event',
        input: { side: 'LOW', referenceLevel: 50, ticks: [50.5, 49.8] },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 3: Tick exactly on level (no cross for both HIGH and LOW)
    {
      const highArmed: PureCrossDetectorState = { armed: true, lastTickPrice: 99 };
      const highOnLevel = evaluateTickCrossPure({
        side: 'HIGH',
        referenceLevel: 100,
        prevState: highArmed,
        newPrice: 100,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const lowArmed: PureCrossDetectorState = { armed: true, lastTickPrice: 51 };
      const lowOnLevel = evaluateTickCrossPure({
        side: 'LOW',
        referenceLevel: 50,
        prevState: lowArmed,
        newPrice: 50,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const expected = {
        highCrossed: false,
        highAction: 'NONE',
        highRemainsArmed: true,
        lowCrossed: false,
        lowAction: 'NONE',
        lowRemainsArmed: true,
      };
      const actual = {
        highCrossed: highOnLevel.crossed,
        highAction: highOnLevel.action,
        highRemainsArmed: highOnLevel.nextState.armed,
        lowCrossed: lowOnLevel.crossed,
        lowAction: lowOnLevel.action,
        lowRemainsArmed: lowOnLevel.nextState.armed,
      };
      cases.push({
        caseId: '3_TICK_EXACTLY_ON_LEVEL',
        description: 'Tick exactly on reference level (100 for HIGH, 50 for LOW) is not a cross and stays armed',
        input: {
          high: { referenceLevel: 100, prevTick: 99, newPrice: 100 },
          low: { referenceLevel: 50, prevTick: 51, newPrice: 50 },
        },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 4: First tick beyond level while unarmed (no event, stays unarmed)
    {
      const s0: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      const highBeyond = evaluateTickCrossPure({
        side: 'HIGH',
        referenceLevel: 100,
        prevState: s0,
        newPrice: 105,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const lowBeyond = evaluateTickCrossPure({
        side: 'LOW',
        referenceLevel: 50,
        prevState: s0,
        newPrice: 45,
        hasActiveEvent: false,
        currentRecrossCount: 0,
      });
      const expected = {
        highCrossed: false,
        highAction: 'NONE',
        highArmed: false,
        lowCrossed: false,
        lowAction: 'NONE',
        lowArmed: false,
      };
      const actual = {
        highCrossed: highBeyond.crossed,
        highAction: highBeyond.action,
        highArmed: highBeyond.nextState.armed,
        lowCrossed: lowBeyond.crossed,
        lowAction: lowBeyond.action,
        lowArmed: lowBeyond.nextState.armed,
      };
      cases.push({
        caseId: '4_FIRST_TICK_BEYOND_WHILE_UNARMED',
        description: 'First tick already beyond level while unarmed does not trigger an event and remains unarmed',
        input: {
          high: { armed: false, referenceLevel: 100, newPrice: 105 },
          low: { armed: false, referenceLevel: 50, newPrice: 45 },
        },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 5: Recross after going back inside (recross_count + 1, no second event)
    {
      let state: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      let hasEvent = false;
      let recrossCount = 0;
      const actions: string[] = [];

      // Tick 1: inside (98) -> arms
      // Tick 2: cross (101) -> creates event (recross=0)
      // Tick 3: still outside (102) -> no cross (unarmed)
      // Tick 4: back inside (99) -> re-arms
      // Tick 5: cross again (103) -> increments recross (recross=1), no second event
      for (const tick of [98, 101, 102, 99, 103]) {
        const resStep = evaluateTickCrossPure({
          side: 'HIGH',
          referenceLevel: 100,
          prevState: state,
          newPrice: tick,
          hasActiveEvent: hasEvent,
          currentRecrossCount: recrossCount,
        });
        state = resStep.nextState;
        actions.push(resStep.action);
        if (resStep.action === 'CREATE_EVENT') {
          hasEvent = true;
        } else if (resStep.action === 'INCREMENT_RECROSS') {
          recrossCount = resStep.nextRecrossCount;
        }
      }

      const expected = {
        actions: ['NONE', 'CREATE_EVENT', 'NONE', 'NONE', 'INCREMENT_RECROSS'],
        finalHasEvent: true,
        finalRecrossCount: 1,
      };
      const actual = {
        actions,
        finalHasEvent: hasEvent,
        finalRecrossCount: recrossCount,
      };
      cases.push({
        caseId: '5_RECROSS_AFTER_GOING_BACK_INSIDE',
        description: 'Recross after going back inside increments recross_count by 1 and never creates a second event',
        input: { side: 'HIGH', referenceLevel: 100, ticks: [98, 101, 102, 99, 103] },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 6: Both High and Low in one candle (independent state machines)
    {
      let highState: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      let lowState: PureCrossDetectorState = { armed: false, lastTickPrice: null };
      let highEventCreated = false;
      let lowEventCreated = false;
      const referenceHigh = 110;
      const referenceLow = 90;

      // Ticks within one candle: 100 (arms both) -> 112 (HIGH cross) -> 100 (arms HIGH) -> 88 (LOW cross)
      for (const tick of [100, 112, 100, 88]) {
        const hOut = evaluateTickCrossPure({
          side: 'HIGH',
          referenceLevel: referenceHigh,
          prevState: highState,
          newPrice: tick,
          hasActiveEvent: highEventCreated,
          currentRecrossCount: 0,
        });
        highState = hOut.nextState;
        if (hOut.action === 'CREATE_EVENT') highEventCreated = true;

        const lOut = evaluateTickCrossPure({
          side: 'LOW',
          referenceLevel: referenceLow,
          prevState: lowState,
          newPrice: tick,
          hasActiveEvent: lowEventCreated,
          currentRecrossCount: 0,
        });
        lowState = lOut.nextState;
        if (lOut.action === 'CREATE_EVENT') lowEventCreated = true;
      }

      const expected = { highEventCreated: true, lowEventCreated: true };
      const actual = { highEventCreated, lowEventCreated };
      cases.push({
        caseId: '6_BOTH_HIGH_AND_LOW_IN_ONE_CANDLE',
        description: 'One forming candle can independently trigger both a HIGH event and a LOW event',
        input: { referenceHigh: 110, referenceLow: 90, ticks: [100, 112, 100, 88] },
        expected,
        actual,
        pass: JSON.stringify(expected) === JSON.stringify(actual),
      });
    }

    // Case 7: Close above/below/equal level for HIGH and LOW (BREAK, SWEEP, SAME_LEVEL for all)
    {
      const outcomes = {
        highCloseAbove: classifyEventOutcomePure('HIGH', 100, 101),
        highCloseBelow: classifyEventOutcomePure('HIGH', 100, 99),
        highCloseEqual: classifyEventOutcomePure('HIGH', 100, 100),
        lowCloseBelow: classifyEventOutcomePure('LOW', 50, 49),
        lowCloseAbove: classifyEventOutcomePure('LOW', 50, 51),
        lowCloseEqual: classifyEventOutcomePure('LOW', 50, 50),
      };
      const expected = {
        highCloseAbove: 'HIGH BREAK',
        highCloseBelow: 'HIGH SWEEP',
        highCloseEqual: 'SAME_LEVEL',
        lowCloseBelow: 'LOW BREAK',
        lowCloseAbove: 'LOW SWEEP',
        lowCloseEqual: 'SAME_LEVEL',
      };
      cases.push({
        caseId: '7_OUTCOME_CLASSIFICATION_ALL_6_CASES',
        description: 'Outcome classification for HIGH and LOW when close is above, below, or equal to reference_level',
        input: {
          high: { level: 100, closes: [101, 99, 100] },
          low: { level: 50, closes: [49, 51, 50] },
        },
        expected,
        actual: outcomes,
        pass: JSON.stringify(expected) === JSON.stringify(outcomes),
      });
    }

    const allPass = cases.every((c) => c.pass);
    res.json({
      allPass,
      totalCases: cases.length,
      passedCases: cases.filter((c) => c.pass).length,
      failedCases: cases.filter((c) => !c.pass).length,
      cases,
    });
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTES: Step 5.7
  // ============================================================================

  // ============================================================================
  // TEMPORARY TEST ROUTE: Step 5.9 Gap Repair Engine (/api/v1/_test/gap-repair & /api/v1/_test/reconcile)
  // ============================================================================
  app.all(['/api/v1/_test/gap-repair', '/api/v1/_test/reconcile'], async (req, res) => {
    try {
      const mode = (req.body?.mode || req.query.mode || 'repair') as 'detect' | 'repair' | 'selftest';
      const instrumentId = (req.body?.instrumentId || req.query.instrumentId) as string | undefined;
      const timeframe = (req.body?.timeframe || req.query.timeframe) as BackfillTimeframe | undefined;
      const ignoreSpacing =
        req.body?.ignoreSpacing === true ||
        req.query.ignoreSpacing === 'true' ||
        req.query.force === 'true' ||
        req.body?.force === true;
      const maxGaps = req.query.maxGaps || req.body?.maxGaps ? Number(req.query.maxGaps || req.body?.maxGaps) : undefined;
      const inFlightDelayMs = req.body?.inFlightDelayMs || req.query.inFlightDelayMs
        ? Number(req.body?.inFlightDelayMs || req.query.inFlightDelayMs)
        : undefined;

      const candlesBeforeRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candles;');
      const gapsBeforeRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candle_gaps;');

      if (mode === 'detect') {
        const detection = await detectTrackedCandleGaps(pool, instrumentId);
        const candlesAfterRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candles;');
        const gapsAfterRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candle_gaps;');
        const gapsListRes = await pool.query<GapRecord>(
          `SELECT * FROM candle_gaps ORDER BY timeframe, instrument_id, gap_start_open_time ASC;`
        );
        return res.json({
          ok: true,
          mode: 'detect',
          detection: {
            ...detection,
            gapsNew: detection.insertedGapsCount,
          },
          counts: {
            candlesBefore: Number(candlesBeforeRes.rows[0].count),
            candlesAfter: Number(candlesAfterRes.rows[0].count),
            candleDiff: Number(candlesAfterRes.rows[0].count) - Number(candlesBeforeRes.rows[0].count),
            gapsBefore: Number(gapsBeforeRes.rows[0].count),
            gapsAfter: Number(gapsAfterRes.rows[0].count),
          },
          gapsTotal: Number(gapsAfterRes.rows[0].count),
          gaps: gapsListRes.rows.map((g) => ({
            gapId: g.gap_id,
            instrumentId: g.instrument_id,
            timeframe: g.timeframe,
            start: new Date(g.gap_start_open_time).toISOString(),
            end: new Date(g.gap_end_open_time).toISOString(),
            missing: g.missing_candle_count,
            status: g.status,
            attempts: g.repair_attempt_count,
            lastAttemptAt: g.last_attempt_at ? new Date(g.last_attempt_at).toISOString() : null,
            lastExchange: g.last_attempt_exchange,
            notes: g.notes,
          })),
        });
      }

      if (mode === 'selftest') {
        const client = await connectWithLagDiagnostics();
        const removeClientErrorListener = attachScannerPgClientError(client);
        try {
          await client.query('BEGIN');

          const gapRes = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE instrument_id = 'CRYPTO:BTW_USDT_PERP' AND timeframe = 'W' AND status = 'OPEN' LIMIT 1;`
          );
          if (gapRes.rows.length === 0) {
            await client.query('ROLLBACK');
            return res.status(404).json({ ok: false, error: 'BTW_USDT_PERP W gap not found in OPEN state' });
          }
          const targetGap = gapRes.rows[0];
          const gapStartMs = new Date(targetGap.gap_start_open_time).getTime();
          const wMs = 7 * 86400 * 1000;

          const fakeBar1: NormalizedKlineBar = {
            openTimeMs: gapStartMs,
            closeTimeMs: gapStartMs + wMs,
            openPrice: 0.05,
            highPrice: 0.06,
            lowPrice: 0.04,
            closePrice: 0.055,
            volumeContracts: 1000,
            turnoverUsd: 55,
            isCompleted: true,
            source: 'MEXC',
          };
          const fakeBar2: NormalizedKlineBar = {
            openTimeMs: gapStartMs + wMs,
            closeTimeMs: gapStartMs + 2 * wMs,
            openPrice: 0.055,
            highPrice: 0.07,
            lowPrice: 0.05,
            closePrice: 0.065,
            volumeContracts: 1200,
            turnoverUsd: 78,
            isCompleted: true,
            source: 'MEXC',
          };

          const testCases: Record<string, any> = {};

          // (a) Full fill: both inserted, row REPAIRED
          await client.query('SAVEPOINT sp_a;');
          const resA = await repairEligibleCandleGaps(
            { instrumentId: 'CRYPTO:BTW_USDT_PERP', timeframe: 'W', ignoreSpacing: true },
            {
              fetchBars: async () => [fakeBar1, fakeBar2],
              client,
            }
          );
          const gapRowA = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE gap_id = $1::bigint;`,
            [targetGap.gap_id]
          );
          testCases['a_full_fill'] = {
            pass:
              resA.repairedGapsCount === 1 &&
              resA.candlesInsertedTotal === 2 &&
              gapRowA.rows[0].status === 'REPAIRED',
            candlesInserted: resA.candlesInsertedTotal,
            gapStatus: gapRowA.rows[0].status,
            repairSource: gapRowA.rows[0].repair_source,
            attempts: gapRowA.rows[0].repair_attempt_count,
            notes: gapRowA.rows[0].notes,
          };
          await client.query('ROLLBACK TO SAVEPOINT sp_a;');

          // (b) Partial fill: 1 of 2, old row REPAIRED with partial note, 1 new row with 0 attempts
          await client.query('SAVEPOINT sp_b;');
          const resB = await repairEligibleCandleGaps(
            { instrumentId: 'CRYPTO:BTW_USDT_PERP', timeframe: 'W', ignoreSpacing: true },
            {
              fetchBars: async () => [fakeBar1],
              client,
            }
          );
          const oldRowB = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE gap_id = $1::bigint;`,
            [targetGap.gap_id]
          );
          const newRowsB = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE instrument_id = 'CRYPTO:BTW_USDT_PERP' AND timeframe = 'W' AND gap_id != $1::bigint ORDER BY gap_id DESC;`,
            [targetGap.gap_id]
          );
          testCases['b_partial_fill'] = {
            pass:
              resB.repairedGapsCount === 1 &&
              resB.candlesInsertedTotal === 1 &&
              oldRowB.rows[0].status === 'REPAIRED' &&
              (oldRowB.rows[0].notes?.includes('partial: 1 of 2 filled') ?? false) &&
              newRowsB.rows.length === 1 &&
              newRowsB.rows[0].repair_attempt_count === 0 &&
              newRowsB.rows[0].status === 'OPEN',
            candlesInserted: resB.candlesInsertedTotal,
            oldRowStatus: oldRowB.rows[0].status,
            oldRowNotes: oldRowB.rows[0].notes,
            newRowCount: newRowsB.rows.length,
            newRowAttempts: newRowsB.rows[0]?.repair_attempt_count,
            newRowStatus: newRowsB.rows[0]?.status,
            newRowMissing: newRowsB.rows[0]?.missing_candle_count,
          };
          await client.query('ROLLBACK TO SAVEPOINT sp_b;');

          // (c) Empty list: attempt counted, row stays OPEN
          await client.query('SAVEPOINT sp_c;');
          const resC = await repairEligibleCandleGaps(
            { instrumentId: 'CRYPTO:BTW_USDT_PERP', timeframe: 'W', ignoreSpacing: true },
            {
              fetchBars: async () => [],
              client,
            }
          );
          const gapRowC = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE gap_id = $1::bigint;`,
            [targetGap.gap_id]
          );
          testCases['c_empty_list'] = {
            pass:
              resC.attemptedGapsCount === 1 &&
              gapRowC.rows[0].repair_attempt_count === targetGap.repair_attempt_count + 1 &&
              gapRowC.rows[0].status === 'OPEN',
            attemptedCount: resC.attemptedGapsCount,
            attemptCountBefore: targetGap.repair_attempt_count,
            attemptCountAfter: gapRowC.rows[0].repair_attempt_count,
            gapStatus: gapRowC.rows[0].status,
          };
          await client.query('ROLLBACK TO SAVEPOINT sp_c;');

          // (d) Null (error): attempt NOT counted
          await client.query('SAVEPOINT sp_d;');
          const resD = await repairEligibleCandleGaps(
            { instrumentId: 'CRYPTO:BTW_USDT_PERP', timeframe: 'W', ignoreSpacing: true },
            {
              fetchBars: async () => null,
              client,
            }
          );
          const gapRowD = await client.query<GapRecord>(
            `SELECT * FROM candle_gaps WHERE gap_id = $1::bigint;`,
            [targetGap.gap_id]
          );
          testCases['d_null_error'] = {
            pass:
              gapRowD.rows[0].repair_attempt_count === targetGap.repair_attempt_count &&
              gapRowD.rows[0].status === 'OPEN',
            attemptCountBefore: targetGap.repair_attempt_count,
            attemptCountAfter: gapRowD.rows[0].repair_attempt_count,
            gapStatus: gapRowD.rows[0].status,
            notes: gapRowD.rows[0].notes,
          };
          await client.query('ROLLBACK TO SAVEPOINT sp_d;');

          // (e) Fake bar for an already stored candle: stored candle unchanged
          await client.query('SAVEPOINT sp_e;');
          const storedCandleRes = await client.query<{
            candle_open_time: Date;
            candle_close_time: Date;
            open_price: string;
            high_price: string;
            low_price: string;
            close_price: string;
          }>(
            `SELECT candle_open_time, candle_close_time, open_price::text, high_price::text, low_price::text, close_price::text
             FROM candles
             WHERE instrument_id = 'CRYPTO:BTW_USDT_PERP' AND timeframe = 'W' AND candle_open_time < $1
             ORDER BY candle_open_time DESC LIMIT 1;`,
            [targetGap.gap_start_open_time]
          );
          const storedCandle = storedCandleRes.rows[0];
          const storedOpenMs = new Date(storedCandle.candle_open_time).getTime();
          const storedCloseMs = new Date(storedCandle.candle_close_time).getTime();
          const originalOpenPrice = Number(storedCandle.open_price);

          const fakeConflictingBar: NormalizedKlineBar = {
            openTimeMs: storedOpenMs,
            closeTimeMs: storedCloseMs,
            openPrice: 999999.99,
            highPrice: 999999.99,
            lowPrice: 999999.99,
            closePrice: 999999.99,
            volumeContracts: 9999,
            turnoverUsd: 9999,
            isCompleted: true,
            source: 'MEXC',
          };

          const resE = await repairEligibleCandleGaps(
            { instrumentId: 'CRYPTO:BTW_USDT_PERP', timeframe: 'W', ignoreSpacing: true },
            {
              fetchBars: async () => [fakeConflictingBar],
              client,
            }
          );
          const storedCandleAfterRes = await client.query<{ open_price: string }>(
            `SELECT open_price::text FROM candles WHERE instrument_id = 'CRYPTO:BTW_USDT_PERP' AND timeframe = 'W' AND candle_open_time = $1;`,
            [storedCandle.candle_open_time]
          );
          const priceAfter = Number(storedCandleAfterRes.rows[0].open_price);
          testCases['e_stored_candle_immutable'] = {
            pass: resE.candlesInsertedTotal === 0 && priceAfter === originalOpenPrice && priceAfter !== 999999.99,
            candlesInserted: resE.candlesInsertedTotal,
            originalPrice: originalOpenPrice,
            priceAfter,
            immutable: priceAfter === originalOpenPrice,
          };
          await client.query('ROLLBACK TO SAVEPOINT sp_e;');

          await client.query('ROLLBACK;');

          const candlesFinalRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candles;');
          const gapsFinalRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candle_gaps;');
          const candlesUnchanged = Number(candlesFinalRes.rows[0].count) === Number(candlesBeforeRes.rows[0].count);
          const gapsUnchanged = Number(gapsFinalRes.rows[0].count) === Number(gapsBeforeRes.rows[0].count);

          return res.json({
            ok: true,
            mode: 'selftest',
            allPassed: Object.values(testCases).every((c: any) => c.pass) && candlesUnchanged && gapsUnchanged,
            testCases,
            rollbackVerification: {
              candlesBefore: Number(candlesBeforeRes.rows[0].count),
              candlesAfter: Number(candlesFinalRes.rows[0].count),
              candlesUnchanged,
              gapsBefore: Number(gapsBeforeRes.rows[0].count),
              gapsAfter: Number(gapsFinalRes.rows[0].count),
              gapsUnchanged,
            },
          });
        } catch (selftestErr) {
          await client.query('ROLLBACK').catch(() => { });
          throw selftestErr;
        } finally {
          removeClientErrorListener();
          client.release();
        }
      }

      // Mode: 'repair'
      if (!instrumentId) {
        return res.status(400).json({
          ok: false,
          error: 'mode repair requires instrumentId',
        });
      }

      if (isGapReconcileInProgress) {
        return res.status(409).json({
          ok: false,
          inFlight: true,
          error: 'Gap reconciliation is already in progress',
        });
      }

      isGapReconcileInProgress = true;
      try {
        if (inFlightDelayMs && inFlightDelayMs > 0) {
          await new Promise((r) => setTimeout(r, inFlightDelayMs));
        }

        const detection = await detectTrackedCandleGaps(pool, instrumentId);
        const repair = await repairEligibleCandleGaps({
          instrumentId,
          timeframe,
          ignoreSpacing,
          maxGaps,
        });

        const candlesAfterRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candles;');
        const gapsAfterRes = await pool.query<{ count: string }>('SELECT COUNT(*)::text AS count FROM candle_gaps;');
        const gapsListRes = await pool.query<GapRecord>(
          `SELECT * FROM candle_gaps WHERE instrument_id = $1 ORDER BY timeframe, gap_start_open_time ASC;`,
          [instrumentId]
        );

        return res.json({
          ok: true,
          mode: 'repair',
          instrumentId,
          timeframe: timeframe ?? null,
          ignoreSpacing,
          detection,
          repair: {
            eligibleGapsCount: repair.eligibleGapsCount,
            skippedNotEligible: repair.skippedNotEligibleCount,
            attemptedGapsCount: repair.attemptedGapsCount,
            repairedGapsCount: repair.repairedGapsCount,
            unrecoverableGapsCount: repair.unrecoverableGapsCount,
            stillOpenGapsCount: repair.stillOpenGapsCount,
            candlesInsertedTotal: repair.candlesInsertedTotal,
            rebuiltDerivedInstrumentCount: repair.rebuiltDerivedInstrumentCount,
            stoppedOn429: repair.stoppedOn429,
          },
          counts: {
            candlesBefore: Number(candlesBeforeRes.rows[0].count),
            candlesAfter: Number(candlesAfterRes.rows[0].count),
            candleDiff: Number(candlesAfterRes.rows[0].count) - Number(candlesBeforeRes.rows[0].count),
            gapsBefore: Number(gapsBeforeRes.rows[0].count),
            gapsAfter: Number(gapsAfterRes.rows[0].count),
          },
          gaps: gapsListRes.rows.map((g) => ({
            gapId: g.gap_id,
            instrumentId: g.instrument_id,
            timeframe: g.timeframe,
            start: new Date(g.gap_start_open_time).toISOString(),
            end: new Date(g.gap_end_open_time).toISOString(),
            missing: g.missing_candle_count,
            status: g.status,
            attempts: g.repair_attempt_count,
            lastAttemptAt: g.last_attempt_at ? new Date(g.last_attempt_at).toISOString() : null,
            lastExchange: g.last_attempt_exchange,
            notes: g.notes,
          })),
        });
      } finally {
        isGapReconcileInProgress = false;
      }
    } catch (err) {
      res.status(500).json({
        ok: false,
        error: err instanceof Error ? err.message : String(err),
      });
    }
  });
  // ============================================================================
  // END TEMPORARY TEST ROUTE: Step 5.9 Gap Repair Engine
  // ============================================================================

  // Return JSON for legacy endpoints and ensure unmatched /api/* requests never return HTML
  app.get(['/api/orderbook', '/api/trades'], (_req, res) => {
    res.json([]);
  });

  app.all('/api/*', (_req, res) => {
    res.status(404).json({ error: 'Endpoint not found' });
  });

  const server = http.createServer(app);

  if (process.env.NODE_ENV !== 'production') {
    const vite = await createViteServer({
      server: { middlewareMode: true, hmr: { server } },
      appType: 'spa',
    });
    app.use(vite.middlewares);
  } else {
    const distPath = path.join(process.cwd(), 'dist');
    app.use(express.static(distPath));
    app.get('*', (_req, res) => {
      res.sendFile(path.join(distPath, 'index.html'));
    });
  }

  server.on('upgrade', (request, socket, head) => {
    const pathname = new URL(request.url ?? '/', `http://${request.headers.host ?? 'localhost'}`)
      .pathname;

    if (pathname === WS_PATH) {
      wss.handleUpgrade(request, socket, head, (ws) => {
        wss.emit('connection', ws, request);
      });
    }
  });

  server.listen(PORT, '0.0.0.0', () => {
    console.log(`Server listening on http://0.0.0.0:${PORT}`);
    bootstrapTiingoFxFeed(pool);
    void bootstrapCollector();
  });
}

startServer();
