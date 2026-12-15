import { WebSocket } from 'ws';
import type { Pool, PoolClient } from 'pg';
import { processFxQuote, recoverFxCatalog } from './fxEventService.ts';

export type FxInstrumentKind = 'FX_PAIR' | 'SPOT_METAL';

export interface FxInstrument {
  instrumentId: string;
  symbol: string;
  displayName: string;
  baseCurrency: string;
  quoteCurrency: string;
  tiingoSymbol: string;
  marketType: 'FOREX';
  kind: FxInstrumentKind;
}

export interface TiingoFxQuote {
  instrumentId: string;
  symbol: string;
  tiingoSymbol: string;
  bidPrice: number;
  askPrice: number;
  midPrice: number;
  bidSize: number | null;
  askSize: number | null;
  quoteTimestamp: string;
  receivedAt: string;
}

export type TiingoFxFeedStatus = 'DISABLED' | 'CONNECTING' | 'CONNECTED' | 'SUBSCRIBED' | 'DEGRADED';

const FX_PAIRS = [
  'EURUSD', 'GBPUSD', 'AUDUSD', 'NZDUSD', 'USDCAD', 'USDCHF', 'USDJPY',
  'EURGBP', 'EURJPY', 'EURCHF', 'EURCAD', 'EURAUD', 'EURNZD',
  'GBPJPY', 'GBPCHF', 'GBPCAD', 'GBPAUD', 'GBPNZD',
  'AUDJPY', 'AUDCHF', 'AUDCAD', 'AUDNZD',
  'NZDJPY', 'NZDCHF', 'NZDCAD',
  'CADJPY', 'CADCHF',
  'CHFJPY',
] as const;

const catalog: readonly FxInstrument[] = Object.freeze([
  ...FX_PAIRS.map((symbol): FxInstrument => ({
    instrumentId: `FOREX:${symbol.slice(0, 3)}_${symbol.slice(3)}`,
    symbol,
    displayName: `${symbol.slice(0, 3)}/${symbol.slice(3)}`,
    baseCurrency: symbol.slice(0, 3),
    quoteCurrency: symbol.slice(3),
    tiingoSymbol: symbol.toLowerCase(),
    marketType: 'FOREX',
    kind: 'FX_PAIR',
  })),
  {
    instrumentId: 'FOREX:XAU_USD',
    symbol: 'XAUUSD',
    displayName: 'XAU/USD (Gold)',
    baseCurrency: 'XAU',
    quoteCurrency: 'USD',
    tiingoSymbol: 'xauusd',
    marketType: 'FOREX',
    kind: 'SPOT_METAL',
  },
]);

const instrumentByTiingoSymbol = new Map(catalog.map((instrument) => [instrument.tiingoSymbol, instrument]));
const latestFxQuotes = new Map<string, TiingoFxQuote>();
const TIINGO_FX_WS_URL = 'wss://api.tiingo.com/fx';
const MAX_RECONNECT_DELAY_MS = 30_000;
const TIINGO_FX_ADVISORY_LOCK_ID = 104730;
const TIINGO_FX_LOCK_RETRY_MS = 15_000;

let fxSocket: WebSocket | null = null;
let fxReconnectTimer: NodeJS.Timeout | null = null;
let fxReconnectAttempts = 0;
let fxFeedStarted = false;
let fxFeedStatus: TiingoFxFeedStatus = 'DISABLED';
let fxLastHeartbeatAt: string | null = null;
let fxLastMessageAt: string | null = null;
let fxLastError: string | null = null;
let fxLockClient: PoolClient | null = null;
let fxLockPool: Pool | null = null;
let fxLockRetryTimer: NodeJS.Timeout | null = null;
const fxQuoteProcessingByInstrument = new Map<string, Promise<void>>();

export function getFxInstrumentCatalog(): readonly FxInstrument[] {
  return catalog;
}

function numberOrNull(value: unknown): number | null {
  if (typeof value === 'number' && Number.isFinite(value)) return value;
  if (typeof value === 'string' && value.trim() !== '') {
    const parsed = Number(value);
    return Number.isFinite(parsed) ? parsed : null;
  }
  return null;
}

export function normalizeTiingoFxQuote(rawMessage: unknown, receivedAt = new Date()): TiingoFxQuote[] {
  if (typeof rawMessage !== 'object' || rawMessage === null || Array.isArray(rawMessage)) return [];
  const message = rawMessage as Record<string, unknown>;
  if (message.service !== 'fx' || message.messageType !== 'A' || !Array.isArray(message.data)) return [];

  const data = message.data;
  const rows: unknown[][] = data.length > 0 && Array.isArray(data[0])
    ? data.filter(Array.isArray) as unknown[][]
    : [data];
  const receivedAtIso = receivedAt.toISOString();
  const normalized: TiingoFxQuote[] = [];

  for (const row of rows) {
    if (row[0] !== 'Q' || typeof row[1] !== 'string' || typeof row[2] !== 'string') continue;
    const instrument = instrumentByTiingoSymbol.get(row[1].trim().toLowerCase());
    const quoteTimeMs = Date.parse(row[2]);
    const bidPrice = numberOrNull(row[4]);
    const reportedMidPrice = numberOrNull(row[5]);
    const askPrice = numberOrNull(row[7]);
    if (!instrument || !Number.isFinite(quoteTimeMs) || bidPrice === null || askPrice === null) continue;
    if (bidPrice <= 0 || askPrice <= 0 || askPrice < bidPrice) continue;

    const midPrice = reportedMidPrice ?? (bidPrice + askPrice) / 2;
    if (!Number.isFinite(midPrice) || midPrice <= 0 || midPrice < bidPrice || midPrice > askPrice) continue;

    normalized.push({
      instrumentId: instrument.instrumentId,
      symbol: instrument.symbol,
      tiingoSymbol: instrument.tiingoSymbol,
      bidPrice,
      askPrice,
      midPrice,
      bidSize: numberOrNull(row[3]),
      askSize: numberOrNull(row[6]),
      quoteTimestamp: new Date(quoteTimeMs).toISOString(),
      receivedAt: receivedAtIso,
    });
  }

  return normalized;
}

export function acceptFxQuote(quote: TiingoFxQuote): boolean {
  const instrument = instrumentByTiingoSymbol.get(quote.tiingoSymbol);
  if (!instrument || instrument.instrumentId !== quote.instrumentId || quote.symbol !== instrument.symbol) return false;
  const quoteTimeMs = Date.parse(quote.quoteTimestamp);
  if (!Number.isFinite(quoteTimeMs)) return false;
  if (!Number.isFinite(quote.bidPrice) || !Number.isFinite(quote.askPrice) || !Number.isFinite(quote.midPrice)) return false;
  if (quote.bidPrice <= 0 || quote.askPrice < quote.bidPrice || quote.midPrice < quote.bidPrice || quote.midPrice > quote.askPrice) return false;

  const previous = latestFxQuotes.get(instrument.instrumentId);
  if (previous && Date.parse(previous.quoteTimestamp) > quoteTimeMs) return false;

  latestFxQuotes.set(instrument.instrumentId, quote);
  return true;
}

export function getLatestFxQuote(instrumentId: string): TiingoFxQuote | null {
  return latestFxQuotes.get(instrumentId) ?? null;
}

function queueFxQuoteForEventProcessing(quote: TiingoFxQuote): void {
  const pool = fxLockPool;
  const instrument = instrumentByTiingoSymbol.get(quote.tiingoSymbol);
  if (!pool || !instrument || instrument.instrumentId !== quote.instrumentId) return;
  const previous = fxQuoteProcessingByInstrument.get(quote.instrumentId) ?? Promise.resolve();
  const next = previous
    .catch(() => undefined)
    .then(() => processFxQuote(pool, instrument, quote))
    .then(() => undefined)
    .catch((error) => {
      const message = error instanceof Error ? error.message : String(error);
      console.warn(`[TiingoFX] Event processing failed instrument=${instrument.symbol} error=${message}`);
    });
  fxQuoteProcessingByInstrument.set(quote.instrumentId, next);
  void next.finally(() => {
    if (fxQuoteProcessingByInstrument.get(quote.instrumentId) === next) {
      fxQuoteProcessingByInstrument.delete(quote.instrumentId);
    }
  });
}

function decodeTiingoMessage(data: Buffer | ArrayBuffer | Buffer[]): Record<string, unknown> | null {
  try {
    const text = typeof data === 'string'
      ? data
      : Buffer.isBuffer(data)
        ? data.toString('utf8')
        : Array.isArray(data)
          ? Buffer.concat(data).toString('utf8')
            : Buffer.from(data).toString('utf8');
    const parsed: unknown = JSON.parse(text);
    return typeof parsed === 'object' && parsed !== null && !Array.isArray(parsed)
      ? parsed as Record<string, unknown>
      : null;
  } catch {
    return null;
  }
}

export function handleTiingoFxFeedControlMessage(message: Record<string, unknown>): boolean {
  const now = new Date().toISOString();
  const kind = message.messageType;

  if (kind === 'H') {
    fxLastHeartbeatAt = now;
    fxLastMessageAt = now;
    if (fxFeedStatus !== 'SUBSCRIBED') fxFeedStatus = 'CONNECTED';
    return true;
  }

  if (kind === 'I') {
    fxLastMessageAt = now;
    const response = typeof message.response === 'object' && message.response !== null
      ? message.response as Record<string, unknown>
      : {};
    if (response.code === 200) {
      fxFeedStatus = 'SUBSCRIBED';
      fxReconnectAttempts = 0;
      fxLastError = null;
    } else if (response.code !== undefined) {
      fxFeedStatus = 'DEGRADED';
      fxLastError = typeof response.message === 'string' ? response.message : 'Tiingo subscription was rejected';
    }
    return true;
  }

  if (kind === 'E') {
    fxLastMessageAt = now;
    fxFeedStatus = 'DEGRADED';
    const response = typeof message.response === 'object' && message.response !== null
      ? message.response as Record<string, unknown>
      : {};
    fxLastError = typeof response.message === 'string' ? response.message : 'Tiingo returned a feed error';
    return true;
  }

  return false;
}

function scheduleTiingoFxReconnect(token: string): void {
  if (!fxFeedStarted || fxReconnectTimer) return;
  fxFeedStatus = 'DEGRADED';
  fxReconnectAttempts += 1;
  const baseDelay = Math.min(1_000 * (2 ** Math.min(fxReconnectAttempts - 1, 5)), MAX_RECONNECT_DELAY_MS);
  const jitteredDelay = Math.round(baseDelay * (0.8 + Math.random() * 0.4));
  fxReconnectTimer = setTimeout(() => {
    fxReconnectTimer = null;
    connectTiingoFxFeed(token);
  }, jitteredDelay);
  fxReconnectTimer.unref?.();
}

export function connectTiingoFxFeed(token: string): void {
  if (!fxFeedStarted || fxSocket?.readyState === WebSocket.CONNECTING || fxSocket?.readyState === WebSocket.OPEN) return;

  fxFeedStatus = 'CONNECTING';
  fxLastError = null;
  let socketError: string | null = null;
  const socket = new WebSocket(TIINGO_FX_WS_URL, { handshakeTimeout: 15_000 });
  fxSocket = socket;

  socket.on('open', () => {
    if (fxSocket !== socket || !fxFeedStarted) {
      socket.close();
      return;
    }
    fxFeedStatus = 'CONNECTED';
    socket.send(JSON.stringify({
      eventName: 'subscribe',
      authorization: token,
      eventData: {
        thresholdLevel: 4,
        tickers: catalog.map((instrument) => instrument.tiingoSymbol),
      },
    }));
  });

  socket.on('message', (data) => {
    if (fxSocket !== socket) return;
    const message = decodeTiingoMessage(data);
    if (!message) {
      fxLastError = 'Tiingo sent an unreadable message';
      return;
    }
    fxLastMessageAt = new Date().toISOString();
    if (handleTiingoFxFeedControlMessage(message)) return;
    for (const quote of normalizeTiingoFxQuote(message)) {
      if (acceptFxQuote(quote)) queueFxQuoteForEventProcessing(quote);
    }
  });

  socket.on('error', (error) => {
    if (fxSocket !== socket) return;
    fxFeedStatus = 'DEGRADED';
    socketError = error.message;
    fxLastError = `Tiingo WebSocket error: ${error.message}`;
    console.warn(`[TiingoFX] WebSocket error: ${error.message}`);
  });

  socket.on('close', (code, reason) => {
    if (fxSocket !== socket) return;
    fxSocket = null;
    if (!fxFeedStarted) return;
    const closeReason = reason.toString('utf8').trim();
    const closeDetail = closeReason ? `: ${closeReason}` : '';
    // Keep the preceding socket error, which is usually more useful than the
    // generic abnormal-close code emitted immediately afterward.
    fxLastError = socketError
      ? `Tiingo WebSocket error: ${socketError}; closed (${code})${closeDetail}`
      : `Tiingo WebSocket closed (${code})${closeDetail}`;
    console.warn(`[TiingoFX] WebSocket closed code=${code}${closeReason ? ` reason=${closeReason}` : ''}${socketError ? ` prior_error=${socketError}` : ''}`);
    scheduleTiingoFxReconnect(token);
  });
}

export function startTiingoFxFeed(): TiingoFxFeedStatus {
  const token = process.env.TIINGO_API_TOKEN?.trim();
  if (!token) {
    fxFeedStatus = 'DISABLED';
    console.info('[TiingoFX] Feed disabled: TIINGO_API_TOKEN is not configured.');
    return fxFeedStatus;
  }
  if (fxFeedStarted) return fxFeedStatus;

  fxFeedStarted = true;
  connectTiingoFxFeed(token);
  console.info(`[TiingoFX] Feed starting for ${catalog.length} instruments on FX Interbank.`);
  return fxFeedStatus;
}

function scheduleTiingoFxLockRetry(): void {
  if (!fxLockPool || fxLockRetryTimer || !process.env.TIINGO_API_TOKEN?.trim()) return;
  fxLockRetryTimer = setTimeout(() => {
    fxLockRetryTimer = null;
    void acquireTiingoFxSingletonLock();
  }, TIINGO_FX_LOCK_RETRY_MS);
  fxLockRetryTimer.unref?.();
}

async function acquireTiingoFxSingletonLock(): Promise<void> {
  if (!fxLockPool || fxLockClient || fxFeedStarted) return;
  let client: PoolClient | null = null;
  try {
    client = await fxLockPool.connect();
    const lockResult = await client.query<{ acquired: boolean }>(
      'SELECT pg_try_advisory_lock($1) AS acquired',
      [TIINGO_FX_ADVISORY_LOCK_ID],
    );
    if (!lockResult.rows[0]?.acquired) {
      client.release();
      console.info('[TiingoFX] Another app instance owns the FX feed; retrying later.');
      scheduleTiingoFxLockRetry();
      return;
    }

    fxLockClient = client;
    client.on('error', () => {
      if (fxLockClient !== client) return;
      fxLockClient = null;
      client?.release(true);
      fxFeedStarted = false;
      const socket = fxSocket;
      fxSocket = null;
      if (socket && socket.readyState < WebSocket.CLOSING) socket.close();
      fxFeedStatus = 'DEGRADED';
      fxLastError = 'Tiingo FX singleton lock connection was lost';
      scheduleTiingoFxLockRetry();
    });
    startTiingoFxFeed();
    void recoverFxCatalog(fxLockPool, catalog);
  } catch {
    if (client && fxLockClient !== client) client.release(true);
    fxFeedStatus = 'DEGRADED';
    fxLastError = 'Could not acquire the Tiingo FX singleton lock';
    scheduleTiingoFxLockRetry();
  }
}

export function bootstrapTiingoFxFeed(pool: Pool): void {
  if (!process.env.TIINGO_API_TOKEN?.trim()) {
    startTiingoFxFeed();
    return;
  }
  fxLockPool = pool;
  void acquireTiingoFxSingletonLock();
}

export async function stopTiingoFxFeed(): Promise<void> {
  fxFeedStarted = false;
  if (fxReconnectTimer) clearTimeout(fxReconnectTimer);
  fxReconnectTimer = null;
  if (fxLockRetryTimer) clearTimeout(fxLockRetryTimer);
  fxLockRetryTimer = null;
  const socket = fxSocket;
  fxSocket = null;
  if (socket && socket.readyState < WebSocket.CLOSING) socket.close();
  fxFeedStatus = 'DISABLED';
  const lockClient = fxLockClient;
  fxLockClient = null;
  if (lockClient) {
    try {
      await lockClient.query('SELECT pg_advisory_unlock($1)', [TIINGO_FX_ADVISORY_LOCK_ID]);
      lockClient.release();
    } catch {
      lockClient.release(true);
    }
  }
}

export function getTiingoFxFeedSnapshot(): {
  status: TiingoFxFeedStatus;
  instrumentCount: number;
  quotedInstrumentCount: number;
  lastHeartbeatAt: string | null;
  lastMessageAt: string | null;
  lastError: string | null;
} {
  return {
    status: fxFeedStatus,
    instrumentCount: catalog.length,
    quotedInstrumentCount: latestFxQuotes.size,
    lastHeartbeatAt: fxLastHeartbeatAt,
    lastMessageAt: fxLastMessageAt,
    lastError: fxLastError,
  };
}
