/**
 * 5.9W.2a: Binance WebSocket connection manager skeleton (no streams).
 *
 * Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
 *  - 12: routed URL per category (decision 16), 200-stream cap per connection,
 *        subscribe pacer ~5/sec (test value; doc limit 10 incoming msgs/sec/connection),
 *        planned reconnect before the 24 h connection limit.
 *  - 13: reconnect policy identical to MEXC (exponential backoff 1s-30s,
 *        UNAVAILABLE after 5 consecutive failures).
 *  - 16: base URL wss://fstream.binance.com with routed paths; depth on /public,
 *        kline and price on /market; unrouted URLs are not used.
 *
 * IDLE BY DEFAULT: this module opens no socket until BinanceWsManager.start() is
 * called and is not wired into the collector in 5.9W.2a. Stream handlers arrive
 * in 5.9W.2b (kline), 5.9W.2c (price) and 5.9W.2d (depth).
 */

import { WebSocket } from 'ws';

// ---- Decision 16: base URL and routed paths ----
export const BINANCE_WS_BASE_URL = 'wss://fstream.binance.com';
export type BinanceStreamCategory = 'public' | 'market';
export const BINANCE_STREAM_ROUTES: Record<BinanceStreamCategory, string> = {
  public: '/public', // depth
  market: '/market', // kline, price
};

// ---- Decision 12: stream cap per connection and subscribe pacing ----
export const BINANCE_STREAM_CAP_PER_CONNECTION = 200;
// TEST VALUE (decision 12): Binance limit is 10 incoming messages per second
// per connection; the pacer stays at 5 to leave room for pong and control messages.
export const BINANCE_SUBSCRIBE_PACING_PER_SEC = 5;

// ---- Decision 13: reconnect policy, identical to MEXC ----
export const BINANCE_WS_BACKOFF_BASE_MS = 1_000;
export const BINANCE_WS_BACKOFF_MAX_MS = 30_000;
export const BINANCE_WS_UNAVAILABLE_FAILURE_THRESHOLD = 5;

// ---- Decision 12: planned reconnect before the 24 h connection limit ----
export const BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS = 24 * 60 * 60 * 1000;

// ---- Ping/pong (Binance server pings every 3 min; pong must arrive within 10 min) ----
export const BINANCE_WS_PING_INTERVAL_MS = 3 * 60 * 1000;
export const BINANCE_WS_PONG_TIMEOUT_MS = 10 * 60 * 1000;

export type BinanceConnectionHealth =
  | 'IDLE'
  | 'CONNECTING'
  | 'CONNECTED'
  | 'RECOVERING'
  | 'UNAVAILABLE';

export interface BinanceConnectionStatus {
  category: BinanceStreamCategory;
  connectionIndex: number;
  url: string;
  health: BinanceConnectionHealth;
  connected: boolean;
  streamCount: number;
  reconnectCount: number;
  consecutiveFailures: number;
  lastError: string | null;
  connectedAtMs: number | null;
  plannedReconnectAtMs: number | null;
  nextReconnectAtMs: number | null;
}

export interface BinanceWsManagerStatus {
  started: boolean;
  baseUrl: string;
  totalStreamCount: number;
  connections: BinanceConnectionStatus[];
}

// Receives every parsed inbound frame (no-op by default; 5.9W.2b attaches the
// kline handler). Frames arrive as {"stream":...,"data":...} on combined routes.
export type BinanceRawMessageHandler = (frame: unknown) => void;
export interface BinanceStreamFrameHandler {
  streams: ReadonlySet<string>;
  handler: BinanceRawMessageHandler;
}

export function dispatchBinanceStreamFrame(
  frame: unknown,
  handlers: Iterable<BinanceStreamFrameHandler>,
  onError: (error: unknown) => void = (error) => console.error('[BinanceWsManager] frame handler failed:', error),
): void {
  if (!frame || typeof frame !== 'object') return;
  const stream = (frame as { stream?: unknown }).stream;
  if (typeof stream !== 'string') return;
  for (const registration of handlers) {
    if (!registration.streams.has(stream)) continue;
    try {
      registration.handler(frame);
    } catch (error) {
      onError(error);
    }
  }
}
export interface BinanceConnectionLifecycleEvent {
  event: 'open' | 'close';
  category: BinanceStreamCategory;
  connectionIndex: number;
  streams: string[];
}
export type BinanceConnectionLifecycleHandler = (event: BinanceConnectionLifecycleEvent) => void;

let binanceSubscribeIdCounter = 0;

/**
 * One routed WebSocket connection for a category (public or market).
 * Holds up to BINANCE_STREAM_CAP_PER_CONNECTION streams, sends subscribe /
 * unsubscribe messages through a 5/sec pacer, mirrors the MEXC reconnect
 * policy and performs the planned reconnect before the 24 h limit.
 */
export class BinanceConnection {
  readonly category: BinanceStreamCategory;
  readonly connectionIndex: number;
  readonly url: string;

  health: BinanceConnectionHealth = 'IDLE';
  streamCount = 0;
  reconnectCount = 0;
  consecutiveFailures = 0;
  lastError: string | null = null;
  connectedAtMs: number | null = null;
  plannedReconnectAtMs: number | null = null;
  nextReconnectAtMs: number | null = null;

  private ws: WebSocket | null = null;
  private assignedStreams = new Set<string>();
  private outboundQueue: string[] = [];
  private pacerTimer: ReturnType<typeof setInterval> | null = null;
  private pingTimer: ReturnType<typeof setInterval> | null = null;
  private pongTimeout: ReturnType<typeof setTimeout> | null = null;
  private plannedTimer: ReturnType<typeof setTimeout> | null = null;
  private reconnectTimeout: ReturnType<typeof setTimeout> | null = null;
  private plannedClose = false;
  private destroyed = false;
  private rawMessageHandler: BinanceRawMessageHandler | null = null;
  private lifecycleHandler: BinanceConnectionLifecycleHandler | null = null;

  constructor(
    category: BinanceStreamCategory,
    connectionIndex: number,
    url: string,
    private readonly plannedReconnectMs: number = BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS
  ) {
    this.category = category;
    this.connectionIndex = connectionIndex;
    this.url = url;
  }

  get isFull(): boolean {
    return this.assignedStreams.size >= BINANCE_STREAM_CAP_PER_CONNECTION;
  }

  subscribe(stream: string): void {
    if (this.assignedStreams.has(stream)) return;
    this.assignedStreams.add(stream);
    this.streamCount = this.assignedStreams.size;
    this.queueMessage('SUBSCRIBE', stream);
  }

  unsubscribe(stream: string): void {
    if (!this.assignedStreams.has(stream)) return;
    this.assignedStreams.delete(stream);
    this.streamCount = this.assignedStreams.size;
    this.queueMessage('UNSUBSCRIBE', stream);
  }

  hasStream(stream: string): boolean {
    return this.assignedStreams.has(stream);
  }

  connect(): void {
    if (this.destroyed) return;
    this.health = 'CONNECTING';
    this.connectedAtMs = null;
    this.plannedReconnectAtMs = null;

    let ws: WebSocket;
    try {
      ws = new WebSocket(this.url);
    } catch (err) {
      const reason = err instanceof Error ? err.message : 'connection creation failed';
      this.lastError = reason;
      this.scheduleReconnect(`connection creation failed: ${reason}`);
      return;
    }
    this.ws = ws;

    ws.on('open', () => {
      this.health = 'CONNECTED';
      this.connectedAtMs = Date.now();
      this.lastError = null;

      // Resubscribe everything on connect/reconnect (mirrors the MEXC K-line WS)
      this.outboundQueue.length = 0;
      for (const stream of this.assignedStreams) {
        this.queueMessage('SUBSCRIBE', stream);
      }

      this.startHeartbeat();
      this.startPlannedReconnectTimer();
      this.notifyLifecycle('open');
    });

    // 5.9W.2a skeleton: no stream handling yet (handlers arrive in 2b-2d).
    // The first inbound frame resets consecutiveFailures, mirroring MEXC, which
    // resets its reconnect counter on the first usable event rather than on
    // open (server.ts:2613 depth, 5338 price, 6741 kline).
    ws.on('message', (rawData) => {
      this.consecutiveFailures = 0;
      this.notifyRawMessage(rawData);
    });

    // Binance server sends ping frames; respond with pong promptly
    ws.on('ping', () => {
      try {
        ws.pong();
      } catch {
        /* handled by the close event */
      }
    });

    ws.on('pong', () => {
      if (this.pongTimeout) {
        clearTimeout(this.pongTimeout);
        this.pongTimeout = null;
      }
    });

    ws.on('error', (err: Error) => {
      this.lastError = err.message;
    });

    ws.on('close', (code: number, reasonBuf: Buffer) => {
      this.notifyLifecycle('close');
      this.clearTimers();
      const reason =
        reasonBuf && reasonBuf.length > 0 ? reasonBuf.toString() : `close code ${code}`;

      if (this.plannedClose) {
        // Decision 12: planned swap before the 24 h limit, not a failure
        this.plannedClose = false;
        this.reconnectCount += 1;
        this.health = 'CONNECTING';
        this.ws = null;
        this.connect();
        return;
      }

      this.ws = null;
      this.scheduleReconnect(`disconnected: ${reason}`);
    });
  }

  private queueMessage(method: 'SUBSCRIBE' | 'UNSUBSCRIBE', stream: string): void {
    binanceSubscribeIdCounter += 1;
    this.outboundQueue.push(
      JSON.stringify({ method, params: [stream], id: binanceSubscribeIdCounter })
    );
    this.startPacer();
  }

  private startPacer(): void {
    if (this.pacerTimer || this.outboundQueue.length === 0) return;
    this.pacerTimer = setInterval(() => {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
      const batch = this.outboundQueue.splice(0, BINANCE_SUBSCRIBE_PACING_PER_SEC);
      for (const message of batch) {
        if (!this.ws || this.ws.readyState !== WebSocket.OPEN) break;
        try {
          this.ws.send(message);
        } catch {
          break;
        }
      }
      if (this.outboundQueue.length === 0) {
        if (this.pacerTimer) clearInterval(this.pacerTimer);
        this.pacerTimer = null;
      }
    }, 1000);
  }

  private startHeartbeat(): void {
    this.clearHeartbeat();
    this.pingTimer = setInterval(() => {
      if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
      try {
        this.ws.ping();
        if (this.pongTimeout) clearTimeout(this.pongTimeout);
        this.pongTimeout = setTimeout(() => {
          this.lastError = `no pong within ${BINANCE_WS_PONG_TIMEOUT_MS}ms`;
          try {
            this.ws?.terminate();
          } catch {
            /* handled by the close event */
          }
        }, BINANCE_WS_PONG_TIMEOUT_MS);
      } catch {
        /* handled by the close event */
      }
    }, BINANCE_WS_PING_INTERVAL_MS);
  }

  private startPlannedReconnectTimer(): void {
    this.clearPlannedReconnectTimer();
    this.plannedReconnectAtMs = Date.now() + this.plannedReconnectMs;
    this.plannedTimer = setTimeout(() => {
      this.plannedReconnectAtMs = null;
      // Decision 12: planned reconnect before the 24 h connection limit
      this.plannedClose = true;
      try {
        this.ws?.close(1000, 'planned reconnect');
      } catch {
        this.ws?.terminate();
      }
    }, this.plannedReconnectMs);
  }

  /**
   * Reconnect policy identical to MEXC (decision 13): attempts increment,
   * health becomes RECOVERING and UNAVAILABLE after 5 consecutive failures,
   * delay = min(base * 2^(attempts - 1), 30 s). Mirrors
   * scheduleMexcDepthWsReconnect (server.ts:2439-2479) without touching it.
   */
  private scheduleReconnect(reason: string): void {
    if (this.destroyed) return;
    if (this.reconnectTimeout) return;

    this.consecutiveFailures += 1;
    this.reconnectCount += 1;
    this.health =
      this.consecutiveFailures >= BINANCE_WS_UNAVAILABLE_FAILURE_THRESHOLD
        ? 'UNAVAILABLE'
        : 'RECOVERING';

    const delayMs = Math.min(
      BINANCE_WS_BACKOFF_BASE_MS * Math.pow(2, this.consecutiveFailures - 1),
      BINANCE_WS_BACKOFF_MAX_MS
    );
    this.nextReconnectAtMs = Date.now() + delayMs;

    this.reconnectTimeout = setTimeout(() => {
      this.reconnectTimeout = null;
      this.nextReconnectAtMs = null;
      this.connect();
    }, delayMs);
    void reason;
  }

  destroy(): void {
    this.destroyed = true;
    this.clearTimers();
    if (this.reconnectTimeout) {
      clearTimeout(this.reconnectTimeout);
      this.reconnectTimeout = null;
    }
    try {
      this.ws?.terminate();
    } catch {
      /* ignore */
    }
    this.ws = null;
    this.health = 'IDLE';
    this.connectedAtMs = null;
    this.plannedReconnectAtMs = null;
    this.nextReconnectAtMs = null;
  }

  // TEST-ONLY (5.9W.2a simulated test): force an abnormal disconnect.
  forceDisconnectForTest(): void {
    try {
      this.ws?.terminate();
    } catch {
      /* ignore */
    }
  }

  // 5.9W.2b: receives parsed inbound frames for stream handling (kline/price/depth).
  setRawMessageHandler(handler: BinanceRawMessageHandler | null): void {
    this.rawMessageHandler = handler;
  }

  setLifecycleHandler(handler: BinanceConnectionLifecycleHandler | null): void {
    this.lifecycleHandler = handler;
  }

  reconnectForStream(): void {
    if (!this.ws || this.ws.readyState !== WebSocket.OPEN) return;
    this.lastError = 'depth stream requested reconnect';
    this.ws.terminate();
  }

  private notifyLifecycle(event: 'open' | 'close'): void {
    try {
      this.lifecycleHandler?.({
        event,
        category: this.category,
        connectionIndex: this.connectionIndex,
        streams: [...this.assignedStreams],
      });
    } catch {
      // Lifecycle observers must not interrupt socket management.
    }
  }

  private notifyRawMessage(rawData: { toString(): string }): void {
    if (!this.rawMessageHandler) return;
    try {
      this.rawMessageHandler(JSON.parse(rawData.toString()));
    } catch {
      // Never let handler or parse errors kill the socket
    }
  }

  getStatus(): BinanceConnectionStatus {
    return {
      category: this.category,
      connectionIndex: this.connectionIndex,
      url: this.url,
      health: this.health,
      connected: this.health === 'CONNECTED',
      streamCount: this.streamCount,
      reconnectCount: this.reconnectCount,
      consecutiveFailures: this.consecutiveFailures,
      lastError: this.lastError,
      connectedAtMs: this.connectedAtMs,
      plannedReconnectAtMs: this.plannedReconnectAtMs,
      nextReconnectAtMs: this.nextReconnectAtMs,
    };
  }

  private clearHeartbeat(): void {
    if (this.pingTimer) {
      clearInterval(this.pingTimer);
      this.pingTimer = null;
    }
    if (this.pongTimeout) {
      clearTimeout(this.pongTimeout);
      this.pongTimeout = null;
    }
  }

  private clearPlannedReconnectTimer(): void {
    if (this.plannedTimer) {
      clearTimeout(this.plannedTimer);
      this.plannedTimer = null;
    }
  }

  private clearTimers(): void {
    this.clearHeartbeat();
    this.clearPlannedReconnectTimer();
    if (this.pacerTimer) {
      clearInterval(this.pacerTimer);
      this.pacerTimer = null;
    }
  }
}

/**
 * Manages routed Binance connections per category. Streams are assigned to the
 * first connection of their category with spare capacity; when every connection
 * is full a new one is created (decision 12: cap 200 per connection).
 *
 * IDLE BY DEFAULT: nothing connects until start() and the first subscribe().
 */
export class BinanceWsManager {
  private started = false;
  private baseUrl = BINANCE_WS_BASE_URL;
  private plannedReconnectMs = BINANCE_WS_PLANNED_RECONNECT_BEFORE_MS;
  private connections: BinanceConnection[] = [];
  private nextIndexByCategory: Record<BinanceStreamCategory, number> = { public: 0, market: 0 };
  private pendingRawMessageHandler: BinanceRawMessageHandler | null = null;
  private pendingLifecycleHandler: BinanceConnectionLifecycleHandler | null = null;
  private readonly streamFrameHandlers = new Map<symbol, BinanceStreamFrameHandler>();
  private readonly dispatchRawMessage: BinanceRawMessageHandler = (frame) => {
    if (this.pendingRawMessageHandler) {
      try {
        this.pendingRawMessageHandler(frame);
      } catch (error) {
        console.error('[BinanceWsManager] default frame handler failed:', error);
      }
    }
    dispatchBinanceStreamFrame(frame, this.streamFrameHandlers.values());
  };

  start(): void {
    if (this.started) return;
    this.started = true;
  }

  stop(): void {
    for (const connection of this.connections) {
      connection.destroy();
    }
    this.connections = [];
    this.nextIndexByCategory = { public: 0, market: 0 };
    this.started = false;
    this.streamFrameHandlers.clear();
    this.pendingRawMessageHandler = null;
    this.pendingLifecycleHandler = null;
  }

  // 5.9W.2b: attach one handler for all categories (applies to existing and
  // future connections). Pass null to detach.
  setRawMessageHandler(handler: BinanceRawMessageHandler | null): void {
    this.pendingRawMessageHandler = handler;
    for (const connection of this.connections) {
      connection.setRawMessageHandler(this.dispatchRawMessage);
    }
  }

  registerStreamFrameHandler(streams: readonly string[], handler: BinanceRawMessageHandler): () => void {
    const token = Symbol('binance-stream-frame-handler');
    this.streamFrameHandlers.set(token, { streams: new Set(streams), handler });
    for (const connection of this.connections) connection.setRawMessageHandler(this.dispatchRawMessage);
    return () => { this.streamFrameHandlers.delete(token); };
  }

  setConnectionLifecycleHandler(handler: BinanceConnectionLifecycleHandler | null): void {
    this.pendingLifecycleHandler = handler;
    for (const connection of this.connections) connection.setLifecycleHandler(handler);
  }

  reconnect(category: BinanceStreamCategory, stream: string): void {
    for (const connection of this.connections) {
      if (connection.category === category && connection.hasStream(stream)) {
        connection.reconnectForStream();
        return;
      }
    }
  }

  subscribe(category: BinanceStreamCategory, stream: string): void {
    if (!this.started) {
      console.warn('[BinanceWsManager] subscribe ignored: manager is not started');
      return;
    }
    this.pickOrCreateConnection(category).subscribe(stream);
  }

  unsubscribe(category: BinanceStreamCategory, stream: string): void {
    for (const connection of this.connections) {
      if (connection.category === category && connection.hasStream(stream)) {
        connection.unsubscribe(stream);
        return;
      }
    }
  }

  getStatus(): BinanceWsManagerStatus {
    const connections = this.connections.map((connection) => connection.getStatus());
    return {
      started: this.started,
      baseUrl: this.baseUrl,
      totalStreamCount: connections.reduce((sum, c) => sum + c.streamCount, 0),
      connections,
    };
  }

  getConnectionStatuses(): BinanceConnectionStatus[] {
    return this.getStatus().connections;
  }

  // TEST-ONLY (5.9W.2a simulated test): point the base URL at a local mock server.
  setBaseUrlForTest(url: string): void {
    if (this.started && this.connections.length > 0) {
      console.warn('[BinanceWsManager] setBaseUrlForTest ignored: connections already exist');
      return;
    }
    this.baseUrl = url;
  }

  // TEST-ONLY (5.9W.2a simulated test): shorten the planned reconnect interval.
  setPlannedReconnectIntervalForTest(ms: number): void {
    if (ms < 1000) {
      console.warn('[BinanceWsManager] setPlannedReconnectIntervalForTest ignored: below 1000ms');
      return;
    }
    this.plannedReconnectMs = ms;
  }

  // TEST-ONLY (5.9W.2a simulated test): force abnormal disconnects on all connections.
  forceDisconnectForTest(): void {
    for (const connection of this.connections) {
      connection.forceDisconnectForTest();
    }
  }

  private pickOrCreateConnection(category: BinanceStreamCategory): BinanceConnection {
    for (const connection of this.connections) {
      if (connection.category === category && !connection.isFull) return connection;
    }
    const connectionIndex = this.nextIndexByCategory[category];
    this.nextIndexByCategory[category] += 1;
    const connection = new BinanceConnection(
      category,
      connectionIndex,
      `${this.baseUrl}${BINANCE_STREAM_ROUTES[category]}`,
      this.plannedReconnectMs
    );
    connection.setRawMessageHandler(this.dispatchRawMessage);
    if (this.pendingLifecycleHandler) connection.setLifecycleHandler(this.pendingLifecycleHandler);
    this.connections.push(connection);
    connection.connect();
    return connection;
  }
}

// Idle singleton: no timers and no sockets are created by importing this module.
export const binanceWsManager = new BinanceWsManager();

// Small status function: connected, stream count, reconnect count, last error.
export function getBinanceWsManagerStatus(): BinanceWsManagerStatus {
  return binanceWsManager.getStatus();
}

// =====================================================================================
// 5.9W.2c: Binance price stream on the /market route (USD-M <symbol>@ticker).
//
// Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
//  - 10: streams only for instruments with a binance_symbol and fallback
//        eligibility; instruments without them are UNAVAILABLE while BINANCE
//        is primary.
//  - 12/13: subscribe pacing (~5/sec), the 200-stream cap per connection and
//        the MEXC-identical reconnect policy all live in BinanceWsManager
//        above, so price streams inherit them unchanged.
//  - 16: price streams ride the /market route.
//  - 17: live price source is BINANCE under manual primary, BINANCE_FALLBACK
//        only on automatic failover.
//
// Source: official Binance USD-M Futures WebSocket docs, "Individual Symbol
// Ticker Streams": Stream Name <symbol>@ticker ("24hr rolling window ticker
// statistics for a single symbol. These are NOT the statistics of the UTC day,
// but a 24hr rolling window for the previous 24hrs."), Update Speed 500 ms for
// an individual symbol (1000 ms for the all-market !ticker@arr variant).
// Payload (combined stream on /market): {"stream":"<sym>@ticker","data":{
//   e:"24hrTicker", E, s, p, P, w, c, Q, o, h, l, v, q, O, C, F, L, n }}
// with c = last price, v = total traded base asset volume,
// q = total traded quote asset volume.
//
// OFF BY DEFAULT: the runner stays inactive until an activation predicate is
// injected (BINANCE primary or FALLBACK_ACTIVE). Wiring the predicate to the
// live primary/failover state lands in 5.9W.2f (same as the kline runner).
// =====================================================================================

// ---- Decision 16: price streams ride the /market route ----
export const BINANCE_PRICE_ROUTE: BinanceStreamCategory = 'market';

/** USD-M price stream name: <symbol>@ticker (lowercase symbol). */
export function buildPriceStreamName(binanceSymbol: string): string {
  return `${binanceSymbol.toLowerCase()}@ticker`;
}

// ---- Decision 10: eligibility filter (mirror of
// filterEligibleBinanceKlineInstruments, binanceKlines.ts:91-105) ----
export interface BinancePriceEligibleRow {
  instrumentId: string;
  binanceSymbol: string | null;
  isBinanceFallbackEligible: boolean;
}

export interface BinancePriceInstrument {
  instrumentId: string;
  binanceSymbol: string;
}

export function filterEligibleBinancePriceInstruments(
  rows: BinancePriceEligibleRow[]
): BinancePriceInstrument[] {
  return rows
    .filter(
      (row) =>
        typeof row.binanceSymbol === 'string' &&
        row.binanceSymbol.trim().length > 0 &&
        row.isBinanceFallbackEligible
    )
    .map((row) => ({
      instrumentId: row.instrumentId,
      binanceSymbol: (row.binanceSymbol as string).trim().toUpperCase(),
    }));
}

// ---- Price model: mirrors InMemoryTickerState (server.ts:298-306) ----
export type BinancePriceSource = 'BINANCE' | 'BINANCE_FALLBACK';

export interface BinancePriceTicker {
  instrumentId: string;
  binanceSymbol: string;
  lastPrice: number; // USD-M ticker c
  volume24: number; // USD-M ticker v (base asset volume)
  amount24: number; // USD-M ticker q (quote asset volume)
  holdVol: number | null; // not carried by the USD-M ticker stream
  source: BinancePriceSource;
  quality: 'HEALTHY' | 'DEGRADED';
  updatedAtMs: number;
  updatedAtIso: string;
}

// ---- Raw USD-M price (ticker) frame shape on the combined /market stream ----
export interface ParsedBinancePriceFrame {
  stream: string;
  symbol: string;
  lastPrice: number;
  volume24: number;
  amount24: number;
  eventTimeMs: number;
  raw: unknown;
}

/** Parses one combined-stream ticker frame; returns null for anything else
 *  (including malformed frames: missing c, non-finite numbers). */
export function parseBinancePriceFrame(frame: unknown): ParsedBinancePriceFrame | null {
  if (!frame || typeof frame !== 'object') return null;
  const outer = frame as { stream?: unknown; data?: unknown };
  if (typeof outer.stream !== 'string' || !outer.data || typeof outer.data !== 'object') {
    return null;
  }
  const data = outer.data as { e?: unknown; E?: unknown; s?: unknown; c?: unknown; v?: unknown; q?: unknown };
  if (data.e !== '24hrTicker') return null;
  const symbol = typeof data.s === 'string' ? data.s : '';
  if (!symbol) return null;

  const lastPrice = Number(data.c);
  const volume24 = Number(data.v);
  const amount24 = Number(data.q);
  if (
    !Number.isFinite(lastPrice) ||
    !Number.isFinite(volume24) ||
    !Number.isFinite(amount24)
  ) {
    return null;
  }

  return {
    stream: outer.stream,
    symbol: symbol.toUpperCase(),
    lastPrice,
    volume24,
    amount24,
    eventTimeMs: Number(data.E ?? 0),
    raw: frame,
  };
}

export type BinancePriceLogger = (message: string) => void;

export interface BinancePriceRunnerOptions {
  logger?: BinancePriceLogger;
  onRawFrame?: (frame: unknown) => void;
  onTicker?: (ticker: BinancePriceTicker) => void;
}

/**
 * Drives USD-M price streams (<symbol>@ticker) through the 5.9W.2a connection
 * manager: same pacing, cap, backoff and labels, OFF by default. One code path
 * for live frames and mock payloads (ingestFrame).
 */
export class BinancePriceStreamRunner {
  private manager: BinanceWsManager | null = null;
  private readonly tickers = new Map<string, BinancePriceTicker>();
  private readonly subscribedStreams: string[] = [];
  private readonly knownStreams = new Map<string, BinancePriceInstrument>();
  private unregisterFrameHandler: (() => void) | null = null;

  // OFF BY DEFAULT (decision 10 + task rule): no activation, no subscriptions.
  private activePredicate: () => boolean = () => false;
  private sourceResolver: () => BinancePriceSource = () => 'BINANCE';

  constructor(private readonly options: BinancePriceRunnerOptions = {}) {}

  // Wiring hooks (called by server wiring or tests; defaults keep it off).
  setActivePredicate(predicate: () => boolean): void {
    this.activePredicate = predicate;
  }

  setSourceLabelResolver(resolver: () => BinancePriceSource): void {
    this.sourceResolver = resolver;
  }

  get isActive(): boolean {
    return this.activePredicate();
  }

  getSubscribedStreams(): string[] {
    return [...this.subscribedStreams];
  }

  getTickers(): BinancePriceTicker[] {
    return Array.from(this.tickers.values());
  }

  /**
   * Subscribes price streams on /market for every eligible instrument
   * (decision 10). Returns the subscribed stream names; empty when inactive.
   */
  startInstruments(manager: BinanceWsManager, instruments: BinancePriceInstrument[]): string[] {
    this.manager = manager;
    manager.start(); // the runner owns the manager lifecycle (idempotent)
    if (!this.activePredicate()) {
      this.log(
        'price streams skipped: inactive (default off; needs BINANCE primary or FALLBACK_ACTIVE)'
      );
      return [];
    }

    this.subscribedStreams.length = 0;
    this.knownStreams.clear();
    for (const instrument of instruments) {
      const stream = buildPriceStreamName(instrument.binanceSymbol);
      manager.subscribe(BINANCE_PRICE_ROUTE, stream);
      this.knownStreams.set(stream, instrument);
      this.subscribedStreams.push(stream);
    }
    this.unregisterFrameHandler?.();
    this.unregisterFrameHandler = manager.registerStreamFrameHandler(
      this.subscribedStreams,
      (frame) => this.ingestFrame(frame),
    );
    this.log(
      `price streams subscribed on /market (connections=${manager.getStatus().connections.length}): ${this.subscribedStreams.join(', ')}`
    );
    return this.getSubscribedStreams();
  }

  stop(): void {
    this.unregisterFrameHandler?.();
    this.unregisterFrameHandler = null;
    if (this.manager) {
      for (const stream of this.subscribedStreams) {
        this.manager.unsubscribe('market', stream);
      }
      this.manager = null;
    }
    this.subscribedStreams.length = 0;
  }

  /**
   * One code path for live frames and mock payloads: parse, map onto the
   * existing price model. Malformed frames return null (never throw, never
   * kill the socket). Returns the updated ticker.
   */
  ingestFrame(frame: unknown): BinancePriceTicker | null {
    this.options.onRawFrame?.(frame);
    const parsed = parseBinancePriceFrame(frame);
    if (!parsed) return null;

    const instrument = this.knownStreams.get(parsed.stream) ?? {
      instrumentId: 'UNKNOWN',
      binanceSymbol: parsed.symbol,
    };
    const source = this.sourceResolver();
    const quality: 'HEALTHY' | 'DEGRADED' =
      source === 'BINANCE_FALLBACK' ? 'DEGRADED' : 'HEALTHY';

    const nowMs = Date.now();
    const ticker: BinancePriceTicker = {
      instrumentId: instrument.instrumentId,
      binanceSymbol: parsed.symbol,
      lastPrice: parsed.lastPrice,
      volume24: parsed.volume24,
      amount24: parsed.amount24,
      holdVol: null,
      source,
      quality,
      updatedAtMs: nowMs,
      updatedAtIso: new Date(nowMs).toISOString(),
    };
    this.tickers.set(parsed.symbol, ticker);
    this.options.onTicker?.(ticker);
    this.log(
      `price ${parsed.symbol} c=${parsed.lastPrice} v=${parsed.volume24} q=${parsed.amount24} holdVol=null source=${source} quality=${quality}`
    );
    return ticker;
  }

  private log(message: string): void {
    const logger = this.options.logger ?? ((msg: string) => console.log(`[BinancePrice] ${msg}`));
    logger(message);
  }
}

// =====================================================================================
// 5.9W.2d: simulated USD-M partial depth stream on /public. The live collector
// does not construct this runner until 5.9W.2f. It inherits the manager's
// pacing, stream cap and reconnect/backoff behavior and remains OFF by default.
// =====================================================================================
export const BINANCE_DEPTH_ROUTE: BinanceStreamCategory = 'public';
export const BINANCE_DEPTH_LEVELS = 10;
export const BINANCE_DEPTH_UPDATE_INTERVAL_MS = 500;
export const BINANCE_DEPTH_STALE_MULTIPLIER = 5;
export const BINANCE_DEPTH_RESYNC_TRY_LIMIT = 3;
export const BINANCE_DEPTH_SNAPSHOT_LIMIT = 10;
export const BINANCE_DEPTH_STALE_TIMEOUT_MS =
  BINANCE_DEPTH_UPDATE_INTERVAL_MS * BINANCE_DEPTH_STALE_MULTIPLIER;

export function buildDepthStreamName(binanceSymbol: string): string {
  return `${binanceSymbol.toLowerCase()}@depth${BINANCE_DEPTH_LEVELS}@${BINANCE_DEPTH_UPDATE_INTERVAL_MS}ms`;
}

type BinanceDepthLevel = [price: string, quantity: string];
export interface BinanceDepthBook {
  symbol: string;
  lastUpdateId: number;
  eventTimeMs: number;
  transactionTimeMs: number;
  bids: BinanceDepthLevel[];
  asks: BinanceDepthLevel[];
  source: BinancePriceSource;
  quality: 'HEALTHY' | 'DEGRADED' | 'UNAVAILABLE';
  updatedAtMs: number;
}
export interface ParsedBinanceDepthFrame {
  stream: string;
  symbol: string;
  firstUpdateId: number;
  finalUpdateId: number;
  previousFinalUpdateId: number;
  eventTimeMs: number;
  transactionTimeMs: number;
  bids: BinanceDepthLevel[];
  asks: BinanceDepthLevel[];
  raw: unknown;
}
export interface ParsedBinanceDepthSnapshot {
  lastUpdateId: number;
  eventTimeMs: number;
  transactionTimeMs: number;
  bids: BinanceDepthLevel[];
  asks: BinanceDepthLevel[];
}
const parseDepthLevels = (value: unknown): BinanceDepthLevel[] | null => {
  if (!Array.isArray(value)) return null;
  const levels: BinanceDepthLevel[] = [];
  for (const item of value) {
    if (
      !Array.isArray(item) || item.length < 2 ||
      typeof item[0] !== 'string' || typeof item[1] !== 'string' ||
      !Number.isFinite(Number(item[0])) || !Number.isFinite(Number(item[1]))
    ) return null;
    levels.push([item[0], item[1]]);
  }
  return levels;
};

/** Parse a Binance combined /public depth frame. Invalid frames are harmless. */
export function parseBinanceDepthFrame(frame: unknown): ParsedBinanceDepthFrame | null {
  if (!frame || typeof frame !== 'object') return null;
  const outer = frame as { stream?: unknown; data?: unknown };
  if (typeof outer.stream !== 'string' || !outer.data || typeof outer.data !== 'object') return null;
  const data = outer.data as Record<string, unknown>;
  const symbol = typeof data.s === 'string' ? data.s.toUpperCase() : '';
  const ids = [data.U, data.u, data.pu];
  const bids = parseDepthLevels(data.b);
  const asks = parseDepthLevels(data.a);
  if (
    data.e !== 'depthUpdate' || !symbol || ids.some((id) => !Number.isSafeInteger(id)) ||
    !bids || !asks || !Number.isFinite(data.E) || !Number.isFinite(data.T)
  ) return null;
  return {
    stream: outer.stream,
    symbol,
    firstUpdateId: data.U as number,
    finalUpdateId: data.u as number,
    previousFinalUpdateId: data.pu as number,
    eventTimeMs: data.E as number,
    transactionTimeMs: data.T as number,
    bids,
    asks,
    raw: frame,
  };
}

/** Parse mock/REST-compatible USD-M GET /fapi/v1/depth response. */
export function parseBinanceDepthSnapshot(value: unknown): ParsedBinanceDepthSnapshot | null {
  if (!value || typeof value !== 'object') return null;
  const data = value as Record<string, unknown>;
  const bids = parseDepthLevels(data.bids);
  const asks = parseDepthLevels(data.asks);
  if (!Number.isSafeInteger(data.lastUpdateId) || !bids || !asks) return null;
  return {
    lastUpdateId: data.lastUpdateId as number,
    eventTimeMs: Number.isFinite(data.E) ? data.E as number : 0,
    transactionTimeMs: Number.isFinite(data.T) ? data.T as number : 0,
    bids,
    asks,
  };
}

export interface BinanceDepthInstrument {
  instrumentId: string;
  binanceSymbol: string;
}
export interface BinanceDepthRunnerOptions {
  logger?: BinancePriceLogger;
  onRawFrame?: (frame: unknown) => void;
  restBaseUrl?: string;
  fetchImpl?: typeof fetch;
  retryDelayMs?: number;
}
interface BinanceDepthSymbolState {
  instrument: BinanceDepthInstrument;
  stream: string;
  book: BinanceDepthBook | null;
  previousU: number | null;
  snapshotReady: boolean;
  pendingFrame: unknown | null;
  resyncTries: number;
  staleTimer: ReturnType<typeof setTimeout> | null;
  snapshotRetryTimer: ReturnType<typeof setTimeout> | null;
  snapshotInFlight: boolean;
}

export class BinanceDepthStreamRunner {
  private manager: BinanceWsManager | null = null;
  private readonly symbols = new Map<string, BinanceDepthSymbolState>();
  private readonly subscribedStreams: string[] = [];
  private unregisterFrameHandler: (() => void) | null = null;
  private activePredicate: () => boolean = () => false;
  private sourceResolver: () => BinancePriceSource = () => 'BINANCE';

  constructor(private readonly options: BinanceDepthRunnerOptions = {}) {}
  setActivePredicate(predicate: () => boolean): void { this.activePredicate = predicate; }
  setSourceLabelResolver(resolver: () => BinancePriceSource): void { this.sourceResolver = resolver; }
  get isActive(): boolean { return this.activePredicate(); }
  getSubscribedStreams(): string[] { return [...this.subscribedStreams]; }
  getBooks(): BinanceDepthBook[] {
    return [...this.symbols.values()].flatMap((state) => state.book ? [state.book] : []);
  }
  getBook(symbol: string): BinanceDepthBook | null {
    return this.symbols.get(symbol.toUpperCase())?.book ?? null;
  }

  startInstruments(manager: BinanceWsManager, instruments: BinanceDepthInstrument[]): string[] {
    this.manager = manager;
    if (!this.activePredicate()) {
      this.log('depth streams skipped: inactive (default off; activation is reserved for 5.9W.2f)');
      return [];
    }
    manager.setConnectionLifecycleHandler((event) => {
      if (event.event !== 'open' || event.category !== BINANCE_DEPTH_ROUTE) return;
      for (const stream of event.streams) {
        const state = [...this.symbols.values()].find((candidate) => candidate.stream === stream);
        if (state) void this.takeSnapshot(state, false);
      }
    });
    manager.start();
    this.subscribedStreams.length = 0;
    this.symbols.clear();
    for (const instrument of instruments) {
      const symbol = instrument.binanceSymbol.trim().toUpperCase();
      const stream = buildDepthStreamName(symbol);
      const state: BinanceDepthSymbolState = {
        instrument: { ...instrument, binanceSymbol: symbol }, stream,
        book: null, previousU: null, snapshotReady: false, pendingFrame: null,
        resyncTries: 0, staleTimer: null, snapshotRetryTimer: null, snapshotInFlight: false,
      };
      this.symbols.set(symbol, state);
      this.subscribedStreams.push(stream);
      manager.subscribe(BINANCE_DEPTH_ROUTE, stream);
    }
    this.unregisterFrameHandler?.();
    this.unregisterFrameHandler = manager.registerStreamFrameHandler(
      this.subscribedStreams,
      (frame) => this.ingestFrame(frame),
    );
    this.log(`depth streams subscribed on /public: ${this.subscribedStreams.join(', ')}`);
    return this.getSubscribedStreams();
  }

  stop(): void {
    this.unregisterFrameHandler?.();
    this.unregisterFrameHandler = null;
    for (const state of this.symbols.values()) {
      this.clearStaleTimer(state);
      if (state.snapshotRetryTimer) clearTimeout(state.snapshotRetryTimer);
      state.snapshotRetryTimer = null;
    }
    if (this.manager) {
      this.manager.setConnectionLifecycleHandler(null);
      for (const stream of this.subscribedStreams) this.manager.unsubscribe(BINANCE_DEPTH_ROUTE, stream);
    }
    this.manager = null;
    this.subscribedStreams.length = 0;
  }

  ingestFrame(frame: unknown): BinanceDepthBook | null {
    this.options.onRawFrame?.(frame);
    const parsed = parseBinanceDepthFrame(frame);
    if (!parsed) return null;
    const state = this.symbols.get(parsed.symbol);
    if (!state || parsed.stream !== state.stream) return null;
    if (!state.snapshotReady) {
      state.pendingFrame = frame;
      return state.book;
    }
    this.applyParsedFrame(state, parsed);
    return state.book;
  }

  private applyParsedFrame(state: BinanceDepthSymbolState, frame: ParsedBinanceDepthFrame): void {
    if (state.previousU !== null && frame.previousFinalUpdateId !== state.previousU) {
      state.book = this.withQuality(state, 'DEGRADED');
      this.log(`depth gap ${frame.symbol}: pu=${frame.previousFinalUpdateId} previous_u=${state.previousU}; resync`);
      void this.takeSnapshot(state, true);
      return;
    }
    // UNVERIFIED: the first WS frame after connect has no prior WS `u` to
    // compare. Seed continuity from this frame; live recovery guidance is parked.
    state.previousU = frame.finalUpdateId;
    state.resyncTries = 0;
    const source = this.sourceResolver();
    const quality = source === 'BINANCE' ? 'HEALTHY' : 'DEGRADED';
    // Partial-depth frames replace the stored top-N arrays; no diff-merge.
    state.book = {
      symbol: frame.symbol, lastUpdateId: frame.finalUpdateId,
      eventTimeMs: frame.eventTimeMs, transactionTimeMs: frame.transactionTimeMs,
      bids: frame.bids.map((level) => [...level] as BinanceDepthLevel),
      asks: frame.asks.map((level) => [...level] as BinanceDepthLevel),
      source, quality, updatedAtMs: Date.now(),
    };
    this.armStaleTimer(state);
    this.log(`depth ${frame.symbol} u=${frame.finalUpdateId} bids=${frame.bids.length} asks=${frame.asks.length} source=${source} quality=${quality}`);
  }

  private async takeSnapshot(state: BinanceDepthSymbolState, resync: boolean): Promise<void> {
    if (state.snapshotInFlight) return;
    state.snapshotInFlight = true;
    state.snapshotReady = false;
    state.pendingFrame = null;
    this.clearStaleTimer(state);
    const fetchImpl = this.options.fetchImpl ?? fetch;
    const base = (this.options.restBaseUrl ?? 'https://fapi.binance.com').replace(/\/$/, '');
    const url = `${base}/fapi/v1/depth?symbol=${state.instrument.binanceSymbol}&limit=${BINANCE_DEPTH_SNAPSHOT_LIMIT}`;
    try {
      const response = await fetchImpl(url);
      if (!response.ok) throw new Error(`REST status ${response.status}`);
      const snapshot = parseBinanceDepthSnapshot(await response.json());
      if (!snapshot) throw new Error('malformed REST snapshot');
      const source = this.sourceResolver();
      state.book = {
        symbol: state.instrument.binanceSymbol, lastUpdateId: snapshot.lastUpdateId,
        eventTimeMs: snapshot.eventTimeMs, transactionTimeMs: snapshot.transactionTimeMs,
        bids: snapshot.bids.map((level) => [...level] as BinanceDepthLevel),
        asks: snapshot.asks.map((level) => [...level] as BinanceDepthLevel),
        source, quality: source === 'BINANCE' ? 'HEALTHY' : 'DEGRADED', updatedAtMs: Date.now(),
      };
      state.previousU = null;
      state.resyncTries = 0;
      state.snapshotReady = true;
      this.armStaleTimer(state);
      this.log(`depth snapshot ${state.instrument.binanceSymbol} lastUpdateId=${snapshot.lastUpdateId} resync=${resync}`);
      const pending = state.pendingFrame;
      state.pendingFrame = null;
      if (pending) {
        const parsed = parseBinanceDepthFrame(pending);
        if (parsed) this.applyParsedFrame(state, parsed);
      }
    } catch (error) {
      state.resyncTries += 1;
      this.log(`depth snapshot failed ${state.instrument.binanceSymbol} try=${state.resyncTries} error=${error instanceof Error ? error.message : String(error)}`);
      state.book = this.withQuality(state, state.resyncTries >= BINANCE_DEPTH_RESYNC_TRY_LIMIT ? 'UNAVAILABLE' : 'DEGRADED');
      if (state.resyncTries >= BINANCE_DEPTH_RESYNC_TRY_LIMIT) {
        state.snapshotReady = false;
        if (resync) this.manager?.reconnect(BINANCE_DEPTH_ROUTE, state.stream);
      } else {
        const delay = this.options.retryDelayMs ?? 250;
        state.snapshotRetryTimer = setTimeout(() => {
          state.snapshotRetryTimer = null;
          void this.takeSnapshot(state, resync);
        }, delay);
      }
    } finally {
      state.snapshotInFlight = false;
    }
  }

  private armStaleTimer(state: BinanceDepthSymbolState): void {
    this.clearStaleTimer(state);
    state.staleTimer = setTimeout(() => {
      state.staleTimer = null;
      state.book = this.withQuality(state, 'DEGRADED');
      this.log(`depth stale ${state.instrument.binanceSymbol} timeout=${BINANCE_DEPTH_STALE_TIMEOUT_MS}ms; reconnect`);
      this.manager?.reconnect(BINANCE_DEPTH_ROUTE, state.stream);
    }, BINANCE_DEPTH_STALE_TIMEOUT_MS);
  }
  private clearStaleTimer(state: BinanceDepthSymbolState): void {
    if (state.staleTimer) clearTimeout(state.staleTimer);
    state.staleTimer = null;
  }
  private withQuality(state: BinanceDepthSymbolState, quality: BinanceDepthBook['quality']): BinanceDepthBook | null {
    if (state.book) state.book = { ...state.book, quality, updatedAtMs: Date.now() };
    return state.book;
  }
  private log(message: string): void {
    (this.options.logger ?? ((msg) => console.log(`[BinanceDepth] ${msg}`)))(message);
  }
}
