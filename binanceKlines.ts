/**
 * 5.9W.2b: Binance kline streams on the /market route (4H, D, W, M).
 *
 * Decisions implemented here (docs/DECISIONS.md, section "5.9W Binance WebSocket"):
 *  - 10: streams only for instruments with a binance_symbol and fallback
 *        eligibility; others are UNAVAILABLE while BINANCE is primary.
 *  - 16: routed URLs; kline/price streams live on /market.
 *  - 17: live candle source is BINANCE under manual primary, BINANCE_FALLBACK
 *        only on automatic failover.
 *
 * OFF BY DEFAULT: the runner stays inactive until an activation predicate is
 * injected (BINANCE primary or FALLBACK_ACTIVE). The default predicate returns
 * false and no subscription is made. Wiring the predicate to the live
 * primary/failover state needs no MEXC code changes and lands in 5.9W.2f
 * (currentPrimaryExchange and failoverState are module-private in server.ts).
 *
 * The MEXC forming-candle and REST-confirm logic is mirrored here as new code
 * because the MEXC implementations are module-private (server.ts:5750-5770
 * structure, 6823-6841 forming-candle write, 6327-6499 close REST-confirm) and
 * could not be called without changing MEXC code.
 */

import {
  BinanceWsManager,
  BinanceStreamCategory,
} from './binanceWs';

// ---- Decision 16: Binance routes (base URL from binanceWs.ts) ----
export const BINANCE_KLINE_ROUTE: BinanceStreamCategory = 'market';

// ---- Binance REST (public, read-only, no API key) ----
export const BINANCE_REST_KLINES_URL = 'https://fapi.binance.com/fapi/v1/klines';

// Mirror of mapTimeframeToBinanceInterval (server.ts:2976-2987)
export type BinanceKlineTimeframe = '4H' | 'D' | 'W' | 'M';
export const BINANCE_KLINE_INTERVAL_MAP: Record<BinanceKlineTimeframe, string> = {
  '4H': '4h',
  D: '1d',
  W: '1w',
  M: '1M',
};

export function mapBinanceIntervalToTimeframe(
  interval: string
): BinanceKlineTimeframe | null {
  switch (interval) {
    case '4h':
      return '4H';
    case '1d':
      return 'D';
    case '1w':
      return 'W';
    case '1M':
      return 'M';
    default:
      return null;
  }
}

// Mirror of computeCandleCloseTimeMs (server.ts:2989-3002)
export function computeBinanceCandleCloseTimeMs(
  openTimeMs: number,
  tf: BinanceKlineTimeframe
): number {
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

// ---- Decision 10: eligibility filter ----
export interface BinanceKlineEligibleRow {
  instrumentId: string;
  binanceSymbol: string | null;
  isBinanceFallbackEligible: boolean;
}

export interface BinanceKlineInstrument {
  instrumentId: string;
  binanceSymbol: string;
}

export function filterEligibleBinanceKlineInstruments(
  rows: BinanceKlineEligibleRow[]
): BinanceKlineInstrument[] {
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

export function buildKlineStreamName(
  binanceSymbol: string,
  tf: BinanceKlineTimeframe
): string {
  return `${binanceSymbol.toLowerCase()}@kline_${BINANCE_KLINE_INTERVAL_MAP[tf]}`;
}

// ---- Forming candle structure: mirrors InMemoryFormingCandle (server.ts:5750-5770) ----
export type BinanceKlineSource = 'BINANCE' | 'BINANCE_FALLBACK';

export interface BinanceFormingCandle {
  instrumentId: string;
  binanceSymbol: string;
  timeframe: BinanceKlineTimeframe;
  interval: string;
  tSec: number;
  openTimeIso: string;
  closeTimeIso: string;
  o: number;
  h: number;
  l: number;
  c: number;
  q: number; // base volume (Binance k.v)
  a: number; // quote turnover (Binance k.q)
  source: BinanceKlineSource;
  quality: 'HEALTHY' | 'DEGRADED';
  updatedAtMs: number;
  updatedAtIso: string;
}

// ---- Raw Binance frame shapes (combined stream on /market) ----
interface BinanceKlineK {
  t?: unknown; // kline start time, ms
  T?: unknown; // kline close time, ms
  s?: unknown; // symbol
  i?: unknown; // interval
  o?: unknown;
  c?: unknown;
  h?: unknown;
  l?: unknown;
  v?: unknown;
  q?: unknown;
  n?: unknown;
  x?: unknown; // is this kline closed?
}

export interface ParsedBinanceKlineFrame {
  stream: string;
  symbol: string;
  interval: string;
  timeframe: BinanceKlineTimeframe;
  tSec: number;
  closeTimeMs: number;
  o: number;
  h: number;
  l: number;
  c: number;
  q: number;
  a: number;
  isClosed: boolean;
  eventTimeMs: number;
  raw: unknown;
}

/** Parses one combined-stream frame; returns null for anything else. */
export function parseBinanceKlineFrame(frame: unknown): ParsedBinanceKlineFrame | null {
  if (!frame || typeof frame !== 'object') return null;
  const outer = frame as { stream?: unknown; data?: unknown };
  if (typeof outer.stream !== 'string' || !outer.data || typeof outer.data !== 'object') {
    return null;
  }
  const data = outer.data as { e?: unknown; E?: unknown; s?: unknown; k?: unknown };
  if (data.e !== 'kline' || !data.k || typeof data.k !== 'object') return null;
  const k = data.k as BinanceKlineK;
  const symbol = typeof k.s === 'string' ? k.s : typeof data.s === 'string' ? (data.s as string) : '';
  const interval = typeof k.i === 'string' ? k.i : '';
  const timeframe = mapBinanceIntervalToTimeframe(interval);
  if (!symbol || !timeframe) return null;

  const tSec = Math.floor(Number(k.t) / 1000);
  const o = Number(k.o);
  const h = Number(k.h);
  const l = Number(k.l);
  const c = Number(k.c);
  const q = Number(k.v);
  const a = Number(k.q);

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
    return null;
  }

  return {
    stream: outer.stream,
    symbol: symbol.toUpperCase(),
    interval,
    timeframe,
    tSec,
    closeTimeMs: computeBinanceCandleCloseTimeMs(tSec * 1000, timeframe),
    o,
    h,
    l,
    c,
    q,
    a,
    isClosed: k.x === true,
    eventTimeMs: Number(data.E ?? 0),
    raw: frame,
  };
}

// ---- Close records and REST confirmation: mirrors server.ts:5805-5831, 6327-6499 ----
export interface BinanceKlineCloseEvent {
  seq: number;
  symbol: string;
  instrumentId: string;
  timeframe: BinanceKlineTimeframe;
  interval: string;
  oldTSec: number;
  newTSec: number;
  detectedAt: string;
  restConfirmedAt: string | null;
  status: 'QUEUED' | 'CONFIRMED' | 'PENDING_CONFIRM';
  attempts: number;
  mismatchFields: string;
}

export interface BinanceKlinePendingConfirm {
  symbol: string;
  instrumentId: string;
  timeframe: BinanceKlineTimeframe;
  interval: string;
  oldTSec: number;
  detectedAt: string;
  failedAt: string;
  attempts: number;
  lastError: string | null;
}

export interface BinanceKlineCloseConfirmTask {
  symbol: string;
  instrumentId: string;
  timeframe: BinanceKlineTimeframe;
  interval: string;
  oldTSec: number;
  newTSec: number;
  detectedAtIso: string;
  lastPushedOld: { tSec: number; o: number; h: number; l: number; c: number; q: number; a: number };
}

// Mirror of KLINE_CLOSE_REST_CONFIRM_* (server.ts:196-198)
export const BINANCE_KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS = 30 * 1000;
export const BINANCE_KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS = 30 * 1000;
export const BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES = 3;

/** Read-only Binance REST kline fetch for one closed candle (no API key). */
export async function fetchSingleBinanceRestClosedCandle(
  binanceSymbol: string,
  interval: string,
  oldTSec: number
): Promise<{ o: number; h: number; l: number; c: number; q: number; a: number } | null> {
  const startMs = oldTSec * 1000;
  const endMs = startMs + 24 * 3600 * 1000; // wide enough for every interval
  const url = `${BINANCE_REST_KLINES_URL}?symbol=${encodeURIComponent(
    binanceSymbol
  )}&interval=${encodeURIComponent(interval)}&startTime=${startMs}&endTime=${endMs}&limit=5`;
  const response = await fetch(url, {
    headers: { Accept: 'application/json' },
    signal: AbortSignal.timeout(15000),
  });
  if (!response.ok) {
    throw new Error(`HTTP ${response.status}`);
  }
  const rows = (await response.json()) as unknown;
  if (!Array.isArray(rows)) return null;
  for (const row of rows) {
    if (!Array.isArray(row) || row.length < 8) continue;
    if (Number(row[0]) !== startMs) continue;
    return {
      o: Number(row[1]),
      h: Number(row[2]),
      l: Number(row[3]),
      c: Number(row[4]),
      q: Number(row[5]),
      a: Number(row[7]),
    };
  }
  return null;
}

export type BinanceKlineLogger = (message: string) => void;

export interface BinanceKlineRunnerOptions {
  logger?: BinanceKlineLogger;
  onRawFrame?: (frame: unknown) => void;
  onCloseConfirmed?: (close: BinanceKlineConfirmedClose) => void | Promise<void>;
  // Overrides the mirrored 30 s minimum delay (used by tests with past boundaries).
  restConfirmMinDelayMs?: number;
}

export interface BinanceKlineConfirmedClose {
  symbol: string;
  instrumentId: string;
  timeframe: BinanceKlineTimeframe;
  interval: string;
  openTimeMs: number;
  closeTimeMs: number;
  source: BinanceKlineSource;
  restBar: { o: number; h: number; l: number; c: number; q: number; a: number };
  mismatchFields: string;
}

/**
 * Drives Binance kline streams through the 5.9W.2a connection manager.
 * Off by default: startInstruments() refuses while the activation predicate
 * returns false. Activated by injecting a predicate (BINANCE primary or
 * FALLBACK_ACTIVE) and a source-label resolver (decision 17).
 */
export class BinanceKlineStreamRunner {
  private manager: BinanceWsManager | null = null;
  private readonly forming = new Map<string, BinanceFormingCandle>();
  private readonly closeEvents: BinanceKlineCloseEvent[] = [];
  private readonly closeSeqCounter = { value: 0 };
  private readonly inFlightKeys = new Set<string>();
  private readonly pendingConfirmByPair = new Map<string, BinanceKlinePendingConfirm>();
  private readonly subscribedStreams: string[] = [];
  private readonly knownStreams = new Map<string, BinanceKlineInstrument>();
  private unregisterFrameHandler: (() => void) | null = null;

  // OFF BY DEFAULT (decision 10 + task rule): no activation, no subscriptions.
  private activePredicate: () => boolean = () => false;
  private sourceResolver: () => BinanceKlineSource = () => 'BINANCE';

  constructor(private readonly options: BinanceKlineRunnerOptions = {}) {}

  // Wiring hooks (called by server wiring or tests; defaults keep it off).
  setActivePredicate(predicate: () => boolean): void {
    this.activePredicate = predicate;
  }

  setSourceLabelResolver(resolver: () => BinanceKlineSource): void {
    this.sourceResolver = resolver;
  }

  get isActive(): boolean {
    return this.activePredicate();
  }

  getSubscribedStreams(): string[] {
    return [...this.subscribedStreams];
  }

  getFormingCandles(): BinanceFormingCandle[] {
    return Array.from(this.forming.values());
  }

  getCloseEvents(): BinanceKlineCloseEvent[] {
    return [...this.closeEvents];
  }

  getPendingConfirmations(): BinanceKlinePendingConfirm[] {
    return Array.from(this.pendingConfirmByPair.values());
  }

  /**
   * Subscribes kline streams on /market for every eligible instrument
   * (decision 10). Returns the subscribed stream names; empty when inactive.
   */
  startInstruments(manager: BinanceWsManager, instruments: BinanceKlineInstrument[]): string[] {
    this.manager = manager;
    manager.start(); // the runner owns the manager lifecycle (idempotent)
    if (!this.activePredicate()) {
      this.log(
        'kline streams skipped: inactive (default off; needs BINANCE primary or FALLBACK_ACTIVE)'
      );
      return [];
    }

    this.subscribedStreams.length = 0;
    this.knownStreams.clear();
    for (const instrument of instruments) {
      for (const tf of Object.keys(BINANCE_KLINE_INTERVAL_MAP) as BinanceKlineTimeframe[]) {
        const stream = buildKlineStreamName(instrument.binanceSymbol, tf);
        manager.subscribe(BINANCE_KLINE_ROUTE, stream);
        this.knownStreams.set(stream, instrument);
        this.subscribedStreams.push(stream);
      }
    }
    this.unregisterFrameHandler?.();
    this.unregisterFrameHandler = manager.registerStreamFrameHandler(
      this.subscribedStreams,
      (frame) => this.ingestFrame(frame),
    );
    const connectionCount = manager.getStatus().connections.length;
    this.log(
      `kline streams subscribed on /market (connections=${connectionCount}): ${this.subscribedStreams.join(', ')}`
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
   * One code path for live frames and mock payloads: parse, close-detect,
   * map to the forming-candle structure. Returns the updated forming candle.
   */
  ingestFrame(frame: unknown): BinanceFormingCandle | null {
    this.options.onRawFrame?.(frame);
    const parsed = parseBinanceKlineFrame(frame);
    if (!parsed) return null;

    const instrument = this.knownStreams.get(parsed.stream) ?? {
      instrumentId: 'UNKNOWN',
      binanceSymbol: parsed.symbol,
    };
    const pairKey = `${parsed.symbol}|${parsed.timeframe}`;
    const source = this.sourceResolver();
    const quality: 'HEALTHY' | 'DEGRADED' =
      source === 'BINANCE_FALLBACK' ? 'DEGRADED' : 'HEALTHY';

    const existing = this.forming.get(pairKey);
    if (existing) {
      // Ignore out-of-order older t (mirror server.ts:6760)
      if (parsed.tSec < existing.tSec) {
        return existing;
      }
      // Close detected when t advances (mirror server.ts:6765-6817)
      if (parsed.tSec > existing.tSec) {
        this.log(`KLINE_CLOSE_DETECTED ${parsed.symbol} ${parsed.interval} old_t=${existing.tSec} new_t=${parsed.tSec} x=${parsed.isClosed}`);
        this.queueCloseConfirmation({
          symbol: parsed.symbol,
          instrumentId: instrument.instrumentId,
          timeframe: parsed.timeframe,
          interval: parsed.interval,
          oldTSec: existing.tSec,
          newTSec: parsed.tSec,
          detectedAtIso: new Date().toISOString(),
          lastPushedOld: {
            tSec: existing.tSec,
            o: existing.o,
            h: existing.h,
            l: existing.l,
            c: existing.c,
            q: existing.q,
            a: existing.a,
          },
        });
      }
    }

    const nowMs = Date.now();
    const forming: BinanceFormingCandle = {
      instrumentId: instrument.instrumentId,
      binanceSymbol: parsed.symbol,
      timeframe: parsed.timeframe,
      interval: parsed.interval,
      tSec: parsed.tSec,
      openTimeIso: new Date(parsed.tSec * 1000).toISOString(),
      closeTimeIso: new Date(parsed.closeTimeMs).toISOString(),
      o: parsed.o,
      h: parsed.h,
      l: parsed.l,
      c: parsed.c,
      q: parsed.q,
      a: parsed.a,
      source,
      quality,
      updatedAtMs: nowMs,
      updatedAtIso: new Date(nowMs).toISOString(),
    };
    this.forming.set(pairKey, forming);
    this.log(
      `forming candle ${parsed.symbol} ${parsed.timeframe} t=${parsed.tSec} o=${parsed.o} h=${parsed.h} l=${parsed.l} c=${parsed.c} q=${parsed.q} a=${parsed.a} source=${source} quality=${quality} x=${parsed.isClosed}`
    );
    return forming;
  }

  // ---- Close confirmation (mirror of scheduleKlineCloseRestConfirmation, server.ts:6327-6499) ----
  private queueCloseConfirmation(task: BinanceKlineCloseConfirmTask): void {
    this.closeSeqCounter.value += 1;
    const seq = this.closeSeqCounter.value;
    this.closeEvents.push({
      seq,
      symbol: task.symbol,
      instrumentId: task.instrumentId,
      timeframe: task.timeframe,
      interval: task.interval,
      oldTSec: task.oldTSec,
      newTSec: task.newTSec,
      detectedAt: task.detectedAtIso,
      restConfirmedAt: null,
      status: 'QUEUED',
      attempts: 0,
      mismatchFields: 'none',
    });

    const inflightKey = `${task.symbol}|${task.timeframe}|${task.oldTSec}`;
    if (this.inFlightKeys.has(inflightKey)) return;
    this.inFlightKeys.add(inflightKey);

    void (async () => {
      const eventRecord = this.closeEvents.find((e) => e.seq === seq);
      let lastError: string | null = null;
      try {
        const boundaryMs = computeBinanceCandleCloseTimeMs(task.oldTSec * 1000, task.timeframe);
        const earliestRunMs = boundaryMs + (this.options.restConfirmMinDelayMs ?? BINANCE_KLINE_CLOSE_REST_CONFIRM_MIN_DELAY_MS);
        const initialWaitMs = earliestRunMs - Date.now();
        if (initialWaitMs > 0) {
          await new Promise((r) => setTimeout(r, initialWaitMs));
        }

        for (let attempt = 1; attempt <= BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES; attempt += 1) {
          if (eventRecord) eventRecord.attempts = attempt;
          try {
            const restBar = await fetchSingleBinanceRestClosedCandle(
              task.symbol,
              task.interval,
              task.oldTSec
            );
            if (!restBar) {
              throw new Error(`REST kline response did not contain closed bar for t=${task.oldTSec}`);
            }

            // Compare REST values with the last pushed old candle (mirror server.ts:6374-6398)
            const mismatches: string[] = [];
            const checks: Array<[string, number, number]> = [
              ['o', task.lastPushedOld.o, restBar.o],
              ['h', task.lastPushedOld.h, restBar.h],
              ['l', task.lastPushedOld.l, restBar.l],
              ['c', task.lastPushedOld.c, restBar.c],
              ['q', task.lastPushedOld.q, restBar.q],
              ['a', task.lastPushedOld.a, restBar.a],
            ];
            for (const [field, wsVal, restVal] of checks) {
              if (!Number.isFinite(restVal) || Math.round((wsVal - restVal) * 1e8) / 1e8 !== 0) {
                mismatches.push(`${field}:ws=${wsVal},rest=${restVal}`);
              }
            }
            if (mismatches.length > 0) {
              this.log(
                `KLINE_CLOSE_REST_MISMATCH ${task.symbol} timeframe=${task.timeframe} interval=${task.interval} openTime=${new Date(task.oldTSec * 1000).toISOString()}: REST wins over WS push. diffs=${mismatches.join(';')}`
              );
            }

            if (eventRecord) {
              eventRecord.restConfirmedAt = new Date().toISOString();
              eventRecord.status = 'CONFIRMED';
              eventRecord.mismatchFields = mismatches.length > 0 ? mismatches.join(';') : 'none';
            }
            this.log(
              `KLINE_CLOSE_REST_CONFIRMED ${task.symbol} ${task.interval} t=${task.oldTSec} restClose=${restBar.c} restQ=${restBar.q} restA=${restBar.a} mismatches=${mismatches.length} (DB upsert wired in 5.9W.2f)`
            );
            await this.options.onCloseConfirmed?.({
              symbol: task.symbol,
              instrumentId: task.instrumentId,
              timeframe: task.timeframe,
              interval: task.interval,
              openTimeMs: task.oldTSec * 1000,
              closeTimeMs: boundaryMs,
              source: this.sourceResolver(),
              restBar,
              mismatchFields: mismatches.length > 0 ? mismatches.join(';') : 'none',
            });
            return;
          } catch (err) {
            lastError = err instanceof Error ? err.message : String(err);
            if (attempt < BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES) {
              await new Promise((r) =>
                setTimeout(r, BINANCE_KLINE_CLOSE_REST_CONFIRM_RETRY_DELAY_MS)
              );
            }
          }
        }

        const failedAtIso = new Date().toISOString();
        if (eventRecord) eventRecord.status = 'PENDING_CONFIRM';
        this.pendingConfirmByPair.set(`${task.symbol}|${task.timeframe}`, {
          symbol: task.symbol,
          instrumentId: task.instrumentId,
          timeframe: task.timeframe,
          interval: task.interval,
          oldTSec: task.oldTSec,
          detectedAt: task.detectedAtIso,
          failedAt: failedAtIso,
          attempts: BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES,
          lastError,
        });
        this.log(
          `KLINE_PENDING_CONFIRM symbol=${task.symbol} interval=${task.interval} timeframe=${task.timeframe} old_t=${task.oldTSec} after ${BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES} tries (pushed values not stored): ${lastError ?? 'unknown error'}`
        );
      } finally {
        this.inFlightKeys.delete(inflightKey);
      }
    })();
  }

  private log(message: string): void {
    const logger = this.options.logger ?? ((msg: string) => console.log(`[BinanceKlines] ${msg}`));
    logger(message);
  }
}
