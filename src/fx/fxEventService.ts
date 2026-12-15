import { randomUUID } from 'node:crypto';
import type { Pool, PoolClient } from 'pg';
import type { Timeframe } from '../types/scanner.ts';
import {
  classifyEventOutcomePure,
  computeEventDistancePure,
  evaluateTickCrossPure,
  type FinalEventOutcome,
  type PureCrossDetectorState,
  type ReferenceSide,
} from '../events/eventLogic.ts';
import { getFxCandleWindow, refreshFxReferenceCandle, seedFxCandles, type FxMidpointBar } from './fxCandleService.ts';
import type { FxInstrument, TiingoFxQuote } from './tiingoFxFeed.ts';

export interface FxCrossCandidate {
  instrumentId: string;
  symbol: string;
  timeframe: Timeframe;
  side: ReferenceSide;
  referenceCandleOpenTime: string;
  referenceCandleCloseTime: string;
  referenceHigh: number;
  referenceLow: number;
  referenceLevel: number;
  formingCandleOpenTime: string;
  triggerPrice: number;
  currentPrice: number;
  detectedAt: string;
  action: 'CREATE_EVENT' | 'INCREMENT_RECROSS';
  nextRecrossCount: number;
}

interface FxReferenceRow {
  timeframe: Timeframe;
  reference_candle_open_time: Date | string;
  reference_candle_close_time: Date | string;
  reference_high: string;
  reference_low: string;
}

interface FxActiveDetectorRow {
  timeframe: Timeframe;
  reference_side: ReferenceSide;
  recross_count: number;
}

interface FxDetectorEntry {
  referenceCandleOpenTimeMs: number;
  state: PureCrossDetectorState;
}

export interface FxActiveEventRecord {
  eventId: string;
  instrumentId: string;
  symbol: string;
  timeframe: Timeframe;
  side: ReferenceSide;
  referenceCandleOpenTime: string;
  referenceCandleCloseTime: string;
  referenceLevel: number;
  referenceHigh: number;
  referenceLow: number;
  triggerPrice: number;
  currentPrice: number;
  distancePct: number;
  distanceAbs: number;
  formingCandleOpenTime: string;
  recrossCount: number;
  detectedAt: string;
  lastUpdatedAt: string;
  dataQuality: 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID';
  timeframeHealth: 'HEALTHY' | 'DEGRADED' | 'STALE' | 'RECOVERING' | 'UNAVAILABLE';
}

export interface FxResolvedEvent {
  event: FxActiveEventRecord;
  outcome: FinalEventOutcome;
  closedCandle: FxMidpointBar;
  resolvedAt: string;
}

interface FxActiveEventRow {
  event_id: string;
  instrument_id: string;
  timeframe: Timeframe;
  reference_side: ReferenceSide;
  reference_candle_open_time: Date | string;
  forming_candle_open_time: Date | string;
  reference_level: string;
  reference_high: string;
  reference_low: string;
  trigger_price: string;
  current_price: string;
  distance_pct: string;
  distance_abs: string;
  recross_count: number;
  detected_at: Date | string;
  last_updated_at: Date | string;
  data_quality: FxActiveEventRecord['dataQuality'];
  timeframe_health: FxActiveEventRecord['timeframeHealth'];
}

const fxCrossDetectorStates = new Map<string, FxDetectorEntry>();
const fxActiveEventsByLifecycle = new Map<string, FxActiveEventRecord>();
const fxActiveEventsById = new Map<string, FxActiveEventRecord>();
const fxEventCreationInFlight = new Set<string>();
const fxReferenceRecoveryInFlight = new Map<string, Promise<FxRecoveryResult>>();
const fxReferenceCheckInFlight = new Set<string>();
const fxLastReferenceRecoveryAt = new Map<string, number>();
let fxCatalogRecoveryInProgress = false;
const FX_REFERENCE_RECOVERY_RETRY_MS = 60 * 60 * 1_000;

interface FxRecoveryResult {
  sourceBars: number;
  candlesWritten: number;
  referencesReady: number;
  activeEventsLoaded: number;
  staleEventsResolved: number;
  staleEventsRetained: number;
}

function assertFxInstrument(instrument: FxInstrument): void {
  if (instrument.marketType !== 'FOREX' || !instrument.instrumentId.startsWith('FOREX:')) {
    throw new Error('FX event evaluation rejected a non-FX instrument.');
  }
}

function detectorKey(instrumentId: string, timeframe: Timeframe, side: ReferenceSide): string {
  return `${instrumentId}|${timeframe}|${side}`;
}

function lifecycleKey(timeframe: Timeframe, side: ReferenceSide): string {
  return `${timeframe}|${side}`;
}

function activeLifecycleKey(event: Pick<FxActiveEventRecord, 'instrumentId' | 'timeframe' | 'formingCandleOpenTime' | 'side'>): string {
  return `${event.instrumentId}|${event.timeframe}|${Date.parse(event.formingCandleOpenTime)}|${event.side}`;
}

function asIso(value: Date | string): string {
  const date = value instanceof Date ? value : new Date(value);
  if (!Number.isFinite(date.getTime())) throw new Error('FX event reference has an invalid timestamp.');
  return date.toISOString();
}

function mapActiveEventRow(row: FxActiveEventRow, instrument: FxInstrument): FxActiveEventRecord {
  return {
    eventId: row.event_id,
    instrumentId: row.instrument_id,
    symbol: instrument.symbol,
    timeframe: row.timeframe,
    side: row.reference_side,
    referenceCandleOpenTime: asIso(row.reference_candle_open_time),
    referenceCandleCloseTime: asIso(row.forming_candle_open_time),
    referenceLevel: Number(row.reference_level),
    referenceHigh: Number(row.reference_high),
    referenceLow: Number(row.reference_low),
    triggerPrice: Number(row.trigger_price),
    currentPrice: Number(row.current_price),
    distancePct: Number(row.distance_pct),
    distanceAbs: Number(row.distance_abs),
    formingCandleOpenTime: asIso(row.forming_candle_open_time),
    recrossCount: Number(row.recross_count),
    detectedAt: asIso(row.detected_at),
    lastUpdatedAt: asIso(row.last_updated_at),
    dataQuality: row.data_quality,
    timeframeHealth: row.timeframe_health,
  };
}

function cacheActiveEvent(event: FxActiveEventRecord): void {
  fxActiveEventsByLifecycle.set(activeLifecycleKey(event), event);
  fxActiveEventsById.set(event.eventId, event);
}

/** Evaluate FX-only HIGH/LOW crosses against current references. */
export async function evaluateFxCrosses(
  pool: Pool,
  instrument: FxInstrument,
  midpoint: number,
  at = new Date(),
): Promise<FxCrossCandidate[]> {
  assertFxInstrument(instrument);
  if (!Number.isFinite(midpoint) || midpoint <= 0 || !Number.isFinite(at.getTime())) return [];

  const referenceResult = await pool.query<FxReferenceRow>(
    `
      SELECT timeframe,
        candle_open_time AS reference_candle_open_time,
        candle_close_time AS reference_candle_close_time,
        high_price::text AS reference_high,
        low_price::text AS reference_low
      FROM candles
      WHERE instrument_id = $1 AND is_completed = TRUE AND is_reference_candle = TRUE
        AND candle_close_time <= $2
        AND EXISTS (
          SELECT 1 FROM instruments i
          WHERE i.instrument_id = candles.instrument_id AND i.market_type = 'FOREX'
        )
    `,
    [instrument.instrumentId, at],
  );
  if (referenceResult.rows.length === 0) return [];

  const formingWindows = new Map<Timeframe, ReturnType<typeof getFxCandleWindow>>();
  for (const row of referenceResult.rows) {
    formingWindows.set(row.timeframe, getFxCandleWindow(at, row.timeframe));
  }
  const activeResult = await pool.query<FxActiveDetectorRow>(
    `
      SELECT timeframe, reference_side, recross_count
      FROM active_events
      WHERE instrument_id = $1 AND market_type = 'FOREX'
        AND forming_candle_open_time = ANY($2::timestamptz[])
    `,
    [instrument.instrumentId, referenceResult.rows.map((row) => asIso(row.reference_candle_close_time))],
  );
  const activeByLifecycle = new Map(
    activeResult.rows.map((row) => [lifecycleKey(row.timeframe, row.reference_side), row]),
  );

  const candidates: FxCrossCandidate[] = [];
  for (const row of referenceResult.rows) {
    const referenceOpenIso = asIso(row.reference_candle_open_time);
    const referenceCloseIso = asIso(row.reference_candle_close_time);
    const referenceOpenMs = Date.parse(referenceOpenIso);
    const referenceCloseMs = Date.parse(referenceCloseIso);
    const formingWindow = formingWindows.get(row.timeframe);
    if (!formingWindow || formingWindow.openTimeMs !== referenceCloseMs || formingWindow.closeTimeMs <= at.getTime()) continue;

    for (const side of ['HIGH', 'LOW'] as const) {
      const referenceLevel = Number(side === 'HIGH' ? row.reference_high : row.reference_low);
      if (!Number.isFinite(referenceLevel) || referenceLevel <= 0) continue;
      const key = detectorKey(instrument.instrumentId, row.timeframe, side);
      const saved = fxCrossDetectorStates.get(key);
      const prevState = saved?.referenceCandleOpenTimeMs === referenceOpenMs
        ? saved.state
        : { armed: false, lastTickPrice: null };
      const active = activeByLifecycle.get(lifecycleKey(row.timeframe, side));
      const evaluated = evaluateTickCrossPure({
        side,
        referenceLevel,
        prevState,
        newPrice: midpoint,
        hasActiveEvent: Boolean(active),
        currentRecrossCount: active?.recross_count ?? 0,
      });
      fxCrossDetectorStates.set(key, {
        referenceCandleOpenTimeMs: referenceOpenMs,
        state: evaluated.nextState,
      });

      if (!evaluated.crossed || evaluated.action === 'NONE') continue;
      candidates.push({
        instrumentId: instrument.instrumentId,
        symbol: instrument.symbol,
        timeframe: row.timeframe,
        side,
        referenceCandleOpenTime: referenceOpenIso,
        referenceCandleCloseTime: referenceCloseIso,
        referenceHigh: Number(row.reference_high),
        referenceLow: Number(row.reference_low),
        referenceLevel,
        formingCandleOpenTime: referenceCloseIso,
        triggerPrice: midpoint,
        currentPrice: midpoint,
        detectedAt: at.toISOString(),
        action: evaluated.action,
        nextRecrossCount: evaluated.nextRecrossCount,
      });
    }
  }
  return candidates;
}

export function resetFxCrossDetector(instrumentId: string, timeframe?: Timeframe): void {
  for (const key of fxCrossDetectorStates.keys()) {
    if (key.startsWith(`${instrumentId}|`) && (!timeframe || key.startsWith(`${instrumentId}|${timeframe}|`))) {
      fxCrossDetectorStates.delete(key);
    }
  }
}

function activeEventSelectSql(): string {
  return `
    SELECT event_id, instrument_id, timeframe, reference_side,
      reference_candle_open_time, forming_candle_open_time,
      reference_level::text AS reference_level,
      reference_high::text AS reference_high,
      reference_low::text AS reference_low,
      trigger_price::text AS trigger_price,
      current_price::text AS current_price,
      distance_pct::text AS distance_pct,
      distance_abs::text AS distance_abs,
      recross_count, detected_at, last_updated_at, data_quality, timeframe_health
    FROM active_events
    WHERE market_type = 'FOREX' AND instrument_id = $1
      AND timeframe = $2 AND forming_candle_open_time = $3
      AND reference_side = $4
  `;
}

function quoteFromCandidate(instrument: FxInstrument, candidate: FxCrossCandidate): TiingoFxQuote {
  return {
    instrumentId: instrument.instrumentId,
    symbol: instrument.symbol,
    tiingoSymbol: instrument.tiingoSymbol,
    bidPrice: candidate.currentPrice,
    askPrice: candidate.currentPrice,
    midPrice: candidate.currentPrice,
    bidSize: null,
    askSize: null,
    quoteTimestamp: candidate.detectedAt,
    receivedAt: candidate.detectedAt,
  };
}

/** Insert an FX active event once per forming candle and reference side. */
export async function createFxActiveEvent(
  pool: Pool,
  instrument: FxInstrument,
  candidate: FxCrossCandidate,
): Promise<FxActiveEventRecord | null> {
  assertFxInstrument(instrument);
  if (candidate.instrumentId !== instrument.instrumentId || candidate.symbol !== instrument.symbol) return null;
  const key = `${candidate.instrumentId}|${candidate.timeframe}|${Date.parse(candidate.formingCandleOpenTime)}|${candidate.side}`;

  if (candidate.action === 'INCREMENT_RECROSS') {
    const cached = fxActiveEventsByLifecycle.get(key);
    const existingResult = cached
      ? null
      : await pool.query<FxActiveEventRow>(activeEventSelectSql(), [
        instrument.instrumentId,
        candidate.timeframe,
        candidate.formingCandleOpenTime,
        candidate.side,
      ]);
    const existing = cached ?? (existingResult?.rows[0] ? mapActiveEventRow(existingResult.rows[0], instrument) : null);
    return existing
      ? updateFxActiveEvent(pool, existing, quoteFromCandidate(instrument, candidate), candidate.nextRecrossCount)
      : null;
  }

  if (fxEventCreationInFlight.has(key)) return fxActiveEventsByLifecycle.get(key) ?? null;
  fxEventCreationInFlight.add(key);
  const { distanceAbs, distancePct } = computeEventDistancePure(candidate.currentPrice, candidate.referenceLevel);
  let client: PoolClient | null = null;
  try {
    client = await pool.connect();
    await client.query('BEGIN');
    const result = await client.query<FxActiveEventRow>(
      `
        INSERT INTO active_events (
          event_id, instrument_id, market_type, timeframe, reference_side,
          reference_candle_open_time, reference_level, reference_high, reference_low,
          forming_candle_open_time, trigger_price, current_price,
          distance_pct, distance_abs, recross_count, detected_at,
          turnover_24h_usd, open_interest_usd, open_interest_contracts,
          bid_depth_10_usd, ask_depth_10_usd, is_liquidity_qualified,
          scanner_relevance_score, source, timeframe_health, data_quality
        ) VALUES (
          $1::uuid, $2, 'FOREX', $3, $4, $5, $6, $7, $8, $9,
          $10, $11, $12, $13, 0, $14, NULL, NULL, NULL, NULL, NULL,
          TRUE, 0, 'TIINGO', 'HEALTHY', 'FRESH'
        )
        ON CONFLICT ON CONSTRAINT uq_active_events_lifecycle DO NOTHING
        RETURNING event_id, instrument_id, timeframe, reference_side,
          reference_candle_open_time, forming_candle_open_time,
          reference_level::text AS reference_level,
          reference_high::text AS reference_high,
          reference_low::text AS reference_low,
          trigger_price::text AS trigger_price,
          current_price::text AS current_price,
          distance_pct::text AS distance_pct,
          distance_abs::text AS distance_abs,
          recross_count, detected_at, last_updated_at, data_quality, timeframe_health
      `,
      [
        randomUUID(),
        instrument.instrumentId,
        candidate.timeframe,
        candidate.side,
        candidate.referenceCandleOpenTime,
        candidate.referenceLevel,
        candidate.referenceHigh,
        candidate.referenceLow,
        candidate.formingCandleOpenTime,
        candidate.triggerPrice,
        candidate.currentPrice,
        distancePct,
        distanceAbs,
        candidate.detectedAt,
      ],
    );
    let row = result.rows[0];
    if (!row) {
      const existing = await client.query<FxActiveEventRow>(activeEventSelectSql(), [
        instrument.instrumentId,
        candidate.timeframe,
        candidate.formingCandleOpenTime,
        candidate.side,
      ]);
      row = existing.rows[0];
    }
    await client.query('COMMIT');
    if (!row) return null;
    const event = mapActiveEventRow(row, instrument);
    cacheActiveEvent(event);
    return event;
  } catch (error) {
    await client?.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client?.release();
    fxEventCreationInFlight.delete(key);
  }
}

/** Update only a persisted FOREX event and retain its recross count. */
export async function updateFxActiveEvent(
  pool: Pool,
  event: FxActiveEventRecord,
  quote: TiingoFxQuote,
  recrossCount = event.recrossCount,
): Promise<FxActiveEventRecord | null> {
  if (!event.instrumentId.startsWith('FOREX:') || event.instrumentId !== quote.instrumentId ||
      event.symbol !== quote.symbol || !Number.isFinite(quote.midPrice) || quote.midPrice <= 0) return null;
  const { distanceAbs, distancePct } = computeEventDistancePure(quote.midPrice, event.referenceLevel);
  const result = await pool.query<FxActiveEventRow>(
    `
      UPDATE active_events SET
        current_price = $3,
        distance_abs = $4,
        distance_pct = $5,
        recross_count = GREATEST(recross_count, $6),
        last_updated_at = $7
      WHERE event_id = $1::uuid AND instrument_id = $2 AND market_type = 'FOREX'
      RETURNING event_id, instrument_id, timeframe, reference_side,
        reference_candle_open_time, forming_candle_open_time,
        reference_level::text AS reference_level,
        reference_high::text AS reference_high,
        reference_low::text AS reference_low,
        trigger_price::text AS trigger_price,
        current_price::text AS current_price,
        distance_pct::text AS distance_pct,
        distance_abs::text AS distance_abs,
        recross_count, detected_at, last_updated_at, data_quality, timeframe_health
    `,
    [event.eventId, event.instrumentId, quote.midPrice, distanceAbs, distancePct, recrossCount, quote.quoteTimestamp],
  );
  if (!result.rows[0]) return null;
  const next = mapActiveEventRow(result.rows[0], {
    instrumentId: event.instrumentId,
    symbol: event.symbol,
    marketType: 'FOREX',
    displayName: event.symbol,
    baseCurrency: '',
    quoteCurrency: '',
    tiingoSymbol: quote.tiingoSymbol,
    kind: 'FX_PAIR',
  });
  cacheActiveEvent(next);
  return next;
}

/** Update or create FX active rows for one accepted Tiingo quote. */
export async function processFxQuote(
  pool: Pool,
  instrument: FxInstrument,
  quote: TiingoFxQuote,
): Promise<FxActiveEventRecord[]> {
  assertFxInstrument(instrument);
  if (quote.instrumentId !== instrument.instrumentId || quote.symbol !== instrument.symbol) return [];
  const at = new Date(quote.quoteTimestamp);
  const crosses = await evaluateFxCrosses(pool, instrument, quote.midPrice, at);
  for (const cross of crosses) await createFxActiveEvent(pool, instrument, cross);

  const active = await pool.query<FxActiveEventRow>(
    `
      SELECT event_id, instrument_id, timeframe, reference_side,
        reference_candle_open_time, forming_candle_open_time,
        reference_level::text AS reference_level,
        reference_high::text AS reference_high,
        reference_low::text AS reference_low,
        trigger_price::text AS trigger_price,
        current_price::text AS current_price,
        distance_pct::text AS distance_pct,
        distance_abs::text AS distance_abs,
        recross_count, detected_at, last_updated_at, data_quality, timeframe_health
      FROM active_events
      WHERE instrument_id = $1 AND market_type = 'FOREX'
    `,
    [instrument.instrumentId],
  );
  const updated: FxActiveEventRecord[] = [];
  for (const row of active.rows) {
    const event = mapActiveEventRow(row, instrument);
    const eventWindow = getFxCandleWindow(event.formingCandleOpenTime, event.timeframe);
    if (at.getTime() >= eventWindow.closeTimeMs) {
      const closedResult = await pool.query<{
        candle_open_time: Date | string;
        candle_close_time: Date | string;
        open_price: string;
        high_price: string;
        low_price: string;
        close_price: string;
      }>(
        `
          SELECT candle_open_time, candle_close_time,
            open_price::text AS open_price, high_price::text AS high_price,
            low_price::text AS low_price, close_price::text AS close_price
          FROM candles
          WHERE instrument_id = $1 AND timeframe = $2
            AND candle_open_time = to_timestamp($3 / 1000.0)
            AND candle_close_time = to_timestamp($4 / 1000.0)
            AND is_completed = TRUE AND source = 'TIINGO'
          LIMIT 1
        `,
        [instrument.instrumentId, event.timeframe, eventWindow.openTimeMs, eventWindow.closeTimeMs],
      );
      const closed = closedResult.rows[0];
      if (closed) {
        await resolveFxEventsAtCandleClose(pool, instrument, event.timeframe, {
          instrumentId: instrument.instrumentId,
          timeframe: event.timeframe,
          openTimeMs: new Date(closed.candle_open_time).getTime(),
          closeTimeMs: new Date(closed.candle_close_time).getTime(),
          open: Number(closed.open_price),
          high: Number(closed.high_price),
          low: Number(closed.low_price),
          close: Number(closed.close_price),
          source: 'TIINGO',
          sampleCount: 0,
          isReconciledCorrection: false,
        });
      } else {
        // A closed-timeframe cross must not remain active when its verified
        // candle is unavailable. Keep the row only while its candle is live.
        await pool.query(
          "DELETE FROM active_events WHERE event_id = $1::uuid AND instrument_id = $2 AND market_type = 'FOREX'",
          [event.eventId, instrument.instrumentId],
        );
        fxActiveEventsById.delete(event.eventId);
        fxActiveEventsByLifecycle.delete(activeLifecycleKey(event));
        resetFxCrossDetector(event.instrumentId, event.timeframe);
      }
      continue;
    }
    const next = await updateFxActiveEvent(pool, event, quote, event.recrossCount);
    if (next) updated.push(next);
  }
  scheduleFxReferenceRecovery(pool, instrument, at);
  return updated;
}

function scheduleFxReferenceRecovery(pool: Pool, instrument: FxInstrument, at: Date): void {
  const instrumentId = instrument.instrumentId;
  const nowMs = at.getTime();
  if (fxCatalogRecoveryInProgress || fxReferenceRecoveryInFlight.has(instrumentId) || fxReferenceCheckInFlight.has(instrumentId) ||
      nowMs - (fxLastReferenceRecoveryAt.get(instrumentId) ?? 0) < FX_REFERENCE_RECOVERY_RETRY_MS) return;
  fxReferenceCheckInFlight.add(instrumentId);
  void (async () => {
    try {
      const result = await pool.query<{ timeframe: Timeframe; candle_close_time: Date | string }>(
        `
          SELECT timeframe, candle_close_time FROM candles
          WHERE instrument_id = $1 AND is_completed AND is_reference_candle
            AND candle_close_time <= $2
        `,
        [instrumentId, at],
      );
      const stale = result.rows.length !== 7 || result.rows.some((row) =>
        new Date(row.candle_close_time).getTime() !== getFxCandleWindow(at, row.timeframe).openTimeMs,
      );
      if (!stale) return;
      if (nowMs - (fxLastReferenceRecoveryAt.get(instrumentId) ?? 0) < FX_REFERENCE_RECOVERY_RETRY_MS) return;
      fxLastReferenceRecoveryAt.set(instrumentId, nowMs);
      const recovered = await recoverFxInstrument(pool, instrument);
      console.info(
        `[TiingoFX] Stale reference recovery instrument=${instrument.symbol} references=${recovered.referencesReady}/7 stale_resolved=${recovered.staleEventsResolved}`,
      );
    } catch (error) {
      const message = error instanceof Error ? error.message : String(error);
      console.warn(`[TiingoFX] Stale reference recovery failed instrument=${instrument.symbol} error=${message}`);
    } finally {
      fxReferenceCheckInFlight.delete(instrumentId);
    }
  })();
}

/** Persist a resolved FX event idempotently in append-only event history. */
export async function writeFxEventHistory(pool: Pool, resolved: FxResolvedEvent): Promise<boolean> {
  const { event, outcome, closedCandle, resolvedAt } = resolved;
  if (outcome === 'SAME_LEVEL') return false;
  if (!event.instrumentId.startsWith('FOREX:') || closedCandle.instrumentId !== event.instrumentId ||
      closedCandle.timeframe !== event.timeframe || closedCandle.closeTimeMs <= closedCandle.openTimeMs) {
    throw new Error('FX event history rejected an invalid event/candle pairing.');
  }
  const maxExcursion = event.side === 'HIGH' ? closedCandle.high : closedCandle.low;
  const { distanceAbs, distancePct } = computeEventDistancePure(closedCandle.close, event.referenceLevel);
  const result = await pool.query(
    `
      INSERT INTO event_history (
        event_id, instrument_id, market_type, timeframe, reference_side,
        reference_candle_open_time, reference_level, reference_high, reference_low,
        event_candle_open_time, event_candle_close_time, trigger_price, close_price,
        max_excursion_price, final_distance_pct, final_distance_abs,
        event_type, lifecycle_state, final_outcome, recross_count,
        detected_at, resolved_at, turnover_24h_usd_at_event,
        open_interest_usd_at_event, open_interest_contracts_at_event,
        bid_depth_10_usd_at_event, ask_depth_10_usd_at_event,
        qualified_at_detection, source, data_quality_at_event
      ) VALUES (
        $1::uuid, $2, 'FOREX', $3, $4, $5, $6, $7, $8,
        $9, $10, $11, $12, $13, $14, $15,
        $16, NULL, $16, $17, $18, $19, NULL, NULL, NULL, NULL, NULL,
        TRUE, 'TIINGO', $20
      )
      ON CONFLICT (event_id) DO NOTHING
      RETURNING event_id
    `,
    [
      event.eventId,
      event.instrumentId,
      event.timeframe,
      event.side,
      event.referenceCandleOpenTime,
      event.referenceLevel,
      event.referenceHigh,
      event.referenceLow,
      new Date(closedCandle.openTimeMs).toISOString(),
      new Date(closedCandle.closeTimeMs).toISOString(),
      event.triggerPrice,
      closedCandle.close,
      maxExcursion,
      distancePct,
      distanceAbs,
      outcome,
      event.recrossCount,
      event.detectedAt,
      resolvedAt,
      event.dataQuality,
    ],
  );
  return (result.rowCount ?? 0) > 0;
}

/** Remove an FX active row only after its history has been recorded. */
export async function removeResolvedFxActiveEvent(
  pool: Pool,
  event: FxActiveEventRecord,
  outcome: FinalEventOutcome,
): Promise<void> {
  if (!event.instrumentId.startsWith('FOREX:')) throw new Error('FX active-event removal rejected a non-FX instrument.');
  if (outcome !== 'SAME_LEVEL') {
    const history = await pool.query(
      "SELECT 1 FROM event_history WHERE event_id = $1::uuid AND market_type = 'FOREX'",
      [event.eventId],
    );
    if (history.rowCount === 0) throw new Error(`FX event ${event.eventId} has no history row; active row retained.`);
  }
  const removed = await pool.query(
    "DELETE FROM active_events WHERE event_id = $1::uuid AND instrument_id = $2 AND market_type = 'FOREX' RETURNING event_id",
    [event.eventId, event.instrumentId],
  );
  fxActiveEventsById.delete(event.eventId);
  fxActiveEventsByLifecycle.delete(activeLifecycleKey(event));
  if (removed.rowCount) {
    await refreshFxReferenceCandle(pool, {
      instrumentId: event.instrumentId,
      symbol: event.symbol,
      displayName: event.symbol,
      baseCurrency: '',
      quoteCurrency: '',
      tiingoSymbol: '',
      marketType: 'FOREX',
      kind: 'FX_PAIR',
    }, event.timeframe);
    resetFxCrossDetector(event.instrumentId, event.timeframe);
  }
}

/** Classify closed FX candles, persist outcomes, remove active rows, and re-arm on the new reference. */
export async function resolveFxEventsAtCandleClose(
  pool: Pool,
  instrument: FxInstrument,
  timeframe: Timeframe,
  closedCandle: FxMidpointBar,
): Promise<FxResolvedEvent[]> {
  assertFxInstrument(instrument);
  if (closedCandle.instrumentId !== instrument.instrumentId || closedCandle.timeframe !== timeframe ||
      closedCandle.closeTimeMs <= closedCandle.openTimeMs || closedCandle.closeTimeMs > Date.now()) return [];
  const persistedCandle = await pool.query<{
    open_price: string;
    high_price: string;
    low_price: string;
    close_price: string;
  }>(
    `
      SELECT open_price::text AS open_price, high_price::text AS high_price,
        low_price::text AS low_price, close_price::text AS close_price
      FROM candles c JOIN instruments i USING (instrument_id)
      WHERE c.instrument_id = $1 AND i.market_type = 'FOREX' AND c.timeframe = $2
        AND c.candle_open_time = to_timestamp($3 / 1000.0)
        AND c.candle_close_time = to_timestamp($4 / 1000.0)
        AND c.is_completed = TRUE AND c.source = 'TIINGO'
    `,
    [instrument.instrumentId, timeframe, closedCandle.openTimeMs, closedCandle.closeTimeMs],
  );
  const stored = persistedCandle.rows[0];
  if (!stored || Number(stored.open_price) !== closedCandle.open ||
      Number(stored.high_price) !== closedCandle.high || Number(stored.low_price) !== closedCandle.low ||
      Number(stored.close_price) !== closedCandle.close) {
    throw new Error('FX event resolution requires the matching completed candle to be persisted first.');
  }
  const rows = await pool.query<FxActiveEventRow>(
    `
      SELECT event_id, instrument_id, timeframe, reference_side,
        reference_candle_open_time, forming_candle_open_time,
        reference_level::text AS reference_level,
        reference_high::text AS reference_high,
        reference_low::text AS reference_low,
        trigger_price::text AS trigger_price,
        current_price::text AS current_price,
        distance_pct::text AS distance_pct,
        distance_abs::text AS distance_abs,
        recross_count, detected_at, last_updated_at, data_quality, timeframe_health
      FROM active_events
      WHERE instrument_id = $1 AND market_type = 'FOREX' AND timeframe = $2
        AND forming_candle_open_time = to_timestamp($3 / 1000.0)
      FOR UPDATE
    `,
    [instrument.instrumentId, timeframe, closedCandle.openTimeMs],
  );
  if (rows.rows.length === 0) {
    await refreshFxReferenceCandle(pool, instrument, timeframe);
    return [];
  }
  const results: FxResolvedEvent[] = [];
  for (const row of rows.rows) {
    const event = mapActiveEventRow(row, instrument);
    const outcome = classifyEventOutcomePure(event.side, event.referenceLevel, closedCandle.close);
    const resolved = { event, outcome, closedCandle, resolvedAt: new Date().toISOString() };
    await writeFxEventHistory(pool, resolved);
    await removeResolvedFxActiveEvent(pool, event, outcome);
    results.push(resolved);
  }
  return results;
}

/** Restore FX-only active and detector state after startup or a feed interruption. */
async function recoverFxInstrumentCore(
  pool: Pool,
  instrument: FxInstrument,
): Promise<FxRecoveryResult> {
  assertFxInstrument(instrument);
  const seed = await seedFxCandles(pool, instrument);
  resetFxCrossDetector(instrument.instrumentId);
  const refs = await pool.query<{ timeframe: Timeframe; candle_open_time: Date | string; candle_close_time: Date | string }>(
    `
      SELECT timeframe, candle_open_time, candle_close_time FROM candles
      WHERE instrument_id = $1 AND is_completed AND is_reference_candle AND candle_close_time <= NOW()
    `,
    [instrument.instrumentId],
  );
  const referenceByTimeframe = new Map(refs.rows.map((row) => [row.timeframe, row]));
  const activeRows = await pool.query<FxActiveEventRow>(
    `
      SELECT event_id, instrument_id, timeframe, reference_side,
        reference_candle_open_time, forming_candle_open_time,
        reference_level::text AS reference_level,
        reference_high::text AS reference_high,
        reference_low::text AS reference_low,
        trigger_price::text AS trigger_price,
        current_price::text AS current_price,
        distance_pct::text AS distance_pct,
        distance_abs::text AS distance_abs,
        recross_count, detected_at, last_updated_at, data_quality, timeframe_health
      FROM active_events WHERE instrument_id = $1 AND market_type = 'FOREX'
    `,
    [instrument.instrumentId],
  );
  let staleEventsResolved = 0;
  let staleEventsRetained = 0;
  const resolvedEventIds = new Set<string>();
  for (const row of activeRows.rows) {
    const event = mapActiveEventRow(row, instrument);
    if (resolvedEventIds.has(event.eventId)) continue;
    const currentReference = referenceByTimeframe.get(event.timeframe);
    const currentRefOpen = currentReference ? asIso(currentReference.candle_open_time) : null;
    if (currentRefOpen !== event.referenceCandleOpenTime) {
      const closed = await pool.query<{
        candle_open_time: Date | string;
        candle_close_time: Date | string;
        open_price: string;
        high_price: string;
        low_price: string;
        close_price: string;
      }>(
        `
          SELECT candle_open_time, candle_close_time,
            open_price::text AS open_price, high_price::text AS high_price,
            low_price::text AS low_price, close_price::text AS close_price
          FROM candles WHERE instrument_id = $1 AND timeframe = $2
            AND candle_open_time = $3 AND is_completed = TRUE
        `,
        [instrument.instrumentId, event.timeframe, event.formingCandleOpenTime],
      );
      const candle = closed.rows[0];
      if (candle) {
        const closedCandle: FxMidpointBar = {
          instrumentId: instrument.instrumentId,
          timeframe: event.timeframe,
          openTimeMs: Date.parse(asIso(candle.candle_open_time)),
          closeTimeMs: Date.parse(asIso(candle.candle_close_time)),
          open: Number(candle.open_price),
          high: Number(candle.high_price),
          low: Number(candle.low_price),
          close: Number(candle.close_price),
          source: 'TIINGO',
          sampleCount: 0,
          isReconciledCorrection: false,
        };
        const resolved = await resolveFxEventsAtCandleClose(pool, instrument, event.timeframe, closedCandle);
        staleEventsResolved += resolved.length;
        for (const item of resolved) resolvedEventIds.add(item.event.eventId);
        if (resolved.length > 0) continue;
      }
      staleEventsRetained += 1;
      await pool.query(
        "UPDATE active_events SET timeframe_health = 'STALE', data_quality = 'STALE' WHERE event_id = $1::uuid AND market_type = 'FOREX'",
        [event.eventId],
      );
      event.timeframeHealth = 'STALE';
      event.dataQuality = 'STALE';
    }
    cacheActiveEvent(event);
  }
  return {
    sourceBars: seed.sourceBars,
    candlesWritten: seed.candlesWritten,
    referencesReady: seed.referencesReady,
    activeEventsLoaded: activeRows.rowCount ?? activeRows.rows.length,
    staleEventsResolved,
    staleEventsRetained,
  };
}

export function recoverFxInstrument(pool: Pool, instrument: FxInstrument): Promise<FxRecoveryResult> {
  const existing = fxReferenceRecoveryInFlight.get(instrument.instrumentId);
  if (existing) return existing;
  fxLastReferenceRecoveryAt.set(instrument.instrumentId, Date.now());
  const recovery = recoverFxInstrumentCore(pool, instrument)
    .finally(() => fxReferenceRecoveryInFlight.delete(instrument.instrumentId));
  fxReferenceRecoveryInFlight.set(instrument.instrumentId, recovery);
  return recovery;
}

export async function recoverFxCatalog(
  pool: Pool,
  instruments: readonly FxInstrument[],
): Promise<Array<{ instrumentId: string; result: FxRecoveryResult | null }>> {
  fxCatalogRecoveryInProgress = true;
  const results: Array<{ instrumentId: string; result: FxRecoveryResult | null }> = [];
  try {
    // Recover the requested gold instrument first so its HTF references and
    // event detection are ready without waiting for every FX pair's history.
    const recoveryOrder = [...instruments].sort((left, right) =>
      Number(right.kind === 'SPOT_METAL') - Number(left.kind === 'SPOT_METAL'),
    );
    for (const instrument of recoveryOrder) {
      try {
        const result = await recoverFxInstrument(pool, instrument);
        results.push({ instrumentId: instrument.instrumentId, result });
        console.info(
          `[TiingoFX] Recovery complete instrument=${instrument.symbol} candles=${result.candlesWritten} references=${result.referencesReady}/7 active=${result.activeEventsLoaded} stale_resolved=${result.staleEventsResolved} stale_retained=${result.staleEventsRetained}`,
        );
      } catch (error) {
        const message = error instanceof Error ? error.message : 'unknown error';
        console.warn(`[TiingoFX] Recovery failed instrument=${instrument.symbol} error=${message}`);
        results.push({ instrumentId: instrument.instrumentId, result: null });
      }
    }
  } finally {
    fxCatalogRecoveryInProgress = false;
  }
  return results;
}

export function getFxActiveEventSnapshot(): FxActiveEventRecord[] {
  return Array.from(fxActiveEventsById.values(), (event) => ({ ...event }));
}
