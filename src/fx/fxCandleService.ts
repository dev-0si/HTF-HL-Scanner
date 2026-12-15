import type { Pool } from 'pg';
import type { Timeframe } from '../types/scanner.ts';
import type { FxInstrument } from './tiingoFxFeed.ts';

export interface FxCandleWindow {
  timeframe: Timeframe;
  openTimeMs: number;
  closeTimeMs: number;
}

export interface FxHistoryBar {
  instrumentId: string;
  tiingoSymbol: string;
  timeMs: number;
  open: number;
  high: number;
  low: number;
  close: number;
}

export interface FxMidpointBar {
  instrumentId: string;
  timeframe: Timeframe;
  openTimeMs: number;
  closeTimeMs: number;
  open: number;
  high: number;
  low: number;
  close: number;
  source: 'TIINGO';
  sampleCount: number;
  isReconciledCorrection: boolean;
}

const FX_TIME_ZONE = 'America/New_York';
const FX_HISTORY_RESAMPLE = '1hour';
// Tiingo returned 6,950 hourly rows for a 378-day probe; 350-day chunks leave headroom below that observed response size.
const FX_HISTORY_CHUNK_DAYS = 350;
const FX_INTERBANK_START_MS = Date.UTC(2026, 11, 7);
const DEFAULT_FX_HISTORY_REQUESTS_PER_HOUR = 45;
const FX_HISTORY_MIN_REQUEST_INTERVAL_MS = 15_000;
const fxHistoryRequestTimes: number[] = [];
const FX_HISTORY_RATE_LIMIT_LOCK_ID = 104731;

const nyDateTimeFormatter = new Intl.DateTimeFormat('en-US', {
  timeZone: FX_TIME_ZONE,
  year: 'numeric',
  month: '2-digit',
  day: '2-digit',
  hour: '2-digit',
  minute: '2-digit',
  second: '2-digit',
  hourCycle: 'h23',
});

function assertFxInstrument(instrument: FxInstrument): void {
  if (instrument.marketType !== 'FOREX' || !instrument.instrumentId.startsWith('FOREX:')) {
    throw new Error('FX candle operation rejected a non-FX instrument.');
  }
}

function finitePositive(value: unknown): value is number {
  return typeof value === 'number' && Number.isFinite(value) && value > 0;
}

function nyParts(date: Date): { year: number; month: number; day: number; hour: number; minute: number; second: number } {
  const parts = nyDateTimeFormatter.formatToParts(date);
  const value = (type: string) => Number(parts.find((part) => part.type === type)?.value);
  return {
    year: value('year'), month: value('month'), day: value('day'),
    hour: value('hour'), minute: value('minute'), second: value('second'),
  };
}

function dateOnlyMs(year: number, month: number, day: number): number {
  return Date.UTC(year, month - 1, day);
}

function dateOnlyParts(dateOnly: number): { year: number; month: number; day: number } {
  const date = new Date(dateOnly);
  return { year: date.getUTCFullYear(), month: date.getUTCMonth() + 1, day: date.getUTCDate() };
}

function addDateOnlyDays(dateOnly: number, days: number): number {
  return dateOnly + days * 86_400_000;
}

function nyWallTimeToUtcMs(year: number, month: number, day: number, hour: number, minute = 0): number {
  const desiredWallMs = Date.UTC(year, month - 1, day, hour, minute, 0);
  let guessMs = desiredWallMs;
  for (let attempt = 0; attempt < 5; attempt += 1) {
    const p = nyParts(new Date(guessMs));
    const representedWallMs = Date.UTC(p.year, p.month - 1, p.day, p.hour, p.minute, p.second);
    const deltaMs = desiredWallMs - representedWallMs;
    if (deltaMs === 0) break;
    guessMs += deltaMs;
  }
  return guessMs;
}

function sessionDateFor(timestamp: Date): number {
  const p = nyParts(timestamp);
  const localDate = dateOnlyMs(p.year, p.month, p.day);
  return p.hour >= 17 ? localDate : addDateOnlyDays(localDate, -1);
}

function windowAtLocalBoundary(
  timeframe: Timeframe,
  startDateOnly: number,
  endDateOnly: number,
): FxCandleWindow {
  const start = dateOnlyParts(startDateOnly);
  const end = dateOnlyParts(endDateOnly);
  return {
    timeframe,
    openTimeMs: nyWallTimeToUtcMs(start.year, start.month, start.day, 17),
    closeTimeMs: nyWallTimeToUtcMs(end.year, end.month, end.day, 17),
  };
}

export function getFxCandleWindow(timestamp: Date | string | number, timeframe: Timeframe): FxCandleWindow {
  const date = timestamp instanceof Date ? timestamp : new Date(timestamp);
  if (!Number.isFinite(date.getTime())) throw new Error('FX candle window received an invalid timestamp.');

  const sessionDate = sessionDateFor(date);
  const p = dateOnlyParts(sessionDate);
  if (timeframe === '4H') {
    const local = nyParts(date);
    const minutesFromSessionOpen = local.hour >= 17
      ? (local.hour - 17) * 60 + local.minute
      : (local.hour + 7) * 60 + local.minute;
    const slotStartMinutes = Math.floor(minutesFromSessionOpen / 240) * 240;
    const startDayOffset = Math.floor((17 * 60 + slotStartMinutes) / 1_440);
    const startMinutesInDay = (17 * 60 + slotStartMinutes) % 1_440;
    const startDate = dateOnlyParts(addDateOnlyDays(sessionDate, startDayOffset));
    const endTotalMinutes = startMinutesInDay + 240;
    const endDayOffset = Math.floor(endTotalMinutes / 1_440);
    const endMinutesInDay = endTotalMinutes % 1_440;
    const endDate = dateOnlyParts(addDateOnlyDays(addDateOnlyDays(sessionDate, startDayOffset), endDayOffset));
    const openTimeMs = nyWallTimeToUtcMs(startDate.year, startDate.month, startDate.day, Math.floor(startMinutesInDay / 60), startMinutesInDay % 60);
    const closeTimeMs = nyWallTimeToUtcMs(endDate.year, endDate.month, endDate.day, Math.floor(endMinutesInDay / 60), endMinutesInDay % 60);
    return { timeframe, openTimeMs, closeTimeMs };
  }

  if (timeframe === 'D') return windowAtLocalBoundary(timeframe, sessionDate, addDateOnlyDays(sessionDate, 1));

  if (timeframe === 'W') {
    const weekday = new Date(sessionDate).getUTCDay();
    const start = addDateOnlyDays(sessionDate, -weekday);
    return windowAtLocalBoundary(timeframe, start, addDateOnlyDays(start, 7));
  }

  const monthIndex = p.year * 12 + (p.month - 1);
  const periodMonths = timeframe === 'M' ? 1 : timeframe === '3M' ? 3 : timeframe === '6M' ? 6 : 12;
  const firstPeriodMonth = Math.floor(monthIndex / periodMonths) * periodMonths;
  const startYear = Math.floor(firstPeriodMonth / 12);
  const startMonth = (firstPeriodMonth % 12) + 1;
  const nextMonthIndex = firstPeriodMonth + periodMonths;
  const endYear = Math.floor(nextMonthIndex / 12);
  const endMonth = (nextMonthIndex % 12) + 1;
  return windowAtLocalBoundary(
    timeframe,
    dateOnlyMs(startYear, startMonth, 1),
    dateOnlyMs(endYear, endMonth, 1),
  );
}

export function aggregateFxMidpointBar(
  instrument: FxInstrument,
  timeframe: Timeframe,
  window: FxCandleWindow,
  sourceBars: readonly FxHistoryBar[],
): FxMidpointBar | null {
  assertFxInstrument(instrument);
  const validBars = sourceBars
    .filter((bar) => bar.instrumentId === instrument.instrumentId &&
      Number.isFinite(bar.timeMs) &&
      finitePositive(bar.open) && finitePositive(bar.high) && finitePositive(bar.low) && finitePositive(bar.close) &&
      bar.high >= Math.max(bar.open, bar.close, bar.low) &&
      bar.low <= Math.min(bar.open, bar.close, bar.high) &&
      bar.timeMs >= window.openTimeMs && bar.timeMs < window.closeTimeMs)
    .sort((a, b) => a.timeMs - b.timeMs);
  if (validBars.length === 0) return null;

  const first = validBars[0];
  const last = validBars[validBars.length - 1];
  return {
    instrumentId: instrument.instrumentId,
    timeframe,
    openTimeMs: window.openTimeMs,
    closeTimeMs: window.closeTimeMs,
    open: first.open,
    high: Math.max(...validBars.map((bar) => bar.high)),
    low: Math.min(...validBars.map((bar) => bar.low)),
    close: last.close,
    source: 'TIINGO',
    sampleCount: validBars.length,
    isReconciledCorrection: false,
  };
}

function parseTiingoHistoryRows(payload: unknown, instrument: FxInstrument): FxHistoryBar[] {
  if (!Array.isArray(payload)) throw new Error('Tiingo FX history returned an unexpected response shape.');
  const bars: FxHistoryBar[] = [];
  for (const value of payload) {
    if (typeof value !== 'object' || value === null) continue;
    const row = value as Record<string, unknown>;
    const ticker = typeof row.ticker === 'string' ? row.ticker.trim().toLowerCase() : '';
    const timeMs = typeof row.date === 'string' ? Date.parse(row.date) : NaN;
    const open = Number(row.open);
    const high = Number(row.high);
    const low = Number(row.low);
    const close = Number(row.close);
    if (ticker !== instrument.tiingoSymbol || !Number.isFinite(timeMs)) continue;
    if (![open, high, low, close].every(finitePositive) || high < Math.max(open, close, low) || low > Math.min(open, close, high)) continue;
    bars.push({ instrumentId: instrument.instrumentId, tiingoSymbol: ticker, timeMs, open, high, low, close });
  }
  return bars;
}

function utcDateString(date: Date): string {
  return date.toISOString().slice(0, 10);
}

function addUtcDays(date: Date, days: number): Date {
  const next = new Date(date);
  next.setUTCDate(next.getUTCDate() + days);
  return next;
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

async function waitForFxHistoryRequestSlot(requestLimit: number, pool?: Pool): Promise<void> {
  if (pool) {
    while (true) {
      const client = await pool.connect();
      let slotReserved = false;
      let waitMs = 250;
      try {
        await client.query('BEGIN');
        await client.query('SELECT pg_advisory_xact_lock($1)', [FX_HISTORY_RATE_LIMIT_LOCK_ID]);
        await client.query(`
          CREATE TABLE IF NOT EXISTS tiingo_fx_history_request_log (
            request_started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
          )
        `);
        await client.query(`
          DELETE FROM tiingo_fx_history_request_log
          WHERE request_started_at <= clock_timestamp() - INTERVAL '1 hour'
        `);
        const result = await client.query<{
          request_count: number;
          window_wait_ms: number | null;
          spacing_wait_ms: number | null;
        }>(`
          SELECT COUNT(*)::int AS request_count,
            CEIL(EXTRACT(EPOCH FROM (
              MIN(request_started_at) + INTERVAL '1 hour' - clock_timestamp()
            )) * 1000)::int AS window_wait_ms,
            CEIL(EXTRACT(EPOCH FROM (
              MAX(request_started_at) + ($1::int * INTERVAL '1 millisecond') - clock_timestamp()
            )) * 1000)::int AS spacing_wait_ms
          FROM tiingo_fx_history_request_log
        `, [FX_HISTORY_MIN_REQUEST_INTERVAL_MS]);
        if (result.rows[0].request_count < requestLimit) {
          const spacingWait = result.rows[0].spacing_wait_ms ?? 0;
          if (spacingWait <= 0) {
            await client.query('INSERT INTO tiingo_fx_history_request_log DEFAULT VALUES');
            slotReserved = true;
          } else {
            waitMs = spacingWait;
          }
        } else {
          waitMs = Math.max(250, result.rows[0].window_wait_ms ?? 250);
        }
        await client.query('COMMIT');
      } catch (error) {
        await client.query('ROLLBACK').catch(() => undefined);
        throw error;
      } finally {
        client.release();
      }
      if (slotReserved) return;
      await sleep(waitMs + 250);
    }
  }

  while (true) {
    const now = Date.now();
    while (fxHistoryRequestTimes.length > 0 && now - fxHistoryRequestTimes[0] >= 60 * 60 * 1_000) {
      fxHistoryRequestTimes.shift();
    }
    const spacingWait = fxHistoryRequestTimes.length > 0
      ? fxHistoryRequestTimes[fxHistoryRequestTimes.length - 1] + FX_HISTORY_MIN_REQUEST_INTERVAL_MS - now
      : 0;
    if (fxHistoryRequestTimes.length < requestLimit && spacingWait <= 0) {
      fxHistoryRequestTimes.push(now);
      return;
    }
    await sleep(Math.max(250, fxHistoryRequestTimes.length >= requestLimit
      ? fxHistoryRequestTimes[0] + 60 * 60 * 1_000 - now + 250
      : spacingWait + 250));
  }
}

export async function fetchTiingoFxHistory(
  instrument: FxInstrument,
  start: Date | string,
  end: Date | string,
  options: { pool?: Pool; legacy?: boolean; resampleFreq?: string } = {},
): Promise<FxHistoryBar[]> {
  assertFxInstrument(instrument);
  const token = process.env.TIINGO_API_TOKEN?.trim();
  if (!token) throw new Error('TIINGO_API_TOKEN is required for FX history.');
  const startDate = start instanceof Date ? new Date(start) : new Date(start);
  const endDate = end instanceof Date ? new Date(end) : new Date(end);
  if (!Number.isFinite(startDate.getTime()) || !Number.isFinite(endDate.getTime()) || startDate > endDate) {
    throw new Error('FX history received an invalid date range.');
  }
  const configuredLimit = Number(process.env.TIINGO_FX_HISTORY_REQUESTS_PER_HOUR);
  const requestLimit = Number.isInteger(configuredLimit) && configuredLimit > 0
    ? configuredLimit
    : DEFAULT_FX_HISTORY_REQUESTS_PER_HOUR;

  const byTimestamp = new Map<number, FxHistoryBar>();
  let chunkStart = new Date(Date.UTC(startDate.getUTCFullYear(), startDate.getUTCMonth(), startDate.getUTCDate()));
  const finalDate = new Date(Date.UTC(endDate.getUTCFullYear(), endDate.getUTCMonth(), endDate.getUTCDate()));
  while (chunkStart <= finalDate) {
    const chunkEnd = new Date(Math.min(addUtcDays(chunkStart, FX_HISTORY_CHUNK_DAYS - 1).getTime(), finalDate.getTime()));
    const url = new URL(`https://api.tiingo.com/tiingo/fx/${encodeURIComponent(instrument.tiingoSymbol)}/prices`);
    url.searchParams.set('startDate', utcDateString(chunkStart));
    url.searchParams.set('endDate', utcDateString(chunkEnd));
    url.searchParams.set('resampleFreq', options.resampleFreq ?? FX_HISTORY_RESAMPLE);
    if (options.legacy) url.searchParams.set('legacy', 'true');

    let response: Response | null = null;
    for (let attempt = 0; attempt < 4; attempt += 1) {
      await waitForFxHistoryRequestSlot(requestLimit, options.pool);
      response = await fetch(url, {
        headers: { Authorization: `Token ${token}`, Accept: 'application/json' },
        signal: AbortSignal.timeout(30_000),
      });
      if (response.ok) break;
      if (response.status !== 429 && response.status < 500) {
        throw new Error(`Tiingo FX history request failed with HTTP ${response.status}.`);
      }
      if (attempt === 3) throw new Error(`Tiingo FX history request failed after retries (HTTP ${response.status}).`);
      const retryAfter = response.headers.get('retry-after');
      const retryAfterSeconds = Number(retryAfter);
      const retryAfterDateMs = retryAfter ? Date.parse(retryAfter) - Date.now() : NaN;
      const retryDelayMs = Number.isFinite(retryAfterSeconds) && retryAfterSeconds > 0
        ? retryAfterSeconds * 1_000
        : Number.isFinite(retryAfterDateMs) && retryAfterDateMs > 0
          ? retryAfterDateMs
          : 1_000 * (2 ** attempt);
      await sleep(Math.min(retryDelayMs, 60 * 60 * 1_000));
    }
    if (!response?.ok) throw new Error('Tiingo FX history request did not complete.');

    const rows = parseTiingoHistoryRows(await response.json(), instrument);
    for (const bar of rows) byTimestamp.set(bar.timeMs, bar);
    chunkStart = addUtcDays(chunkEnd, 1);
  }

  return Array.from(byTimestamp.values()).sort((a, b) => a.timeMs - b.timeMs);
}

export async function upsertFxInstrument(pool: Pool, instrument: FxInstrument): Promise<void> {
  assertFxInstrument(instrument);
  const result = await pool.query<{ instrument_id: string }>(
    `
      INSERT INTO instruments (
        instrument_id, market_type, display_symbol, mexc_symbol, tiingo_symbol,
        base_asset, quote_asset, contract_type, is_perpetual, status,
        is_public_api_available, normalization_metadata, discovered_at, updated_at
      )
      VALUES (
        $1, 'FOREX', $2, NULL, $3, $4, $5,
        $6, FALSE, 'ACTIVE', TRUE, $7::jsonb, NOW(), NOW()
      )
      ON CONFLICT (instrument_id) DO UPDATE SET
        display_symbol = EXCLUDED.display_symbol,
        tiingo_symbol = EXCLUDED.tiingo_symbol,
        base_asset = EXCLUDED.base_asset,
        quote_asset = EXCLUDED.quote_asset,
        contract_type = EXCLUDED.contract_type,
        is_perpetual = FALSE,
        status = 'ACTIVE',
        is_public_api_available = TRUE,
        normalization_metadata = EXCLUDED.normalization_metadata,
        updated_at = NOW()
      WHERE instruments.market_type = 'FOREX'
      RETURNING instrument_id
    `,
    [
      instrument.instrumentId,
      instrument.symbol,
      instrument.tiingoSymbol,
      instrument.baseCurrency,
      instrument.quoteCurrency,
      instrument.kind === 'SPOT_METAL' ? 'SPOT_METAL' : 'SPOT_FX',
      JSON.stringify({
        data_provider: 'TIINGO',
        feed: 'FX_INTERBANK',
        price_basis: 'MIDPOINT',
        interbank_history_start: '2026-12-07',
        earlier_history_source: 'TIINGO_LEGACY_FILL',
      }),
    ],
  );
  if (result.rows.length !== 1) throw new Error(`FX instrument ID collision for ${instrument.instrumentId}.`);
}

export async function upsertFxCandles(pool: Pool, instrument: FxInstrument, candles: readonly FxMidpointBar[]): Promise<number> {
  assertFxInstrument(instrument);
  const batches: FxMidpointBar[][] = [];
  for (let index = 0; index < candles.length; index += 500) batches.push(candles.slice(index, index + 500));
  let affected = 0;
  for (const batch of batches) {
    for (const candle of batch) {
      if (candle.instrumentId !== instrument.instrumentId || candle.source !== 'TIINGO' ||
          !Number.isFinite(candle.openTimeMs) || !Number.isFinite(candle.closeTimeMs) || candle.closeTimeMs <= candle.openTimeMs ||
          ![candle.open, candle.high, candle.low, candle.close].every(finitePositive) || candle.high < Math.max(candle.open, candle.close, candle.low) || candle.low > Math.min(candle.open, candle.close, candle.high)) {
        throw new Error('FX candle batch failed validation.');
      }
    }
    const result = await pool.query(
      `
        INSERT INTO candles (
          instrument_id, timeframe, candle_open_time, candle_close_time,
          open_price, high_price, low_price, close_price, is_completed,
          is_reference_candle, source, is_reconciled_correction
        )
        SELECT
          $1::varchar,
          x.timeframe,
          to_timestamp(x.open_ms / 1000.0),
          to_timestamp(x.close_ms / 1000.0),
          x.open_price,
          x.high_price,
          x.low_price,
          x.close_price,
          TRUE,
          FALSE,
          'TIINGO',
          x.is_correction
        FROM jsonb_to_recordset($2::jsonb) AS x(
          timeframe varchar(4), open_ms bigint, close_ms bigint,
          open_price numeric, high_price numeric, low_price numeric,
          close_price numeric, is_correction boolean
        )
        WHERE EXISTS (
          SELECT 1 FROM instruments i
          WHERE i.instrument_id = $1::varchar AND i.market_type = 'FOREX'
        )
        ON CONFLICT (instrument_id, timeframe, candle_open_time) DO UPDATE SET
          candle_close_time = EXCLUDED.candle_close_time,
          open_price = EXCLUDED.open_price,
          high_price = EXCLUDED.high_price,
          low_price = EXCLUDED.low_price,
          close_price = EXCLUDED.close_price,
          is_completed = TRUE,
          source = 'TIINGO',
          is_reconciled_correction = candles.is_reconciled_correction OR EXCLUDED.is_reconciled_correction OR (
            candles.open_price <> EXCLUDED.open_price OR
            candles.high_price <> EXCLUDED.high_price OR
            candles.low_price <> EXCLUDED.low_price OR
            candles.close_price <> EXCLUDED.close_price
          )
        RETURNING candle_id
      `,
      [instrument.instrumentId, JSON.stringify(batch.map((candle) => ({
        timeframe: candle.timeframe,
        open_ms: candle.openTimeMs,
        close_ms: candle.closeTimeMs,
        open_price: candle.open,
        high_price: candle.high,
        low_price: candle.low,
        close_price: candle.close,
        is_correction: candle.isReconciledCorrection,
      })))],
    );
    affected += result.rowCount ?? 0;
  }
  return affected;
}

export function reconcileFxClosedCandle(candle: FxMidpointBar, duplicateCount = 1): FxMidpointBar {
  if (duplicateCount < 1 || candle.closeTimeMs <= candle.openTimeMs) throw new Error('FX reconciliation received an invalid candle.');
  return { ...candle, isReconciledCorrection: duplicateCount > 1 || candle.isReconciledCorrection };
}

export async function refreshFxReferenceCandle(pool: Pool, instrument: FxInstrument, timeframe: Timeframe): Promise<{
  candleOpenTime: string;
  candleCloseTime: string;
  high: number;
  low: number;
} | null> {
  assertFxInstrument(instrument);
  const client = await pool.connect();
  try {
    await client.query('BEGIN');
    const typeResult = await client.query<{ market_type: string }>(
      'SELECT market_type FROM instruments WHERE instrument_id = $1',
      [instrument.instrumentId],
    );
    if (typeResult.rows[0]?.market_type !== 'FOREX') throw new Error(`Cannot refresh FX references for ${instrument.instrumentId}.`);
    const candidate = await client.query<{ candle_id: string }>(
      `
        SELECT candle_id FROM candles
        WHERE instrument_id = $1 AND timeframe = $2
          AND is_completed = TRUE AND candle_close_time <= NOW()
        ORDER BY candle_close_time DESC, candle_open_time DESC
        LIMIT 1
      `,
      [instrument.instrumentId, timeframe],
    );
    if (!candidate.rows[0]) {
      await client.query('COMMIT');
      return null;
    }
    await client.query(
      `UPDATE candles SET is_reference_candle = FALSE WHERE instrument_id = $1 AND timeframe = $2 AND is_reference_candle = TRUE`,
      [instrument.instrumentId, timeframe],
    );
    const result = await client.query<{
      candle_open_time: Date;
      candle_close_time: Date;
      high_price: string;
      low_price: string;
    }>(
      `
        UPDATE candles SET is_reference_candle = TRUE
        WHERE candle_id = $1
        RETURNING candle_open_time, candle_close_time, high_price::text AS high_price, low_price::text AS low_price
      `,
      [candidate.rows[0].candle_id],
    );
    await client.query('COMMIT');
    const row = result.rows[0];
    return row ? {
      candleOpenTime: new Date(row.candle_open_time).toISOString(),
      candleCloseTime: new Date(row.candle_close_time).toISOString(),
      high: Number(row.high_price),
      low: Number(row.low_price),
    } : null;
  } catch (error) {
    await client.query('ROLLBACK').catch(() => undefined);
    throw error;
  } finally {
    client.release();
  }
}

export async function seedFxCandles(pool: Pool, instrument: FxInstrument, now = new Date()): Promise<{
  sourceBars: number;
  candlesWritten: number;
  referencesReady: number;
}> {
  assertFxInstrument(instrument);
  await upsertFxInstrument(pool, instrument);

  const existingReferences = await pool.query<{
    timeframe: Timeframe;
    reference_count: string;
    candle_close_time: Date | string;
  }>(
    `
      SELECT c.timeframe,
        COUNT(*) OVER ()::text AS reference_count,
        MAX(c.candle_close_time) AS candle_close_time
      FROM candles c
      JOIN instruments i ON i.instrument_id = c.instrument_id
      WHERE c.instrument_id = $1 AND i.market_type = 'FOREX'
        AND c.is_completed = TRUE AND c.is_reference_candle = TRUE
      GROUP BY c.timeframe
    `,
    [instrument.instrumentId],
  );
  let startDate = new Date(Date.UTC(now.getUTCFullYear() - 2, 11, 30));
  if (Number(existingReferences.rows[0]?.reference_count ?? 0) === 7) {
    const staleReferences = existingReferences.rows.filter((row) => {
      const refCloseMs = new Date(row.candle_close_time).getTime();
      return refCloseMs !== getFxCandleWindow(now, row.timeframe).openTimeMs;
    });
    if (staleReferences.length === 0) return { sourceBars: 0, candlesWritten: 0, referencesReady: 7 };
    const earliestStaleClose = Math.min(...staleReferences.map((row) => new Date(row.candle_close_time).getTime()));
    startDate = new Date(earliestStaleClose);
    console.info(`[TiingoFX] Refreshing stale completed references instrument=${instrument.symbol} timeframes=${staleReferences.map((row) => row.timeframe).join(',')}`);
  }

  const bars = await fetchTiingoFxHistory(instrument, startDate, now, { pool });
  const grouped = new Map<Timeframe, Map<number, { window: FxCandleWindow; bars: FxHistoryBar[] }>>();
  const timeframes: readonly Timeframe[] = ['4H', 'D', 'W', 'M', '3M', '6M', '1Y'];
  for (const timeframe of timeframes) grouped.set(timeframe, new Map());

  for (const bar of bars) {
    for (const timeframe of timeframes) {
      const window = getFxCandleWindow(bar.timeMs, timeframe);
      if (window.closeTimeMs > now.getTime() || window.openTimeMs < startDate.getTime()) continue;
      const windows = grouped.get(timeframe)!;
      const current = windows.get(window.openTimeMs) ?? { window, bars: [] };
      current.bars.push(bar);
      windows.set(window.openTimeMs, current);
    }
  }

  let candlesWritten = 0;
  const crossedInterbankBoundary = bars.some((bar) => bar.timeMs < FX_INTERBANK_START_MS) &&
    bars.some((bar) => bar.timeMs >= FX_INTERBANK_START_MS);
  for (const timeframe of timeframes) {
    const windows = Array.from(grouped.get(timeframe)!.values()).sort((a, b) => a.window.openTimeMs - b.window.openTimeMs);
    const candles = windows
      .map(({ window, bars: samples }) => aggregateFxMidpointBar(instrument, timeframe, window, samples))
      .filter((candle): candle is FxMidpointBar => candle !== null)
      .map((candle) => reconcileFxClosedCandle(candle));
    candlesWritten += await upsertFxCandles(pool, instrument, candles);
  }

  let referencesReady = 0;
  for (const timeframe of timeframes) {
    if (await refreshFxReferenceCandle(pool, instrument, timeframe)) referencesReady += 1;
  }
  if (crossedInterbankBoundary) {
    console.info(`[TiingoFX] Historical source boundary included instrument=${instrument.symbol} boundary=2026-12-07`);
  }
  return { sourceBars: bars.length, candlesWritten, referencesReady };
}

export async function seedAllFxCandles(pool: Pool, instruments: readonly FxInstrument[]): Promise<Array<{
  instrumentId: string;
  sourceBars: number;
  candlesWritten: number;
  referencesReady: number;
}>> {
  const results = [];
  for (const instrument of instruments) {
    try {
      const result = await seedFxCandles(pool, instrument);
      results.push({ instrumentId: instrument.instrumentId, ...result });
      console.info(`[TiingoFX] History seeded instrument=${instrument.symbol} hourly_bars=${result.sourceBars} candles=${result.candlesWritten} references=${result.referencesReady}/7`);
    } catch (error) {
      const message = error instanceof Error ? error.message : 'unknown error';
      console.warn(`[TiingoFX] History seed failed instrument=${instrument.symbol} error=${message}`);
      results.push({ instrumentId: instrument.instrumentId, sourceBars: 0, candlesWritten: 0, referencesReady: 0 });
    }
  }
  return results;
}
