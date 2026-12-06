import 'dotenv/config';
import { readFile, writeFile, rename } from 'node:fs/promises';
import pg from 'pg';
import { dirname, resolve } from 'node:path';
import { fileURLToPath } from 'node:url';

const { Client } = pg;
const connectionString = process.env.DATABASE_URL || undefined;
const cachePath = resolve(dirname(fileURLToPath(import.meta.url)), '.backfill-cache.json');
const timeframes = ['4H', 'D', 'W', 'M', '3M', '6M', '1Y'];
const mexcBaseUrl = 'https://contract.mexc.com/api/v1/contract/kline';
const maxPointsPerRequest = 2000;
const minRequestIntervalMs = 125;
const intervalsByTimeframe = {
  '4H': ['Min60', 'Min1'],
  D: ['Hour4', 'Min60', 'Min1'],
  W: ['Day1', 'Hour4', 'Min60', 'Min1'],
  M: ['Day1', 'Hour4', 'Min60', 'Min1'],
  '3M': ['Day1', 'Hour4', 'Min60', 'Min1'],
  '6M': ['Day1', 'Hour4', 'Min60', 'Min1'],
  '1Y': ['Day1', 'Hour4', 'Min60', 'Min1'],
};
const intervalDurationMs = {
  Day1: 24 * 60 * 60 * 1000,
  Hour4: 4 * 60 * 60 * 1000,
  Min60: 60 * 60 * 1000,
  Min1: 60 * 1000,
};
const candidatesSql = `
  SELECT ae.event_id, ae.instrument_id, i.mexc_symbol, ae.timeframe,
         ae.reference_side, ae.reference_level::text AS reference_level,
         ae.forming_candle_open_time, ae.detected_at
  FROM active_events ae
  LEFT JOIN instruments i ON i.instrument_id = ae.instrument_id
  WHERE EXISTS (
    SELECT 1 FROM active_events peer
    WHERE peer.event_id <> ae.event_id AND peer.detected_at = ae.detected_at
  )
  ORDER BY ae.timeframe, ae.detected_at, ae.instrument_id, ae.reference_side
`;

let nextAllowedRequestAt = 0;
async function acquireKlineRestRateLimitSlot() {
  const scheduledAt = Math.max(Date.now(), nextAllowedRequestAt);
  nextAllowedRequestAt = scheduledAt + minRequestIntervalMs;
  const waitMs = scheduledAt - Date.now();
  if (waitMs > 0) await new Promise((resolve) => setTimeout(resolve, waitMs));
}

class FetchFailure extends Error {
  constructor(errorClass, message, { retryable = false, retryAfterMs = 0 } = {}) {
    super(message);
    this.name = 'FetchFailure';
    this.errorClass = errorClass;
    this.retryable = retryable;
    this.retryAfterMs = retryAfterMs;
  }
}

function getRetryAfterMs(response) {
  const value = response.headers.get('retry-after');
  if (!value) return 0;
  const seconds = Number(value);
  if (Number.isFinite(seconds)) return Math.max(0, seconds * 1000);
  const dateMs = Date.parse(value);
  return Number.isFinite(dateMs) ? Math.max(0, dateMs - Date.now()) : 0;
}

function classifyFetchError(error) {
  if (error instanceof FetchFailure) return error;
  const message = error instanceof Error ? error.message : String(error);
  const code = error && typeof error === 'object' ? error.code : null;
  const name = error instanceof Error ? error.name : '';
  if (name === 'TimeoutError' || name === 'AbortError' || code === 'ETIMEDOUT' || /timed? ?out/i.test(message)) {
    return new FetchFailure('timeout', message, { retryable: true });
  }
  if (name === 'TypeError' || /fetch failed|network|ECONNRESET|ECONNREFUSED|EAI_AGAIN|socket/i.test(message)) {
    return new FetchFailure('network', message, { retryable: true });
  }
  return new FetchFailure('malformed', message);
}

async function waitBeforeRetry(attempt, retryAfterMs = 0) {
  const exponentialMs = Math.min(8000, 400 * (2 ** (attempt - 1)));
  const jitterMs = Math.random() * Math.min(1000, exponentialMs * 0.25);
  await new Promise((resolve) => setTimeout(resolve, Math.max(exponentialMs, retryAfterMs) + jitterMs));
}

async function fetchKlinePage(symbol, interval, startMs, endMs) {
  const params = new URLSearchParams({
    interval,
    start: String(Math.floor(startMs / 1000)),
    end: String(Math.floor(endMs / 1000)),
  });
  const url = `${mexcBaseUrl}/${encodeURIComponent(symbol)}?${params.toString()}`;
  let lastError = new FetchFailure('network', 'MEXC kline request failed', { retryable: true });
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    try {
      await acquireKlineRestRateLimitSlot();
      const response = await fetch(url, {
        headers: { Accept: 'application/json' },
        signal: AbortSignal.timeout(15000),
      });
      if (!response.ok) {
        const status = response.status;
        throw new FetchFailure(`HTTP ${status}`, `HTTP ${status}`, {
          retryable: status === 429 || status >= 500,
          retryAfterMs: status === 429 ? getRetryAfterMs(response) : 0,
        });
      }
      let payload;
      try {
        payload = await response.json();
      } catch (error) {
        throw new FetchFailure('malformed', `Invalid JSON: ${error instanceof Error ? error.message : String(error)}`);
      }
      if (payload?.success === false || (payload?.code !== undefined && payload.code !== 0)) {
        throw new FetchFailure('malformed', payload?.message || `MEXC kline code ${payload?.code}`);
      }
      if (!payload?.data || !Array.isArray(payload.data.time) || !Array.isArray(payload.data.high) || !Array.isArray(payload.data.low)) {
        throw new FetchFailure('malformed', 'Missing MEXC time/high/low arrays');
      }
      const times = Array.isArray(payload?.data?.time) ? payload.data.time : [];
      const highs = Array.isArray(payload?.data?.high) ? payload.data.high : [];
      const lows = Array.isArray(payload?.data?.low) ? payload.data.low : [];
      if (times.length === 0) throw new FetchFailure('empty_response', 'Empty MEXC candle response');
      if (highs.length < times.length || lows.length < times.length) {
        throw new FetchFailure('malformed', 'MEXC time/high/low array length mismatch');
      }
      const durationMs = intervalDurationMs[interval];
      const bars = [];
      for (let index = 0; index < times.length; index += 1) {
        const openTimeMs = Number(times[index]) * 1000;
        const highPrice = Number(highs[index]);
        const lowPrice = Number(lows[index]);
        if (!Number.isFinite(openTimeMs) || !Number.isFinite(highPrice) || !Number.isFinite(lowPrice)) continue;
        if (openTimeMs < startMs || openTimeMs >= endMs || highPrice < lowPrice) continue;
        bars.push({ openTimeMs, closeTimeMs: openTimeMs + durationMs, highPrice, lowPrice });
      }
      return bars.sort((a, b) => a.openTimeMs - b.openTimeMs);
    } catch (error) {
      lastError = classifyFetchError(error);
      if (!lastError.retryable || attempt === 3) break;
      await waitBeforeRetry(attempt, lastError.retryAfterMs);
    }
  }
  throw lastError;
}

async function fetchKlineBars(symbol, interval, startMs, endMs) {
  const durationMs = intervalDurationMs[interval];
  const maxWindowMs = durationMs * maxPointsPerRequest;
  const allBars = new Map();
  for (let pageStartMs = startMs; pageStartMs < endMs; pageStartMs += maxWindowMs) {
    const pageEndMs = Math.min(endMs, pageStartMs + maxWindowMs);
    const bars = await fetchKlinePage(symbol, interval, pageStartMs, pageEndMs);
    for (const bar of bars) allBars.set(bar.openTimeMs, bar);
  }
  return [...allBars.values()].sort((a, b) => a.openTimeMs - b.openTimeMs);
}

function getMissingReferenceReason(row) {
  const level = Number(row.reference_level);
  if (!row.mexc_symbol || !Number.isFinite(level) || !['HIGH', 'LOW'].includes(row.reference_side)) {
    return 'reference missing';
  }
  const currentOpenMs = new Date(row.forming_candle_open_time).getTime();
  const beforeDetectedAtMs = new Date(row.detected_at).getTime();
  if (!Number.isFinite(currentOpenMs) || !Number.isFinite(beforeDetectedAtMs) || currentOpenMs > beforeDetectedAtMs) {
    return 'reference missing';
  }
  return null;
}

async function findExactCross(row) {
  const missingReference = getMissingReferenceReason(row);
  if (missingReference) return { exact: false, reason: missingReference };
  const level = Number(row.reference_level);
  const beforeDetectedAtMs = new Date(row.detected_at).getTime();
  let startMs = new Date(row.forming_candle_open_time).getTime();
  let endMs = beforeDetectedAtMs;
  let min60Crossing = null;
  let min60ClampSuspect = false;
  for (const interval of intervalsByTimeframe[row.timeframe] ?? []) {
    let bars;
    try {
      bars = await fetchKlineBars(row.mexc_symbol, interval, startMs, endMs);
    } catch (error) {
      const failure = classifyFetchError(error);
      if (interval === 'Min1' && failure.errorClass === 'empty_response' && min60Crossing) {
        return {
          exact: false,
          approximate: true,
          detectedAt: new Date(min60Crossing.openTimeMs).toISOString(),
          interval: 'Min60',
          clampSuspect: min60ClampSuspect,
          errorClass: failure.errorClass,
          error: failure.message,
        };
      }
      return {
        exact: false,
        reason: 'fetch_failed',
        errorClass: failure.errorClass,
        error: failure.message,
      };
    }
    const crossing = bars.find((bar) => row.reference_side === 'HIGH'
      ? bar.highPrice > level
      : bar.lowPrice < level);
    if (!crossing) return { exact: false, reason: 'no cross found' };
    if (interval === 'Min60') {
      min60Crossing = crossing;
      min60ClampSuspect = bars[0]?.openTimeMs === crossing.openTimeMs;
    }
    if (interval === 'Min1') {
      return { exact: true, detectedAt: new Date(crossing.openTimeMs).toISOString(), interval };
    }
    startMs = crossing.openTimeMs;
    endMs = Math.min(crossing.closeTimeMs, beforeDetectedAtMs);
  }
  return { exact: false, reason: 'no cross found' };
}

function estimateRequests(row) {
  if (getMissingReferenceReason(row)) return 0;
  const intervals = intervalsByTimeframe[row.timeframe] ?? [];
  if (intervals.length === 0) return 0;
  const endMs = new Date(row.detected_at).getTime();
  const startMs = new Date(row.forming_candle_open_time).getTime();
  if (!Number.isFinite(startMs) || startMs >= endMs) return 0;
  const firstInterval = intervals[0];
  const firstPageWindowMs = intervalDurationMs[firstInterval] * maxPointsPerRequest;
  return Math.ceil((endMs - startMs) / firstPageWindowMs) + intervals.length - 1;
}

function emptyStats(timeframe) {
  return {
    timeframe, row_count: 0, exact_found_count: 0,
    exact_count: 0, approximate_count: 0, unresolved_count: 0, clamp_suspect_count: 0,
    not_found_count: 0, no_cross_found: 0, fetch_failed: 0,
    reference_missing: 0, estimated_mexc_requests: 0, error_classes: {},
  };
}

function makeSample(row, result) {
  return {
    symbol: row.mexc_symbol,
    event_id: row.event_id,
    before_detected_at: new Date(row.detected_at).toISOString(),
    after_detected_at: result.detectedAt ?? null,
    after_interval: result.interval ?? null,
    after_is_min1_open: result.exact && result.interval === 'Min1',
    after_approximate: result.approximate === true,
    after_clamp_suspect: result.clampSuspect === true,
    reason: result.clampSuspect ? 'clamp_suspect' : result.exact || result.approximate ? null : result.reason,
    error_class: result.errorClass ?? null,
  };
}

function recordResult(stats, row, result) {
  if (result.exact) {
    stats.exact_found_count += 1;
    stats.exact_count += 1;
  } else {
    stats.not_found_count += 1;
    if (result.clampSuspect) {
      stats.clamp_suspect_count += 1;
      stats.unresolved_count += 1;
    } else if (result.approximate) {
      stats.approximate_count += 1;
      const errorClass = result.errorClass ?? 'unknown';
      stats.error_classes[errorClass] = (stats.error_classes[errorClass] ?? 0) + 1;
    } else {
      stats.unresolved_count += 1;
      if (result.reason === 'no cross found') stats.no_cross_found += 1;
      else if (result.reason === 'fetch_failed') {
        stats.fetch_failed += 1;
        const errorClass = result.errorClass ?? 'unknown';
        stats.error_classes[errorClass] = (stats.error_classes[errorClass] ?? 0) + 1;
      }
      else stats.reference_missing += 1;
    }
  }
  stats.samples ??= [];
  if (stats.samples.length < 10) stats.samples.push(makeSample(row, result));
}

function addClientErrorHandler(client, label) {
  client.on('error', (error) => {
    console.error(`[DB] ${label} client error: ${error instanceof Error ? error.message : String(error)}`);
  });
}

async function readTargets() {
  const client = new Client({ connectionString });
  addClientErrorHandler(client, 'read');
  try {
    await client.connect();
    return (await client.query(candidatesSql)).rows;
  } finally {
    await client.end().catch((error) => console.error(`[DB] read client close error: ${error.message}`));
  }
}

async function connectApplyClient() {
  let lastError;
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    const client = new Client({ connectionString });
    addClientErrorHandler(client, 'apply');
    try {
      await client.connect();
      return client;
    } catch (error) {
      lastError = error;
      await client.end().catch(() => {});
      if (attempt < 3) await new Promise((resolve) => setTimeout(resolve, 400 * attempt));
    }
  }
  throw lastError;
}

async function readCache(fresh) {
  if (fresh) return {};
  try {
    const parsed = JSON.parse(await readFile(cachePath, 'utf8'));
    return parsed && typeof parsed.results === 'object' && parsed.results ? parsed.results : {};
  } catch (error) {
    if (error.code !== 'ENOENT') console.error(`[Cache] read error; starting empty: ${error.message}`);
    return {};
  }
}

async function writeCache(cache) {
  const tempPath = `${cachePath}.tmp`;
  try {
    await writeFile(tempPath, JSON.stringify({ updated_at: new Date().toISOString(), results: cache }, null, 2));
    await rename(tempPath, cachePath);
    return true;
  } catch (error) {
    console.error(`[Cache] write error: ${error.message}`);
    return false;
  }
}

const args = new Set(process.argv.slice(2));
const apply = args.has('--apply');
const fetchDryRun = args.has('--fetch-dry-run');
const fresh = args.has('--fresh');
const probeSample = args.has('--probe-sample');
if (args.has('--help')) {
  console.log('Default: network-free request estimate. Use --fetch-dry-run to fetch without DB writes, --apply to update exact-found rows, --fresh to ignore the cache, or --probe-sample for six read-only Day1 checks.');
  process.exit(0);
}
const recognizedArgs = new Set(['--apply', '--fetch-dry-run', '--fresh', '--probe-sample']);
if ([...args].some((arg) => !recognizedArgs.has(arg)) || Number([apply, fetchDryRun, probeSample].filter(Boolean).length) > 1) {
  console.error('Choose one mode: default estimate, --fetch-dry-run, --apply, or --probe-sample; --fresh may accompany fetch modes.');
  process.exitCode = 2;
} else {
  try {
    const targets = await readTargets();
    const stats = new Map(timeframes.map((timeframe) => [timeframe, emptyStats(timeframe)]));
    for (const row of targets) {
      const timeframeStats = stats.get(row.timeframe);
      if (timeframeStats) timeframeStats.row_count += 1;
    }

    if (probeSample) {
      const probes = [
        ['HBAR_USDT', '6M'], ['INJ_USDT', '6M'], ['NEAR_USDT', '6M'],
        ['ADA_USDT', '1Y'], ['APT_USDT', '1Y'], ['AVAX_USDT', '1Y'],
      ];
      const cache = await readCache(false);
      for (const [symbol, timeframe] of probes) {
        const matchingRows = targets.filter((row) => row.mexc_symbol === symbol && row.timeframe === timeframe);
        const row = matchingRows.find((candidate) => {
          const entry = cache[String(candidate.event_id)];
          return entry?.before_detected_at === new Date(candidate.detected_at).toISOString() && entry.reason === 'no cross found';
        }) ?? matchingRows[0];
        if (!row) {
          console.log(JSON.stringify({ symbol, timeframe, result: 'row missing' }));
          continue;
        }
        const startMs = new Date(row.forming_candle_open_time).getTime();
        const endMs = new Date(row.detected_at).getTime();
        try {
          const candles = await fetchKlineBars(symbol, 'Day1', startMs, endMs);
          const level = Number(row.reference_level);
          const crossing = candles.find((bar) => row.reference_side === 'HIGH'
            ? bar.highPrice > level
            : bar.lowPrice < level);
          if (crossing) {
            console.log(JSON.stringify({
              symbol, timeframe, side: row.reference_side, reference_level: level,
              forming_candle_open_time: row.forming_candle_open_time, detected_at: row.detected_at,
              result: 'first crossing candle', candle_open_time: new Date(crossing.openTimeMs).toISOString(),
              high: crossing.highPrice, low: crossing.lowPrice,
            }));
          } else {
            const highs = candles.map((bar) => bar.highPrice);
            const lows = candles.map((bar) => bar.lowPrice);
            console.log(JSON.stringify({
              symbol, timeframe, side: row.reference_side, reference_level: level,
              forming_candle_open_time: row.forming_candle_open_time, detected_at: row.detected_at,
              result: 'no crossing candle', candle_count: candles.length,
              high_range: highs.length ? [Math.min(...highs), Math.max(...highs)] : null,
              low_range: lows.length ? [Math.min(...lows), Math.max(...lows)] : null,
            }));
          }
        } catch (error) {
          const failure = classifyFetchError(error);
          console.log(JSON.stringify({
            symbol, timeframe, side: row.reference_side, reference_level: row.reference_level,
            forming_candle_open_time: row.forming_candle_open_time, detected_at: row.detected_at,
            result: 'fetch_failed', error_class: failure.errorClass, error: failure.message,
          }));
        }
      }
    } else if (!apply && !fetchDryRun) {
      let totalRequests = 0;
      for (const row of targets) {
        const count = estimateRequests(row);
        const timeframeStats = stats.get(row.timeframe);
        if (timeframeStats) timeframeStats.estimated_mexc_requests += count;
        totalRequests += count;
      }
      console.log(JSON.stringify({ mode: 'estimate-dry-run', writes: 0, network_fetches: 0 }));
      for (const timeframe of timeframes) console.log(JSON.stringify(stats.get(timeframe)));
      console.log(JSON.stringify({
        estimated_total_mexc_requests: totalRequests,
        estimated_total_rate_limit_seconds: Math.max(0, totalRequests - 1) * minRequestIntervalMs / 1000,
        rate_limit_ms_between_request_starts: minRequestIntervalMs,
        estimate_excludes_network_latency_and_retries: true,
      }));
    } else {
      const cache = await readCache(fresh);
      const results = [];
      const startedAtMs = Date.now();
      let completedRows = 0;
      let newlyCachedRows = 0;
      for (const row of targets) {
        const cacheKey = String(row.event_id);
        const beforeDetectedAt = new Date(row.detected_at).toISOString();
        const cached = cache[cacheKey];
        let result;
        if (cached && cached.timeframe === row.timeframe && cached.before_detected_at === beforeDetectedAt && cached.detected_at) {
          result = { exact: true, detectedAt: cached.detected_at, interval: 'Min1' };
        }
        if (!result) {
          result = await findExactCross(row);
          cache[cacheKey] = {
            event_id: row.event_id,
            timeframe: row.timeframe,
            before_detected_at: beforeDetectedAt,
            detected_at: result.exact ? result.detectedAt : null,
            reason: result.clampSuspect ? 'clamp_suspect' : result.exact ? null : result.approximate ? 'approximate' : result.reason,
            error_class: result.errorClass ?? null,
            error: result.error ?? null,
            interval: result.exact ? 'Min1' : result.approximate ? 'Min60' : null,
          };
          newlyCachedRows += 1;
          if (newlyCachedRows % 25 === 0) await writeCache(cache);
        }
        results.push({ row, result });
        recordResult(stats.get(row.timeframe), row, result);
        completedRows += 1;
        if (completedRows % 100 === 0) {
          const elapsed = Math.floor((Date.now() - startedAtMs) / 1000);
          console.log(`${completedRows} of ${targets.length} rows, elapsed ${String(Math.floor(elapsed / 60)).padStart(2, '0')}:${String(elapsed % 60).padStart(2, '0')}`);
        }
      }
      if (newlyCachedRows > 0 && newlyCachedRows % 25 !== 0) await writeCache(cache);

      let touchedCount = 0;
      if (apply) {
        const client = await connectApplyClient();
        try {
          await client.query('BEGIN');
          for (const { row, result } of results) {
            if (result.clampSuspect || !(
              (result.exact && result.interval === 'Min1') ||
              (result.approximate && result.interval === 'Min60')
            )) continue;
            const updateRes = await client.query(
              `UPDATE active_events SET detected_at = $2::timestamptz
               WHERE event_id = $1::uuid AND detected_at IS DISTINCT FROM $2::timestamptz`,
              [row.event_id, result.detectedAt]
            );
            touchedCount += updateRes.rowCount;
          }
          await client.query('COMMIT');
        } catch (error) {
          await client.query('ROLLBACK').catch(() => {});
          throw error;
        } finally {
          await client.end().catch((error) => console.error(`[DB] apply client close error: ${error.message}`));
        }
      }

      console.log(JSON.stringify({ mode: apply ? 'apply' : 'fetch-dry-run', writes: apply ? touchedCount : 0 }));
      for (const timeframe of timeframes) {
        const timeframeStats = stats.get(timeframe);
        const samples = timeframeStats.samples ?? [];
        delete timeframeStats.samples;
        console.log(JSON.stringify(timeframeStats));
        for (const sample of samples) console.log(JSON.stringify(sample));
      }
      for (const timeframe of timeframes) {
        console.log(JSON.stringify({ timeframe, error_class_counts: stats.get(timeframe).error_classes }));
      }
      if (apply) console.log(JSON.stringify({ touched_count: touchedCount }));
    }
  } catch (error) {
    console.error(error);
    process.exitCode = 1;
  }
}
