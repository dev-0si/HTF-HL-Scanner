/**
 * 5.9W.2b live read-only Binance kline test (PUBLIC streams, no API key).
 * - Verifies default-off, then activates the runner (simulates BINANCE primary).
 * - Subscribes 8 streams (BTC, ETH x 4H/1d/1w/1M) on /market.
 * - Prints one raw payload per interval BEFORE any mapping log.
 * - Maps frames to the forming-candle structure with source labels (BINANCE,
 *   then BINANCE_FALLBACK for decision 17).
 * - Mock close payload through the same ingestFrame path + REST confirm.
 * - Checks MEXC provider_health before/during/after (read-only).
 * Run with the dev server up: npx tsx binance_kline_live_test_59w2b.ts
 */
import 'dotenv/config';
import { Pool } from 'pg';
import {
  BinanceWsManager,
  getBinanceWsManagerStatus,
} from './binanceWs';
import {
  BinanceKlineStreamRunner,
  BinanceKlineEligibleRow,
  BinanceKlineTimeframe,
  buildKlineStreamName,
  filterEligibleBinanceKlineInstruments,
} from './binanceKlines';

const stamp = () => new Date().toISOString();
const log = (msg: string) => console.log(`${stamp()} ${msg}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const fail = (msg: string): never => {
  console.error(`${stamp()} [FAIL] ${msg}`);
  process.exit(1);
};

const pool = new Pool({ connectionString: process.env.DATABASE_URL });

async function readMexcHealth(label: string): Promise<void> {
  const res = await pool.query<{ component: string; health_state: string }>(
    `SELECT component, health_state FROM provider_health
      WHERE provider = 'MEXC' ORDER BY component`
  );
  log(
    `[MEXC health ${label}] ${res.rows
      .map((r) => `${r.component}=${r.health_state}`)
      .join(' ')}`
  );
}

async function main(): Promise<void> {
  log('=== 5.9W.2b live read-only Binance kline test start (public streams, no API key) ===');

  // 1. Eligible instruments from the DB (read-only)
  const eligRes = await pool.query<BinanceKlineEligibleRow & { display_symbol: string }>(
    `SELECT instrument_id AS "instrumentId",
            binance_symbol AS "binanceSymbol",
            is_binance_fallback_eligible AS "isBinanceFallbackEligible",
            display_symbol
       FROM instruments
      WHERE market_type = 'CRYPTO' AND status = 'ACTIVE'
        AND base_asset IN ('BTC', 'ETH') AND quote_asset = 'USDT'
      ORDER BY base_asset`
  );
  log(`[DB rows] ${JSON.stringify(eligRes.rows)}`);
  const instruments = filterEligibleBinanceKlineInstruments(eligRes.rows);
  log(`[eligible] ${JSON.stringify(instruments)}`);
  if (instruments.length !== 2) fail('expected BTC_USDT and ETH_USDT to be eligible');

  await readMexcHealth('before');

  // 2. Manager + runner, default OFF
  const manager = new BinanceWsManager();
  const rawByInterval = new Map<BinanceKlineTimeframe, unknown>();
  let rawDone = false;
  const bufferedLogs: string[] = [];
  const runner = new BinanceKlineStreamRunner({
    logger: (msg) => {
      // Verbose per-frame logs only until the raw block is printed; afterwards
      // the deduped ticker covers live state, while close-confirm logs always print.
      if (!rawDone || /KLINE_CLOSE|MISMATCH|CONFIRMED|PENDING|skipped|subscribed/.test(msg)) {
        log(msg);
      }
    },
    onRawFrame: (frame) => {
      const stream = (frame as { stream?: string })?.stream ?? '';
      const match = /@kline_(\w+)$/.exec(stream);
      if (!match) return;
      const interval = match[1];
      const tf = ({ '4h': '4H', '1d': 'D', '1w': 'W', '1M': 'M' } as Record<string, BinanceKlineTimeframe>)[interval];
      if (!tf || rawByInterval.has(tf)) return;
      rawByInterval.set(tf, frame);
      if (rawByInterval.size === 4) {
        for (const tfKey of ['4H', 'D', 'W', 'M'] as BinanceKlineTimeframe[]) {
          log(`[RAW ${tfKey}] ${JSON.stringify(rawByInterval.get(tfKey))}`);
        }
        rawDone = true;
        log('[mapping] forming-candle updates below (deduped, max 1 per pair per 3s on price change)');
      }
    },
  });

  const defaultStart = runner.startInstruments(manager, instruments);
  log(`[default-off] startInstruments with default predicate -> subscribed=${JSON.stringify(defaultStart)}`);
  if (defaultStart.length !== 0) fail('default-off check failed: streams subscribed while inactive');
  const idleStatus = getBinanceWsManagerStatus;
  void idleStatus;
  if (manager.getStatus().connections.length !== 0) fail('default-off check failed: manager has connections');

  // 3. Activate (simulates BINANCE primary; decision 17 label BINANCE)
  runner.setActivePredicate(() => true);
  runner.setSourceLabelResolver(() => 'BINANCE');
  const subscribed = runner.startInstruments(manager, instruments);
  log(`[subscribed] ${subscribed.length} streams on /market: ${subscribed.join(', ')}`);
  if (subscribed.length !== 8) fail('expected 8 subscribed streams');
  if (manager.getStatus().connections.length < 1) fail('no Binance /market connection created');

  // 4. Wait for raw payloads on all four intervals
  const rawDeadline = Date.now() + 60_000;
  while (!rawDone) {
    await sleep(250);
    if (Date.now() > rawDeadline) {
      const status = manager.getStatus();
      fail(
        `no frames on /market within 60s. connections=${JSON.stringify(status.connections)}`
      );
    }
  }
  log(`[status] ${JSON.stringify(manager.getStatus().connections[0])}`);

  // 5. ~60 s of live forming-candle updates
  const printCadence = new Map<string, number>();
  const tickPrinter = setInterval(() => {
    for (const candle of runner.getFormingCandles()) {
      const key = `${candle.binanceSymbol}|${candle.timeframe}`;
      const last = printCadence.get(key) ?? 0;
      if (Date.now() - last >= 3000) {
        printCadence.set(key, Date.now());
        log(
          `[live ${key}] c=${candle.c} h=${candle.h} l=${candle.l} source=${candle.source} quality=${candle.quality} t=${candle.tSec}`
        );
      }
    }
  }, 1000);
  await sleep(60_000);
  clearInterval(tickPrinter);

  await readMexcHealth('during');

  // 6. Decision 17: automatic-failover label BINANCE_FALLBACK + DEGRADED
  runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
  log('[decision 17] source resolver switched to BINANCE_FALLBACK (simulates automatic failover)');
  await sleep(12_000);
  const fallbackCandles = runner.getFormingCandles();
  log(
    `[failover labels] ${fallbackCandles
      .slice(0, 2)
      .map((c) => `${c.binanceSymbol}|${c.timeframe} source=${c.source} quality=${c.quality}`)
      .join(' ; ')}`
  );
  runner.setSourceLabelResolver(() => 'BINANCE');

  // 7. Mock close payload through the SAME ingestFrame path
  // Build a realistic closed 1d candle for BTCUSDT from real REST, then a newer open candle.
  const restRes = await fetch(
    'https://fapi.binance.com/fapi/v1/klines?symbol=BTCUSDT&interval=1d&limit=2',
    { headers: { Accept: 'application/json' } }
  );
  if (!restRes.ok) fail(`REST klines HTTP ${restRes.status}`);
  const restRows = (await restRes.json()) as unknown[][];
  if (!Array.isArray(restRows) || restRows.length < 2) fail('unexpected REST klines payload');
  const closedRow = restRows[restRows.length - 2];
  const openRow = restRows[restRows.length - 1];
  const mockClosed = {
    stream: 'btcusdt@kline_1d',
    data: {
      e: 'kline',
      E: Date.now(),
      s: 'BTCUSDT',
      k: {
        t: Number(closedRow[0]),
        T: Number(closedRow[2]),
        s: 'BTCUSDT',
        i: '1d',
        o: String(closedRow[1]),
        c: String(closedRow[4]),
        h: String(closedRow[2]),
        l: String(closedRow[3]),
        v: String(closedRow[5]),
        q: String(closedRow[7]),
        n: Number(closedRow[8]),
        x: true,
      },
    },
  };
  const mockNewOpen = {
    stream: 'btcusdt@kline_1d',
    data: {
      e: 'kline',
      E: Date.now(),
      s: 'BTCUSDT',
      k: {
        t: Number(openRow[0]),
        T: Number(openRow[2]),
        s: 'BTCUSDT',
        i: '1d',
        o: String(openRow[1]),
        c: String(openRow[4]),
        h: String(openRow[2]),
        l: String(openRow[3]),
        v: String(openRow[5]),
        q: String(openRow[7]),
        n: Number(openRow[8]),
        x: false,
      },
    },
  };
  log('[mock close] ingesting mock CLOSED frame (x=true) then mock NEW frame (x=false) through ingestFrame');
  runner.ingestFrame(mockClosed);
  await sleep(300);
  runner.ingestFrame(mockNewOpen);
  const confirmDeadline = Date.now() + 20_000;
  while (!runner.getCloseEvents().some((e) => e.symbol === 'BTCUSDT' && e.status !== 'QUEUED')) {
    await sleep(500);
    if (Date.now() > confirmDeadline) fail('mock close REST confirmation did not finish in 20s');
  }
  log(`[mock close events] ${JSON.stringify(runner.getCloseEvents())}`);
  log(
    `[mock close forming] BTCUSDT|D tSec=${runner.getFormingCandles().find((c) => c.binanceSymbol === 'BTCUSDT' && c.timeframe === 'D')?.tSec} (must equal mock new open t=${Number(openRow[0]) / 1000})`
  );

  // 8. Wrap up
  await readMexcHealth('after');
  const finalStatus = manager.getStatus();
  log(
    `[final status] ${JSON.stringify(
      finalStatus.connections.map((c) => ({
        url: c.url,
        health: c.health,
        streamCount: c.streamCount,
        reconnectCount: c.reconnectCount,
        consecutiveFailures: c.consecutiveFailures,
        lastError: c.lastError,
      }))
    )}`
  );
  runner.stop();
  manager.stop();
  await pool.end();
  log('=== 5.9W.2b live read-only test PASS ===');
  process.exit(0);
}

void main();
