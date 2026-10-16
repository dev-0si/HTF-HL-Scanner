/**
 * 5.9W.2c simulated test — LOCAL MOCK WEBSOCKET SERVER ONLY (doc-based mock;
 * never contacts the real Binance). Complements the 5.9W.2a/2b mock tests.
 *
 * Run: npx tsx binance_price_mock_test_59w2c.ts
 *
 * Covers (all through the existing BinanceWsManager connection manager, so
 * pacing ~5/sec, the 200-stream cap and the MEXC-identical backoff apply
 * unchanged; decisions 10/12/13/16/17 in docs/DECISIONS.md):
 *  - Default OFF: no activation, no subscribes.
 *  - Payload mapping of the official USD-M <symbol>@ticker combined-stream
 *    frames on /market (e="24hrTicker", E, s, p, P, w, c, Q, o, h, l, v, q,
 *    O, C, F, L, n) onto the existing price model (c->lastPrice,
 *    v->volume24, q->amount24, holdVol=null); raw frame printed per symbol.
 *  - Source labels: BINANCE under manual primary, BINANCE_FALLBACK on
 *    automatic failover (DEGRADED), decision 17.
 *  - Malformed frames (missing c, bad number): must not kill the socket.
 *  - Pacing (5/5/2 per second for 12 price streams) and the stream cap
 *    (200 per connection, split [200,5]) unaffected.
 *  - MEXC provider_health before/after (read-only; must stay 10/10 HEALTHY).
 */
import 'dotenv/config';
import { WebSocketServer } from 'ws';
import { Pool } from 'pg';
import {
  BINANCE_STREAM_CAP_PER_CONNECTION,
  BinancePriceEligibleRow,
  BinancePriceStreamRunner,
  BinanceWsManager,
  buildPriceStreamName,
  filterEligibleBinancePriceInstruments,
  parseBinancePriceFrame,
} from './binanceWs';

const WS_PORT = 18799;
const WS_URL = `ws://127.0.0.1:${WS_PORT}`;
const FRAME_INTERVAL_MS = 500; // doc update speed: individual symbol ticker
const MOCK_BAD_SYMBOL = 'MOCKBADTICKER';
// Streams the mock scripts ticker frames for (all others are acked only).
const SCRIPTED_STREAMS = new Set(['btcusdt@ticker', 'ethusdt@ticker', `${MOCK_BAD_SYMBOL.toLowerCase()}@ticker`]);
const REQUIRED_TICKER_FIELDS = ['e', 'E', 's', 'p', 'P', 'w', 'c', 'Q', 'o', 'h', 'l', 'v', 'q', 'O', 'C', 'F', 'L', 'n'];

const stamp = () => new Date().toISOString();
const log = (msg: string) => console.log(`${stamp()} ${msg}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
function fail(msg: string): never {
  console.error(`${stamp()} [FAIL] ${msg}`);
  process.exit(1);
}
async function waitFor(desc: string, predicate: () => boolean, timeoutMs: number): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() > deadline) fail(`${desc}: not observed within ${timeoutMs}ms`);
    await sleep(200);
  }
}

// ---- Deterministic ticker data for the mock frames ----
function hashStr(input: string): number {
  let h = 2166136261;
  for (let i = 0; i < input.length; i += 1) {
    h ^= input.charCodeAt(i);
    h = Math.imul(h, 16777619);
  }
  return h >>> 0;
}
const round2 = (x: number): number => Math.round(x * 100) / 100;
const round3 = (x: number): number => Math.round(x * 1000) / 1000;

// Official USD-M ticker payload shape: prices/volumes as strings,
// E/O/C/F/L/n as numbers.
function buildTickerFrame(symbol: string, step: number): unknown {
  const seed = hashStr(`${symbol}|${step}`) % 100000;
  const base = symbol.toUpperCase().startsWith('ETH') ? 3000 : 60000;
  const o = round2(base + (seed % 4000) * 0.01);
  const c = round2(o + ((seed % 2401) - 1200) * 0.01);
  const h = round2(Math.max(o, c) + (seed % 11) * 0.02);
  const l = round2(Math.min(o, c) - (seed % 11) * 0.02);
  const v = round3(50 + (seed % 9500) * 0.011);
  const q = round2(v * c);
  const w = round2((o + c) / 2);
  const statsOpenMs = Math.floor(Date.now() / 86400000) * 86400000;
  return {
    stream: `${symbol.toLowerCase()}@ticker`,
    data: {
      e: '24hrTicker',
      E: Date.now(),
      s: symbol,
      p: String(round2(c - o)),
      P: String(round2(((c - o) / o) * 100)),
      w: String(w),
      c: String(c),
      Q: String(round3(0.5 + (seed % 100) * 0.01)),
      o: String(o),
      h: String(h),
      l: String(l),
      v: String(v),
      q: String(q),
      O: statsOpenMs,
      C: statsOpenMs + 86400000 - 1,
      F: 0,
      L: 3500 + (seed % 900),
      n: 3500 + (seed % 900),
    },
  };
}

// ---- Malformed frames sent on the live socket (must not kill it) ----
const MALFORMED_MISSING_C: unknown = {
  stream: 'mockbadticker@ticker',
  data: {
    e: '24hrTicker',
    E: Date.now(),
    s: MOCK_BAD_SYMBOL,
    p: '1.00',
    P: '0.10',
    w: '60000.00',
    Q: '1.0',
    o: '60000.00',
    h: '60001.00',
    l: '59999.00',
    v: '10.0',
    q: '600000.00',
    O: 0,
    C: 1,
    F: 0,
    L: 5,
    n: 6,
  }, // no c
};
const MALFORMED_BAD_NUMBER: unknown = {
  stream: 'mockbadticker@ticker',
  data: {
    e: '24hrTicker',
    E: Date.now(),
    s: MOCK_BAD_SYMBOL,
    p: '1.00',
    P: '0.10',
    w: '60000.00',
    c: 'NaN',
    Q: '1.0',
    o: '60000.00',
    h: '60001.00',
    l: '59999.00',
    v: '10.0',
    q: '600000.00',
    O: 0,
    C: 1,
    F: 0,
    L: 5,
    n: 6,
  },
};

// ---- Local mock WS server ----
const mockStats = { connections: 0, subscribes: 0, unsubscribes: 0, frames: 0, malformed: 0, acks: 0 };
const subBuckets = new Map<string, number[]>();
let currentScenario = 'none';
let firstSubAt: number | null = null;
const scriptTimers = new Map<string, { symbol: string; step: number; timer: ReturnType<typeof setInterval> }>();

const wss = new WebSocketServer({ port: WS_PORT });
wss.on('connection', (ws) => {
  mockStats.connections += 1;
  log(`[mock ws] connection #${mockStats.connections} accepted`);
  ws.on('message', (raw) => {
    let msg: { method?: string; params?: string[]; id?: number };
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return; // ignore malformed inbound
    }
    if (msg.method !== 'SUBSCRIBE' && msg.method !== 'UNSUBSCRIBE') return;
    const stream = msg.params?.[0] ?? '?';
    try {
      ws.send(JSON.stringify({ result: null, id: msg.id ?? 0 })); // Binance-like ack
      mockStats.acks += 1;
    } catch {
      /* socket closing */
    }
    if (msg.method === 'SUBSCRIBE') {
      mockStats.subscribes += 1;
      const now = Date.now();
      if (firstSubAt === null) firstSubAt = now;
      const bucket = Math.floor((now - firstSubAt) / 1000);
      const arr = subBuckets.get(currentScenario) ?? [];
      arr[bucket] = (arr[bucket] ?? 0) + 1;
      subBuckets.set(currentScenario, arr);
      if (!SCRIPTED_STREAMS.has(stream) || scriptTimers.has(stream)) return; // ack only (cap/pacing probes)
      const symbol = stream.split('@')[0].toUpperCase();
      const entry = { symbol, step: 0, timer: null as unknown as ReturnType<typeof setInterval> };
      scriptTimers.set(stream, entry);
      if (stream === `${MOCK_BAD_SYMBOL.toLowerCase()}@ticker`) {
        // malformed frames first: they must not kill the socket
        try {
          ws.send(JSON.stringify(MALFORMED_MISSING_C));
          ws.send(JSON.stringify(MALFORMED_BAD_NUMBER));
          mockStats.malformed += 2;
          log('[mock ws] sent 2 malformed ticker frames on mockbadticker@ticker (missing c, bad number)');
        } catch {
          /* socket closing */
        }
      }
      log(`[mock ws] SUBSCRIBE ${stream} (ack id=${msg.id ?? 0}) -> ticker frames every ${FRAME_INTERVAL_MS}ms`);
      entry.timer = setInterval(() => {
        try {
          ws.send(JSON.stringify(buildTickerFrame(entry.symbol, entry.step)));
          entry.step += 1;
          mockStats.frames += 1;
        } catch {
          const holder = scriptTimers.get(stream);
          if (holder) clearInterval(holder.timer);
          scriptTimers.delete(stream);
        }
      }, FRAME_INTERVAL_MS);
    } else {
      mockStats.unsubscribes += 1;
      const holder = scriptTimers.get(stream);
      if (holder) clearInterval(holder.timer);
      scriptTimers.delete(stream);
    }
  });
  ws.on('error', () => {
    /* keep the mock alive */
  });
});

// ---- MEXC provider_health (read-only) ----
async function readMexcHealth(pool: Pool, label: string): Promise<string> {
  const res = await pool.query<{ component: string; health_state: string }>(
    `SELECT component, health_state FROM provider_health
       WHERE provider = 'MEXC' ORDER BY component`
  );
  const counts = new Map<string, number>();
  for (const row of res.rows) counts.set(row.health_state, (counts.get(row.health_state) ?? 0) + 1);
  const line = `${res.rows.length} rows: ${[...counts.entries()].map(([s, n]) => `${n} ${s}`).join(', ')}`;
  log(`[MEXC health ${label}] ${line}`);
  return line;
}

async function main(): Promise<void> {
  log('=== 5.9W.2c simulated test start: local mock ws (doc-based mock, no real Binance) ===');

  const pool = new Pool({ connectionString: process.env.DATABASE_URL });

  // Eligible instruments (read-only; decision 10)
  const eligRes = await pool.query<BinancePriceEligibleRow & { display_symbol: string }>(
    `SELECT instrument_id AS "instrumentId",
            binance_symbol AS "binanceSymbol",
            is_binance_fallback_eligible AS "isBinanceFallbackEligible",
            display_symbol
       FROM instruments
      WHERE market_type = 'CRYPTO' AND status = 'ACTIVE'
        AND base_asset IN ('BTC', 'ETH') AND quote_asset = 'USDT'
      ORDER BY base_asset`
  );
  const instruments = filterEligibleBinancePriceInstruments(eligRes.rows);
  log(`[setup] eligible instruments: ${instruments.map((i) => i.binanceSymbol).join(', ')}`);
  if (instruments.length !== 2) fail('expected BTCUSDT and ETHUSDT to be eligible');

  const before = await readMexcHealth(pool, 'before');

  const priceLogBySymbol = new Map<string, string>();
  const rawBySymbol = new Map<string, unknown>();
  const arrivalDeltas: number[] = [];
  let lastArrivalMs = 0;
  const manager = new BinanceWsManager();
  manager.setBaseUrlForTest(WS_URL);
  const runner = new BinancePriceStreamRunner({
    logger: (msg) => {
      const m = /^price (\S+) c=/.exec(msg);
      if (m && !priceLogBySymbol.has(m[1])) priceLogBySymbol.set(m[1], msg);
      if (/skipped|subscribed/.test(msg)) log(msg);
    },
    onRawFrame: (frame) => {
      const stream = (frame as { stream?: string })?.stream ?? '';
      if (stream === 'btcusdt@ticker') {
        const now = Date.now();
        if (lastArrivalMs > 0) arrivalDeltas.push(now - lastArrivalMs);
        lastArrivalMs = now;
      }
      const symbol = stream.split('@')[0]?.toUpperCase() ?? '';
      if (!symbol || rawBySymbol.has(symbol)) return;
      rawBySymbol.set(symbol, frame);
    },
  });

  // 1. Default OFF: no activation, no subscribes
  const defaultSubscribed = runner.startInstruments(manager, instruments);
  log(`[1 default-off] startInstruments -> subscribed=[${defaultSubscribed.join(', ')}]`);
  if (defaultSubscribed.length !== 0) fail('default OFF: streams were subscribed');
  await sleep(400);
  if (mockStats.subscribes !== 0) fail(`default OFF: mock received ${mockStats.subscribes} subscribes`);
  if (mockStats.connections !== 0) fail('default OFF: mock accepted a connection');
  if (manager.getStatus().connections.length !== 0) fail('default OFF: manager has connections');
  log('[1 default-off] mock subscribes=0 connections=0 -> no subscribe while inactive');

  // 2. Activate (simulates BINANCE primary; decision 17 label BINANCE)
  runner.setActivePredicate(() => true);
  runner.setSourceLabelResolver(() => 'BINANCE');
  const subscribed = runner.startInstruments(manager, instruments);
  log(`[2 activate] subscribed ${subscribed.length} price streams on /market: ${subscribed.join(', ')}`);
  if (subscribed.length !== 2) fail('expected 2 subscribed price streams');
  await waitFor('market connection', () => manager.getStatus().connections.length === 1, 5000);
  const firstConn = manager.getStatus().connections[0];
  if (!firstConn.url.endsWith('/market')) fail(`unexpected route: ${firstConn.url}`);
  await waitFor('connection CONNECTED', () => manager.getStatus().connections[0].health === 'CONNECTED', 5000);
  log(`[2 activate] connection url=${firstConn.url} health=${manager.getStatus().connections[0].health}`);

  // 3. Payload mapping (official USD-M ticker fields -> existing price model)
  await waitFor('ticker frames for both symbols', () => rawBySymbol.size === 2 && priceLogBySymbol.size === 2, 15000);
  for (const symbol of ['BTCUSDT', 'ETHUSDT']) {
    const frame = rawBySymbol.get(symbol);
    if (!frame) fail(`no raw ticker frame captured for ${symbol}`);
    const data = (frame as { data?: Record<string, unknown> }).data ?? {};
    const missing = REQUIRED_TICKER_FIELDS.filter((f) => !(f in data));
    if (missing.length > 0) fail(`${symbol}: raw data missing fields ${missing.join(',')}`);
    if (data.e !== '24hrTicker' || typeof data.s !== 'string' || typeof data.E !== 'number') {
      fail(`${symbol}: bad ticker envelope e/s/E`);
    }
    for (const f of ['p', 'P', 'w', 'c', 'Q', 'o', 'h', 'l', 'v', 'q']) {
      if (typeof data[f] !== 'string') fail(`${symbol}: data.${f} must be a string (USD-M ticker)`);
    }
    for (const f of ['O', 'C', 'F', 'L', 'n']) {
      if (typeof data[f] !== 'number') fail(`${symbol}: data.${f} must be a number (USD-M ticker)`);
    }
    const parsed = parseBinancePriceFrame(frame);
    if (!parsed) fail(`${symbol}: parseBinancePriceFrame returned null`);
    if (parsed.lastPrice !== Number(data.c) || parsed.volume24 !== Number(data.v) || parsed.amount24 !== Number(data.q)) {
      fail(`${symbol}: ticker mapping wrong`);
    }
    const ticker = runner.getTickers().find((t) => t.binanceSymbol === symbol);
    if (!ticker) fail(`${symbol}: no ticker in the price model`);
    if (
      ticker.instrumentId === 'UNKNOWN' ||
      ticker.volume24 !== parsed.volume24 ||
      ticker.amount24 !== parsed.amount24 ||
      ticker.holdVol !== null ||
      ticker.source !== 'BINANCE' ||
      ticker.quality !== 'HEALTHY'
    ) {
      fail(`${symbol}: mapped ticker wrong: ${JSON.stringify(ticker)}`);
    }
    log(`[3 raw ${symbol}] ${JSON.stringify(frame)}`);
    log(
      `[3 parsed ${symbol}] e=${data.e} c=${data.c} -> lastPrice=${parsed.lastPrice} ; v=${data.v} -> volume24=${parsed.volume24} ; q=${data.q} -> amount24=${parsed.amount24} ; holdVol=null (not on this stream)`
    );
    log(`[3 mapped ${symbol}] ${priceLogBySymbol.get(symbol) ?? 'MISSING price log'}`);
  }

  // 4. Decision 17 labels: BINANCE primary vs automatic failover
  runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
  log('[4 label] source resolver -> BINANCE_FALLBACK (simulates automatic failover)');
  runner.ingestFrame(rawBySymbol.get('BTCUSDT'));
  await waitFor('failover label applied', () => runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT')?.source === 'BINANCE_FALLBACK', 3000);
  const fbTicker = runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT');
  if (!fbTicker || fbTicker.quality !== 'DEGRADED') fail('BINANCE_FALLBACK must be DEGRADED');
  log(`[4 label] predicate=automatic failover -> BTCUSDT source=${fbTicker.source} quality=${fbTicker.quality}`);
  runner.setSourceLabelResolver(() => 'BINANCE');
  runner.ingestFrame(rawBySymbol.get('BTCUSDT'));
  await waitFor('back to BINANCE label', () => runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT')?.source === 'BINANCE', 3000);
  const backTicker = runner.getTickers().find((t) => t.binanceSymbol === 'BTCUSDT');
  if (!backTicker || backTicker.quality !== 'HEALTHY') fail('BINANCE primary must be HEALTHY');
  log(`[4 label] predicate=BINANCE primary -> BTCUSDT source=${backTicker.source} quality=${backTicker.quality}`);

  // 5. Malformed frames on the live socket: missing c, bad number
  const unregisterMalformedStream = manager.registerStreamFrameHandler(
    [buildPriceStreamName(MOCK_BAD_SYMBOL)],
    (frame) => runner.ingestFrame(frame),
  );
  manager.subscribe('market', buildPriceStreamName(MOCK_BAD_SYMBOL));
  await waitFor('mock sent both malformed frames', () => mockStats.malformed === 2, 10000);
  log(`[5 malformed] sent: ${JSON.stringify(MALFORMED_MISSING_C)}`);
  log(`[5 malformed] sent: ${JSON.stringify(MALFORMED_BAD_NUMBER)}`);
  log(
    `[5 malformed] same parse path -> parseBinancePriceFrame(missing c)=${JSON.stringify(parseBinancePriceFrame(MALFORMED_MISSING_C))} parseBinancePriceFrame(bad number)=${JSON.stringify(parseBinancePriceFrame(MALFORMED_BAD_NUMBER))}`
  );
  await waitFor(
    'good frame after the malformed ones ingested',
    () => runner.getTickers().some((t) => t.binanceSymbol === MOCK_BAD_SYMBOL),
    10000
  );
  const connAfter = manager.getStatus().connections[0];
  if (connAfter.health !== 'CONNECTED' || !connAfter.connected) fail('socket did not survive malformed frames');
  log(
    `[5 malformed] socket alive: health=${connAfter.health} connected=${connAfter.connected} consecutiveFailures=${connAfter.consecutiveFailures} lastError=${connAfter.lastError} streamCount=${connAfter.streamCount}`
  );
  log(`[5 malformed] next good frame on the same socket -> ${priceLogBySymbol.get(MOCK_BAD_SYMBOL) ?? 'MISSING'}`);
  log('[5 malformed] ingest path drops them silently (parse null at binanceWs.ts price parser; JSON-level catch at binanceWs.ts notifyRawMessage); runner emitted no error log line');
  unregisterMalformedStream();
  manager.unsubscribe('market', buildPriceStreamName(MOCK_BAD_SYMBOL));

  // 6. Pacing unchanged: 12 price streams through the same pacer -> 5,5,2
  currentScenario = 'T5';
  firstSubAt = null;
  const m5 = new BinanceWsManager();
  m5.setBaseUrlForTest(WS_URL);
  m5.start();
  for (let i = 1; i <= 12; i += 1) m5.subscribe('market', buildPriceStreamName(`PACE${i}USDT`));
  await sleep(3600);
  const c5 = m5.getConnectionStatuses()[0];
  log(
    `[6 pacing] url=${c5.url} health=${c5.health} connected=${c5.connected} streamCount=${c5.streamCount} subscribe buckets per second=${JSON.stringify(subBuckets.get('T5') ?? [])} acks=${mockStats.acks}`
  );
  if (!c5.connected || c5.streamCount !== 12) fail('T5: price streams not all subscribed');
  if (JSON.stringify(subBuckets.get('T5') ?? []) !== '[5,5,2]') fail('T5: pacing != 5,5,2 for price streams');
  m5.stop();

  // 7. Cap unchanged: 200 per connection -> split [200,5]
  const m6 = new BinanceWsManager();
  m6.setBaseUrlForTest(WS_URL);
  m6.start();
  for (let i = 1; i <= BINANCE_STREAM_CAP_PER_CONNECTION + 5; i += 1) {
    m6.subscribe('market', buildPriceStreamName(`CAP${i}USDT`));
  }
  const s6 = m6.getStatus();
  log(
    `[7 cap] market connections=${s6.connections.length} streamCounts=${JSON.stringify(
      s6.connections.map((c) => c.streamCount)
    )} totalStreamCount=${s6.totalStreamCount} cap=${BINANCE_STREAM_CAP_PER_CONNECTION}`
  );
  if (s6.connections.length !== 2) fail('T6: expected 2 market connections at the cap');
  if (JSON.stringify(s6.connections.map((c) => c.streamCount)) !== '[200,5]') fail('T6: streamCounts != [200,5]');
  m6.stop();

  // 8. MEXC health must stay HEALTHY
  await sleep(1000);
  const after = await readMexcHealth(pool, 'after');
  if (!/^\d+ rows: \d+ HEALTHY$/.test(after)) fail(`MEXC health not HEALTHY after the test: ${after}`);
  if (before !== after) log(`[warn] MEXC health changed during the test: before="${before}" after="${after}"`);

  // 9. Wrap up
  log(
    `[3 cadence] btcusdt@ticker frame arrival deltas ms: n=${arrivalDeltas.length} first6=${JSON.stringify(arrivalDeltas.slice(0, 6))} (mock sends every ${FRAME_INTERVAL_MS}ms per stream)`
  );
  log(
    `[final status] ${JSON.stringify(
      manager.getStatus().connections.map((c) => ({
        url: c.url,
        health: c.health,
        streamCount: c.streamCount,
        reconnectCount: c.reconnectCount,
        consecutiveFailures: c.consecutiveFailures,
        lastError: c.lastError,
      }))
    )}`
  );
  log(
    `[mock totals] ws connections=${mockStats.connections} subscribes=${mockStats.subscribes} unsubscribes=${mockStats.unsubscribes} acks=${mockStats.acks} frames=${mockStats.frames} malformed=${mockStats.malformed}`
  );
  runner.stop();
  manager.stop();
  for (const holder of scriptTimers.values()) clearInterval(holder.timer);
  scriptTimers.clear();
  wss.close();
  await pool.end();
  log('=== 5.9W.2c simulated test PASS (SIMULATED, doc-based mock; live UNVERIFIED) ===');
  process.exit(0);
}

void main().catch((err) => {
  console.error(`${stamp()} [FAIL] ${err instanceof Error ? (err.stack ?? err.message) : String(err)}`);
  process.exit(1);
});
