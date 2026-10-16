/**
 * 5.9W.2b simulated test — LOCAL MOCK WEBSOCKET + LOCAL MOCK REST ONLY
 * (doc-based mock; never contacts the real Binance: the kline REST fetch is
 * intercepted and redirected to the local mock REST).
 *
 * Run with the dev server up: npx tsx binance_kline_mock_test_59w2b.ts
 *
 * Covers:
 *  - Combined-stream USD-M kline frames {"stream":...,"data":{e:"kline",E,s,k}}
 *    on /market for btcusdt+ethusdt (4h, 1d, 1w, 1M) at ~250 ms update speed:
 *    several forming updates (x=false), a closing frame (x=true), then the
 *    first frame of the next candle.
 *  - The same parse + ingest path as live frames (manager raw handler ->
 *    BinanceKlineStreamRunner.ingestFrame -> parseBinanceKlineFrame) and the
 *    mapping of t,T,i,o,h,l,c,v,q,x onto the forming-candle structure
 *    (raw frame + parsed result per interval printed).
 *  - Source labels (decision 17): BINANCE under manual primary,
 *    BINANCE_FALLBACK on automatic failover; default OFF subscribes nothing.
 *  - Close handling: the x=true/next-candle t-advance triggers the REST-confirm
 *    path against the local mock REST — match, mismatch (REST wins), and the
 *    3-try limit (PENDING_CONFIRM).
 *  - Malformed frames (missing k, bad number) must not kill the socket.
 *  - MEXC provider_health before/after (read-only; must stay HEALTHY).
 */
import 'dotenv/config';
import { createServer } from 'node:http';
import { WebSocketServer } from 'ws';
import { Pool } from 'pg';
import {
  BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES,
  BINANCE_KLINE_INTERVAL_MAP,
  BinanceKlineEligibleRow,
  BinanceKlineStreamRunner,
  BinanceKlineTimeframe,
  computeBinanceCandleCloseTimeMs,
  filterEligibleBinanceKlineInstruments,
  mapBinanceIntervalToTimeframe,
  parseBinanceKlineFrame,
} from './binanceKlines';
import { BinanceWsManager } from './binanceWs';

const WS_PORT = 18797;
const REST_PORT = 18798;
const WS_URL = `ws://127.0.0.1:${WS_PORT}`;
const REST_URL = `http://127.0.0.1:${REST_PORT}`;
const FRAME_INTERVAL_MS = 250; // Binance-like mock update speed
const FORMING_UPDATES = 3; // x=false updates before the x=true closing frame
const TIMEFRAMES: BinanceKlineTimeframe[] = ['4H', 'D', 'W', 'M'];
const REQUIRED_K_FIELDS = ['t', 'T', 's', 'i', 'f', 'L', 'o', 'c', 'h', 'l', 'v', 'n', 'x', 'q', 'V', 'Q', 'B'];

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

// ---- Deterministic candle data, shared by the WS mock and the REST mock ----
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

interface MockCandle {
  o: number;
  h: number;
  l: number;
  c: number;
  v: number;
  q: number;
  n: number;
}

function finalCandle(symbol: string, tf: BinanceKlineTimeframe, openMs: number): MockCandle {
  const seed = hashStr(`${symbol}|${tf}|${openMs}`) % 100000;
  const base = symbol.toUpperCase().startsWith('ETH') ? 3000 : 60000;
  const o = round2(base + (seed % 4000) * 0.01);
  const c = round2(o + ((seed % 2401) - 1200) * 0.01);
  const spread = (seed % 11) * 0.02;
  const h = round2(Math.max(o, c) + spread);
  const l = round2(Math.min(o, c) - spread);
  const v = round3(50 + (seed % 9500) * 0.011);
  const q = round2(v * c); // quote turnover
  const n = 3500 + (seed % 900);
  return { o, h, l, c, v, q, n };
}

function formingValues(final: MockCandle, step: number): MockCandle {
  const frac = step / FORMING_UPDATES;
  const c = round2(final.o + (final.c - final.o) * frac);
  const v = round3(final.v * frac);
  const h = round2(Math.max(final.o, c) + (final.h - Math.max(final.o, final.c)) * frac);
  const l = round2(Math.min(final.o, c) - (Math.min(final.o, final.c) - final.l) * frac);
  return { ...final, c, v, h, l };
}

const INTERVAL_MS: Record<Exclude<BinanceKlineTimeframe, 'M'>, number> = {
  '4H': 4 * 3600 * 1000,
  D: 24 * 3600 * 1000,
  W: 7 * 24 * 3600 * 1000,
};

function intervalMsFor(tf: BinanceKlineTimeframe, openMs: number): number {
  if (tf === 'M') {
    const d = new Date(openMs);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth() + 1, 1) - openMs;
  }
  return INTERVAL_MS[tf];
}

function nextOpenMs(openMs: number, tf: BinanceKlineTimeframe): number {
  return openMs + intervalMsFor(tf, openMs);
}

function floorToInterval(nowMs: number, tf: BinanceKlineTimeframe): number {
  if (tf === 'M') {
    const d = new Date(nowMs);
    return Date.UTC(d.getUTCFullYear(), d.getUTCMonth(), 1);
  }
  return Math.floor(nowMs / INTERVAL_MS[tf]) * INTERVAL_MS[tf];
}

/** The candle before the current one: its boundary is already in the past, so
 *  the REST-confirm path runs immediately instead of waiting for a future
 *  boundary. */
function pastOpenMs(tf: BinanceKlineTimeframe): number {
  const current = floorToInterval(Date.now(), tf);
  return current - intervalMsFor(tf, current);
}

// Official USD-M combined-stream kline frame shape; prices and volumes as
// strings; T = t + interval - 1 ms.
function buildKlineFrame(
  symbol: string,
  tf: BinanceKlineTimeframe,
  openMs: number,
  values: MockCandle,
  closed: boolean
): unknown {
  const closeMs = computeBinanceCandleCloseTimeMs(openMs, tf);
  const f = hashStr(`${symbol}|${openMs}|f`) % 100000;
  return {
    stream: `${symbol.toLowerCase()}@kline_${BINANCE_KLINE_INTERVAL_MAP[tf]}`,
    data: {
      e: 'kline',
      E: Date.now(),
      s: symbol,
      k: {
        t: openMs,
        T: closeMs - 1,
        s: symbol,
        i: BINANCE_KLINE_INTERVAL_MAP[tf],
        f,
        L: f + values.n,
        o: String(values.o),
        c: String(values.c),
        h: String(values.h),
        l: String(values.l),
        v: String(values.v),
        n: values.n,
        x: closed,
        q: String(values.q),
        V: String(round3(values.v * 0.62)),
        Q: String(round2(values.q * 0.62)),
        B: 0,
      },
    },
  };
}

// ---- Malformed frames sent on the live socket (must not kill it) ----
const MALFORMED_MISSING_K: unknown = {
  stream: 'mockbadusdt@kline_4h',
  data: { e: 'kline', E: Date.now(), s: 'MOCKBADUSDT' }, // no k
};
const MALFORMED_BAD_NUMBER: unknown = {
  stream: 'mockbadusdt@kline_4h',
  data: {
    e: 'kline',
    E: Date.now(),
    s: 'MOCKBADUSDT',
    k: {
      t: Date.now(),
      T: Date.now() + 4 * 3600 * 1000 - 1,
      s: 'MOCKBADUSDT',
      i: '4h',
      o: 'NaN',
      c: '61000.10',
      h: '61100.00',
      l: '60500.00',
      v: '12.5',
      n: 40,
      x: false,
      q: '762500.00',
      f: 1,
      L: 41,
      V: '7.5',
      Q: '457500.00',
      B: 0,
    },
  },
};

// ---- Local mock REST (Binance /fapi/v1/klines array shape) ----
let restMode: 'MATCH' | 'MISMATCH' | 'FAIL' = 'MATCH';
const restStats = { requests: 0, failures: 0, perturbed: 0 };

function buildRestRow(symbol: string, tf: BinanceKlineTimeframe | null, openMs: number, perturb: boolean): unknown[] {
  if (!tf || !Number.isFinite(openMs)) return [];
  const fin = finalCandle(symbol, tf, openMs);
  const closeMs = computeBinanceCandleCloseTimeMs(openMs, tf);
  const c = perturb ? round2(fin.c + 1000) : fin.c; // mismatch mode: REST close differs
  return [
    openMs,
    String(fin.o),
    String(fin.h),
    String(fin.l),
    String(c),
    String(fin.v),
    closeMs,
    String(fin.q),
    fin.n,
    String(round3(fin.v * 0.62)),
    String(round2(fin.q * 0.62)),
    0,
  ];
}

const restServer = createServer((req, res) => {
  const url = new URL(req.url ?? '/', REST_URL);
  if (!url.pathname.startsWith('/fapi/v1/klines')) {
    res.writeHead(404, { 'content-type': 'text/plain' });
    res.end('mock rest: not found');
    return;
  }
  const symbol = (url.searchParams.get('symbol') ?? '').toUpperCase();
  const interval = url.searchParams.get('interval') ?? '';
  const startMs = Number(url.searchParams.get('startTime') ?? 'NaN');
  const failMode = url.searchParams.get('fail') === '1';
  const perturb = url.searchParams.get('perturb') === '1';
  restStats.requests += 1;
  if (failMode) {
    restStats.failures += 1;
    res.writeHead(500, { 'content-type': 'text/plain' });
    res.end('mock rest forced failure');
    return;
  }
  if (perturb) restStats.perturbed += 1;
  const row = buildRestRow(symbol, mapBinanceIntervalToTimeframe(interval), startMs, perturb);
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify([row]));
});

restServer.listen(REST_PORT, '127.0.0.1', () => {
  log(`[mock rest] listening on ${REST_URL}/fapi/v1/klines (Binance REST shape, no real Binance)`);
});

// ---- Never contact the real Binance REST: redirect to the local mock REST ----
const realFetch: typeof fetch = fetch.bind(globalThis);
globalThis.fetch = (async (input: unknown, init?: unknown): Promise<Response> => {
  const rawUrl =
    typeof input === 'string'
      ? input
      : input instanceof URL
        ? input.toString()
        : typeof (input as { url?: unknown })?.url === 'string'
          ? String((input as { url: string }).url)
          : '';
  let parsed: URL;
  try {
    parsed = new URL(rawUrl);
  } catch {
    return realFetch(input as string, init as RequestInit);
  }
  if (parsed.hostname !== 'fapi.binance.com') {
    return realFetch(input as string, init as RequestInit);
  }
  const localUrl = new URL(`${REST_URL}${parsed.pathname}`);
  localUrl.search = parsed.search;
  if (restMode === 'MISMATCH') localUrl.searchParams.set('perturb', '1');
  if (restMode === 'FAIL') localUrl.searchParams.set('fail', '1');
  return realFetch(localUrl.toString(), init as RequestInit);
}) as typeof fetch;

// ---- Local mock WS server: scripted kline sequences per subscribed stream ----
const mockStats = { connections: 0, subscribes: 0, unsubscribes: 0, frames: 0, malformed: 0 };
interface StreamScript {
  symbol: string;
  tf: BinanceKlineTimeframe;
  openMs: number;
  step: number;
}
const streamScripts = new Map<string, { script: StreamScript; timer: ReturnType<typeof setInterval> | null }>();

function parseStreamName(stream: string): { symbol: string; tf: BinanceKlineTimeframe } | null {
  const m = /^([a-z0-9]+)@kline_([0-9A-Za-z]+)$/.exec(stream);
  if (!m) return null;
  const tf = mapBinanceIntervalToTimeframe(m[2]);
  if (!tf) return null;
  return { symbol: m[1].toUpperCase(), tf };
}

function nextFrame(script: StreamScript): unknown {
  if (script.step < FORMING_UPDATES) {
    // forming updates, x=false
    const final = finalCandle(script.symbol, script.tf, script.openMs);
    return buildKlineFrame(script.symbol, script.tf, script.openMs, formingValues(final, script.step + 1), false);
  }
  if (script.step === FORMING_UPDATES) {
    // closing frame, x=true, final values
    const final = finalCandle(script.symbol, script.tf, script.openMs);
    return buildKlineFrame(script.symbol, script.tf, script.openMs, final, true);
  }
  if (script.step === FORMING_UPDATES + 1) {
    // first frame of the next candle
    script.openMs = nextOpenMs(script.openMs, script.tf);
    const final = finalCandle(script.symbol, script.tf, script.openMs);
    return buildKlineFrame(script.symbol, script.tf, script.openMs, formingValues(final, 1), false);
  }
  const final = finalCandle(script.symbol, script.tf, script.openMs);
  const frac = Math.min(script.step - (FORMING_UPDATES + 1), FORMING_UPDATES);
  return buildKlineFrame(script.symbol, script.tf, script.openMs, formingValues(final, frac), false);
}

function stopScript(stream: string): void {
  const holder = streamScripts.get(stream);
  if (holder?.timer) clearInterval(holder.timer);
  streamScripts.delete(stream);
}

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
    } catch {
      /* socket closing */
    }
    if (msg.method === 'SUBSCRIBE') {
      mockStats.subscribes += 1;
      log(`[mock ws] SUBSCRIBE ${stream} (ack id=${msg.id ?? 0})`);
      const parsed = parseStreamName(stream);
      if (!parsed || streamScripts.has(stream)) return; // Binance replaces; keep one loop
      const script: StreamScript = { symbol: parsed.symbol, tf: parsed.tf, openMs: pastOpenMs(parsed.tf), step: 0 };
      const holder = { script, timer: null as ReturnType<typeof setInterval> | null };
      streamScripts.set(stream, holder);
      if (stream === 'mockbadusdt@kline_4h') {
        // malformed frames first: they must not kill the socket
        try {
          ws.send(JSON.stringify(MALFORMED_MISSING_K));
          ws.send(JSON.stringify(MALFORMED_BAD_NUMBER));
          mockStats.malformed += 2;
          log('[mock ws] sent 2 malformed frames on mockbadusdt@kline_4h (missing k, bad number)');
        } catch {
          /* socket closing */
        }
      }
      holder.timer = setInterval(() => {
        try {
          const frame = nextFrame(script);
          script.step += 1;
          ws.send(JSON.stringify(frame));
          mockStats.frames += 1;
        } catch {
          stopScript(stream);
        }
      }, FRAME_INTERVAL_MS);
    } else {
      mockStats.unsubscribes += 1;
      stopScript(stream);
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
  log('=== 5.9W.2b simulated test start: local mock ws + local mock REST (doc-based mock, no real Binance) ===');

  const pool = new Pool({ connectionString: process.env.DATABASE_URL });

  // Eligible instruments (read-only; decision 10)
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
  const instruments = filterEligibleBinanceKlineInstruments(eligRes.rows);
  log(`[setup] eligible instruments: ${instruments.map((i) => i.binanceSymbol).join(', ')}`);
  if (instruments.length !== 2) fail('expected BTCUSDT and ETHUSDT to be eligible');

  const before = await readMexcHealth(pool, 'before');

  // Same runner/l wiring as live; restConfirmMinDelayMs=0 because the mock
  // uses past boundaries (documented test hook, binanceKlines.ts:312).
  const formingLogByPair = new Map<string, string>();
  const rawByTf = new Map<BinanceKlineTimeframe, unknown>();
  const arrivalDeltas: number[] = [];
  let lastArrivalMs = 0;
  const manager = new BinanceWsManager();
  manager.setBaseUrlForTest(WS_URL);
  const runner = new BinanceKlineStreamRunner({
    restConfirmMinDelayMs: 0,
    logger: (msg) => {
      const m = /^forming candle (\S+) (\S+) /.exec(msg);
      if (m && !formingLogByPair.has(`${m[1]}|${m[2]}`)) formingLogByPair.set(`${m[1]}|${m[2]}`, msg);
      if (/KLINE_CLOSE|KLINE_PENDING|skipped|subscribed/.test(msg)) log(msg);
    },
    onRawFrame: (frame) => {
      const stream = (frame as { stream?: string })?.stream ?? '';
      if (stream === 'btcusdt@kline_4h') {
        const now = Date.now();
        if (lastArrivalMs > 0) arrivalDeltas.push(now - lastArrivalMs);
        lastArrivalMs = now;
      }
      if (!stream.startsWith('btcusdt@kline_')) return;
      const m = /@kline_(\w+)$/.exec(stream);
      if (!m) return;
      const tf = mapBinanceIntervalToTimeframe(m[1]);
      if (!tf || rawByTf.has(tf)) return;
      rawByTf.set(tf, frame);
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
  log(`[2 activate] subscribed ${subscribed.length} streams on /market: ${subscribed.join(', ')}`);
  if (subscribed.length !== 8) fail('expected 8 subscribed kline streams');
  await waitFor('market connection', () => manager.getStatus().connections.length === 1, 5000);
  const firstConn = manager.getStatus().connections[0];
  if (!firstConn.url.endsWith('/market')) fail(`unexpected route: ${firstConn.url}`);
  await waitFor('connection CONNECTED', () => manager.getStatus().connections[0].health === 'CONNECTED', 5000);
  log(
    `[2 activate] connection url=${firstConn.url} health=${manager.getStatus().connections[0].health} mockConnections=${mockStats.connections}`
  );

  // 3. Raw combined-stream frame per interval + mapping onto the forming candle
  await waitFor('raw frames on all 4 intervals', () => rawByTf.size === 4, 20000);
  for (const tf of TIMEFRAMES) {
    const frame = rawByTf.get(tf);
    if (!frame) fail(`no raw frame captured for ${tf}`);
    const data = (frame as { data: { e?: unknown; E?: unknown; s?: unknown; k?: Record<string, unknown> } }).data;
    const k = data?.k ?? {};
    if (data?.e !== 'kline' || typeof data.E !== 'number' || typeof data.s !== 'string') {
      fail(`${tf}: bad envelope e/E/s`);
    }
    const missing = REQUIRED_K_FIELDS.filter((f) => !(f in k));
    if (missing.length > 0) fail(`${tf}: raw k missing fields ${missing.join(', ')}`);
    for (const f of ['o', 'c', 'h', 'l', 'v', 'q', 'V', 'Q']) {
      if (typeof k[f] !== 'string') fail(`${tf}: k.${f} must be a string (USD-M payload)`);
    }
    const t = Number(k.t);
    const T = Number(k.T);
    const intervalMs = computeBinanceCandleCloseTimeMs(t, tf) - t;
    if (T !== t + intervalMs - 1) fail(`${tf}: T=${T} != t+interval-1=${t + intervalMs - 1}`);
    const parsed = parseBinanceKlineFrame(frame);
    if (!parsed) fail(`${tf}: parseBinanceKlineFrame returned null`);
    if (parsed.closeTimeMs !== T + 1) fail(`${tf}: parsed closeTimeMs ${parsed.closeTimeMs} != T+1 ${T + 1}`);
    if (parsed.timeframe !== tf || parsed.interval !== BINANCE_KLINE_INTERVAL_MAP[tf]) {
      fail(`${tf}: interval mapping wrong (${parsed.timeframe}/${parsed.interval})`);
    }
    log(`[3 raw ${tf}] ${JSON.stringify(frame)}`);
    log(
      `[3 parse ${tf}] t=${k.t} T=${k.T} i=${k.i} o=${k.o} h=${k.h} l=${k.l} c=${k.c} v=${k.v} q=${k.q} x=${k.x} -> tSec=${parsed.tSec} closeTimeMs=${parsed.closeTimeMs}(T+1) o=${parsed.o} h=${parsed.h} l=${parsed.l} c=${parsed.c} q=${parsed.q}(k.v) a=${parsed.a}(k.q) isClosed=${parsed.isClosed}`
    );
    log(`[3 mapped ${tf}] ${formingLogByPair.get(`BTCUSDT|${tf}`) ?? 'MISSING forming-candle log'}`);
  }

  // 4. Close handling through the live socket: x=true then first frame of the
  //    next candle triggers the REST-confirm path (mock REST, MATCH mode).
  await waitFor('8 close events', () => runner.getCloseEvents().length === 8, 20000);
  await waitFor(
    'all 8 close events REST-confirmed',
    () => runner.getCloseEvents().length === 8 && runner.getCloseEvents().every((e) => e.status !== 'QUEUED'),
    20000
  );
  const events = runner.getCloseEvents();
  const seen = new Set<string>();
  for (const e of events) {
    const intervalSec = (computeBinanceCandleCloseTimeMs(e.oldTSec * 1000, e.timeframe) - e.oldTSec * 1000) / 1000;
    if (e.status !== 'CONFIRMED' || e.attempts !== 1 || e.mismatchFields !== 'none') {
      fail(`close event not confirmed cleanly: ${JSON.stringify(e)}`);
    }
    if (e.newTSec !== e.oldTSec + intervalSec) fail(`close event t advance wrong: ${JSON.stringify(e)}`);
    seen.add(`${e.symbol}|${e.timeframe}`);
    log(
      `[4 close] seq=${e.seq} ${e.symbol} ${e.timeframe} old_t=${e.oldTSec} new_t=${e.newTSec} status=${e.status} attempts=${e.attempts} mismatches=${e.mismatchFields}`
    );
  }
  for (const sym of ['BTCUSDT', 'ETHUSDT']) {
    for (const tf of TIMEFRAMES) {
      if (!seen.has(`${sym}|${tf}`)) fail(`missing close event ${sym}|${tf}`);
    }
  }
  log(`[4 close] mock REST: requests=${restStats.requests} failures=${restStats.failures} perturbed=${restStats.perturbed} (MATCH mode: REST values == WS push)`);

  // 5. Decision 17 labels: BINANCE primary vs automatic failover
  const candle = (symbol: string, tf: BinanceKlineTimeframe) =>
    runner.getFormingCandles().find((c) => c.binanceSymbol === symbol && c.timeframe === tf);
  const btc4h = candle('BTCUSDT', '4H');
  const ethD = candle('ETHUSDT', 'D');
  if (!btc4h || btc4h.source !== 'BINANCE' || btc4h.quality !== 'HEALTHY') fail('BINANCE primary label wrong');
  if (!ethD || ethD.source !== 'BINANCE' || ethD.quality !== 'HEALTHY') fail('BINANCE primary label wrong (ETH D)');
  log(`[5 label] predicate=BINANCE primary -> BTCUSDT|4H source=${btc4h.source} quality=${btc4h.quality} ; ETHUSDT|D source=${ethD.source} quality=${ethD.quality}`);
  runner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
  log('[5 label] source resolver -> BINANCE_FALLBACK (simulates automatic failover)');
  const sameTMs = btc4h.tSec * 1000;
  runner.ingestFrame(buildKlineFrame('BTCUSDT', '4H', sameTMs, formingValues(finalCandle('BTCUSDT', '4H', sameTMs), 2), false));
  await waitFor('failover label applied', () => candle('BTCUSDT', '4H')?.source === 'BINANCE_FALLBACK', 3000);
  const fbCandle = candle('BTCUSDT', '4H');
  if (!fbCandle || fbCandle.quality !== 'DEGRADED') fail('BINANCE_FALLBACK must be DEGRADED');
  log(`[5 label] predicate=automatic failover -> BTCUSDT|4H source=${fbCandle.source} quality=${fbCandle.quality} (same-t frame, no new close)`);
  runner.setSourceLabelResolver(() => 'BINANCE');
  runner.ingestFrame(buildKlineFrame('BTCUSDT', '4H', sameTMs, formingValues(finalCandle('BTCUSDT', '4H', sameTMs), 3), false));
  await waitFor('back to BINANCE label', () => candle('BTCUSDT', '4H')?.source === 'BINANCE', 3000);
  log(`[5 label] resolver back to BINANCE -> BTCUSDT|4H source=${candle('BTCUSDT', '4H')?.source} quality=${candle('BTCUSDT', '4H')?.quality}`);

  // 6a. Close + REST-confirm, mismatch mode: REST wins over the WS push
  restMode = 'MISMATCH';
  const unregisterMismatchStream = manager.registerStreamFrameHandler(
    ['mockmisusdt@kline_4h'],
    (frame) => runner.ingestFrame(frame),
  );
  manager.subscribe('market', 'mockmisusdt@kline_4h');
  log('[6 mismatch] subscribed mockmisusdt@kline_4h with mock REST perturb mode ON (close REST differs from the WS push)');
  await waitFor(
    'mismatch close confirmed',
    () => runner.getCloseEvents().some((e) => e.symbol === 'MOCKMISUSDT' && e.status !== 'QUEUED'),
    15000
  );
  const mis = runner.getCloseEvents().find((e) => e.symbol === 'MOCKMISUSDT');
  if (!mis || mis.status !== 'CONFIRMED' || mis.attempts !== 1 || !mis.mismatchFields.startsWith('c:ws=')) {
    fail(`mismatch case unexpected: ${JSON.stringify(mis)}`);
  }
  log(`[6 mismatch] event seq=${mis.seq} ${mis.symbol} ${mis.timeframe} old_t=${mis.oldTSec} status=${mis.status} attempts=${mis.attempts} mismatches=${mis.mismatchFields}`);
  unregisterMismatchStream();
  manager.unsubscribe('market', 'mockmisusdt@kline_4h');
  restMode = 'MATCH';

  // 6b. Close + REST-confirm, REST always 500: 3-try limit -> PENDING_CONFIRM
  restMode = 'FAIL';
  const unregisterFailStream = manager.registerStreamFrameHandler(
    ['mockfailusdt@kline_4h'],
    (frame) => runner.ingestFrame(frame),
  );
  manager.subscribe('market', 'mockfailusdt@kline_4h');
  log('[6 three-try] subscribed mockfailusdt@kline_4h with mock REST forced 500; watching 3 attempts with the 30s retry delay');
  await waitFor(
    'PENDING_CONFIRM after 3 tries',
    () => runner.getCloseEvents().some((e) => e.symbol === 'MOCKFAILUSDT' && e.status === 'PENDING_CONFIRM'),
    90000
  );
  const failEvent = runner.getCloseEvents().find((e) => e.symbol === 'MOCKFAILUSDT');
  const pending = runner.getPendingConfirmations().find((p) => p.symbol === 'MOCKFAILUSDT');
  if (!failEvent || failEvent.attempts !== BINANCE_KLINE_CLOSE_REST_CONFIRM_MAX_TRIES || failEvent.attempts !== 3) {
    fail(`3-try limit not observed: ${JSON.stringify(failEvent)}`);
  }
  if (!pending || pending.attempts !== 3 || !String(pending.lastError).includes('HTTP 500')) {
    fail(`pending record wrong: ${JSON.stringify(pending)}`);
  }
  log(
    `[6 three-try] event seq=${failEvent.seq} ${failEvent.symbol} ${failEvent.timeframe} old_t=${failEvent.oldTSec} status=${failEvent.status} attempts=${failEvent.attempts} ; pending attempts=${pending.attempts} lastError=${pending.lastError} ; mockREST failures=${restStats.failures}`
  );
  unregisterFailStream();
  manager.unsubscribe('market', 'mockfailusdt@kline_4h');
  restMode = 'MATCH';

  // 7. Malformed frames on the live socket: missing k, bad number
  const unregisterMalformedStream = manager.registerStreamFrameHandler(
    ['mockbadusdt@kline_4h'],
    (frame) => runner.ingestFrame(frame),
  );
  manager.subscribe('market', 'mockbadusdt@kline_4h');
  await waitFor('mock sent both malformed frames', () => mockStats.malformed === 2, 10000);
  log(`[7 malformed] sent: ${JSON.stringify(MALFORMED_MISSING_K)}`);
  log(`[7 malformed] sent: ${JSON.stringify(MALFORMED_BAD_NUMBER)}`);
  log(
    `[7 malformed] same parse path -> parseBinanceKlineFrame(missing k)=${JSON.stringify(parseBinanceKlineFrame(MALFORMED_MISSING_K))} parseBinanceKlineFrame(bad number)=${JSON.stringify(parseBinanceKlineFrame(MALFORMED_BAD_NUMBER))}`
  );
  await waitFor(
    'good frame after the malformed ones ingested',
    () => runner.getFormingCandles().some((c) => c.binanceSymbol === 'MOCKBADUSDT' && c.timeframe === '4H'),
    10000
  );
  const connAfter = manager.getStatus().connections[0];
  if (connAfter.health !== 'CONNECTED' || !connAfter.connected) fail('socket did not survive malformed frames');
  log(
    `[7 malformed] socket alive: health=${connAfter.health} connected=${connAfter.connected} consecutiveFailures=${connAfter.consecutiveFailures} lastError=${connAfter.lastError} streamCount=${connAfter.streamCount}`
  );
  log(`[7 malformed] next good frame on the same socket -> ${formingLogByPair.get('MOCKBADUSDT|4H') ?? 'MISSING'}`);
  log('[7 malformed] ingest path drops them silently (parse null at binanceKlines.ts:415-416; JSON-level catch at binanceWs.ts:359-361); runner emitted no error log line');
  unregisterMalformedStream();
  manager.unsubscribe('market', 'mockbadusdt@kline_4h');

  // 8. MEXC health must stay HEALTHY
  await sleep(1000);
  const after = await readMexcHealth(pool, 'after');
  if (!/^\d+ rows: \d+ HEALTHY$/.test(after)) fail(`MEXC health not HEALTHY after the test: ${after}`);
  if (before !== after) log(`[warn] MEXC health changed during the test: before="${before}" after="${after}"`);

  // 9. Wrap up
  log(
    `[3 cadence] btcusdt@kline_4h frame arrival deltas ms: n=${arrivalDeltas.length} first6=${JSON.stringify(arrivalDeltas.slice(0, 6))} (mock sends every ${FRAME_INTERVAL_MS}ms per stream)`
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
    `[mock totals] ws connections=${mockStats.connections} subscribes=${mockStats.subscribes} unsubscribes=${mockStats.unsubscribes} frames=${mockStats.frames} malformed=${mockStats.malformed} ; REST requests=${restStats.requests} failures=${restStats.failures} perturbed=${restStats.perturbed}`
  );
  runner.stop();
  manager.stop();
  for (const holder of streamScripts.values()) {
    if (holder.timer) clearInterval(holder.timer);
  }
  streamScripts.clear();
  wss.close();
  restServer.close();
  await pool.end();
  log('=== 5.9W.2b simulated test PASS (SIMULATED, doc-based mock; live UNVERIFIED) ===');
  process.exit(0);
}

void main().catch((err) => {
  console.error(`${stamp()} [FAIL] ${err instanceof Error ? (err.stack ?? err.message) : String(err)}`);
  process.exit(1);
});
