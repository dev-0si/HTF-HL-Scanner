/** 5.9W.2d — local mock WebSocket + local mock REST only; no Binance calls. */
import 'dotenv/config';
import { createServer } from 'node:http';
import { WebSocket, WebSocketServer } from 'ws';
import { Pool } from 'pg';
import {
  BINANCE_DEPTH_RESYNC_TRY_LIMIT,
  BinanceDepthStreamRunner,
  BinanceWsManager,
  buildDepthStreamName,
  parseBinanceDepthFrame,
} from './binanceWs';

const WS_PORT = 18835;
const REST_PORT = 18836;
const WS_URL = `ws://127.0.0.1:${WS_PORT}`;
const REST_URL = `http://127.0.0.1:${REST_PORT}`;
const stamp = () => new Date().toISOString();
const log = (message: string) => console.log(`${stamp()} ${message}`);
const sleep = (ms: number) => new Promise((resolve) => setTimeout(resolve, ms));
function fail(message: string): never {
  throw new Error(message);
}
async function waitFor(label: string, predicate: () => boolean, timeoutMs = 5000): Promise<void> {
  const until = Date.now() + timeoutMs;
  while (!predicate()) {
    if (Date.now() >= until) fail(`${label} not observed within ${timeoutMs}ms`);
    await sleep(25);
  }
}

const mockStats = { connections: 0, subscribes: 0, frames: 0, malformed: 0 };
const restCalls = new Map<string, number>();
const restFailures = new Set<string>();
const failedRestCalls = new Map<string, number>();
const sockets = new Map<string, WebSocket>();
const socketGenerations = new WeakMap<WebSocket, number>();
const subscriptionGenerations = new Map<string, number>();
const ingestedFrames = new Map<string, { count: number; lastFinalUpdateId: number }>();
let latestSocketGeneration = 0;
const wss = new WebSocketServer({ port: WS_PORT });
wss.on('connection', (ws) => {
  mockStats.connections += 1;
  const generation = ++latestSocketGeneration;
  socketGenerations.set(ws, generation);
  ws.on('message', (raw) => {
    let message: { method?: string; params?: string[]; id?: number };
    try { message = JSON.parse(raw.toString()); } catch { return; }
    if (message.method !== 'SUBSCRIBE') return;
    const stream = message.params?.[0] ?? '';
    const symbol = stream.split('@')[0].toUpperCase();
    sockets.set(symbol, ws);
    subscriptionGenerations.set(symbol, generation);
    mockStats.subscribes += 1;
    ws.send(JSON.stringify({ result: null, id: message.id ?? 0 }));
  });
  ws.on('error', () => undefined);
});

const restServer = createServer((req, res) => {
  const url = new URL(req.url ?? '/', REST_URL);
  const symbol = (url.searchParams.get('symbol') ?? '').toUpperCase();
  const limit = url.searchParams.get('limit');
  restCalls.set(symbol, (restCalls.get(symbol) ?? 0) + 1);
  log(`[mock REST] GET ${url.pathname}?symbol=${symbol}&limit=${limit}`);
  if (restFailures.has(symbol)) {
    failedRestCalls.set(symbol, (failedRestCalls.get(symbol) ?? 0) + 1);
    res.writeHead(503, { 'content-type': 'application/json' });
    res.end(JSON.stringify({ code: -1, msg: 'mock snapshot failure' }));
    return;
  }
  res.writeHead(200, { 'content-type': 'application/json' });
  res.end(JSON.stringify({
    lastUpdateId: 1000 + (restCalls.get(symbol) ?? 0), E: 1770000000000, T: 1770000000000,
    bids: [['100.00', '2.0'], ['99.00', '3.0']], asks: [['101.00', '4.0'], ['102.00', '5.0']],
  }));
});

function depthFrame(symbol: string, U: number, u: number, pu: number, bidLevels: string[][], askLevels: string[][]) {
  const normalized = symbol.toLowerCase();
  return { stream: buildDepthStreamName(symbol), data: {
    e: 'depthUpdate', E: Date.now(), T: Date.now(), s: symbol, ps: symbol, st: 1,
    U, u, pu, b: bidLevels, a: askLevels,
  } };
}
function send(symbol: string, frame: unknown): Promise<void> {
  // The REST snapshot is triggered on socket open, before the paced SUBSCRIBE
  // necessarily reaches the mock server. Do not send until that symbol is
  // registered against an open mock socket.
  return sendWhenSubscribed(symbol, frame);
}
async function sendWhenSubscribed(symbol: string, frame: unknown): Promise<void> {
  const key = symbol.toUpperCase();
  await waitFor(
    `current mock SUBSCRIBE not registered/open for ${key}`,
    () => {
      const candidate = sockets.get(key);
      return !!candidate
        && candidate.readyState === WebSocket.OPEN
        && subscriptionGenerations.get(key) === latestSocketGeneration;
    },
    5000,
  );
  const ws = sockets.get(key);
  if (!ws || ws.readyState !== WebSocket.OPEN) fail(`no open mock WS for ${symbol}`);
  ws.send(JSON.stringify(frame));
  mockStats.frames += 1;
}

async function waitForIngestedFrame(
  symbol: string,
  afterCount: number,
  expectedFinalUpdateId: number,
  getBook: () => unknown,
): Promise<void> {
  const until = Date.now() + 5000;
  while (true) {
    const signal = ingestedFrames.get(symbol);
    if (signal && signal.count > afterCount && signal.lastFinalUpdateId === expectedFinalUpdateId) return;
    if (Date.now() >= until) {
      fail(`FAIL baseline not observed within 5000ms: lastSeenCount=${signal?.count ?? 0} lastFinalUpdateId=${signal?.lastFinalUpdateId ?? 'none'} book=${JSON.stringify(getBook())}`);
    }
    await sleep(25);
  }
}

async function readMexcHealth(pool: Pool, label: string): Promise<string> {
  const result = await pool.query<{ health_state: string }>(
    `SELECT health_state FROM provider_health WHERE provider='MEXC' ORDER BY component`
  );
  const counts = new Map<string, number>();
  for (const row of result.rows) counts.set(row.health_state, (counts.get(row.health_state) ?? 0) + 1);
  const line = `${result.rows.length} rows: ${[...counts].map(([state, count]) => `${count} ${state}`).join(', ')}`;
  log(`[MEXC health ${label}] ${line}`);
  return line;
}

let managerForCleanup: BinanceWsManager | null = null;
let runnerForCleanup: BinanceDepthStreamRunner | null = null;
let poolForCleanup: Pool | null = null;
let cleanupPromise: Promise<void> | null = null;
function cleanupResources(): Promise<void> {
  if (cleanupPromise) return cleanupPromise;
  cleanupPromise = (async () => {
    runnerForCleanup?.stop();
    managerForCleanup?.stop();
    for (const client of wss.clients) client.terminate();
    if (wss.address()) await new Promise<void>((resolve) => wss.close(() => resolve()));
    if (restServer.listening) {
      restServer.closeAllConnections();
      await new Promise<void>((resolve) => restServer.close(() => resolve()));
    }
    if (poolForCleanup) await poolForCleanup.end();
    runnerForCleanup = null;
    managerForCleanup = null;
    poolForCleanup = null;
  })();
  return cleanupPromise;
}
function logActiveHandles(): void {
  const handles = (process as NodeJS.Process & { _getActiveHandles(): unknown[] })._getActiveHandles();
  log(`[active handles] count=${handles.length} types=${handles.map((handle) => (handle as { constructor?: { name?: string } })?.constructor?.name ?? typeof handle).join(',')}`);
}

async function main(): Promise<void> {
  await new Promise<void>((resolve) => restServer.listen(REST_PORT, '127.0.0.1', resolve));
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  poolForCleanup = pool;
  const before = await readMexcHealth(pool, 'before');
  const logs: string[] = [];
  const manager = new BinanceWsManager();
  managerForCleanup = manager;
  manager.setBaseUrlForTest(WS_URL);
  const runner = new BinanceDepthStreamRunner({
    restBaseUrl: REST_URL,
    retryDelayMs: 25,
    logger: (message) => { logs.push(message); log(message); },
    onRawFrame: (frame) => {
      const parsed = parseBinanceDepthFrame(frame);
      if (!parsed) return;
      const previous = ingestedFrames.get(parsed.symbol);
      ingestedFrames.set(parsed.symbol, {
        count: (previous?.count ?? 0) + 1,
        lastFinalUpdateId: parsed.finalUpdateId,
      });
    },
  });
  runnerForCleanup = runner;
  const instruments = ['BTCUSDT', 'STALEUSDT', 'FAILUSDT'].map((binanceSymbol) => ({ instrumentId: binanceSymbol, binanceSymbol }));

  const inactive = runner.startInstruments(manager, instruments);
  if (inactive.length || manager.getStatus().connections.length) fail('default OFF connected or subscribed');
  log('[1 default-off] no subscriptions and no sockets');

  runner.setActivePredicate(() => true);
  const streams = runner.startInstruments(manager, instruments);
  if (streams.length !== 3 || streams.some((stream) => !stream.endsWith('@depth10@500ms'))) fail('depth subscription names incorrect');
  await waitFor('public socket and initial REST snapshots', () => mockStats.connections > 0 && ['BTCUSDT', 'STALEUSDT', 'FAILUSDT'].every((symbol) => (restCalls.get(symbol) ?? 0) >= 1));
  if (!manager.getStatus().connections[0].url.endsWith('/public')) fail('depth did not use /public');
  log(`[2 snapshot-on-connect] url=${manager.getStatus().connections[0].url} calls=${JSON.stringify(Object.fromEntries(restCalls))}`);

  const baseline = depthFrame('BTCUSDT', 1001, 1002, 999, [['100.1', '1'], ['100.0', '2']], [['101.1', '3']]);
  const parsed = parseBinanceDepthFrame(baseline);
  if (!parsed || parsed.firstUpdateId !== 1001 || parsed.finalUpdateId !== 1002 || parsed.previousFinalUpdateId !== 999) fail('payload mapping failed');
  log(`[3 mapping] ${JSON.stringify(parsed)}`);
  await send('BTCUSDT', baseline);
  await waitFor('BTC book mapped', () => runner.getBook('BTCUSDT')?.lastUpdateId === 1002);
  await send('BTCUSDT', depthFrame('BTCUSDT', 1003, 1004, 1002, [['100.2', '9']], [['101.2', '8'], ['102.2', '7']]));
  await waitFor('book replaced', () => runner.getBook('BTCUSDT')?.lastUpdateId === 1004);
  if (runner.getBook('BTCUSDT')?.bids.length !== 1) fail('frame was merged instead of replaced');
  log(`[3 replace] bids=${JSON.stringify(runner.getBook('BTCUSDT')?.bids)} asks=${JSON.stringify(runner.getBook('BTCUSDT')?.asks)}`);

  const btcCalls = restCalls.get('BTCUSDT') ?? 0;
  await send('BTCUSDT', depthFrame('BTCUSDT', 1005, 1006, 9000, [['99.9', '1']], [['101.3', '1']]));
  await waitFor('gap resnapshot', () => (restCalls.get('BTCUSDT') ?? 0) > btcCalls);
  if (!logs.some((line) => line.includes('depth gap BTCUSDT'))) fail('gap was not detected');
  log(`[4 gap-resync] pu mismatch triggered REST call count=${restCalls.get('BTCUSDT')}`);

  const malformed = { stream: buildDepthStreamName('BTCUSDT'), data: { e: 'depthUpdate', s: 'BTCUSDT', U: 1, u: 2, pu: 1, b: [['bad', '1']], a: [] } };
  const oldId = runner.getBook('BTCUSDT')?.lastUpdateId;
  await send('BTCUSDT', malformed);
  await sleep(100);
  if (runner.getBook('BTCUSDT')?.lastUpdateId !== oldId || runner.getBook('BTCUSDT')?.quality === 'UNAVAILABLE') fail('malformed frame affected state');
  mockStats.malformed += 1;
  log('[5 malformed] invalid price ignored; socket remains connected');

  await send('STALEUSDT', depthFrame('STALEUSDT', 2001, 2002, 0, [['10', '1']], [['11', '1']]));
  await waitFor('stale degradation and reconnect', () => logs.some((line) => line.includes('depth stale STALEUSDT')) && mockStats.connections >= 2, 8000);
  log(`[6 stale] DEGRADED + reconnect observed connections=${mockStats.connections}`);
  const connsAtStale = mockStats.connections;
  const genAtStale = latestSocketGeneration;
  const failCallsAtStale = restCalls.get('FAILUSDT') ?? 0;

  const failBaseline = depthFrame('FAILUSDT', 3001, 3002, 0, [['20', '1']], [['21', '1']]);
  const failIngestCount = ingestedFrames.get('FAILUSDT')?.count ?? 0;
  await waitFor(
    'fresh reconnect for FAILUSDT snapshot and SUBSCRIBE',
    () => {
      const failSocket = sockets.get('FAILUSDT');
      const failCalls = restCalls.get('FAILUSDT') ?? 0;
      return mockStats.connections > connsAtStale
        && latestSocketGeneration > genAtStale
        && failCalls > failCallsAtStale
        && runner.getBook('FAILUSDT')?.lastUpdateId === 1000 + failCalls
        && !!failSocket
        && failSocket.readyState === WebSocket.OPEN
        && subscriptionGenerations.get('FAILUSDT') === latestSocketGeneration;
    },
    8000,
  );
  await send('FAILUSDT', failBaseline);
  await waitForIngestedFrame('FAILUSDT', failIngestCount, 3002, () => runner.getBook('FAILUSDT'));
  restFailures.add('FAILUSDT');
  await send('FAILUSDT', depthFrame('FAILUSDT', 3003, 3004, 8888, [['20', '2']], [['21', '2']]));
  await waitFor('three failed resyncs', () => runner.getBook('FAILUSDT')?.quality === 'UNAVAILABLE', 8000);
  const failures = failedRestCalls.get('FAILUSDT') ?? 0;
  if (failures !== BINANCE_DEPTH_RESYNC_TRY_LIMIT) fail(`failed resync attempts=${failures}`);
  log(`[7 resync-limit] failed resync attempts=${failures} state=${runner.getBook('FAILUSDT')?.quality} manager=${manager.getStatus().connections[0].health}`);

  const after = await readMexcHealth(pool, 'after');
  if (!/^10 rows: 10 HEALTHY$/.test(before) || before !== after) fail(`MEXC health expected 10/10 HEALTHY; before=${before}; after=${after}`);
  log(`[MEXC health] ${after}`);
  await cleanupResources();
  log(`[mock totals] ws=${mockStats.connections} subscribes=${mockStats.subscribes} frames=${mockStats.frames} malformed=${mockStats.malformed} REST=${JSON.stringify(Object.fromEntries(restCalls))}`);
  log('=== 5.9W.2d simulated test PASS (mock WS + mock REST only; live replace semantics UNVERIFIED) ===');
  logActiveHandles();
  process.exitCode = 0;
}

void main().catch(async (error) => {
  console.error(`${stamp()} [FAIL] ${error instanceof Error ? (error.stack ?? error.message) : String(error)}`);
  try {
    await cleanupResources();
  } catch (cleanupError) {
    console.error(`${stamp()} [cleanup FAIL] ${cleanupError instanceof Error ? cleanupError.message : String(cleanupError)}`);
  }
  logActiveHandles();
  process.exitCode = 1;
});
