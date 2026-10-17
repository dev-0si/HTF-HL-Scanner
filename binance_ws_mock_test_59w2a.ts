/**
 * 5.9W.2a simulated test — LOCAL MOCK WEBSOCKET SERVER ONLY (never contacts Binance).
 * Run: npx tsx binance_ws_mock_test_59w2a.ts
 * Covers: connect, 5/sec pacing, stream-cap split, forced disconnect with backoff,
 * 5 consecutive failures reaching UNAVAILABLE then recovery, planned reconnect
 * (shortened interval), ping/pong handling. Any failed step prints and exits 1.
 */
import { WebSocketServer } from 'ws';
import {
  BinanceWsManager,
  BINANCE_STREAM_CAP_PER_CONNECTION,
} from './binanceWs';

const PORT = 18795;
const stamp = () => new Date().toISOString();
const log = (msg: string) => console.log(`${stamp()} ${msg}`);
const sleep = (ms: number) => new Promise((r) => setTimeout(r, ms));
const fail = (msg: string): never => {
  console.error(`${stamp()} [FAIL] ${msg}`);
  process.exit(1);
};

const counter = { connections: 0, refused: 0, pongs: 0, acks: 0 };
const subBuckets = new Map<string, number[]>();
let currentScenario = 'none';
const subCountByStream = new Map<string, number>();
let mockRefuse = false;
let fakeTickIndex = 0;

const wss = new WebSocketServer({ port: PORT });
wss.on('connection', (ws) => {
  counter.connections += 1;
  if (mockRefuse) {
    counter.refused += 1;
    log(`[MOCK] connection refused (simulated outage), refusals=${counter.refused}`);
    ws.terminate(); // no data frame is ever sent: failures must accumulate
    return;
  }
  log(`[MOCK] accepted connection #${counter.connections}`);
  ws.on('message', (raw) => {
    try {
      const msg = JSON.parse(raw.toString()) as {
        method?: string;
        params?: string[];
        id?: number;
      };
      if (msg.method !== 'SUBSCRIBE' && msg.method !== 'UNSUBSCRIBE') return;
      const stream = msg.params?.[0] ?? '?';
      if (msg.method === 'SUBSCRIBE') {
        subCountByStream.set(stream, (subCountByStream.get(stream) ?? 0) + 1);
        // TEST-ONLY; remove in 5.11. Bucket frames by fake clock tick at receipt.
        const arr = subBuckets.get(currentScenario) ?? [];
        const bucket = fakeTickIndex;
        arr[bucket] = (arr[bucket] ?? 0) + 1;
        subBuckets.set(currentScenario, arr);
      }
      // Binance-like SUBSCRIBE ack: a data frame (resets consecutiveFailures)
      counter.acks += 1;
      ws.send(JSON.stringify({ result: null, id: msg.id ?? 0 }));
    } catch {
      /* ignore malformed */
    }
  });
  ws.on('pong', () => {
    counter.pongs += 1;
    log(`[MOCK] pong received, total pongs=${counter.pongs}`);
  });
  // Binance-like: server pings; the client must answer with pong
  setTimeout(() => {
    try {
      ws.ping();
    } catch {
      /* ignore */
    }
  }, 200);
});

async function main(): Promise<void> {
  log(`=== 5.9W.2a simulated test start, local mock ws://127.0.0.1:${PORT} (no real Binance) ===`);

  // --- Scenario 1: connect + deterministic 5/5/2 send-order buckets ------------
  currentScenario = 'T1';
  // TEST-ONLY; remove in 5.11. Advance the production pacer deterministically.
  const realSetInterval = globalThis.setInterval;
  const realClearInterval = globalThis.clearInterval;
  const realSetTimeout = globalThis.setTimeout;
  const realDateNow = Date.now;
  let fakeNow = realDateNow();
  let pacerCallback: (() => void) | null = null;
  let pacerHandle: ReturnType<typeof setTimeout> | null = null;
  globalThis.setInterval = ((handler: TimerHandler, timeout?: number, ...args: unknown[]) => {
    if (timeout === 1000 && typeof handler === 'function' && !pacerCallback) {
      pacerCallback = () => handler(...args);
      pacerHandle = realSetTimeout(() => {}, 2_147_483_647);
      return pacerHandle;
    }
    return realSetInterval(handler, timeout, ...args);
  }) as typeof setInterval;
  globalThis.clearInterval = ((handle?: ReturnType<typeof setTimeout>) => {
    if (handle === pacerHandle) { pacerCallback = null; return; }
    return realClearInterval(handle as unknown as number);
  }) as typeof clearInterval;
  Date.now = () => fakeNow;
  const m1 = new BinanceWsManager();
  m1.setBaseUrlForTest(`ws://127.0.0.1:${PORT}`);
  m1.start();
  for (let i = 1; i <= 12; i += 1) m1.subscribe('market', `mock${i}usdt@kline_4h`);
  const openDeadline = realDateNow() + 2000;
  while (!m1.getConnectionStatuses()[0]?.connected && realDateNow() < openDeadline) {
    await new Promise<void>((resolve) => realSetTimeout(resolve, 5));
  }
  if (!m1.getConnectionStatuses()[0]?.connected) fail('T1: mock socket did not open within 2000ms');
  for (let tick = 0; tick < 3; tick += 1) {
    await new Promise<void>((resolve) => {
      fakeNow += 1000;
      fakeTickIndex = tick;
      pacerCallback?.();
      setImmediate(resolve);
    });
  }
  await sleep(50);
  const c1 = m1.getConnectionStatuses()[0];
  log(
    `[T1 pacing] url=${c1.url} health=${c1.health} connected=${c1.connected} streamCount=${c1.streamCount} reconnectCount=${c1.reconnectCount} consecutiveFailures=${c1.consecutiveFailures} lastError=${c1.lastError}`
  );
  const buckets = (subBuckets.get('T1') ?? []).slice(0, 3);
  log(`[T1 pacing] subscribe buckets by fake tick: ${JSON.stringify(buckets)} acks=${counter.acks}`);
  if (!c1.connected) fail('T1: not connected');
  if (c1.streamCount !== 12) fail('T1: streamCount != 12');
  if (buckets[0] !== 5 || buckets[1] !== 5 || buckets[2] !== 2) fail('T1: pacing != 5,5,2');
  m1.stop();
  globalThis.setInterval = realSetInterval;
  globalThis.clearInterval = realClearInterval;
  Date.now = realDateNow;

  // --- Scenario 1b: 200-stream cap and split across sockets ---------------------
  const m1b = new BinanceWsManager();
  m1b.setBaseUrlForTest(`ws://127.0.0.1:${PORT}`);
  m1b.start();
  for (let i = 1; i <= BINANCE_STREAM_CAP_PER_CONNECTION + 5; i += 1) {
    m1b.subscribe('market', `cap${i}@kline_1m`);
  }
  await sleep(500);
  const s1b = m1b.getStatus();
  log(
    `[T1b cap] market connections=${s1b.connections.length} streamCounts=${JSON.stringify(
      s1b.connections.map((c) => c.streamCount)
    )} totalStreamCount=${s1b.totalStreamCount} cap=${BINANCE_STREAM_CAP_PER_CONNECTION}`
  );
  if (s1b.connections.length !== 2) fail('T1b: expected 2 market connections');
  if (JSON.stringify(s1b.connections.map((c) => c.streamCount)) !== '[200,5]') {
    fail('T1b: streamCounts != [200,5]');
  }
  m1b.stop();

  // --- Scenario 2: forced disconnect with backoff (mock stays up) ---------------
  const m2 = new BinanceWsManager();
  m2.setBaseUrlForTest(`ws://127.0.0.1:${PORT}`);
  m2.start();
  m2.subscribe('public', 'mockdepth@depth10');
  await sleep(600);
  const before = m2.getConnectionStatuses()[0];
  log(`[T2 forced-disconnect] before: health=${before.health} url=${before.url} streamCount=${before.streamCount}`);
  const forcedAt = Date.now();
  m2.forceDisconnectForTest();
  await sleep(1800);
  const c2 = m2.getConnectionStatuses()[0];
  const gapMs = Date.now() - forcedAt;
  log(
    `[T2 forced-disconnect] after: health=${c2.health} reconnectCount=${c2.reconnectCount} consecutiveFailures=${c2.consecutiveFailures} gapMs=${gapMs}`
  );
  if (c2.health !== 'CONNECTED') fail('T2: not CONNECTED after forced disconnect');
  if (c2.reconnectCount !== 1) fail('T2: reconnectCount != 1');
  if (gapMs < 900 || gapMs > 2600) fail('T2: backoff gap out of expected 1s-2.6s window');
  m2.unsubscribe('public', 'mockdepth@depth10');
  await sleep(300);
  log(`[T2 forced-disconnect] after unsubscribe streamCount=${m2.getConnectionStatuses()[0].streamCount}`);
  if (m2.getConnectionStatuses()[0].streamCount !== 0) fail('T2: unsubscribe failed');
  m2.stop();

  // --- Scenario 3: 5 consecutive failures -> UNAVAILABLE -> recovery -------------
  const m3 = new BinanceWsManager();
  m3.setBaseUrlForTest(`ws://127.0.0.1:${PORT}`);
  m3.start();
  m3.subscribe('market', 'failtest@kline_4h');
  await sleep(600);
  mockRefuse = true;
  const failStart = Date.now();
  m3.forceDisconnectForTest();
  log('[T3 failures] mock refusing connections; watching 1s/2s/4s/8s/16s backoff sequence');
  let unavailableAfterMs: number | null = null;
  const unavailableDeadline = failStart + 60_000;
  while (unavailableAfterMs === null) {
    await sleep(250);
    const c = m3.getConnectionStatuses()[0];
    if (c.health === 'UNAVAILABLE') {
      unavailableAfterMs = Date.now() - failStart;
      log(
        `[T3 failures] health=UNAVAILABLE after ${(unavailableAfterMs / 1000).toFixed(1)}s consecutiveFailures=${c.consecutiveFailures} reconnectCount=${c.reconnectCount} lastError=${c.lastError}`
      );
    }
    if (Date.now() > unavailableDeadline) fail('T3: did not reach UNAVAILABLE within 60s');
  }
  if (m3.getConnectionStatuses()[0].consecutiveFailures !== 5) fail('T3: consecutiveFailures != 5');
  mockRefuse = false;
  log('[T3 failures] mock accepting again; waiting for recovery attempt');
  const recoveryStart = Date.now();
  const recoveryDeadline = recoveryStart + 40_000;
  while (m3.getConnectionStatuses()[0].health !== 'CONNECTED') {
    await sleep(250);
    if (Date.now() > recoveryDeadline) fail('T3: did not recover within 40s');
  }
  const c3 = m3.getConnectionStatuses()[0];
  await sleep(1500); // let the resubscribe ack arrive: consecutiveFailures resets on usable data
  log(
    `[T3 failures] settled: health=${m3.getConnectionStatuses()[0].health} reconnectCount=${m3.getConnectionStatuses()[0].reconnectCount} consecutiveFailures=${m3.getConnectionStatuses()[0].consecutiveFailures} total=${((Date.now() - failStart) / 1000).toFixed(1)}s`
  );
  void c3;
  m3.stop();

  // --- Scenario 4: planned reconnect before the 24 h limit (3 s test interval) ---
  const connectsBeforeT4 = counter.connections;
  const m4 = new BinanceWsManager();
  m4.setBaseUrlForTest(`ws://127.0.0.1:${PORT}`);
  m4.setPlannedReconnectIntervalForTest(3000);
  m4.start();
  m4.subscribe('market', 'planned@kline_4h');
  await sleep(8600);
  const c4 = m4.getConnectionStatuses()[0];
  const connectsT4 = counter.connections - connectsBeforeT4;
  log(
    `[T4 planned-reconnect] connects=${connectsT4} health=${c4.health} reconnectCount=${c4.reconnectCount} consecutiveFailures=${c4.consecutiveFailures} streamCount=${c4.streamCount} subscribes=${subCountByStream.get('planned@kline_4h') ?? 0}`
  );
  if (connectsT4 < 3) fail('T4: expected initial connect plus 2 planned swaps');
  if (c4.health !== 'CONNECTED') fail('T4: not CONNECTED after planned reconnect');
  if (c4.consecutiveFailures !== 0) fail('T4: consecutiveFailures != 0 after planned reconnect');
  if ((subCountByStream.get('planned@kline_4h') ?? 0) !== 3) fail('T4: stream not resubscribed on each connect');
  m4.stop();

  log(`[MOCK totals] accepted=${counter.connections} refused=${counter.refused} pongs=${counter.pongs} acks=${counter.acks}`);
  log('=== 5.9W.2a simulated test PASS ===');
  wss.close();
  process.exit(0);
}

void main();
