import WebSocket from 'ws';

const url = 'ws://localhost:3000/api/v1/ws';
const durationMs = 60_000;
const intervalMs = 5_000;
const symbols = ['BTC_USDT', 'ETH_USDT', 'SOL_USDT'];
const startedAt = Date.now();
const endsAt = startedAt + durationMs;

let connectionAttempts = 0;
let successfulOpens = 0;
let reconnects = 0;
let lastClose = null;
let socket = null;
let finished = false;
let windowStartedAt = startedAt;
let windowMessageCount = 0;
let windowEventUpdatedCount = 0;
let windowCountsByType = {};
const lastPrices = new Map(symbols.map((symbol) => [symbol, null]));

function openSocket() {
  if (finished || Date.now() >= endsAt) return;
  connectionAttempts += 1;
  const currentSocket = new WebSocket(url);
  socket = currentSocket;

  currentSocket.on('open', () => {
    successfulOpens += 1;
    console.log(`[ws-probe] open at=${new Date().toISOString()} attempt=${connectionAttempts} open_count=${successfulOpens} reconnect_count=${reconnects}`);
  });

  currentSocket.on('message', (raw) => {
    windowMessageCount += 1;
    try {
      const message = JSON.parse(raw.toString());
      const type = typeof message?.type === 'string' ? message.type : 'unknown';
      windowCountsByType[type] = (windowCountsByType[type] ?? 0) + 1;
      if (type !== 'EVENT_UPDATED') return;

      windowEventUpdatedCount += 1;
      const payload = message.payload;
      if (!payload || typeof payload !== 'object') return;
      const symbol = payload.symbol;
      const price = payload.current_price ?? payload.lastPrice ?? payload.price;
      if (lastPrices.has(symbol) && price !== null && price !== undefined) {
        lastPrices.set(symbol, price);
      }
    } catch {
      windowCountsByType.invalid_json = (windowCountsByType.invalid_json ?? 0) + 1;
    }
  });

  currentSocket.on('close', (code, reason) => {
    lastClose = { code, reason: reason.toString(), at: new Date().toISOString() };
    console.log(`[ws-probe] close at=${lastClose.at} code=${code} reason=${JSON.stringify(lastClose.reason)}`);
    if (!finished && Date.now() < endsAt && reconnects < 1) {
      reconnects += 1;
      console.log(`[ws-probe] reconnect_scheduled reconnect_count=${reconnects}`);
      setTimeout(openSocket, 0);
    }
  });

  currentSocket.on('error', (error) => {
    console.warn(`[ws-probe] error at=${new Date().toISOString()} message=${JSON.stringify(error.message)}`);
  });
}

function flushWindow() {
  const now = Date.now();
  const prices = Object.fromEntries(symbols.map((symbol) => [symbol, lastPrices.get(symbol) ?? 'none']));
  const close = lastClose
    ? `code=${lastClose.code} reason=${JSON.stringify(lastClose.reason)} at=${lastClose.at}`
    : 'code=none reason=none';
  console.log(
    `[ws-probe] window_start=${new Date(windowStartedAt).toISOString()} window_end=${new Date(now).toISOString()} messages=${windowMessageCount} by_type=${JSON.stringify(windowCountsByType)} EVENT_UPDATED=${windowEventUpdatedCount} last_prices=${JSON.stringify(prices)} close_${close}`
  );
  windowStartedAt = now;
  windowMessageCount = 0;
  windowEventUpdatedCount = 0;
  windowCountsByType = {};
}

openSocket();
const interval = setInterval(() => {
  flushWindow();
  if (Date.now() < endsAt) return;

  finished = true;
  clearInterval(interval);
  if (socket && socket.readyState === WebSocket.OPEN) socket.close(1000, 'probe_complete');
  else process.exit(0);
}, intervalMs);

