import assert from 'node:assert/strict';
import { clearInactiveBinanceTickers, shouldWriteBinanceLiveData } from './binanceActivation';
import { BinanceKlineStreamRunner } from './binanceKlines';
import { BinancePriceStreamRunner } from './binanceWs';
import type { BinancePriceTicker } from './binanceWs';

async function main(): Promise<void> {
  const writes: BinancePriceTicker[] = [];
  const memory = new Map<string, BinancePriceTicker>();
  let enabled = false;
  let active: 'BINANCE' | 'BINANCE_FALLBACK' | null = null;
  const priceRunner = new BinancePriceStreamRunner({
    onTicker: (ticker) => {
      if (shouldWriteBinanceLiveData(enabled, active, ticker.source)) {
        writes.push(ticker);
        memory.set(ticker.instrumentId, ticker);
      }
    },
  });
  const frame = (symbol: string) => ({
    stream: `${symbol.toLowerCase()}@ticker`,
    data: { e: '24hrTicker', E: Date.now(), s: symbol, c: '10', v: '20', q: '200' },
  });
  priceRunner.ingestFrame(frame('BTCUSDT'));
  assert.equal(writes.length, 0, 'switch OFF writes nothing');
  enabled = true;
  priceRunner.ingestFrame(frame('BTCUSDT'));
  assert.equal(writes.length, 0, 'MEXC active writes nothing from Binance');
  active = 'BINANCE';
  priceRunner.ingestFrame(frame('BTCUSDT'));
  assert.equal(writes[0]?.holdVol, null);
  assert.equal(writes[0]?.source, 'BINANCE');
  active = 'BINANCE_FALLBACK';
  priceRunner.setSourceLabelResolver(() => 'BINANCE_FALLBACK');
  priceRunner.ingestFrame(frame('BTCUSDT'));
  assert.equal(writes[1]?.source, 'BINANCE_FALLBACK');
  active = null;
  clearInactiveBinanceTickers(memory, active);
  priceRunner.ingestFrame(frame('BTCUSDT'));
  assert.equal(writes.length, 2, 'leaving Binance stops writes');
  assert.equal(memory.size, 0, 'leaving Binance clears its stale ticker');

  const logs: string[] = [];
  const stored: Array<{ close: number; source: string; openTimeMs: number }> = [];
  const runner = new BinanceKlineStreamRunner({
    logger: (message) => logs.push(message),
    restConfirmMinDelayMs: 0,
    onCloseConfirmed: async (close) => {
      if (shouldWriteBinanceLiveData(enabled, active, close.source)) {
        stored.push({ close: close.restBar.c, source: close.source, openTimeMs: close.openTimeMs });
      }
    },
  });
  active = 'BINANCE';
  runner.setActivePredicate(() => true);
  runner.setSourceLabelResolver(() => 'BINANCE');
  const oldT = Math.floor((Date.now() - 8 * 60 * 60 * 1000) / 1000 / 14400) * 14400;
  const kline = (t: number, close: number, x: boolean) => ({
    stream: 'btcusdt@kline_4h',
    data: { e: 'kline', E: Date.now(), s: 'BTCUSDT', k: { t: t * 1000, T: (t + 14399) * 1000, s: 'BTCUSDT', i: '4h', o: '9', h: '11', l: '8', c: String(close), v: '3', q: '27', x } },
  });
  runner.ingestFrame(kline(oldT, 10, false));
  assert.equal(stored.length, 0, 'forming candle never upserted');
  const originalFetch = globalThis.fetch;
  globalThis.fetch = (async () => ({
    ok: true,
    json: async () => [[oldT * 1000, '9', '12', '8', '10.5', '4', 0, '42']],
  })) as unknown as typeof fetch;
  try {
    runner.ingestFrame(kline(oldT + 14400, 10.6, true));
    for (let i = 0; i < 50 && stored.length === 0; i += 1) await new Promise((resolve) => setTimeout(resolve, 10));
  } finally {
    globalThis.fetch = originalFetch;
  }
  assert.equal(stored.length, 1, 'confirmed close is persisted once');
  assert.equal(stored[0].close, 10.5, 'REST kline wins over WS mismatch');
  assert.equal(stored[0].source, 'BINANCE');
  assert.ok(logs.some((line) => line.includes('KLINE_CLOSE_REST_MISMATCH BTCUSDT timeframe=4H')));
  assert.ok(logs.some((line) => line.includes('KLINE_CLOSE_DETECTED BTCUSDT 4h') && line.includes('x=true')));
  console.log('[PASS] Binance ticker gating and REST-confirmed candle upsert');
}

main().catch((error) => {
  console.error('[FAIL]', error instanceof Error ? error.stack : error);
  process.exitCode = 1;
});
