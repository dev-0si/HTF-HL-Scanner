import assert from 'node:assert/strict';
import {
  BinanceHealthComponent,
  BinanceHealthPersistence,
  BinanceHealthRow,
  BinanceHealthRowSeed,
  BinanceHealthRowUpdate,
  BinanceProviderHealthWriter,
} from './binanceHealth';

class MockHealthPersistence implements BinanceHealthPersistence {
  readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
  insertCount = 0;
  updateCount = 0;
  private nextId = 1;

  async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
    return this.rows.get(component) ?? null;
  }

  async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
    this.insertCount += 1;
    const row: BinanceHealthRow = {
      health_id: String(this.nextId++),
      ...seed,
      is_primary_active: true,
      is_fallback_active: false,
      provider_session_id: null,
      recorded_at: new Date().toISOString(),
    };
    this.rows.set(seed.component, row);
    return row;
  }

  async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
    this.updateCount += 1;
    const row = [...this.rows.values()].find((candidate) => candidate.health_id === healthId);
    if (!row) throw new Error(`mock row ${healthId} missing`);
    Object.assign(row, update, { recorded_at: new Date().toISOString() });
    return row;
  }

  async updateActivationFlags(
    healthId: string,
    isPrimaryActive: boolean,
    isFallbackActive: boolean,
  ): Promise<BinanceHealthRow> {
    this.updateCount += 1;
    const row = [...this.rows.values()].find((candidate) => candidate.health_id === healthId);
    if (!row) throw new Error(`mock row ${healthId} missing`);
    Object.assign(row, { is_primary_active: isPrimaryActive, is_fallback_active: isFallbackActive });
    return row;
  }
}

async function main(): Promise<void> {
  const persistence = new MockHealthPersistence();
  const writer = new BinanceProviderHealthWriter(persistence);

  await writer.reportComponent('PRICE_WS', 'HEALTHY');
  assert.equal(persistence.insertCount, 0, 'default OFF must not create rows');
  assert.equal(persistence.updateCount, 0, 'default OFF must not write updates');
  console.log('[1 default-off] writes=0 rows=0');

  await writer.activate();
  assert.equal(persistence.insertCount, 10);
  assert.equal(persistence.rows.size, 10);
  assert.equal(persistence.rows.get('REST')?.timeframe, null);
  assert.equal(persistence.rows.get('KLINE_4H')?.timeframe, '4H');
  assert.equal(persistence.rows.get('KLINE_1Y')?.timeframe, '1Y');
  assert([...persistence.rows.values()].every((row) => row.is_primary_active && !row.is_fallback_active));
  console.log('[2 activation] rows=10 keys=REST,PRICE_WS,DEPTH_WS,KLINE_4H,KLINE_D,KLINE_W,KLINE_M,KLINE_3M,KLINE_6M,KLINE_1Y flags=defaults');

  await writer.observeKlineState({ timeframe: 'M', quality: 'HEALTHY', updatedAtIso: '2026-10-15T00:00:00.000Z' });
  await writer.observeManagerState('KLINE_M', {
    health: 'CONNECTED', consecutiveFailures: 0, reconnectCount: 2, lastError: null,
  });
  for (const component of ['KLINE_M', 'KLINE_3M', 'KLINE_6M', 'KLINE_1Y'] as const) {
    assert.equal(persistence.rows.get(component)?.health_state, 'HEALTHY');
    assert.equal(persistence.rows.get(component)?.reconnect_count, 2);
  }
  console.log('[3 derived] KLINE_3M/KLINE_6M/KLINE_1Y follow KLINE_M=HEALTHY reconnect_count=2');

  const beforeNoop = persistence.updateCount;
  await writer.reportComponent('KLINE_M', 'HEALTHY', { reconnectCount: 2, errorReason: 'changed metadata only' });
  assert.equal(persistence.updateCount, beforeNoop, 'unchanged state and counter must not write');
  console.log(`[4 unchanged] update writes=${persistence.updateCount - beforeNoop}`);

  await writer.observeManagerState('PRICE_WS', {
    health: 'UNAVAILABLE', consecutiveFailures: 5, reconnectCount: 5, lastError: 'mock socket failure',
  });
  assert.equal(persistence.rows.get('PRICE_WS')?.health_state, 'UNAVAILABLE');
  await writer.observePriceState({ quality: 'HEALTHY', updatedAtIso: new Date().toISOString() });
  assert.equal(persistence.rows.get('PRICE_WS')?.health_state, 'HEALTHY');
  console.log('[5 socket recovery] 5 failures=UNAVAILABLE; connected=HEALTHY');

  await writer.observeDepthState({ quality: 'DEGRADED', updatedAtMs: Date.now() });
  assert.equal(persistence.rows.get('DEPTH_WS')?.health_state, 'DEGRADED');
  // The 2d runner supplies UNAVAILABLE after its third failed resync.
  await writer.observeDepthState({ quality: 'UNAVAILABLE', updatedAtMs: Date.now() });
  assert.equal(persistence.rows.get('DEPTH_WS')?.health_state, 'UNAVAILABLE');
  await writer.observeDepthState({ quality: 'HEALTHY', updatedAtMs: Date.now() });
  assert.equal(persistence.rows.get('DEPTH_WS')?.health_state, 'HEALTHY');
  console.log('[6 depth] stale=DEGRADED; 3 failed resyncs=UNAVAILABLE; recovery=HEALTHY');

  await writer.observeRestState('HEALTHY', { lastUsableEventAt: new Date() });
  assert.equal(persistence.rows.get('REST')?.health_state, 'HEALTHY');
  const beforeCounter = persistence.updateCount;
  await writer.reportComponent('PRICE_WS', 'HEALTHY', { reconnectCount: 6 });
  assert.equal(persistence.updateCount, beforeCounter + 1, 'counter change must write');
  assert.equal(persistence.rows.get('PRICE_WS')?.reconnect_count, 6);
  console.log('[7 REST/counter] REST=HEALTHY; counter change writes=1');
  console.log('=== 5.9W.2e simulated health test PASS (mock persistence only; no DB connection) ===');
}

void main().catch((error) => {
  console.error(error instanceof Error ? (error.stack ?? error.message) : String(error));
  process.exitCode = 1;
});
