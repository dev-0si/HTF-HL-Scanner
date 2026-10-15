import assert from 'node:assert/strict';
import { BinanceActivationController, BinanceActiveSource, isBinanceActivationEnabled } from './binanceActivation';
import {
  BinanceHealthComponent,
  BinanceHealthPersistence,
  BinanceHealthRow,
  BinanceHealthRowSeed,
  BinanceHealthRowUpdate,
  BinanceProviderHealthWriter,
} from './binanceHealth';
import { dispatchBinanceStreamFrame, BinanceStreamFrameHandler } from './binanceWs';

class MockHealthPersistence implements BinanceHealthPersistence {
  readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
  writes = 0;

  async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
    return this.rows.get(component) ?? null;
  }

  async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
    this.writes += 1;
    const row: BinanceHealthRow = {
      health_id: String(this.rows.size + 1), ...seed,
      is_primary_active: true, is_fallback_active: false,
      provider_session_id: null, recorded_at: new Date().toISOString(),
    };
    this.rows.set(seed.component, row);
    return row;
  }

  async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
    const row = [...this.rows.values()].find((candidate) => candidate.health_id === healthId);
    if (!row) throw new Error(`missing mock health row ${healthId}`);
    this.writes += 1;
    Object.assign(row, update);
    return row;
  }

  async updateActivationFlags(
    healthId: string,
    isPrimaryActive: boolean,
    isFallbackActive: boolean,
  ): Promise<BinanceHealthRow> {
    const row = [...this.rows.values()].find((candidate) => candidate.health_id === healthId);
    if (!row) throw new Error(`missing mock health row ${healthId}`);
    this.writes += 1;
    Object.assign(row, { is_primary_active: isPrimaryActive, is_fallback_active: isFallbackActive });
    return row;
  }
}

class MockRunner {
  starts = 0;
  stops = 0;
  resolveSource: () => BinanceActiveSource = () => 'BINANCE';
  setSourceLabelResolver(resolver: () => BinanceActiveSource): void { this.resolveSource = resolver; }
  start(): void { this.starts += 1; }
  stop(): void { this.stops += 1; }
}

async function main(): Promise<void> {
  const offPersistence = new MockHealthPersistence();
  const offWriter = new BinanceProviderHealthWriter(offPersistence);
  const offRunner = new MockRunner();
  const offController = new BinanceActivationController(
    isBinanceActivationEnabled(undefined), [offRunner], offWriter,
  );
  await offController.transition('BINANCE');
  assert.equal(offRunner.starts, 0);
  assert.equal(offPersistence.rows.size, 0);
  assert.equal(offPersistence.writes, 0);
  console.log('[1 switch-off] starts=0 rows=0 writes=0');

  const persistence = new MockHealthPersistence();
  const writer = new BinanceProviderHealthWriter(persistence);
  const runners = [new MockRunner(), new MockRunner(), new MockRunner()];
  const controller = new BinanceActivationController(true, runners, writer);
  await controller.transition('BINANCE');
  assert.equal(persistence.rows.size, 10);
  assert(runners.every((runner) => runner.starts === 1));
  assert(runners.every((runner) => runner.resolveSource() === 'BINANCE'));
  assert([...persistence.rows.values()].every((row) => row.is_primary_active && !row.is_fallback_active));
  console.log('[2 manual-primary] starts=3 label=BINANCE flags=true,false rows=10');

  const afterStartWrites = persistence.writes;
  await controller.transition('BINANCE');
  assert.equal(persistence.writes, afterStartWrites, 'same source must not write again');
  await controller.transition('BINANCE_FALLBACK');
  assert(runners.every((runner) => runner.resolveSource() === 'BINANCE_FALLBACK'));
  assert([...persistence.rows.values()].every((row) => !row.is_primary_active && row.is_fallback_active));
  console.log('[3 automatic-fallback] starts=3 label=BINANCE_FALLBACK flags=false,true');

  const afterFallbackWrites = persistence.writes;
  await controller.transition('BINANCE_FALLBACK');
  assert.equal(persistence.writes, afterFallbackWrites, 'unchanged transition must not write');
  await controller.transition(null);
  assert(runners.every((runner) => runner.stops === 1));
  assert([...persistence.rows.values()].every((row) => !row.is_primary_active && !row.is_fallback_active));
  console.log('[4 inactive] stops=3 flags=false,false; duplicate transitions add no writes');

  let firstCalls = 0;
  let secondCalls = 0;
  const errors: unknown[] = [];
  const handlers: BinanceStreamFrameHandler[] = [
    { streams: new Set(['btcusdt@ticker']), handler: () => { firstCalls += 1; throw new Error('mock handler failure'); } },
    { streams: new Set(['btcusdt@ticker']), handler: () => { secondCalls += 1; } },
  ];
  dispatchBinanceStreamFrame({ stream: 'btcusdt@ticker', data: {} }, handlers, (error) => errors.push(error));
  dispatchBinanceStreamFrame({ stream: 'ethusdt@ticker', data: {} }, handlers, (error) => errors.push(error));
  assert.equal(firstCalls, 1);
  assert.equal(secondCalls, 1, 'handler failure must not block the next handler');
  assert.equal(errors.length, 1);
  console.log('[5 dispatcher] stream routing=exact; failed handler isolated; errors=1');

  console.log('=== 5.9W.2f.1 simulated activation test PASS (mock runners + mock persistence only) ===');
}

void main().catch((error) => {
  console.error(error instanceof Error ? (error.stack ?? error.message) : String(error));
  process.exitCode = 1;
});
