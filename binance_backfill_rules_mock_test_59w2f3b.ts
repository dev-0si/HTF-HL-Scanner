import assert from 'node:assert/strict';
import { resolveDerivedCandleSource, selectBackfillSource } from './gapRepairPolicy';

const cases = [
  {
    name: 'worker skipped under BINANCE primary',
    actual: selectBackfillSource('BINANCE', 'BINANCE'),
    expected: null,
  },
  {
    name: 'worker skipped under BINANCE_FALLBACK',
    actual: selectBackfillSource('MEXC', 'BINANCE_FALLBACK'),
    expected: null,
  },
  {
    name: 'MEXC primary backfill source is MEXC',
    actual: selectBackfillSource('MEXC', null),
    expected: 'MEXC',
  },
  {
    name: 'catch-up skipped under BINANCE primary',
    actual: selectBackfillSource('BINANCE', 'BINANCE'),
    expected: null,
  },
  {
    name: 'catch-up skipped under BINANCE_FALLBACK',
    actual: selectBackfillSource('MEXC', 'BINANCE_FALLBACK'),
    expected: null,
  },
  {
    name: 'backfill source never emits BINANCE_FALLBACK',
    actual: selectBackfillSource('MEXC', null),
    expected: 'MEXC',
  },
  {
    name: 'all BINANCE bases produce BINANCE',
    actual: resolveDerivedCandleSource(['BINANCE', 'BINANCE']),
    expected: 'BINANCE',
  },
  {
    name: 'all MEXC bases produce MEXC',
    actual: resolveDerivedCandleSource(['MEXC', 'MEXC']),
    expected: 'MEXC',
  },
  {
    name: 'mixed MEXC and BINANCE bases produce no row',
    actual: resolveDerivedCandleSource(['MEXC', 'BINANCE']),
    expected: null,
  },
  {
    name: 'BINANCE_FALLBACK base keeps fallback label',
    actual: resolveDerivedCandleSource(['MEXC', 'BINANCE_FALLBACK']),
    expected: 'BINANCE_FALLBACK',
  },
] as const;

for (const testCase of cases) {
  assert.equal(testCase.actual, testCase.expected, testCase.name);
  console.log(`[PASS] ${testCase.name} source=${testCase.actual ?? 'NONE'}`);
}

console.log('[UNVERIFIED] SQL conflict and reference-update effects require DB-backed check');
