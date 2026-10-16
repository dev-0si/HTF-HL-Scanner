import assert from 'node:assert/strict';
import { resolveDerivedFormingCandleSource } from './gapRepairPolicy';

const cases = [
  {
    name: 'all BINANCE bases retain BINANCE label',
    actual: resolveDerivedFormingCandleSource(['BINANCE', 'BINANCE']),
    expected: 'BINANCE',
  },
  {
    name: 'all MEXC bases retain MEXC label',
    actual: resolveDerivedFormingCandleSource(['MEXC', 'MEXC']),
    expected: 'MEXC',
  },
  {
    name: 'any BINANCE_FALLBACK base retains fallback label',
    actual: resolveDerivedFormingCandleSource(['MEXC', 'BINANCE_FALLBACK']),
    expected: 'BINANCE_FALLBACK',
  },
  {
    name: 'MEXC and BINANCE bases produce MIXED display label',
    actual: resolveDerivedFormingCandleSource(['MEXC', 'BINANCE']),
    expected: 'MIXED',
  },
] as const;

for (const testCase of cases) {
  assert.equal(testCase.actual, testCase.expected, testCase.name);
  console.log(`[PASS] ${testCase.name} source=${testCase.actual}`);
}
