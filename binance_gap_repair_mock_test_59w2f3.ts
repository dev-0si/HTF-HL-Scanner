import assert from 'node:assert/strict';
import { isGapRepairCandidateEligible, selectGapRepairSource } from './gapRepairPolicy';

const cases = [
  {
    name: 'fallback active = no-op',
    eligible: isGapRepairCandidateEligible('MEXC', 'BINANCE_FALLBACK', 'BTCUSDT', 'BINANCE', 'BINANCE'),
    expected: false,
    source: null,
  },
  {
    name: 'both borders BINANCE = repair source BINANCE',
    eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', 'BINANCE', 'BINANCE'),
    expected: true,
    source: selectGapRepairSource('BINANCE', 'BINANCE'),
  },
  {
    name: 'one border MEXC = skipped',
    eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', 'MEXC', 'BINANCE'),
    expected: false,
    source: null,
  },
  {
    name: 'missing border = skipped',
    eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', 'BTCUSDT', null, 'BINANCE'),
    expected: false,
    source: null,
  },
  {
    name: 'null binance_symbol = skipped',
    eligible: isGapRepairCandidateEligible('BINANCE', 'BINANCE', null, 'BINANCE', 'BINANCE'),
    expected: false,
    source: null,
  },
  {
    name: 'MEXC primary = unchanged source path without border rule',
    eligible: isGapRepairCandidateEligible('MEXC', null, 'BTC_USDT', 'BINANCE', null),
    expected: true,
    source: selectGapRepairSource('MEXC', null),
  },
] as const;

for (const testCase of cases) {
  assert.equal(testCase.eligible, testCase.expected, testCase.name);
  if (testCase.name.startsWith('both borders')) assert.equal(testCase.source, 'BINANCE');
  if (testCase.name.startsWith('MEXC primary')) assert.equal(testCase.source, 'MEXC');
  console.log(`[PASS] ${testCase.name}${testCase.source ? ` source=${testCase.source}` : ''}`);
}

console.log('[UNVERIFIED] database candle insert and candle_gaps SQL effects require DB-backed check');
