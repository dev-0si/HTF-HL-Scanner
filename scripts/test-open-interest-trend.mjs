import assert from 'node:assert/strict';
import { calculateMetricTrend, calculateOpenInterestTrend } from '../src/services/openInterestTrend.ts';
import { mergeBulkTickerMetrics } from '../src/services/mexcTickerMetrics.ts';
import { reduceLiveEvents } from '../src/store/liveEventState.ts';

assert.deepEqual(calculateOpenInterestTrend(100, 105), { direction: 'up', deltaPct: 5 });
assert.deepEqual(calculateOpenInterestTrend(100, 95), { direction: 'down', deltaPct: -5 });
assert.deepEqual(calculateOpenInterestTrend(100, 100), { direction: 'flat', deltaPct: 0 });
assert.deepEqual(calculateOpenInterestTrend(null, 105), { direction: null, deltaPct: null });
assert.deepEqual(calculateOpenInterestTrend(0, 5), { direction: 'up', deltaPct: null });
assert.deepEqual(calculateMetricTrend(1000, 1025), { direction: 'up', deltaPct: 2.5 });
assert.deepEqual(calculateMetricTrend(1000, 975), { direction: 'down', deltaPct: -2.5 });
const refreshedTicker = mergeBulkTickerMetrics(
  { volume24: 100, amount24: 1000, holdVol: 40, lastPrice: 25 },
  { volume24: '110', amount24: '1250', holdVol: '42' }
);
assert.deepEqual(refreshedTicker, { volume24: 110, amount24: 1250, holdVol: 42, lastPrice: 25 });
assert.deepEqual(calculateMetricTrend(1000, refreshedTicker.amount24), { direction: 'up', deltaPct: 25 });

const updated = reduceLiveEvents([{
  id: 'event-1',
  openInterestUsd: 1000,
}], {
  type: 'EVENT_UPDATED',
  payload: {
    event_id: 'event-1',
    open_interest_usd: '1100',
    open_interest_delta_pct: '5',
    open_interest_direction: 'up',
    turnover_24h_usd: '1200',
    turnover_delta_pct: '2',
    turnover_direction: 'up',
  },
});

assert.equal(updated[0].openInterestUsd, 1100);
assert.equal(updated[0].openInterestDeltaPct, 5);
assert.equal(updated[0].openInterestDirection, 'up');
assert.equal(updated[0].turnover24hUsd, 1200);
assert.equal(updated[0].turnoverDeltaPct, 2);
assert.equal(updated[0].turnoverDirection, 'up');

console.log('PASS OI and turnover trend directions, percentages, missing baseline, and live UI state updates');
