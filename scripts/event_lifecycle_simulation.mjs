import {
  eventDisplayLabel,
  evaluateTickCrossPure,
} from '../src/events/eventLogic.ts';
import { mapServerEvent, reduceLiveEvents } from '../src/store/liveEventState.ts';

const checks = [];
function check(name, expected, actual) {
  const passed = JSON.stringify(actual) === JSON.stringify(expected);
  console.log(`${passed ? 'PASS' : 'FAIL'}: ${name} | expected=${JSON.stringify(expected)} | actual=${JSON.stringify(actual)}`);
  checks.push(passed);
}

function cross(side, level, insidePrice, crossedPrice) {
  const first = evaluateTickCrossPure({
    side,
    referenceLevel: level,
    prevState: { armed: false, lastTickPrice: null },
    newPrice: insidePrice,
    hasActiveEvent: false,
    currentRecrossCount: 0,
  });
  return evaluateTickCrossPure({
    side,
    referenceLevel: level,
    prevState: first.nextState,
    newPrice: crossedPrice,
    hasActiveEvent: false,
    currentRecrossCount: 0,
  });
}

function eventRow({ id, side, detectedAt, timeframe = 'D' }) {
  return {
    event_id: id,
    instrument_id: 'CRYPTO:TEST_USDT_PERP',
    symbol: 'TEST_USDT_PERP',
    market_type: 'CRYPTO',
    timeframe,
    reference_side: side,
    reference_level: side === 'HIGH' ? 100 : 90,
    current_price: side === 'HIGH' ? 101 : 89,
    detected_at: detectedAt,
    lifecycle_state: 'LIVE_AWAITING_CLOSE',
    event_type: null,
    latest_event_outcome: null,
  };
}

function liveEvent(row) {
  return mapServerEvent(row);
}

const immediateCross = cross('HIGH', 100, 99, 101);
const crossedEvent = liveEvent(eventRow({ id: 'live-high', side: 'HIGH', detectedAt: '2026-01-01T00:00:00.000Z' }));
check('Live cross displays High Crossed', {
  crossed: true,
  display: 'High Crossed',
}, {
  crossed: immediateCross.crossed,
  display: eventDisplayLabel(crossedEvent.referenceType, crossedEvent.lifecycleState, crossedEvent.latestEventOutcome),
});

let createdAgeEvents = [];
const createdAt = '2026-01-02T03:04:05.000Z';
createdAgeEvents = reduceLiveEvents(createdAgeEvents, {
  type: 'EVENT_CREATED',
  payload: eventRow({ id: 'created-age-event', side: 'HIGH', detectedAt: createdAt }),
});
check('EVENT_CREATED uses detected_at as age when age is absent', createdAt, createdAgeEvents[0]?.age);

const highRow = eventRow({ id: 'both-high', side: 'HIGH', detectedAt: '2026-01-01T00:00:01.000Z' });
const lowRow = eventRow({ id: 'both-low', side: 'LOW', detectedAt: '2026-01-01T00:00:02.000Z' });
const bothSidesCrossed = cross('HIGH', 100, 99, 101).crossed && cross('LOW', 90, 91, 89).crossed;
let bothEvents = [];
bothEvents = reduceLiveEvents(bothEvents, { type: 'EVENT_CREATED', payload: highRow });
bothEvents = reduceLiveEvents(bothEvents, { type: 'EVENT_CREATED', payload: lowRow });
const latestCross = bothEvents[0];
check('Both sides crossed in one candle shows latest cross', {
  bothSidesCrossed: true,
  display: 'Low Crossed',
  id: 'both-low',
}, {
  bothSidesCrossed,
  display: eventDisplayLabel(latestCross?.referenceType, latestCross?.lifecycleState, latestCross?.latestEventOutcome),
  id: latestCross?.id,
});

let lifecycleEvents = [];
const firstLifecycleRow = eventRow({ id: 'closed-event', side: 'HIGH', detectedAt: '2026-01-03T04:05:06.000Z' });
lifecycleEvents = reduceLiveEvents(lifecycleEvents, { type: 'EVENT_CREATED', payload: firstLifecycleRow });
lifecycleEvents = reduceLiveEvents(lifecycleEvents, {
  type: 'EVENT_REMOVED',
  payload: { event_id: 'closed-event', reason: 'HIGH BREAK', final_outcome: 'HIGH BREAK' },
});
const absentAfterClose = !lifecycleEvents.some((event) => event.id === 'closed-event');
lifecycleEvents = reduceLiveEvents(lifecycleEvents, {
  type: 'EVENT_CREATED',
  payload: eventRow({ id: 'next-event', side: 'HIGH', detectedAt: '2026-01-03T05:00:00.000Z' }),
});
check('Removed row stays absent until a new same instrument/timeframe cross', {
  absentAfterClose: true,
  presentAfterNextCross: true,
  latestId: 'next-event',
}, {
  absentAfterClose,
  presentAfterNextCross: lifecycleEvents.some((event) => event.id === 'next-event'),
  latestId: lifecycleEvents[0]?.id,
});

const failures = checks.filter((passed) => !passed).length;
console.log(failures === 0
  ? `ALL PASS (${checks.length} scenarios)`
  : `FAILURES (${failures}/${checks.length} scenarios)`);
if (failures > 0) process.exitCode = 1;
