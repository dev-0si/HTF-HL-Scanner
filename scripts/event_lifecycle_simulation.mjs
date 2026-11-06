import {
  classifyEventOutcomePure,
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

function resolve(events, event, closePrice, resolvedAt) {
  const outcome = classifyEventOutcomePure(event.referenceType, event.referenceLevel, closePrice);
  return reduceLiveEvents(events, {
    type: 'EVENT_REMOVED',
    payload: {
      event_id: event.id,
      final_outcome: outcome,
      close_price: closePrice,
      resolved_at: resolvedAt,
    },
  });
}

for (const [side, level, closePrice, expectedOutcome, expectedLabel] of [
  ['HIGH', 100, 102, 'HIGH BREAK', 'High Break'],
  ['HIGH', 100, 99, 'HIGH SWEEP', 'High Sweep'],
  ['LOW', 90, 88, 'LOW BREAK', 'Low Break'],
  ['LOW', 90, 91, 'LOW SWEEP', 'Low Sweep'],
]) {
  const id = `${side}-${expectedOutcome}`;
  const evt = liveEvent(eventRow({ id, side, detectedAt: '2026-01-01T00:00:00.000Z' }));
  const resolved = resolve([evt], evt, closePrice, '2026-01-01T01:00:00.000Z');
  const actualLabel = eventDisplayLabel(side, resolved[0]?.lifecycleState, resolved[0]?.latestEventOutcome);
  check(`${expectedLabel} close resolution`, expectedLabel, actualLabel);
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

let events = [crossedEvent];
events = resolve(events, crossedEvent, 102, '2026-01-01T01:00:00.000Z');
const persistedOutcome = events[0]?.latestEventOutcome;
events = reduceLiveEvents(events, {
  type: 'EVENT_CREATED',
  payload: eventRow({ id: 'next-high', side: 'HIGH', detectedAt: '2026-01-02T00:00:00.000Z' }),
});
check('Resolved outcome persists until next same instrument/timeframe cross', {
  afterClose: 'HIGH BREAK',
  afterNextCross: 'LIVE_AWAITING_CLOSE',
  latestId: 'next-high',
}, {
  afterClose: persistedOutcome,
  afterNextCross: events[0]?.lifecycleState,
  latestId: events[0]?.id,
});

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

const detectedAt = '2026-01-03T04:05:06.000Z';
let aged = [liveEvent(eventRow({ id: 'age-event', side: 'LOW', detectedAt }))];
aged = resolve(aged, aged[0], 91, '2026-01-03T05:00:00.000Z');
check('Age timestamp remains the cross detection time after resolution', detectedAt, aged[0]?.timestamp);

const failures = checks.filter((passed) => !passed).length;
console.log(failures === 0
  ? `ALL PASS (${checks.length} scenarios)`
  : `FAILURES (${failures}/${checks.length} scenarios)`);
if (failures > 0) process.exitCode = 1;
