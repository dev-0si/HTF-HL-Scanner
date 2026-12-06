import assert from 'node:assert/strict';
import { reduceLiveEventUpdates, reduceLiveEvents } from '../src/store/liveEventState.ts';

const detectedAt = '2026-11-12T20:00:00.000Z';
const currentEvent = {
  id: 'event-1',
  currentPrice: 0.1631,
  age: detectedAt,
  deltaPct: 1,
  distanceAbs: 0.001,
  recrossCount: 0,
};
const events = [currentEvent];
const updatedEvents = reduceLiveEvents(events, {
  type: 'EVENT_UPDATED',
  payload: {
    event_id: 'event-1',
    current_price: '0.163',
    distance_pct: '0.8',
    distance_abs: '0.0008',
    recross_count: 1,
  },
});

assert.notStrictEqual(updatedEvents, events, 'update returns a new event array');
assert.notStrictEqual(updatedEvents[0], currentEvent, 'update returns a new event object');
assert.equal(updatedEvents[0].currentPrice, 0.163, 'currentPrice changes');
assert.equal(updatedEvents[0].age, detectedAt, 'live update preserves detected age');
const batchEvents = Array.from({ length: 10 }, (_, index) => ({
  id: `batch-${index}`,
  currentPrice: 0,
  age: detectedAt,
}));
const pendingUpdates = new Map();
for (let sequence = 0; sequence < 100; sequence += 1) {
  const eventIndex = sequence % 10;
  const message = {
    type: 'EVENT_UPDATED',
    payload: {
      event_id: `batch-${eventIndex}`,
      current_price: ((sequence + 1) / 1000).toString(),
    },
  };
  pendingUpdates.set(message.payload.event_id, message);
}
const flushedEvents = reduceLiveEventUpdates(batchEvents, [...pendingUpdates.values()]);
assert.notStrictEqual(flushedEvents, batchEvents, 'batch flush returns one new array');
for (let eventIndex = 0; eventIndex < 10; eventIndex += 1) {
  assert.notStrictEqual(flushedEvents[eventIndex], batchEvents[eventIndex], `batch-${eventIndex} returns a new event`);
  assert.equal(flushedEvents[eventIndex].currentPrice, (eventIndex + 91) / 1000, `batch-${eventIndex} receives its latest price`);
}
console.log('PASS single update: new array/event, price changed, age preserved');
console.log('PASS batch flushes=1 messages=100 events=10 latest price per event');
