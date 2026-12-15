import { CANONICAL_TIMEFRAMES } from '../types/scanner.ts';
import type { HTFEvent, Timeframe, EventType, OpenInterestDirection, TurnoverDirection } from '../types/scanner.ts';
import { formatEventAge } from '../events/ageFormat.ts';

export type ScannerEventMessage = {
  type: 'EVENT_CREATED' | 'EVENT_UPDATED' | 'EVENT_REMOVED';
  payload: Record<string, unknown>;
};

function numeric(value: unknown): number | undefined {
  if (value === null || value === undefined || value === '') return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export function mapServerEvent(value: unknown): HTFEvent | null {
  if (typeof value !== 'object' || value === null) return null;
  const row = value as Record<string, unknown>;
  const id = typeof row.event_id === 'string' ? row.event_id : null;
  const timeframe = typeof row.timeframe === 'string' &&
    CANONICAL_TIMEFRAMES.includes(row.timeframe as Timeframe)
    ? row.timeframe as Timeframe
    : null;
  const referenceType = row.reference_side === 'HIGH' || row.reference_side === 'LOW'
    ? row.reference_side
    : undefined;
  const market = row.market_type === 'CRYPTO'
    ? 'Crypto Perps'
    : row.market_type === 'FOREX'
      ? 'Forex'
      : null;
  const referenceLevel = numeric(row.reference_level);
  const currentPrice = numeric(row.current_price);
  const timestamp = typeof row.detected_at === 'string' ? row.detected_at : null;
  const age = typeof row.age === 'string'
    ? row.age
    : typeof row.detected_at === 'string'
      ? row.detected_at
      : null;
  const lifecycleState = typeof row.lifecycle_state === 'string' ? row.lifecycle_state : null;
  const latestOutcome = typeof row.latest_event_outcome === 'string' ? row.latest_event_outcome as EventType : undefined;
  const status = latestOutcome || lifecycleState !== null ? 'confirmed' : null;

  if (!id || !timeframe || !referenceType || !market || referenceLevel === undefined ||
      currentPrice === undefined || !timestamp || !status) return null;

  const eventType = typeof row.event_type === 'string' &&
    (['HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP'] as string[]).includes(row.event_type)
    ? row.event_type as EventType
    : undefined;
  const turnover = numeric(row.turnover_24h_usd);
  const openInterest = numeric(row.open_interest_usd);
  const event: HTFEvent = {
    id,
    instrumentId: typeof row.instrument_id === 'string' ? row.instrument_id : undefined,
    symbol: typeof row.symbol === 'string' ? row.symbol : undefined,
    quoteCurrency: typeof row.quote_asset === 'string' ? row.quote_asset : undefined,
    market,
    timeframe,
    eventType,
    lifecycleState,
    candleConfirmationPending: row.candle_confirmation_pending === true,
    latestEventOutcome: latestOutcome,
    latestEventResolvedAt: typeof row.latest_event_resolved_at === 'string' ? row.latest_event_resolved_at : undefined,
    status,
    referenceLevel,
    referenceCandleOpenTime: typeof row.reference_candle_open_time === 'string'
      ? row.reference_candle_open_time
      : undefined,
    referenceType,
    currentPrice,
    breachPrice: numeric(row.trigger_price),
    deltaPct: numeric(row.distance_pct),
    distanceAbs: numeric(row.distance_abs),
    recrossCount: numeric(row.recross_count),
    lastUpdatedAt: typeof row.last_updated_at === 'string' ? row.last_updated_at : undefined,
    volume24hUsd: turnover,
    turnover24hUsd: turnover,
    turnoverDeltaPct: numeric(row.turnover_delta_pct),
    ...(row.turnover_direction === 'up' || row.turnover_direction === 'down' || row.turnover_direction === 'flat'
      ? { turnoverDirection: row.turnover_direction as TurnoverDirection }
      : {}),
    openInterestUsd: openInterest,
    openInterestDeltaPct: numeric(row.open_interest_delta_pct),
    ...(row.open_interest_direction === 'up' || row.open_interest_direction === 'down' || row.open_interest_direction === 'flat'
      ? { openInterestDirection: row.open_interest_direction as OpenInterestDirection }
      : {}),
    provider: typeof row.source === 'string' ? row.source : undefined,
    timeframeHealth: typeof row.timeframe_health === 'string' ? row.timeframe_health : undefined,
    age,
    timestamp,
    relativeTime: formatEventAge(age),
  };
  return event;
}

export function normalizeServerEvents(value: unknown): HTFEvent[] {
  if (!Array.isArray(value)) return [];
  return value.map(mapServerEvent).filter((event): event is HTFEvent => event !== null);
}

export function reduceLiveEventUpdates(
  events: HTFEvent[],
  messages: ScannerEventMessage[]
): HTFEvent[] {
  if (messages.length === 0) return events;
  const indexById = new Map(events.map((event, index) => [event.id, index]));
  const messageByIndex = new Map<number, ScannerEventMessage>();
  for (const message of messages) {
    if (message.type !== 'EVENT_UPDATED') continue;
    const eventId = typeof message.payload.event_id === 'string' ? message.payload.event_id : null;
    const index = eventId === null ? undefined : indexById.get(eventId);
    if (index !== undefined) messageByIndex.set(index, message);
  }
  if (messageByIndex.size === 0) return events;

  return events.map((event, index) => {
    const message = messageByIndex.get(index);
    if (!message) return event;
    const row = message.payload;
    const symbol = typeof row.symbol === 'string' ? row.symbol : undefined;
    const currentPrice = numeric(row.current_price);
    const distancePct = numeric(row.distance_pct);
    const distanceAbs = numeric(row.distance_abs);
    const recrossCount = numeric(row.recross_count);
    const lastUpdatedAt = typeof row.last_updated_at === 'string' ? row.last_updated_at : undefined;
    const openInterestUsd = numeric(row.open_interest_usd);
    const openInterestDeltaPct = numeric(row.open_interest_delta_pct);
    const openInterestDirection = row.open_interest_direction === 'up' || row.open_interest_direction === 'down' || row.open_interest_direction === 'flat'
      ? row.open_interest_direction as OpenInterestDirection
      : undefined;
    const turnover = numeric(row.turnover_24h_usd);
    const turnoverDeltaPct = numeric(row.turnover_delta_pct);
    const turnoverDirection = row.turnover_direction === 'up' || row.turnover_direction === 'down' || row.turnover_direction === 'flat'
      ? row.turnover_direction as TurnoverDirection
      : undefined;
    const lifecycleState = typeof row.lifecycle_state === 'string' ? row.lifecycle_state : null;
    return {
      ...event,
      ...(symbol !== undefined ? { symbol } : {}),
      ...(currentPrice !== undefined ? { currentPrice } : {}),
      ...(typeof row.reference_candle_open_time === 'string'
        ? { referenceCandleOpenTime: row.reference_candle_open_time }
        : {}),
      ...(distancePct !== undefined ? { deltaPct: distancePct } : {}),
      ...(distanceAbs !== undefined ? { distanceAbs } : {}),
      ...(recrossCount !== undefined ? { recrossCount } : {}),
      ...('turnover_24h_usd' in row ? { volume24hUsd: turnover, turnover24hUsd: turnover } : {}),
      ...('turnover_delta_pct' in row ? { turnoverDeltaPct } : {}),
      ...('turnover_direction' in row ? { turnoverDirection } : {}),
      ...('open_interest_usd' in row ? { openInterestUsd } : {}),
      ...('open_interest_delta_pct' in row ? { openInterestDeltaPct } : {}),
      ...('open_interest_direction' in row ? { openInterestDirection } : {}),
      ...(lastUpdatedAt ? { lastUpdatedAt } : {}),
      ...('lifecycle_state' in row ? { lifecycleState } : {}),
      ...('candle_confirmation_pending' in row
        ? { candleConfirmationPending: row.candle_confirmation_pending === true }
        : {}),
    };
  });
}

export function reduceLiveEvents(
  events: HTFEvent[],
  message: ScannerEventMessage
): HTFEvent[] {
  const eventId = typeof message.payload.event_id === 'string' ? message.payload.event_id : null;
  if (!eventId) return events;
  if (message.type === 'EVENT_REMOVED') {
    return events.filter((event) => event.id !== eventId);
  }
  if (message.type === 'EVENT_CREATED') {
    const created = mapServerEvent(message.payload);
    if (!created) return events;
    const sameLifecycle = (event: HTFEvent) =>
      event.instrumentId === created.instrumentId && event.timeframe === created.timeframe;
    return [created, ...events.filter((event) => !sameLifecycle(event))];
  }

  return reduceLiveEventUpdates(events, [message]);
}
