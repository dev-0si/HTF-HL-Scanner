import { CANONICAL_TIMEFRAMES } from '../types/scanner.ts';
import type { HTFEvent, Timeframe, EventType } from '../types/scanner.ts';

export type ScannerEventMessage = {
  type: 'EVENT_CREATED' | 'EVENT_UPDATED' | 'EVENT_REMOVED';
  payload: Record<string, unknown>;
};

function numeric(value: unknown): number | undefined {
  if (value === null || value === undefined || value === '') return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

function liquidityFromRow(row: Record<string, unknown>): HTFEvent['orderBookImbalance'] {
  const bid = numeric(row.bid_depth_10_usd);
  const ask = numeric(row.ask_depth_10_usd);
  if (bid === undefined || ask === undefined || bid + ask === 0) return undefined;
  const bidDepthPct = (bid / (bid + ask)) * 100;
  return { bidDepthPct, askDepthPct: 100 - bidDepthPct };
}

function relativeTime(timestamp: string): string {
  const seconds = Math.max(0, Math.floor((Date.now() - new Date(timestamp).getTime()) / 1000));
  if (seconds >= 3600) return `${Math.floor(seconds / 3600)}h`;
  if (seconds >= 60) return `${Math.floor(seconds / 60)}m`;
  return `${seconds}s`;
}

let reducerPriceLogEventId: string | null = null;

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
    market,
    timeframe,
    eventType,
    lifecycleState,
    latestEventOutcome: latestOutcome,
    latestEventResolvedAt: typeof row.latest_event_resolved_at === 'string' ? row.latest_event_resolved_at : undefined,
    liquidityAmountUsd: numeric(row.bid_depth_10_usd) !== undefined && numeric(row.ask_depth_10_usd) !== undefined
      ? numeric(row.bid_depth_10_usd)! + numeric(row.ask_depth_10_usd)!
      : undefined,
    isLiquidityQualified: typeof row.is_liquidity_qualified === 'boolean' ? row.is_liquidity_qualified : undefined,
    status,
    referenceLevel,
    referenceType,
    currentPrice,
    orderBookImbalance: liquidityFromRow(row),
    breachPrice: numeric(row.trigger_price),
    deltaPct: numeric(row.distance_pct),
    distanceAbs: numeric(row.distance_abs),
    recrossCount: numeric(row.recross_count),
    lastUpdatedAt: typeof row.last_updated_at === 'string' ? row.last_updated_at : undefined,
    volume24hUsd: turnover,
    turnover24hUsd: turnover,
    openInterestUsd: openInterest,
    provider: typeof row.source === 'string' ? row.source : undefined,
    timeframeHealth: typeof row.timeframe_health === 'string' ? row.timeframe_health : undefined,
    dataQuality: ['FRESH', 'STALE', 'RECOVERING', 'DISCONNECTED', 'INVALID'].includes(String(row.data_quality))
      ? row.data_quality as HTFEvent['dataQuality']
      : undefined,
    timestamp,
    relativeTime: relativeTime(timestamp),
  };
  return event;
}

export function normalizeServerEvents(value: unknown): HTFEvent[] {
  if (!Array.isArray(value)) return [];
  return value.map(mapServerEvent).filter((event): event is HTFEvent => event !== null);
}

export function reduceLiveEvents(
  events: HTFEvent[],
  message: ScannerEventMessage
): HTFEvent[] {
  const eventId = typeof message.payload.event_id === 'string' ? message.payload.event_id : null;
  if (!eventId) return events;
  if (message.type === 'EVENT_REMOVED') {
    const outcome = message.payload.final_outcome;
    if (typeof outcome === 'string' &&
        ['HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP'].includes(outcome)) {
      const closePrice = numeric(message.payload.close_price);
      const resolvedAt = typeof message.payload.resolved_at === 'string'
        ? message.payload.resolved_at
        : undefined;
      return events.map((event) => event.id === eventId
        ? {
            ...event,
            lifecycleState: null,
            eventType: outcome as EventType,
            latestEventOutcome: outcome as EventType,
            ...(closePrice !== undefined ? { currentPrice: closePrice } : {}),
            ...(resolvedAt ? { latestEventResolvedAt: resolvedAt } : {}),
            status: 'confirmed',
          }
        : event);
    }
    return events.filter((event) => event.id !== eventId);
  }
  if (message.type === 'EVENT_CREATED') {
    const created = mapServerEvent(message.payload);
    if (!created) return events;
    const sameLifecycle = (event: HTFEvent) =>
      event.instrumentId === created.instrumentId && event.timeframe === created.timeframe;
    return [created, ...events.filter((event) => !sameLifecycle(event))];
  }

  const index = events.findIndex((event) => event.id === eventId);
  const row = message.payload;
  const symbol = typeof row.symbol === 'string' ? row.symbol : undefined;
  const currentPrice = numeric(row.current_price);
  if (message.type === 'EVENT_UPDATED' && currentPrice !== undefined && (reducerPriceLogEventId === null || reducerPriceLogEventId === eventId)) {
    reducerPriceLogEventId ??= eventId;
    console.info('[Scanner] reducer price', { eventId, matched: index >= 0, oldPrice: index >= 0 ? events[index].currentPrice : undefined, newPrice: currentPrice });
  }
  if (index < 0) return events;
  const distancePct = numeric(row.distance_pct);
  const distanceAbs = numeric(row.distance_abs);
  const recrossCount = numeric(row.recross_count);
  const lastUpdatedAt = typeof row.last_updated_at === 'string' ? row.last_updated_at : undefined;
  const lifecycleState = typeof row.lifecycle_state === 'string' ? row.lifecycle_state : null;
  return events.map((event, eventIndex) => eventIndex === index
    ? {
        ...event,
        ...(symbol !== undefined ? { symbol } : {}),
        ...(currentPrice !== undefined ? { currentPrice } : {}),
        ...(distancePct !== undefined ? { deltaPct: distancePct } : {}),
        ...(distanceAbs !== undefined ? { distanceAbs } : {}),
        ...(recrossCount !== undefined ? { recrossCount } : {}),
        ...(lastUpdatedAt ? { lastUpdatedAt } : {}),
        ...('lifecycle_state' in row ? { lifecycleState } : {}),
        ...(typeof row.is_liquidity_qualified === 'boolean' ? { isLiquidityQualified: row.is_liquidity_qualified } : {}),
        ...('bid_depth_10_usd' in row || 'ask_depth_10_usd' in row
          ? { orderBookImbalance: liquidityFromRow(row) }
          : {}),
      }
    : event);
}
