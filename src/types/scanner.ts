export type MarketCategory = 'Crypto Perps' | 'Spot Crypto' | 'Forex' | 'Indices' | 'Commodities';

export const CANONICAL_TIMEFRAMES = ['1Y', '6M', '3M', 'M', 'W', 'D', '4H'] as const;
export type Timeframe = typeof CANONICAL_TIMEFRAMES[number];

// Chart-only intervals. These do not participate in event detection or scanner filters.
export const CHART_TIMEFRAMES = ['M', 'W', 'D', '4H', '1H', '15m', '5m', '1m'] as const;
export type ChartTimeframe = typeof CHART_TIMEFRAMES[number];

export const TIMEFRAME_LABELS: Record<Timeframe, string> = {
  '1Y': '1 Year',
  '6M': '6 Months',
  '3M': '3 Months',
  'M': 'Monthly',
  'W': 'Weekly',
  'D': 'Daily',
  '4H': '4 Hours',
};

export const CHART_TIMEFRAME_LABELS: Record<ChartTimeframe, string> = {
  M: 'Monthly',
  W: 'Weekly',
  D: 'Daily',
  '4H': '4 Hours',
  '1H': '1 Hour',
  '15m': '15 Minutes',
  '5m': '5 Minutes',
  '1m': '1 Minute',
};

export const CANONICAL_EVENT_TYPES = [
  'HIGH BREAK',
  'HIGH SWEEP',
  'LOW BREAK',
  'LOW SWEEP',
] as const;
export type EventType = typeof CANONICAL_EVENT_TYPES[number];

export type EventStatus = 'pending' | 'confirmed';
export type OpenInterestDirection = 'up' | 'down' | 'flat';
export type TurnoverDirection = 'up' | 'down' | 'flat';

export interface PricePoint {
  time: string;
  price: number;
  volume: number;
}

export interface HTFEvent {
  id: string;
  instrumentId?: string;
  symbol?: string;
  displayName?: string;
  market: MarketCategory;
  quoteCurrency?: string;
  timeframe: Timeframe;
  eventType?: EventType;
  lifecycleState?: string | null;
  candleConfirmationPending?: boolean;
  latestEventOutcome?: EventType;
  latestEventResolvedAt?: string;
  status: EventStatus;
  referenceLevel: number;
  referenceCandleOpenTime?: string;
  referenceType?: 'HIGH' | 'LOW';
  currentPrice: number;
  breachPrice?: number;
  deltaPct?: number;
  distanceAbs?: number;
  recrossCount?: number;
  lastUpdatedAt?: string;
  provider?: string;
  timeframeHealth?: string;
  volume24hUsd?: number; // 24h Turnover in USD
  turnover24hUsd?: number; // monetary trading value
  turnoverDirection?: TurnoverDirection;
  turnoverDeltaPct?: number;
  openInterestUsd?: number; // monetary open interest equivalent
  openInterestDirection?: OpenInterestDirection;
  volumeSpikeRatio?: number;
  openInterestDeltaPct?: number;
  fundingRatePct?: number;
  clusterConfluence?: string[];
  confluenceScore?: number; // 1 to 5
  timestamp: string;
  age?: string | null;
  relativeTime: string;
  isPinned?: boolean;
  isNewArrival?: boolean;
  newUntil?: number;
  structureNotes?: string;
  multiTimeframeStatus?: Partial<Record<Timeframe, 'Bullish' | 'Bearish' | 'Ranging' | 'Breakout'>>;
  recentPrices?: number[];
}

// PRD Section 7 Presets: $500K+, $1M+, $5M+, $10M+, $50M+, $100M+, Custom
export const TURNOVER_PRESETS = [
  '$500K+',
  '$1M+',
  '$5M+',
  '$10M+',
  '$50M+',
  '$100M+',
  'Custom',
] as const;
export type TurnoverPreset = typeof TURNOVER_PRESETS[number];

export const OI_PRESETS = [
  '$500K+',
  '$1M+',
  '$5M+',
  '$10M+',
  '$50M+',
  '$100M+',
  'Custom',
] as const;
export type OiPreset = typeof OI_PRESETS[number];

export const PRESET_THRESHOLD_VALUES: Record<string, number> = {
  '$500K+': 500_000,
  '$1M+': 1_000_000,
  '$5M+': 5_000_000,
  '$10M+': 10_000_000,
  '$50M+': 50_000_000,
  '$100M+': 100_000_000,
};

// PRD Section 22.3 Controls
export type MarketTab = 'ALL' | 'Forex' | 'Crypto';
export type EventTypeButton = 'ALL' | 'High' | 'Low';

export interface ScannerFilterState {
  timeframe: Timeframe | 'ALL';
  market: MarketTab;
  eventType: EventTypeButton;
  searchQuery: string;
  // More Filters client-side configuration
  turnoverEnabled: boolean;
  turnoverThreshold: number;
  turnoverPreset: TurnoverPreset;
  turnoverCustom: number;

  oiEnabled: boolean;
  oiThreshold: number;
  oiPreset: OiPreset;
  oiCustom: number;

  // Preserved for watchlist pinning
  showPinnedOnly?: boolean;
}

export interface MockCandlePoint {
  time: number; // UTC timestamp in seconds
  open: number;
  high: number;
  low: number;
  close: number;
}

export type SortColumn =
  | 'symbol'
  | 'event'
  | 'timeframe'
  | 'price'
  | 'oi'
  | 'turnover'
  | 'age'
  | 'status';

export type SortDirection = 'asc' | 'desc' | 'default';

export interface ScannerSummaryMetrics {
  activeEventsCount: number;
  highBreaksCount: number;
  lowBreaksCount: number;
  activeClustersCount: number;
  marketsMonitoredCount: number;
}
