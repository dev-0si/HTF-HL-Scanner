export type MarketCategory = 'Crypto Perps' | 'Spot Crypto' | 'Forex' | 'Indices' | 'Commodities';

export const CANONICAL_TIMEFRAMES = ['1Y', '6M', '3M', 'M', 'W', 'D', '4H'] as const;
export type Timeframe = typeof CANONICAL_TIMEFRAMES[number];

export const TIMEFRAME_LABELS: Record<Timeframe, string> = {
  '1Y': '1 Year',
  '6M': '6 Months',
  '3M': '3 Months',
  'M': 'Monthly',
  'W': 'Weekly',
  'D': 'Daily',
  '4H': '4 Hours',
};

export const CANONICAL_EVENT_TYPES = [
  'HIGH BREAK',
  'HIGH SWEEP',
  'LOW BREAK',
  'LOW SWEEP',
] as const;
export type EventType = typeof CANONICAL_EVENT_TYPES[number];

export type EventStatus = 'pending' | 'confirmed' | 'stale';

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
  status: EventStatus; // 'pending' displays as 'LIVE / AWAITING CLOSE'
  referenceLevel: number;
  referenceType?: 'HIGH' | 'LOW';
  currentPrice: number;
  breachPrice?: number;
  deltaPct?: number;
  distanceAbs?: number;
  recrossCount?: number;
  lastUpdatedAt?: string;
  provider?: string;
  timeframeHealth?: string;
  dataQuality?: DataQualityState;
  volume24hUsd?: number; // 24h Turnover in USD
  turnover24hUsd?: number; // monetary trading value
  openInterestUsd?: number; // monetary open interest equivalent
  volumeSpikeRatio?: number;
  openInterestDeltaPct?: number;
  fundingRatePct?: number;
  clusterConfluence?: string[];
  confluenceScore?: number; // 1 to 5
  timestamp: string;
  relativeTime: string;
  isPinned?: boolean;
  isNewArrival?: boolean;
  structureNotes?: string;
  orderBookImbalance?: {
    bidDepthPct: number;
    askDepthPct: number;
  };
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
export type RankingOption = 'relevance' | 'turnover' | 'oi' | 'distance' | 'recency';
export type DataQualityState = 'FRESH' | 'STALE' | 'RECOVERING' | 'DISCONNECTED' | 'INVALID';

export interface ScannerFilterState {
  timeframe: Timeframe | 'ALL';
  market: MarketTab;
  eventType: EventTypeButton;
  searchQuery: string;
  ranking: RankingOption;

  // More Filters client-side configuration
  systemSafetyEnabled: boolean;
  systemSafetyThreshold: number; // default $500,000

  turnoverEnabled: boolean;
  turnoverThreshold: number; // default $1,000,000
  turnoverPreset: TurnoverPreset; // default '$1M+'
  turnoverCustom: number;

  oiEnabled: boolean;
  oiThreshold: number; // default $1,000,000
  oiPreset: OiPreset; // default '$1M+'
  oiCustom: number;

  qualificationMode: 'OR' | 'AND'; // default 'OR'
  dataQuality: DataQualityState; // default 'FRESH'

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
  | 'distance'
  | 'liquidity'
  | 'oi'
  | 'turnover'
  | 'age'
  | 'status';

export type SortDirection = 'asc' | 'desc' | 'default';

export interface ActiveFilterChipItem {
  id: string;
  label: string;
  key: keyof ScannerFilterState;
  def: any;
}

export interface ScannerSummaryMetrics {
  activeEventsCount: number;
  highBreaksCount: number;
  lowBreaksCount: number;
  activeClustersCount: number;
  marketsMonitoredCount: number;
}
