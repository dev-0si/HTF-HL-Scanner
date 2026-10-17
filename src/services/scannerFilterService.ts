import {
  HTFEvent,
  ScannerFilterState,
  ScannerSummaryMetrics,
  Timeframe,
  CANONICAL_TIMEFRAMES,
  PRESET_THRESHOLD_VALUES,
} from '../types/scanner';

const TIMEFRAME_STORAGE_KEY = 'htf_scanner_timeframe';

export function getSavedTimeframe(): Timeframe | 'ALL' {
  if (typeof window === 'undefined') return 'ALL';
  try {
    const saved = window.localStorage.getItem(TIMEFRAME_STORAGE_KEY);
    if (saved && (saved === 'ALL' || CANONICAL_TIMEFRAMES.includes(saved as Timeframe))) {
      return saved as Timeframe | 'ALL';
    }
  } catch {
    // fallback
  }
  return 'ALL';
}

export function saveTimeframe(tf: Timeframe | 'ALL'): void {
  if (typeof window === 'undefined') return;
  try {
    window.localStorage.setItem(TIMEFRAME_STORAGE_KEY, tf);
  } catch {
    // fallback
  }
}

export const DEFAULT_FILTERS: ScannerFilterState = {
  timeframe: getSavedTimeframe(),
  market: 'ALL',
  eventType: 'ALL',
  searchQuery: '',
  ranking: 'relevance',

  // System Safety: default $500K 24h Turnover, enabled (PRD Section 7.3)
  systemSafetyEnabled: true,
  systemSafetyThreshold: 500_000,

  // User Turnover: default $1M+, enabled (PRD Section 7.4)
  turnoverEnabled: true,
  turnoverThreshold: 1_000_000,
  turnoverPreset: '$1M+',
  turnoverCustom: 1_000_000,

  // User OI: default $1M+, enabled (PRD Section 7.5)
  oiEnabled: true,
  oiThreshold: 1_000_000,
  oiPreset: '$1M+',
  oiCustom: 1_000_000,

  // Default qualification: Safety AND (Turnover OR OI) (PRD Section 7.6)
  qualificationMode: 'OR',
  dataQuality: 'FRESH',
  showPinnedOnly: false,
};

export function filterAndSortEvents(
  events: HTFEvent[],
  filters: ScannerFilterState
): HTFEvent[] {
  const filtered = events.filter((evt) => {
    // 1. Text Search Filter
    if (filters.searchQuery.trim()) {
      const q = filters.searchQuery.toLowerCase().trim();
      const matchSymbol = (evt.symbol ?? '').toLowerCase().includes(q);
      const matchDisplay = (evt.displayName ?? '').toLowerCase().includes(q);
      const matchNotes = (evt.structureNotes ?? '').toLowerCase().includes(q);
      const matchQuote = (evt.quoteCurrency ?? '').toLowerCase().includes(q);
      if (!matchSymbol && !matchDisplay && !matchNotes && !matchQuote) {
        return false;
      }
    }

    // 2. Market Tabs: All / Forex / Crypto
    if (filters.market === 'Forex') {
      if (evt.market !== 'Forex') return false;
    } else if (filters.market === 'Crypto') {
      if (!evt.market.toLowerCase().includes('crypto')) return false;
    }

    // 3. Event Type Buttons: All / High / Low
    if (filters.eventType === 'High') {
      const isHigh =
        evt.referenceType === 'HIGH' ||
        evt.eventType === 'HIGH BREAK' ||
        evt.eventType === 'HIGH SWEEP';
      if (!isHigh) return false;
    } else if (filters.eventType === 'Low') {
      const isLow =
        evt.referenceType === 'LOW' ||
        evt.eventType === 'LOW BREAK' ||
        evt.eventType === 'LOW SWEEP';
      if (!isLow) return false;
    }

    // 4. Timeframe Buttons: All / 1Y / 6M / 3M / M / W / D / 4H
    if (filters.timeframe !== 'ALL') {
      if (evt.timeframe !== filters.timeframe) return false;
    }

    // 5. Watchlist Pinned filter
    if (filters.showPinnedOnly && !evt.isPinned) {
      return false;
    }

    // 6. Client-Side Liquidity Qualification (PRD Section 7.3 - 7.6)
    const eventTurnover = evt.turnover24hUsd ?? evt.volume24hUsd ?? 0;
    const eventOi = evt.openInterestUsd;

    // System Safety Pass
    const safetyPass =
      !filters.systemSafetyEnabled ||
      eventTurnover >= filters.systemSafetyThreshold;

    // User Turnover Pass
    const userTurnoverTarget =
      filters.turnoverPreset === 'Custom'
        ? filters.turnoverCustom
        : (PRESET_THRESHOLD_VALUES[filters.turnoverPreset] ?? filters.turnoverThreshold);
    const turnoverPass =
      !filters.turnoverEnabled || eventTurnover >= userTurnoverTarget;

    // User OI Pass
    const userOiTarget =
      filters.oiPreset === 'Custom'
        ? filters.oiCustom
        : (PRESET_THRESHOLD_VALUES[filters.oiPreset] ?? filters.oiThreshold);
    const oiPass = !filters.oiEnabled || (eventOi !== undefined && eventOi >= userOiTarget);

    // PRD Section 7.6 Qualification Logic:
    // Default: QUALIFIED = Safety Pass AND (Turnover Pass OR OI Pass)
    // Advanced: QUALIFIED = Safety Pass AND (Turnover Pass AND OI Pass)
    const isQualified =
      filters.qualificationMode === 'AND'
        ? safetyPass && turnoverPass && oiPass
        : safetyPass && (turnoverPass || oiPass);

    if (!isQualified) {
      return false;
    }

    return true;
  });

  // Ranking Control (Default: Scanner relevance per PRD 7.8 & 22.3)
  return [...filtered].sort((a, b) => {
    // Pinned always prioritized to the very top in all modes
    if (a.isPinned && !b.isPinned) return -1;
    if (!a.isPinned && b.isPinned) return 1;

    switch (filters.ranking) {
      case 'turnover': {
        const turnA = a.turnover24hUsd ?? a.volume24hUsd ?? 0;
        const turnB = b.turnover24hUsd ?? b.volume24hUsd ?? 0;
        return turnB - turnA;
      }
      case 'oi': {
        const oiA = a.openInterestUsd ?? (a.volume24hUsd ?? 0) * 0.45;
        const oiB = b.openInterestUsd ?? (b.volume24hUsd ?? 0) * 0.45;
        return oiB - oiA;
      }
      case 'distance': {
        if (a.deltaPct === undefined) return b.deltaPct === undefined ? 0 : 1;
        if (b.deltaPct === undefined) return -1;
        return Math.abs(b.deltaPct) - Math.abs(a.deltaPct);
      }
      case 'recency': {
        return new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime();
      }
      case 'relevance':
      default: {
        // Scanner relevance: Pending live events first, then confluence, then recent arrival
        if (a.status === 'pending' && b.status !== 'pending') return -1;
        if (a.status !== 'pending' && b.status === 'pending') return 1;
        if ((b.confluenceScore ?? 0) !== (a.confluenceScore ?? 0)) {
          return (b.confluenceScore ?? 0) - (a.confluenceScore ?? 0);
        }
        return new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime();
      }
    }
  });
}

export function computeSummaryMetrics(events: HTFEvent[]): ScannerSummaryMetrics {
  const highBreaks = events.filter(
    (e) => e.eventType === 'HIGH BREAK' || e.eventType === 'HIGH SWEEP'
  ).length;
  const lowBreaks = events.filter(
    (e) => e.eventType === 'LOW BREAK' || e.eventType === 'LOW SWEEP'
  ).length;

  // Active clusters from confluence nodes
  const clusterSet = new Set<string>();
  events.forEach((e) => {
    e.clusterConfluence?.forEach((c) => clusterSet.add(c));
  });

  // Distinct markets monitored
  const marketSet = new Set<string>();
  events.forEach((e) => { if (e.symbol) marketSet.add(e.symbol); });

  return {
    activeEventsCount: events.length,
    highBreaksCount: highBreaks,
    lowBreaksCount: lowBreaks,
    activeClustersCount: clusterSet.size,
    marketsMonitoredCount: marketSet.size,
  };
}
