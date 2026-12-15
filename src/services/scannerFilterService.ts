import {
  HTFEvent,
  ScannerFilterState,
  ScannerSummaryMetrics,
  Timeframe,
  CANONICAL_TIMEFRAMES,
  PRESET_THRESHOLD_VALUES,
} from '../types/scanner';
import { passesFxMetricFilters } from '../fx/fxPresentation.ts';

const TIMEFRAME_STORAGE_KEY = 'htf_scanner_timeframe';

export interface ServerThresholdSettings {
  oiThreshold: number | null;
  turnoverThreshold: number | null;
}

export async function loadThresholdSettings(): Promise<ServerThresholdSettings> {
  const response = await fetch('/api/v1/scanner/thresholds');
  if (!response.ok) throw new Error(`Threshold settings load failed (${response.status})`);
  return await response.json() as ServerThresholdSettings;
}

let thresholdSaveTimer: ReturnType<typeof setTimeout> | undefined;

export function saveThresholdSettings(settings: ServerThresholdSettings): void {
  if (thresholdSaveTimer) clearTimeout(thresholdSaveTimer);
  thresholdSaveTimer = setTimeout(() => {
    void fetch('/api/v1/scanner/thresholds', {
      method: 'PUT',
      headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify(settings),
    }).then((response) => {
      if (!response.ok) console.error(`[Settings] Threshold save failed (${response.status})`);
    }).catch((error) => {
      console.error('[Settings] Threshold save failed:', error);
    });
  }, 250);
}

export function getSavedTimeframe(): Timeframe | 'ALL' {
  if (typeof window === 'undefined') return 'ALL';
  try {
    const saved = window.localStorage.getItem(TIMEFRAME_STORAGE_KEY);
    if (saved && (saved === 'ALL' || CANONICAL_TIMEFRAMES.includes(saved as Timeframe))) {
      return saved as Timeframe | 'ALL';
    }
  } catch {
    // use default filter behavior
  }
  return 'ALL';
}

export function saveTimeframe(tf: Timeframe | 'ALL'): void {
  if (typeof window === 'undefined') return;
  try {
    window.localStorage.setItem(TIMEFRAME_STORAGE_KEY, tf);
  } catch {
    // use default filter behavior
  }
}

const DEFAULT_FILTERS_BASE: ScannerFilterState = {
  timeframe: getSavedTimeframe(),
  market: 'ALL',
  eventType: 'ALL',
  searchQuery: '',
  turnoverEnabled: false,
  turnoverThreshold: 0,
  turnoverPreset: 'Custom',
  turnoverCustom: 0,

  oiEnabled: false,
  oiThreshold: 0,
  oiPreset: 'Custom',
  oiCustom: 0,

  showPinnedOnly: false,
};

export const DEFAULT_FILTERS: ScannerFilterState = {
  ...DEFAULT_FILTERS_BASE,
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
        evt.referenceType === 'HIGH';
      if (!isHigh) return false;
    } else if (filters.eventType === 'Low') {
      const isLow =
        evt.referenceType === 'LOW';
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

    // 6. Independent Turnover and OI filters.
    const eventTurnover = evt.turnover24hUsd ?? evt.volume24hUsd ?? 0;
    const eventOi = evt.openInterestUsd;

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

    const isQualified = evt.market === 'Forex'
      ? passesFxMetricFilters(evt, filters)
      : turnoverPass && oiPass;

    if (!isQualified) {
      return false;
    }

    return true;
  });

  // Default scanner relevance order; sortable columns are handled by ScannerTable.
  return [...filtered].sort((a, b) => {
    // Pinned always prioritized to the very top.
    if (a.isPinned && !b.isPinned) return -1;
    if (!a.isPinned && b.isPinned) return 1;
    if (a.status === 'pending' && b.status !== 'pending') return -1;
    if (a.status !== 'pending' && b.status === 'pending') return 1;
    if ((b.confluenceScore ?? 0) !== (a.confluenceScore ?? 0)) {
      return (b.confluenceScore ?? 0) - (a.confluenceScore ?? 0);
    }
    return new Date(b.timestamp).getTime() - new Date(a.timestamp).getTime();
  });
}

export function computeSummaryMetrics(events: HTFEvent[]): ScannerSummaryMetrics {
  const highBreaks = events.filter(
    (e) => e.referenceType === 'HIGH'
  ).length;
  const lowBreaks = events.filter(
    (e) => e.referenceType === 'LOW'
  ).length;

  // A cluster is one symbol with active events on at least two timeframes.
  const timeframesBySymbol = new Map<string, Set<string>>();
  events.forEach((event) => {
    const symbol = event.symbol?.trim().toUpperCase();
    if (!symbol) return;
    const timeframes = timeframesBySymbol.get(symbol) ?? new Set<string>();
    timeframes.add(event.timeframe);
    timeframesBySymbol.set(symbol, timeframes);
  });
  const activeClustersCount = Array.from(timeframesBySymbol.values()).filter((timeframes) => timeframes.size >= 2).length;

  // Distinct markets monitored
  const marketSet = new Set<string>();
  events.forEach((e) => { if (e.symbol) marketSet.add(e.symbol); });

  return {
    activeEventsCount: events.length,
    highBreaksCount: highBreaks,
    lowBreaksCount: lowBreaks,
    activeClustersCount,
    marketsMonitoredCount: marketSet.size,
  };
}
