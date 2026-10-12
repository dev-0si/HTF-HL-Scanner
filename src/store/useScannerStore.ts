import { create } from 'zustand';
import {
  HTFEvent,
  ScannerFilterState,
  SortColumn,
  SortDirection,
  ActiveFilterChipItem,
} from '../types/scanner';
import {
  INITIAL_MOCK_EVENTS,
  generateSimulatedEvent,
} from '../services/mockScannerData';
import {
  DEFAULT_FILTERS,
  saveTimeframe,
} from '../services/scannerFilterService';

export function computeActiveChips(filters: ScannerFilterState): ActiveFilterChipItem[] {
  const activeChips: ActiveFilterChipItem[] = [];

  if (filters.searchQuery.trim()) {
    activeChips.push({
      id: 'search',
      label: `"${filters.searchQuery}"`,
      key: 'searchQuery',
      def: '',
    });
  }

  if (filters.market !== 'ALL') {
    activeChips.push({
      id: 'market',
      label: `Market: ${filters.market}`,
      key: 'market',
      def: 'ALL',
    });
  }

  if (filters.eventType !== 'ALL') {
    activeChips.push({
      id: 'eventType',
      label: `Event: ${filters.eventType}`,
      key: 'eventType',
      def: 'ALL',
    });
  }

  if (filters.timeframe !== 'ALL') {
    activeChips.push({
      id: 'timeframe',
      label: `TF: ${filters.timeframe}`,
      key: 'timeframe',
      def: 'ALL',
    });
  }

  if (!filters.systemSafetyEnabled) {
    activeChips.push({
      id: 'safety',
      label: 'Safety: Disabled ⚠️',
      key: 'systemSafetyEnabled',
      def: true,
    });
  }

  if (!filters.turnoverEnabled) {
    activeChips.push({
      id: 'turnover',
      label: 'Turnover: Disabled',
      key: 'turnoverEnabled',
      def: true,
    });
  } else if (filters.turnoverPreset !== '$1M+') {
    activeChips.push({
      id: 'turnover',
      label: `Turnover > ${
        filters.turnoverPreset === 'Custom'
          ? `$${filters.turnoverCustom.toLocaleString()}`
          : filters.turnoverPreset
      }`,
      key: 'turnoverPreset',
      def: '$1M+',
    });
  }

  if (!filters.oiEnabled) {
    activeChips.push({
      id: 'oi',
      label: 'OI: Disabled',
      key: 'oiEnabled',
      def: true,
    });
  } else if (filters.oiPreset !== '$1M+') {
    activeChips.push({
      id: 'oi',
      label: `OI > ${
        filters.oiPreset === 'Custom'
          ? `$${filters.oiCustom.toLocaleString()}`
          : filters.oiPreset
      }`,
      key: 'oiPreset',
      def: '$1M+',
    });
  }

  if (filters.qualificationMode === 'AND') {
    activeChips.push({
      id: 'qualification',
      label: 'Mode: Strict (AND)',
      key: 'qualificationMode',
      def: 'OR',
    });
  }

  if (filters.ranking !== 'relevance') {
    const rankLabel =
      filters.ranking === 'turnover'
        ? 'Highest Turnover'
        : filters.ranking === 'oi'
        ? 'Highest OI'
        : filters.ranking === 'distance'
        ? 'Largest Distance'
        : 'Most Recent';
    activeChips.push({
      id: 'ranking',
      label: `Sort: ${rankLabel}`,
      key: 'ranking',
      def: 'relevance',
    });
  }

  return activeChips;
}

interface ScannerStoreState {
  // Core scanner state
  events: HTFEvent[];
  filters: ScannerFilterState;
  activeChips: ActiveFilterChipItem[];
  sortColumn: SortColumn | null;
  sortDirection: SortDirection;
  selectedEventId: string | null;
  isDrawerOpen: boolean;

  // Actions
  setEvents: (events: HTFEvent[]) => void;
  updateFilter: (updated: Partial<ScannerFilterState>) => void;
  resetFilters: () => void;
  removeSingleFilter: (key: keyof ScannerFilterState, defaultValue: any) => void;
  cycleSort: (col: SortColumn) => void;
  selectEvent: (event: HTFEvent | null) => void;
  closeDrawer: () => void;
  togglePin: (eventId: string, e?: React.MouseEvent) => void;
  updateRelativeTimes: () => void;
  runSimulatedTick: () => void;
}

export const useScannerStore = create<ScannerStoreState>((set, get) => ({
  events: INITIAL_MOCK_EVENTS,
  filters: DEFAULT_FILTERS,
  activeChips: computeActiveChips(DEFAULT_FILTERS),
  sortColumn: null,
  sortDirection: 'default',
  selectedEventId: null,
  isDrawerOpen: false,

  setEvents: (events) => set({ events }),

  updateFilter: (updated) => {
    if (updated.timeframe !== undefined) {
      saveTimeframe(updated.timeframe);
    }
    const nextFilters = { ...get().filters, ...updated };
    set({
      filters: nextFilters,
      activeChips: computeActiveChips(nextFilters),
    });
  },

  resetFilters: () => {
    saveTimeframe('ALL');
    const currentQuality = get().filters.dataQuality;
    const nextFilters: ScannerFilterState = {
      ...DEFAULT_FILTERS,
      timeframe: 'ALL',
      dataQuality: currentQuality,
    };
    set({
      filters: nextFilters,
      activeChips: computeActiveChips(nextFilters),
    });
  },

  removeSingleFilter: (key, defaultValue) => {
    if (key === 'timeframe') {
      saveTimeframe('ALL');
    }
    const nextFilters = { ...get().filters, [key]: defaultValue };
    set({
      filters: nextFilters,
      activeChips: computeActiveChips(nextFilters),
    });
  },

  cycleSort: (col) => {
    const { sortColumn, sortDirection } = get();
    if (sortColumn !== col) {
      set({ sortColumn: col, sortDirection: 'asc' });
    } else {
      if (sortDirection === 'asc') {
        set({ sortDirection: 'desc' });
      } else if (sortDirection === 'desc') {
        set({ sortColumn: null, sortDirection: 'default' });
      } else {
        set({ sortDirection: 'asc' });
      }
    }
  },

  selectEvent: (event) => {
    if (event) {
      set({ selectedEventId: event.id, isDrawerOpen: true });
    } else {
      set({ selectedEventId: null, isDrawerOpen: false });
    }
  },

  closeDrawer: () => {
    set({ selectedEventId: null, isDrawerOpen: false });
  },

  togglePin: (eventId, e) => {
    if (e) e.stopPropagation();
    set((state) => ({
      events: state.events.map((evt) =>
        evt.id === eventId ? { ...evt, isPinned: !evt.isPinned } : evt
      ),
    }));
  },

  updateRelativeTimes: () => {
    set((state) => ({
      events: state.events.map((evt) => {
        const msElapsed = Date.now() - new Date(evt.timestamp).getTime();
        const seconds = Math.floor(msElapsed / 1000);
        let rel = `${seconds}s`;
        if (seconds >= 3600) {
          rel = `${Math.floor(seconds / 3600)}h`;
        } else if (seconds >= 60) {
          rel = `${Math.floor(seconds / 60)}m`;
        }
        return {
          ...evt,
          relativeTime: rel,
          isNewArrival: seconds < 6 ? evt.isNewArrival : false,
        };
      }),
    }));
  },

  runSimulatedTick: () => {
    const { filters } = get();
    if (filters.dataQuality !== 'FRESH') return;

    const actionRoll = Math.random();

    if (actionRoll > 0.72) {
      const candidate = generateSimulatedEvent();

      set((state) => {
        const prev = state.events;
        const existingIndex = prev.findIndex(
          (e) =>
            e.symbol === candidate.symbol &&
            e.timeframe === candidate.timeframe &&
            (e.referenceType === candidate.referenceType ||
              e.referenceLevel === candidate.referenceLevel)
        );

        if (existingIndex !== -1) {
          const existing = prev[existingIndex];
          const updatedPrice = candidate.currentPrice;
          const updatedDelta =
            ((updatedPrice - existing.referenceLevel) / existing.referenceLevel) * 100;

          let updatedType = existing.eventType;
          if (existing.status === 'pending') {
            if (existing.referenceType === 'HIGH') {
              updatedType =
                updatedPrice >= existing.referenceLevel ? 'HIGH BREAK' : 'HIGH SWEEP';
            } else {
              updatedType =
                updatedPrice <= existing.referenceLevel ? 'LOW BREAK' : 'LOW SWEEP';
            }
          }

          const updatedEvent: HTFEvent = {
            ...existing,
            currentPrice: updatedPrice,
            deltaPct: Math.round(updatedDelta * 100) / 100,
            eventType: updatedType,
            recentPrices: [...existing.recentPrices.slice(1), updatedPrice],
            timestamp: new Date().toISOString(),
            relativeTime: '1s',
            isNewArrival: true,
          };

          const nextEvents = [...prev];
          nextEvents[existingIndex] = updatedEvent;
          return { events: nextEvents };
        } else {
          return { events: [candidate, ...prev.slice(0, 24)] };
        }
      });
    } else if (actionRoll > 0.35) {
      set((state) => {
        const prev = state.events;
        const pendingIdx = prev.findIndex((e) => e.status === 'pending');
        if (pendingIdx === -1) return state;

        const evt = prev[pendingIdx];
        let resolvedType = evt.eventType;
        if (evt.referenceType === 'HIGH') {
          resolvedType =
            evt.currentPrice >= evt.referenceLevel ? 'HIGH BREAK' : 'HIGH SWEEP';
        } else {
          resolvedType =
            evt.currentPrice <= evt.referenceLevel ? 'LOW BREAK' : 'LOW SWEEP';
        }

        const confirmedEvent: HTFEvent = {
          ...evt,
          status: 'confirmed',
          eventType: resolvedType,
        };

        const next = [...prev];
        next[pendingIdx] = confirmedEvent;
        return { events: next };
      });
    } else {
      set((state) => ({
        events: state.events.map((e) => {
          if (e.status === 'stale') return e;
          const jitterPct = (Math.random() - 0.48) * 0.0015;
          const newPrice =
            Math.round(e.currentPrice * (1 + jitterPct) * 10000) / 10000;
          const newDelta =
            ((newPrice - e.referenceLevel) / e.referenceLevel) * 100;

          let currentType = e.eventType;
          if (e.status === 'pending') {
            if (e.referenceType === 'HIGH') {
              currentType =
                newPrice >= e.referenceLevel ? 'HIGH BREAK' : 'HIGH SWEEP';
            } else {
              currentType =
                newPrice <= e.referenceLevel ? 'LOW BREAK' : 'LOW SWEEP';
            }
          }

          return {
            ...e,
            currentPrice: newPrice,
            deltaPct: Math.round(newDelta * 100) / 100,
            eventType: currentType,
          };
        }),
      }));
    }
  },
}));
