import { create } from 'zustand';
import {
  HTFEvent,
  ScannerFilterState,
  SortColumn,
  SortDirection,
  ActiveFilterChipItem,
} from '../types/scanner';
import {
  DEFAULT_FILTERS,
  saveTimeframe,
} from '../services/scannerFilterService';
import {
  normalizeServerEvents,
  reduceLiveEvents,
  ScannerEventMessage,
} from './liveEventState';
import {
  LiveCluster,
  LiveClusterMessage,
  normalizeLiveClusters,
  reduceLiveClusters,
} from './liveClusterState';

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
  clusters: LiveCluster[];
  clusterCount: number;
  filters: ScannerFilterState;
  activeChips: ActiveFilterChipItem[];
  sortColumn: SortColumn | null;
  sortDirection: SortDirection;
  selectedEventId: string | null;
  isDrawerOpen: boolean;

  // Actions
  setEvents: (events: HTFEvent[]) => void;
  setLiveEvents: (events: unknown) => void;
  applyLiveEventMessage: (message: ScannerEventMessage) => void;
  setLiveClusters: (clusters: unknown) => void;
  applyLiveClusterMessage: (message: LiveClusterMessage) => void;
  startClusterFeed: () => void;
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

let liveFeedStarted = false;

export const useScannerStore = create<ScannerStoreState>((set, get) => ({
  events: [],
  clusters: [],
  clusterCount: 0,
  filters: DEFAULT_FILTERS,
  activeChips: computeActiveChips(DEFAULT_FILTERS),
  sortColumn: null,
  sortDirection: 'default',
  selectedEventId: null,
  isDrawerOpen: false,

  setEvents: (events) => set({ events }),

  setLiveEvents: (events) => set({ events: normalizeServerEvents(events) }),

  applyLiveEventMessage: (message) => {
    set({ events: reduceLiveEvents(get().events, message) });
  },

  setLiveClusters: (clusters) => {
    const nextClusters = normalizeLiveClusters(clusters);
    set({ clusters: nextClusters, clusterCount: nextClusters.length });
  },

  applyLiveClusterMessage: (message) => {
    const nextClusters = reduceLiveClusters(get().clusters, message);
    set({ clusters: nextClusters, clusterCount: nextClusters.length });
  },

  startClusterFeed: () => {
    if (liveFeedStarted || typeof window === 'undefined') return;
    liveFeedStarted = true;

    const connectWebSocket = () => {
      const socketUrl = new URL('/api/v1/ws', window.location.href);
      socketUrl.protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
      const socket = new WebSocket(socketUrl);
      socket.onmessage = (event) => {
        try {
          const message = JSON.parse(String(event.data)) as {
            type: string;
            payload: Record<string, unknown>;
          };
          if (message.type === 'EVENT_CREATED' || message.type === 'EVENT_UPDATED' || message.type === 'EVENT_REMOVED') {
            get().applyLiveEventMessage(message as unknown as ScannerEventMessage);
          } else if (
            message.type === 'CLUSTER_CREATED' ||
            message.type === 'CLUSTER_UPDATED' ||
            message.type === 'CLUSTER_REMOVED'
          ) {
            get().applyLiveClusterMessage(message as LiveClusterMessage);
          }
        } catch {
          // Ignore malformed websocket messages.
        }
      };
      socket.onclose = () => {
        window.setTimeout(connectWebSocket, 1000);
      };
    };

    void fetch('/api/v1/scanner/state')
      .then(async (response) => {
        if (!response.ok) return;
        const state = (await response.json()) as { events?: unknown; clusters?: unknown };
        get().setLiveEvents(state.events);
        get().setLiveClusters(state.clusters);
      })
      .catch(() => undefined)
      .finally(connectWebSocket);
  },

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

  runSimulatedTick: () => undefined,
}));

if (typeof window !== 'undefined') {
  useScannerStore.getState().startClusterFeed();
}
