import { create } from 'zustand';
import {
  HTFEvent,
  ScannerFilterState,
  SortColumn,
  SortDirection,
  PRESET_THRESHOLD_VALUES,
} from '../types/scanner';
import {
  DEFAULT_FILTERS,
  saveTimeframe,
  loadThresholdSettings as fetchThresholdSettings,
  saveThresholdSettings,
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

interface ScannerStoreState {
  // Core scanner state
  events: HTFEvent[];
  isInitialDataLoaded: boolean;
  clusters: LiveCluster[];
  clusterCount: number;
  filters: ScannerFilterState;
  thresholdSettingsLoaded: boolean;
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
  loadThresholdSettings: () => Promise<void>;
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

function getThresholdValue(enabled: boolean, preset: string, custom: number, defaultThreshold: number): number | null {
  if (!enabled) return null;
  const value = preset === 'Custom' ? custom : (PRESET_THRESHOLD_VALUES[preset] ?? defaultThreshold);
  return Number.isFinite(value) && value > 0 ? value : null;
}

export const useScannerStore = create<ScannerStoreState>((set, get) => ({
  events: [],
  isInitialDataLoaded: false,
  clusters: [],
  clusterCount: 0,
  filters: DEFAULT_FILTERS,
  thresholdSettingsLoaded: false,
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

    void fetch('/api/v1/scanner/state')
      .then(async (response) => {
        if (!response.ok) return;
        const state = (await response.json()) as { events?: unknown; clusters?: unknown };
        get().setLiveEvents(state.events);
        get().setLiveClusters(state.clusters);
      })
      .catch(() => undefined)
      .finally(() => {
        set({ isInitialDataLoaded: true });
      });
  },

  loadThresholdSettings: async () => {
    if (get().thresholdSettingsLoaded) return;
    try {
      const settings = await fetchThresholdSettings();
      const current = get().filters;
      set({
        filters: {
          ...current,
          liquidityEnabled: settings.liquidityThreshold !== null,
          liquidityThreshold: settings.liquidityThreshold ?? 0,
          liquidityPreset: 'Custom',
          liquidityCustom: settings.liquidityThreshold ?? 0,
          oiEnabled: settings.oiThreshold !== null,
          oiThreshold: settings.oiThreshold ?? 0,
          oiPreset: 'Custom',
          oiCustom: settings.oiThreshold ?? 0,
          turnoverEnabled: settings.turnoverThreshold !== null,
          turnoverThreshold: settings.turnoverThreshold ?? 0,
          turnoverPreset: 'Custom',
          turnoverCustom: settings.turnoverThreshold ?? 0,
        },
        thresholdSettingsLoaded: true,
      });
    } catch (error) {
      console.error('[Settings] Threshold load failed:', error);
      set({ thresholdSettingsLoaded: true });
    }
  },

  updateFilter: (updated) => {
    if (updated.timeframe !== undefined) {
      saveTimeframe(updated.timeframe);
    }
    const nextFilters = { ...get().filters, ...updated };
    set({
      filters: nextFilters,
    });
    const thresholdKeys = [
      'liquidityEnabled', 'liquidityPreset', 'liquidityCustom', 'liquidityThreshold',
      'oiEnabled', 'oiPreset', 'oiCustom', 'oiThreshold',
      'turnoverEnabled', 'turnoverPreset', 'turnoverCustom', 'turnoverThreshold',
    ];
    if (get().thresholdSettingsLoaded && thresholdKeys.some((key) => key in updated)) {
      saveThresholdSettings({
        liquidityThreshold: getThresholdValue(nextFilters.liquidityEnabled, nextFilters.liquidityPreset, nextFilters.liquidityCustom, nextFilters.liquidityThreshold),
        oiThreshold: getThresholdValue(nextFilters.oiEnabled, nextFilters.oiPreset, nextFilters.oiCustom, nextFilters.oiThreshold),
        turnoverThreshold: getThresholdValue(nextFilters.turnoverEnabled, nextFilters.turnoverPreset, nextFilters.turnoverCustom, nextFilters.turnoverThreshold),
      });
    }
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
    });
    if (get().thresholdSettingsLoaded) {
      saveThresholdSettings({ liquidityThreshold: null, oiThreshold: null, turnoverThreshold: null });
    }
  },

  removeSingleFilter: (key, defaultValue) => {
    if (key === 'timeframe') {
      saveTimeframe('ALL');
    }
    const nextFilters = { ...get().filters, [key]: defaultValue };
    set({
      filters: nextFilters,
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

