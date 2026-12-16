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
  reduceLiveEventUpdates,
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
  eventOrderVersion: number;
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
  setCryptoEvents: (events: unknown) => void;
  setFxEvents: (events: unknown) => void;
  applyLiveEventMessage: (message: ScannerEventMessage) => void;
  queueLiveEventUpdate: (message: ScannerEventMessage) => void;
  setLiveClusters: (clusters: unknown) => void;
  applyLiveClusterMessage: (message: LiveClusterMessage) => void;
  startClusterFeed: () => void;
  startLivePriceFeed: () => void;
  updateFilter: (updated: Partial<ScannerFilterState>) => void;
  loadThresholdSettings: () => Promise<void>;
  resetFilters: () => void;
  removeSingleFilter: (key: keyof ScannerFilterState, defaultValue: any) => void;
  cycleSort: (col: SortColumn) => void;
  selectEvent: (event: HTFEvent | null) => void;
  closeDrawer: () => void;
  togglePin: (eventId: string, e?: React.MouseEvent) => void;
}

let liveFeedStarted = false;
let livePriceSocket: WebSocket | null = null;
let livePriceVisibilityHandler: (() => void) | null = null;
let livePriceReconnectTimer: number | null = null;
let livePriceSocketOpenCount = 0;
let livePriceSocketReconnectCount = 0;
let livePriceSocketCloseCount = 0;
let priceDiagReceivedCount = 0;
let priceDiagReceivedLastLoggedAt = 0;
const pendingLiveEventUpdates = new Map<string, ScannerEventMessage>();
let liveEventFlushFrame: number | null = null;
let liveEventMetricsTimer: number | null = null;
let liveEventMessagesReceived = 0;
let liveEventFlushes = 0;
let liveEventFlushDurationMs = 0;
let priceDiagLastMessageAt: string | null = null;
let priceDiagFirstMessageLogged = false;
const priceDiagMessageTypeCounts = new Map<string, number>();
const priceDiagMessageTypeLastLoggedAt = new Map<string, number>();

function logPriceDiagClientMessageType(type: string): void {
  const nowMs = Date.now();
  const count = (priceDiagMessageTypeCounts.get(type) ?? 0) + 1;
  priceDiagMessageTypeCounts.set(type, count);
  if (nowMs - (priceDiagMessageTypeLastLoggedAt.get(type) ?? 0) >= 5000) {
    console.log(`[PriceDiag] client_message_type type=${type} count_5s=${count}`);
    priceDiagMessageTypeCounts.set(type, 0);
    priceDiagMessageTypeLastLoggedAt.set(type, nowMs);
  }
}

function closeLivePriceSocket(): void {
  if (!livePriceSocket) return;
  const socket = livePriceSocket;
  livePriceSocket = null;
  socket.close();
}

function stopLivePriceFeed(): void {
  if (livePriceReconnectTimer !== null) {
    window.clearTimeout(livePriceReconnectTimer);
    livePriceReconnectTimer = null;
  }
  if (livePriceVisibilityHandler) {
    document.removeEventListener('visibilitychange', livePriceVisibilityHandler);
    livePriceVisibilityHandler = null;
  }
  closeLivePriceSocket();
}

function connectLivePriceSocket(get: () => ScannerStoreState): void {
  if (typeof window === 'undefined' || document.hidden || !livePriceVisibilityHandler || livePriceSocket) return;
  if (livePriceReconnectTimer !== null) {
    window.clearTimeout(livePriceReconnectTimer);
    livePriceReconnectTimer = null;
  }
  const socketUrl = new URL('/api/v1/ws', window.location.href);
  socketUrl.protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  const socket = new WebSocket(socketUrl);
  livePriceSocket = socket;
  priceDiagFirstMessageLogged = false;
  socket.addEventListener('open', () => {
    if (livePriceSocketOpenCount > 0) livePriceSocketReconnectCount += 1;
    livePriceSocketOpenCount += 1;
    console.warn(`[PriceDiag] client_ws_open url=${socket.url} readyState=${socket.readyState} open_count=${livePriceSocketOpenCount} reconnect_count=${livePriceSocketReconnectCount} at=${new Date().toISOString()}`);
  });
  socket.addEventListener('message', (event) => {
    if (!priceDiagFirstMessageLogged) { priceDiagFirstMessageLogged = true; console.log(`[PriceDiag] client_ws_first_message_after_open dataType=${typeof event.data} at=${new Date().toISOString()}`); }
    try {
      const message = JSON.parse(String(event.data)) as Record<string, unknown>;
      logPriceDiagClientMessageType(typeof message.type === 'string' ? message.type : 'unknown');
      if (typeof message.payload !== 'object' || message.payload === null || Array.isArray(message.payload)) return;
      if (message.type === 'EVENT_CREATED') {
        get().applyLiveEventMessage({ type: 'EVENT_CREATED', payload: message.payload as Record<string, unknown> });
        return;
      }
      if (message.type !== 'EVENT_UPDATED') return;
      priceDiagReceivedCount += 1; priceDiagLastMessageAt = new Date().toISOString(); if (Date.now() - priceDiagReceivedLastLoggedAt >= 5000) { priceDiagReceivedLastLoggedAt = Date.now(); console.log(`[PriceDiag] client_event_updated_received count=${priceDiagReceivedCount} last_message_at=${priceDiagLastMessageAt}`); }
      get().queueLiveEventUpdate({ type: 'EVENT_UPDATED', payload: message.payload as Record<string, unknown> });
    } catch {
      logPriceDiagClientMessageType('invalid_json');
      // Ignore malformed or unrelated WebSocket messages.
    }
  });
  socket.addEventListener('close', (event) => {
    livePriceSocketCloseCount += 1;
    console.warn(`[PriceDiag] client_ws_close code=${event.code} reason=${event.reason} wasClean=${event.wasClean} open_count=${livePriceSocketOpenCount} reconnect_count=${livePriceSocketReconnectCount} close_count=${livePriceSocketCloseCount} at=${new Date().toISOString()}`);
    if (livePriceSocket === socket) {
      livePriceSocket = null;
      if (livePriceVisibilityHandler && !document.hidden) {
        livePriceReconnectTimer = window.setTimeout(() => {
          livePriceReconnectTimer = null;
          connectLivePriceSocket(get);
        }, 1000);
      }
    }
  });
  socket.addEventListener('error', () => { console.warn(`[PriceDiag] client_ws_error url=${socket.url} readyState=${socket.readyState} at=${new Date().toISOString()}`); socket.close(); });
}

function getThresholdValue(enabled: boolean, preset: string, custom: number, defaultThreshold: number): number | null {
  if (!enabled) return null;
  const value = preset === 'Custom' ? custom : (PRESET_THRESHOLD_VALUES[preset] ?? defaultThreshold);
  return Number.isFinite(value) && value > 0 ? value : null;
}

export const useScannerStore = create<ScannerStoreState>((set, get) => ({
  events: [],
  eventOrderVersion: 0,
  isInitialDataLoaded: false,
  clusters: [],
  clusterCount: 0,
  filters: DEFAULT_FILTERS,
  thresholdSettingsLoaded: false,
  sortColumn: null,
  sortDirection: 'default',
  selectedEventId: null,
  isDrawerOpen: false,

  setEvents: (events) => set((state) => ({ events, eventOrderVersion: state.eventOrderVersion + 1 })),

  setLiveEvents: (events) => set((state) => ({ events: normalizeServerEvents(events), eventOrderVersion: state.eventOrderVersion + 1 })),
  setCryptoEvents: (events) => set((state) => {
    const cryptoEvents = normalizeServerEvents(events).filter((event) => event.market === 'Crypto Perps');
    return {
      events: [...state.events.filter((event) => event.market !== 'Crypto Perps'), ...cryptoEvents],
      eventOrderVersion: state.eventOrderVersion + 1,
    };
  }),
  setFxEvents: (events) => set((state) => {
    const fxEvents = normalizeServerEvents(events).filter((event) => event.market === 'Forex');
    return { events: [...state.events.filter((event) => event.market !== 'Forex'), ...fxEvents], eventOrderVersion: state.eventOrderVersion + 1 };
  }),

  applyLiveEventMessage: (message) => {
    const currentEvents = get().events;
    const eventId = typeof message.payload.event_id === 'string' ? message.payload.event_id : null;
    if (message.type === 'EVENT_CREATED' && eventId && currentEvents.some((event) => event.id === eventId)) return;
    const events = reduceLiveEvents(currentEvents, message);
    const nextEvents = message.type === 'EVENT_CREATED' && eventId
      ? events.map((event) => event.id === eventId ? { ...event, newUntil: Date.now() + 15_000 } : event)
      : events;
    set((state) => ({ events: nextEvents, ...(message.type !== 'EVENT_UPDATED' ? { eventOrderVersion: state.eventOrderVersion + 1 } : {}) }));
  },

  queueLiveEventUpdate: (message) => {
    const eventId = typeof message.payload.event_id === 'string' ? message.payload.event_id : null;
    if (message.type !== 'EVENT_UPDATED' || !eventId) return;
    pendingLiveEventUpdates.set(eventId, message);
    liveEventMessagesReceived += 1;
    if (liveEventFlushFrame === null) {
      liveEventFlushFrame = window.requestAnimationFrame(() => {
        liveEventFlushFrame = null;
        if (pendingLiveEventUpdates.size === 0) return;
        const batch = Array.from(pendingLiveEventUpdates.values());
        pendingLiveEventUpdates.clear();
        const startedAt = Date.now();
        const currentEvents = get().events;
        const nextEvents = reduceLiveEventUpdates(currentEvents, batch);
        if (nextEvents !== currentEvents) set({ events: nextEvents });
        liveEventFlushDurationMs += Date.now() - startedAt;
        liveEventFlushes += 1;
      });
    }
    if (liveEventMetricsTimer === null) {
      liveEventMetricsTimer = window.setInterval(() => {
        const averageFlushMs = liveEventFlushes > 0 ? liveEventFlushDurationMs / liveEventFlushes : 0;
        console.info(`[Scanner] live_update_batch messages_received=${liveEventMessagesReceived} flushes=${liveEventFlushes} avg_flush_ms=${averageFlushMs.toFixed(2)}`);
        liveEventMessagesReceived = 0;
        liveEventFlushes = 0;
        liveEventFlushDurationMs = 0;
      }, 5000);
    }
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

    const startedAt = Date.now();
    console.info('[Scanner] state_load_start', { urls: ['/api/v1/scanner/state', '/api/v1/fx/scanner/state'], status: 'pending', count: get().events.length });
    const loadCryptoState = async () => {
      const response = await fetch('/api/v1/scanner/state');
      if (!response.ok) throw new Error(`Scanner state request failed (${response.status})`);
      const state = await response.json() as { events?: unknown; clusters?: unknown };
      get().setCryptoEvents(state.events);
      get().setLiveClusters(state.clusters);
      return response.status;
    };
    const retryCryptoState = () => {
      window.setTimeout(() => {
        void loadCryptoState().catch((error) => {
          console.error('[Scanner] crypto state retry failed', {
            error: error instanceof Error ? error.message : String(error),
          });
          retryCryptoState();
        });
      }, 15_000);
    };
    const scannerStateRequest = loadCryptoState();
    const fxStateRequest = fetch('/api/v1/fx/scanner/state').then(async (response) => {
      if (!response.ok) throw new Error(`FX scanner state request failed (${response.status})`);
      const fxState = await response.json() as { events?: unknown };
      get().setFxEvents(fxState.events);
      return response.status;
    });
    void Promise.allSettled([scannerStateRequest, fxStateRequest])
      .then(([scannerResult, fxResult]) => {
        for (const [market, result] of [['scanner', scannerResult], ['FX', fxResult]] as const) {
          if (result.status === 'rejected') {
            console.error(`[Scanner] ${market} state_load_error`, {
              count: get().events.length,
              durationMs: Date.now() - startedAt,
              error: result.reason instanceof Error ? result.reason.message : String(result.reason),
            });
            if (market === 'scanner') retryCryptoState();
          }
        }
        console.info('[Scanner] state_load_end', {
          scannerStatus: scannerResult.status === 'fulfilled' ? scannerResult.value : null,
          fxStatus: fxResult.status === 'fulfilled' ? fxResult.value : null,
          count: get().events.length,
          durationMs: Date.now() - startedAt,
        });
      })
      .finally(() => {
        set({ isInitialDataLoaded: true });
      });
  },

  startLivePriceFeed: () => {
    if (typeof window === 'undefined') return;
    if (livePriceVisibilityHandler) {
      connectLivePriceSocket(get);
      return;
    }
    stopLivePriceFeed();
    livePriceVisibilityHandler = () => {
      if (document.hidden) closeLivePriceSocket();
      else connectLivePriceSocket(get);
    };
    document.addEventListener('visibilitychange', livePriceVisibilityHandler);
    connectLivePriceSocket(get);
  },

  loadThresholdSettings: async () => {
    if (get().thresholdSettingsLoaded) return;
    try {
      const settings = await fetchThresholdSettings();
      const current = get().filters;
      set({
        filters: {
          ...current,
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
      'oiEnabled', 'oiPreset', 'oiCustom', 'oiThreshold',
      'turnoverEnabled', 'turnoverPreset', 'turnoverCustom', 'turnoverThreshold',
    ];
    if (get().thresholdSettingsLoaded && thresholdKeys.some((key) => key in updated)) {
      saveThresholdSettings({
        oiThreshold: getThresholdValue(nextFilters.oiEnabled, nextFilters.oiPreset, nextFilters.oiCustom, nextFilters.oiThreshold),
        turnoverThreshold: getThresholdValue(nextFilters.turnoverEnabled, nextFilters.turnoverPreset, nextFilters.turnoverCustom, nextFilters.turnoverThreshold),
      });
    }
  },

  resetFilters: () => {
    saveTimeframe('ALL');
    const nextFilters: ScannerFilterState = {
      ...DEFAULT_FILTERS,
      timeframe: 'ALL',
    };
    set({
      filters: nextFilters,
    });
    if (get().thresholdSettingsLoaded) {
      saveThresholdSettings({ oiThreshold: null, turnoverThreshold: null });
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
      const current = get();
      if (current.isDrawerOpen && current.selectedEventId === event.id) {
        set({ selectedEventId: null, isDrawerOpen: false });
      } else {
        set({ selectedEventId: event.id, isDrawerOpen: true });
      }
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
      eventOrderVersion: state.eventOrderVersion + 1,
    }));
  },

}));

if (typeof window !== 'undefined') {
  useScannerStore.getState().startClusterFeed();
  useScannerStore.getState().startLivePriceFeed();
}

