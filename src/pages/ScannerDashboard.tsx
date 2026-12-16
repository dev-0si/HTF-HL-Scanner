import React, { useState, useEffect, useMemo, useRef } from 'react';
import {
  filterAndSortEvents,
  computeSummaryMetrics,
} from '../services/scannerFilterService';
import { useScannerStore } from '../store/useScannerStore';
import { CompactSummary } from '../components/CompactSummary';
import { MainControlFilter } from '../components/MainControlFilter';
import { ScannerTable } from '../components/ScannerTable';
import { EventDetailDrawer } from '../components/EventDetailDrawer';
import type { HTFEvent } from '../types/scanner';

export const ScannerDashboard: React.FC = () => {
  // Zustand store state & actions
  const events = useScannerStore((s) => s.events);
  const eventOrderVersion = useScannerStore((s) => s.eventOrderVersion);
  const isInitialDataLoaded = useScannerStore((s) => s.isInitialDataLoaded);
  const filters = useScannerStore((s) => s.filters);
  const selectedEventId = useScannerStore((s) => s.selectedEventId);
  const isDrawerOpen = useScannerStore((s) => s.isDrawerOpen);
  const updateFilter = useScannerStore((s) => s.updateFilter);
  const loadThresholdSettings = useScannerStore((s) => s.loadThresholdSettings);
  const setLiveEvents = useScannerStore((s) => s.setLiveEvents);
  const setFxEvents = useScannerStore((s) => s.setFxEvents);
  const setLiveClusters = useScannerStore((s) => s.setLiveClusters);
  const resetFilters = useScannerStore((s) => s.resetFilters);
  const selectEvent = useScannerStore((s) => s.selectEvent);
  const closeDrawer = useScannerStore((s) => s.closeDrawer);
  const togglePin = useScannerStore((s) => s.togglePin);

  const [isRefreshing, setIsRefreshing] = useState<boolean>(false);
  const [fxHealth, setFxHealth] = useState<{ status: string; instrumentCount: number; quotedInstrumentCount: number; lastMessageAt: string | null; lastError: string | null } | null>(null);
  const [selectedClusterCounts, setSelectedClusterCounts] = useState<number[]>([2, 3, 4, 5, 6]);
  const refreshInFlightRef = useRef(false);

  useEffect(() => {
    void loadThresholdSettings();
  }, [loadThresholdSettings]);

  useEffect(() => {
    if (filters.market !== 'Forex') return;
    let active = true;
    const refresh = () => fetch('/api/v1/fx/feed-health').then((response) => response.ok ? response.json() : null)
      .then((value) => { if (active && value) setFxHealth(value); })
      .catch(() => { if (active) setFxHealth(null); });
    void refresh();
    const timer = window.setInterval(() => { void refresh(); }, 5000);
    return () => { active = false; window.clearInterval(timer); };
  }, [filters.market]);

  // FX history recovery can finish after the initial dashboard state load.
  // Refresh persisted FX cross events while the Forex market view is open.
  useEffect(() => {
    if (filters.market !== 'Forex') return;
    let active = true;
    const refresh = () => fetch('/api/v1/fx/scanner/state')
      .then((response) => response.ok ? response.json() as Promise<{ events?: unknown }> : null)
      .then((state) => { if (active && state) setFxEvents(state.events); })
      .catch(() => undefined);
    void refresh();
    const timer = window.setInterval(() => { void refresh(); }, 5000);
    return () => { active = false; window.clearInterval(timer); };
  }, [filters.market, setFxEvents]);

  // Client-side filtering & sorting per PRD Section 7 & Section 22
  const eventById = useMemo(() => new Map(events.map((event) => [event.id, event])), [events]);
  const filteredEventIds = useMemo(
    () => filterAndSortEvents(events, filters).map((event) => event.id),
    [eventOrderVersion, filters],
  );
  const filteredEvents = useMemo(
    () => filteredEventIds.map((id) => eventById.get(id)).filter((event): event is HTFEvent => Boolean(event)),
    [filteredEventIds, eventById],
  );

  // One visible row per instrument/timeframe; when both sides cross in one
  // candle, the event detected most recently is the displayed cross.
  const displayedEventIds = useMemo(() => {
    const latestByInstrumentTimeframe = new Map<string, string>();
    for (const id of filteredEventIds) {
      const event = eventById.get(id);
      if (!event) continue;
      const key = `${event.instrumentId ?? event.symbol ?? event.id}|${event.timeframe}`;
      const previousId = latestByInstrumentTimeframe.get(key);
      const previous = previousId ? eventById.get(previousId) : undefined;
      const eventAgeMs = event.age ? Date.parse(event.age) : NaN;
      const previousAgeMs = previous?.age ? Date.parse(previous.age) : NaN;
      if (!previous || (Number.isFinite(eventAgeMs) && (!Number.isFinite(previousAgeMs) || eventAgeMs >= previousAgeMs))) {
        latestByInstrumentTimeframe.set(key, id);
      }
    }
    return Array.from(latestByInstrumentTimeframe.values());
  }, [filteredEventIds, eventOrderVersion]);
  const displayedEvents = useMemo(
    () => displayedEventIds.map((id) => eventById.get(id)).filter((event): event is HTFEvent => Boolean(event)),
    [displayedEventIds, eventById],
  );

  // Summary totals follow the selected market tab, independent of the table's
  // other filters (timeframe, search, event type, and thresholds).
  const summaryEvents = useMemo(() => {
    if (filters.market === 'Forex') return events.filter((event) => event.market === 'Forex');
    if (filters.market === 'Crypto') return events.filter((event) => event.market === 'Crypto Perps');
    return events;
  }, [events, filters.market]);
  const summaryMetrics = useMemo(() => computeSummaryMetrics(summaryEvents), [summaryEvents]);

  const forexEventCount = events.filter((event) => event.market === 'Forex').length;
  const forexEmptyState = filters.market !== 'Forex' ? undefined : fxHealth?.status === 'SUBSCRIBED'
    ? forexEventCount === 0
      ? {
          title: 'No active Forex events',
          description: `Tiingo is streaming ${fxHealth.quotedInstrumentCount}/${fxHealth.instrumentCount} instruments. No current FX price has crossed a supported reference level.`,
        }
      : {
          title: 'No Forex events match these filters',
          description: `${forexEventCount} active FX event${forexEventCount === 1 ? '' : 's'} exist; adjust the timeframe, side, or search filters to see them.`,
        }
    : {
        title: fxHealth ? `Forex feed ${fxHealth.status.toLowerCase()}` : 'Checking the Forex feed',
        description: fxHealth?.lastError ?? 'FX events may be unavailable until the Tiingo feed is connected.',
      };

  // The currently selected event
  const selectedEvent = useMemo(() => {
    if (!isDrawerOpen || !selectedEventId) return null;
    return (
      filteredEvents.find((e) => e.id === selectedEventId) ||
      events.find((e) => e.id === selectedEventId) ||
      null
    );
  }, [isDrawerOpen, selectedEventId, filteredEvents, events]);

  // Manual status refresh uses one bulk ticker snapshot, then reloads stored scanner state.
  const handleRefresh = async () => {
    if (refreshInFlightRef.current) return;
    refreshInFlightRef.current = true;
    const startedAt = Date.now();
    const controller = new AbortController();
    const timeoutId = window.setTimeout(() => controller.abort(), 20_000);
    setIsRefreshing(true);
    try {
      const response = await fetch('/api/v1/scanner/refresh', {
        method: 'POST',
        signal: controller.signal,
      });
      if (!response.ok) throw new Error(`Refresh failed (${response.status})`);
      const state = await response.json() as {
        events?: unknown;
        clusters?: unknown;
        statusRefresh?: unknown;
      };
      setLiveEvents(state.events);
      setLiveClusters(state.clusters);
      console.info('[Scanner] manual refresh response', {
        durationMs: Date.now() - startedAt,
        status: response.status,
        statusRefresh: state.statusRefresh,
      });
    } catch (error) {
      console.error('[Scanner] manual refresh failed', {
        durationMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : String(error),
      });
    } finally {
      window.clearTimeout(timeoutId);
      refreshInFlightRef.current = false;
      setIsRefreshing(false);
    }
  };

  return (
    <div className="flex-1 flex flex-col h-full overflow-hidden bg-[#0B1F3A]">
      {/* 1. Compact Summary (Active Events, Clusters, Markets as small metrics, no large KPI cards) */}
      <CompactSummary metrics={summaryMetrics} />

      {/* 2. Controls Row + More Filters (Collapsible section expanding downward) */}
      <MainControlFilter
        filters={filters}
        onChangeFilter={updateFilter}
        selectedClusterCounts={selectedClusterCounts}
        onChangeClusterCounts={setSelectedClusterCounts}
      />
      {filters.market === 'Forex' && (
        <div className="px-4 py-1 text-[11px] text-[#8d90a0]" role="status">
          Tiingo FX: {fxHealth?.status ?? 'UNAVAILABLE'} · {fxHealth?.quotedInstrumentCount ?? 0}/{fxHealth?.instrumentCount ?? 29} pairs quoted
          {fxHealth?.lastMessageAt ? ` · latest message ${new Date(fxHealth.lastMessageAt).toLocaleTimeString()}` : ''}
          {fxHealth?.lastError ? ` · ${fxHealth.lastError}` : ''}
        </div>
      )}

      {/* 4. Results Table with Event Detail Drawer */}
      <div className="flex-1 flex overflow-hidden relative">
        <div className="flex-1 flex overflow-hidden">
          <ScannerTable
            events={displayedEvents}
            selectedClusterCounts={selectedClusterCounts}
             isLoading={!isInitialDataLoaded}
            selectedEventId={isDrawerOpen ? selectedEventId : null}
            onSelectEvent={(evt) => selectEvent(evt)}
            onTogglePin={togglePin}
            onResetFilters={resetFilters}
            onRefresh={handleRefresh}
            isRefreshing={isRefreshing}
            emptyState={forexEmptyState}
          />
        </div>

        {/* 5. Event Detail Drawer */}
        {isDrawerOpen && selectedEvent && (
          <EventDetailDrawer
            event={selectedEvent}
            events={filteredEvents}
            onSelectEvent={(evt) => selectEvent(evt)}
            onClose={closeDrawer}
            onTogglePin={togglePin}
          />
        )}
      </div>
    </div>
  );
};
