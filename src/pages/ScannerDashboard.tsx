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
import { AlertTriangle, RefreshCw, WifiOff, ShieldAlert } from 'lucide-react';

export const ScannerDashboard: React.FC = () => {
  // Zustand store state & actions
  const events = useScannerStore((s) => s.events);
  const isInitialDataLoaded = useScannerStore((s) => s.isInitialDataLoaded);
  const filters = useScannerStore((s) => s.filters);
  const thresholdSettingsLoaded = useScannerStore((s) => s.thresholdSettingsLoaded);
  const selectedEventId = useScannerStore((s) => s.selectedEventId);
  const isDrawerOpen = useScannerStore((s) => s.isDrawerOpen);
  const updateFilter = useScannerStore((s) => s.updateFilter);
  const loadThresholdSettings = useScannerStore((s) => s.loadThresholdSettings);
  const setLiveEvents = useScannerStore((s) => s.setLiveEvents);
  const setLiveClusters = useScannerStore((s) => s.setLiveClusters);
  const resetFilters = useScannerStore((s) => s.resetFilters);
  const selectEvent = useScannerStore((s) => s.selectEvent);
  const closeDrawer = useScannerStore((s) => s.closeDrawer);
  const togglePin = useScannerStore((s) => s.togglePin);
  const updateRelativeTimes = useScannerStore((s) => s.updateRelativeTimes);
  const runSimulatedTick = useScannerStore((s) => s.runSimulatedTick);

  const [isReconciling, setIsReconciling] = useState<boolean>(false);
  const reconcileInFlightRef = useRef(false);
  const [isScanning, setIsScanning] = useState(false);
  const scanInFlightRef = useRef(false);
  const [scanMessage, setScanMessage] = useState('');
  const canScan = thresholdSettingsLoaded;

  useEffect(() => {
    void loadThresholdSettings();
  }, [loadThresholdSettings]);

  // Run periodic time ticker
  useEffect(() => {
    const timer = setInterval(updateRelativeTimes, 3000);
    return () => clearInterval(timer);
  }, [updateRelativeTimes]);

  // Realtime market stream updates (active when dataQuality is FRESH)
  useEffect(() => {
    if (filters.dataQuality !== 'FRESH') return;
    const interval = setInterval(runSimulatedTick, 4500);
    return () => clearInterval(interval);
  }, [filters.dataQuality, runSimulatedTick]);

  // Client-side filtering & sorting per PRD Section 7 & Section 22
  const filteredEvents = useMemo(() => {
    const list = filterAndSortEvents(events, filters);
    // When dataQuality is STALE, visibly mark events as stale per PRD Section 28 & design.md Section 19.2
    if (filters.dataQuality === 'STALE') {
      return list.map((evt) => ({ ...evt, status: 'stale' as const }));
    }
    return list;
  }, [events, filters]);

  // One visible row per instrument/timeframe; when both sides cross in one
  // candle, the event detected most recently is the displayed cross.
  const displayedEvents = useMemo(() => {
    const latestByInstrumentTimeframe = new Map<string, (typeof filteredEvents)[number]>();
    for (const event of filteredEvents) {
      const key = `${event.instrumentId ?? event.symbol ?? event.id}|${event.timeframe}`;
      const previous = latestByInstrumentTimeframe.get(key);
      if (!previous || Date.parse(event.timestamp) >= Date.parse(previous.timestamp)) {
        latestByInstrumentTimeframe.set(key, event);
      }
    }
    return Array.from(latestByInstrumentTimeframe.values());
  }, [filteredEvents]);

  // Aggregate metrics computed dynamically
  const summaryMetrics = useMemo(() => {
    return computeSummaryMetrics(events);
  }, [events]);

  // The currently selected event
  const selectedEvent = useMemo(() => {
    if (!isDrawerOpen || !selectedEventId) return null;
    return (
      filteredEvents.find((e) => e.id === selectedEventId) ||
      events.find((e) => e.id === selectedEventId) ||
      null
    );
  }, [isDrawerOpen, selectedEventId, filteredEvents, events]);

  // Manual refresh / reconciliation handler per PRD 22.3 & design.md 10.6
  const handleRefreshReconcile = async () => {
    if (reconcileInFlightRef.current) return;
    reconcileInFlightRef.current = true;
    const startedAt = Date.now();
    const controller = new AbortController();
    const timeoutId = window.setTimeout(() => controller.abort(), 20_000);
    setIsReconciling(true);
    try {
      const response = await fetch('/api/v1/scanner/reconcile', {
        method: 'POST',
        signal: controller.signal,
      });
      if (!response.ok) throw new Error(`Reconcile failed (${response.status})`);
      const state = await response.json() as {
        events?: unknown;
        clusters?: unknown;
        reconcile?: unknown;
      };
      setLiveEvents(state.events);
      setLiveClusters(state.clusters);
      updateFilter({ dataQuality: 'FRESH' });
      console.info('[Scanner] manual reconcile response', {
        durationMs: Date.now() - startedAt,
        status: response.status,
        reconcile: state.reconcile,
      });
    } catch (error) {
      updateFilter({ dataQuality: 'STALE' });
      console.error('[Scanner] manual reconcile failed', {
        durationMs: Date.now() - startedAt,
        error: error instanceof Error ? error.message : String(error),
      });
    } finally {
      window.clearTimeout(timeoutId);
      reconcileInFlightRef.current = false;
      setIsReconciling(false);
    }
  };

  const scanMessageTimeoutRef = useRef<number | null>(null);

  useEffect(() => () => {
    if (scanMessageTimeoutRef.current !== null) {
      window.clearTimeout(scanMessageTimeoutRef.current);
    }
  }, []);

  const handleScan = async () => {
    if (!canScan) {
      setScanMessage('Threshold settings are still loading');
      return;
    }
    if (scanInFlightRef.current) return;
    scanInFlightRef.current = true;
    setIsScanning(true);
    if (scanMessageTimeoutRef.current !== null) {
      window.clearTimeout(scanMessageTimeoutRef.current);
      scanMessageTimeoutRef.current = null;
    }
    setScanMessage('');
    const progressTimer = window.setInterval(async () => {
      try {
        const response = await fetch('/api/v1/scanner/progress');
        if (!response.ok) return;
        const progress = await response.json() as {
          scanning?: boolean;
          stage?: string;
          current?: number;
          total?: number;
          elapsedMs?: number;
        };
        if (!progress.scanning) return;
        const elapsedSeconds = Math.floor((progress.elapsedMs ?? 0) / 1000);
        const elapsed = `${String(Math.floor(elapsedSeconds / 60)).padStart(2, '0')}:${String(elapsedSeconds % 60).padStart(2, '0')}`;
        setScanMessage(`Stage: ${progress.stage}, ${progress.current ?? 0} of ${progress.total ?? 0} symbols, elapsed ${elapsed}`);
      } catch {
        // Progress polling is best-effort; the Scan request remains authoritative.
      }
    }, 100);
    try {
      const response = await fetch('/api/v1/scanner/scan', { method: 'POST' });
      if (response.status === 409) {
        setScanMessage('scan already running');
        return;
      }
      const result = await response.json() as { qualifyingCount?: number; scanned?: number; eventsFound?: number; failed?: number; error?: string };
      const hasSummary = typeof result.scanned === 'number' && typeof result.eventsFound === 'number' && typeof result.failed === 'number';
      const summary = hasSummary
        ? `Qualifying ${result.qualifyingCount ?? 0}; scanned ${result.scanned}; events found ${result.eventsFound}; failed ${result.failed}`
        : '';
      if (!response.ok) {
        throw new Error([summary, result.error || `Scan failed (${response.status})`].filter(Boolean).join(' — '));
      }
      const stateResponse = await fetch('/api/v1/scanner/state');
      if (!stateResponse.ok) throw new Error(`Scanner data reload failed (${stateResponse.status})`);
      const state = await stateResponse.json() as { events?: unknown; clusters?: unknown };
      setLiveEvents(state.events);
      setLiveClusters(state.clusters);
      if (summary) {
        setScanMessage(summary);
        scanMessageTimeoutRef.current = window.setTimeout(() => {
          setScanMessage('');
          scanMessageTimeoutRef.current = null;
        }, 10_000);
      }
    } catch (error) {
      setScanMessage(error instanceof Error ? error.message : String(error));
    } finally {
      window.clearInterval(progressTimer);
      scanInFlightRef.current = false;
      setIsScanning(false);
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
        onRefreshReconcile={handleRefreshReconcile}
        isReconciling={isReconciling}
      />

      {/* Data Quality Banner when state is not FRESH (PRD Section 28 & design.md Section 19) */}
      {filters.dataQuality === 'STALE' && (
        <div className="w-full bg-[#F59E0B]/15 border-b border-[#F59E0B]/40 px-3 sm:px-4 py-2 flex items-center justify-between gap-3 text-xs text-[#fbbf24]">
          <div className="flex items-center gap-2">
            <AlertTriangle className="w-4 h-4 shrink-0 text-[#F59E0B]" />
            <span>
              <strong>Stale Data Warning:</strong> Feed freshness threshold exceeded. Displayed values may not represent the current market.
            </span>
          </div>
          <button
            type="button"
            onClick={handleRefreshReconcile}
            className="px-2.5 py-1 rounded bg-[#F59E0B]/20 hover:bg-[#F59E0B]/30 border border-[#F59E0B]/50 text-[#fbbf24] font-semibold cursor-pointer whitespace-nowrap"
          >
            Reconcile Now
          </button>
        </div>
      )}

      {filters.dataQuality === 'RECOVERING' && (
        <div className="w-full bg-[#38BDF8]/15 border-b border-[#38BDF8]/40 px-3 sm:px-4 py-2 flex items-center justify-between gap-3 text-xs text-[#38BDF8]">
          <div className="flex items-center gap-2">
            <RefreshCw className="w-4 h-4 shrink-0 animate-spin text-[#38BDF8]" />
            <span>
              <strong>Recovering State:</strong> Reconnecting streams and reconciling local state against authoritative REST snapshots.
            </span>
          </div>
        </div>
      )}

      {filters.dataQuality === 'DISCONNECTED' && (
        <div className="w-full bg-[#EF4444]/15 border-b border-[#EF4444]/40 px-3 sm:px-4 py-2 flex items-center justify-between gap-3 text-xs text-[#F87171]">
          <div className="flex items-center gap-2">
            <WifiOff className="w-4 h-4 shrink-0 text-[#EF4444]" />
            <span>
              <strong>Disconnected:</strong> Realtime market-data connection lost. Live updates are paused.
            </span>
          </div>
          <button
            type="button"
            onClick={handleRefreshReconcile}
            className="px-2.5 py-1 rounded bg-[#EF4444]/20 hover:bg-[#EF4444]/30 border border-[#EF4444]/50 text-white font-semibold cursor-pointer whitespace-nowrap"
          >
            Reconnect
          </button>
        </div>
      )}

      {filters.dataQuality === 'INVALID' && (
        <div className="w-full bg-[#DC2626]/20 border-b border-[#DC2626]/50 px-3 sm:px-4 py-2 flex items-center justify-between gap-3 text-xs text-[#F87171]">
          <div className="flex items-center gap-2">
            <ShieldAlert className="w-4 h-4 shrink-0 text-[#EF4444]" />
            <span>
              <strong>Invalid Data State:</strong> Data integrity check failed. Current scanner output cannot be relied upon until reconciled.
            </span>
          </div>
          <button
            type="button"
            onClick={handleRefreshReconcile}
            className="px-2.5 py-1 rounded bg-[#DC2626] hover:bg-[#B91C1C] text-white font-semibold cursor-pointer whitespace-nowrap"
          >
            Reconcile State
          </button>
        </div>
      )}

      {/* 3. Scan action occupies the former active-filter row */}
      <div className="flex items-center gap-3 border-b border-[#1E3A63] bg-[#08162B] px-3 py-2 text-xs">
        <button type="button" onClick={handleScan} disabled={isScanning || !canScan} className="rounded border border-[#2563eb] bg-[#14335E] px-3 py-1.5 font-semibold text-white hover:bg-[#1d4a83] disabled:cursor-wait disabled:opacity-50">
           {isScanning ? <><svg aria-hidden="true" viewBox="0 0 24 24" className="mr-1 inline h-3.5 w-3.5 animate-spin"><circle cx="12" cy="12" r="9" fill="none" stroke="currentColor" strokeWidth="3" opacity="0.25" /><path d="M21 12a9 9 0 0 0-9-9" fill="none" stroke="currentColor" strokeWidth="3" strokeLinecap="round" /></svg>Scanning…</> : 'Scan'}
        </button>
         <span className="text-xs font-mono-nums text-[#8d90a0] px-1 whitespace-nowrap">
           <span className="text-white font-semibold">{displayedEvents.length}</span> events
         </span>
        {scanMessage && <span role="status" aria-live="polite" className="text-[#c3c6d7]">{scanMessage}</span>}
      </div>

      {/* 4. Results Table with Event Detail Drawer */}
      <div className="flex-1 flex overflow-hidden relative">
        <div
          className={`flex-1 flex overflow-hidden transition-opacity ${
            filters.dataQuality === 'STALE' || filters.dataQuality === 'INVALID'
              ? 'opacity-80'
              : ''
          }`}
        >
          <ScannerTable
            events={displayedEvents}
            isLoading={isScanning || !isInitialDataLoaded}
            selectedEventId={isDrawerOpen ? selectedEventId : null}
            onSelectEvent={(evt) => selectEvent(evt)}
            onTogglePin={togglePin}
            onResetFilters={resetFilters}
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
