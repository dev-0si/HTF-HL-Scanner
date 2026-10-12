import React, { useState, useEffect, useMemo } from 'react';
import {
  filterAndSortEvents,
  computeSummaryMetrics,
} from '../services/scannerFilterService';
import { useScannerStore } from '../store/useScannerStore';
import { CompactSummary } from '../components/CompactSummary';
import { MainControlFilter } from '../components/MainControlFilter';
import { ActiveFilterChips } from '../components/ActiveFilterChips';
import { ScannerTable } from '../components/ScannerTable';
import { EventDetailDrawer } from '../components/EventDetailDrawer';
import { AlertTriangle, RefreshCw, WifiOff, ShieldAlert } from 'lucide-react';

export const ScannerDashboard: React.FC = () => {
  // Zustand store state & actions
  const events = useScannerStore((s) => s.events);
  const filters = useScannerStore((s) => s.filters);
  const selectedEventId = useScannerStore((s) => s.selectedEventId);
  const isDrawerOpen = useScannerStore((s) => s.isDrawerOpen);
  const updateFilter = useScannerStore((s) => s.updateFilter);
  const resetFilters = useScannerStore((s) => s.resetFilters);
  const removeSingleFilter = useScannerStore((s) => s.removeSingleFilter);
  const selectEvent = useScannerStore((s) => s.selectEvent);
  const closeDrawer = useScannerStore((s) => s.closeDrawer);
  const togglePin = useScannerStore((s) => s.togglePin);
  const updateRelativeTimes = useScannerStore((s) => s.updateRelativeTimes);
  const runSimulatedTick = useScannerStore((s) => s.runSimulatedTick);

  const [isReconciling, setIsReconciling] = useState<boolean>(false);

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
  const handleRefreshReconcile = () => {
    setIsReconciling(true);
    setTimeout(() => {
      setIsReconciling(false);
      updateFilter({ dataQuality: 'FRESH' });
    }, 400);
  };

  return (
    <div className="flex-1 flex flex-col h-full overflow-hidden bg-[#0B1F3A]">
      {/* 1. Compact Summary (Active Events, Clusters, Markets as small metrics, no large KPI cards) */}
      <CompactSummary metrics={summaryMetrics} />

      {/* 2. Controls Row + More Filters (Collapsible section expanding downward) */}
      <MainControlFilter
        filters={filters}
        resultCount={filteredEvents.length}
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

      {/* 3. Active Filter Chips with Clear Filters button */}
      <ActiveFilterChips
        filters={filters}
        onResetFilters={resetFilters}
        onRemoveFilter={removeSingleFilter}
      />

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
            events={filteredEvents}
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
