import React, { useState, useEffect, useMemo } from 'react';
import { HTFEvent, SortColumn } from '../types/scanner';
import { useScannerStore } from '../store/useScannerStore';
import {
  ChevronRight,
  ChevronDown,
  RotateCcw as ResetIcon,
  Layers,
  ArrowUp,
  ArrowDown,
} from 'lucide-react';

interface ScannerTableProps {
  events: HTFEvent[];
  selectedEventId: string | null;
  onSelectEvent: (event: HTFEvent) => void;
  onTogglePin?: (eventId: string, e: React.MouseEvent) => void;
  onResetFilters: () => void;
}

// Timeframe format: e.g. "D", "W", "M", "4H", "3M", "6M", "1Y"
const TIMEFRAME_DISPLAY_MAP: Record<string, string> = {
  '1Y': '1Y',
  '6M': '6M',
  '3M': '3M',
  'M': 'M',
  'W': 'W',
  'D': 'D',
  '4H': '4H',
};

export const ScannerTable: React.FC<ScannerTableProps> = ({
  events,
  selectedEventId,
  onSelectEvent,
  onResetFilters,
}) => {
  // Sorting state from Zustand store: Ascending -> Descending -> Scanner relevance per PRD 24.1
  const sortColumn = useScannerStore((s) => s.sortColumn);
  const sortDirection = useScannerStore((s) => s.sortDirection);
  const cycleSort = useScannerStore((s) => s.cycleSort);

  // Relative age ticker updating every 15 seconds per PRD 23.8 & design.md 11.11
  const [nowTimestamp, setNowTimestamp] = useState<number>(Date.now());
  useEffect(() => {
    const interval = setInterval(() => {
      setNowTimestamp(Date.now());
    }, 15000);
    return () => clearInterval(interval);
  }, []);

  // Expandable clusters state: set of cluster names currently expanded
  const [expandedClusters, setExpandedClusters] = useState<Record<string, boolean>>({});

  // Cycle sorting: Ascending -> Descending -> Scanner Relevance
  const handleSortClick = (col: SortColumn) => {
    cycleSort(col);
  };

  // Helper: Format price with intelligent precision
  const formatPrice = (price: number): string => {
    if (price >= 1000) {
      return price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    } else if (price >= 1) {
      return price.toFixed(2);
    } else if (price >= 0.001) {
      return price.toFixed(4);
    } else {
      return price.toFixed(8);
    }
  };

  // Helper: Format compact number notation (K, M, B) per PRD Section 23.7
  const formatCompact = (val: number): string => {
    if (val >= 1e9) return `${(val / 1e9).toFixed(2)}B`;
    if (val >= 1e6) return `${(val / 1e6).toFixed(1)}M`;
    if (val >= 1e3) return `${(val / 1e3).toFixed(0)}K`;
    return val.toString();
  };

  // Helper: Calculate relative age (e.g., 12s, 4m, 2h) updating every 15 seconds
  const formatAge = (isoTimestamp: string): string => {
    const elapsedMs = Math.max(0, nowTimestamp - new Date(isoTimestamp).getTime());
    const seconds = Math.floor(elapsedMs / 1000);
    if (seconds < 60) return `${Math.max(1, seconds)}s`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes}m`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h`;
    const days = Math.floor(hours / 24);
    return `${days}d`;
  };

  // Sorted events based on 3-state sort cycle
  const sortedEvents = useMemo(() => {
    if (!sortColumn || sortDirection === 'default') {
      return events; // Default: Scanner Relevance (preserves calculated ranking)
    }

    const mult = sortDirection === 'asc' ? 1 : -1;
    return [...events].sort((a, b) => {
      switch (sortColumn) {
        case 'symbol':
          return mult * (a.symbol ?? '').localeCompare(b.symbol ?? '');
        case 'event':
          return mult * (a.eventType ?? '').localeCompare(b.eventType ?? '');
        case 'timeframe':
          return mult * a.timeframe.localeCompare(b.timeframe);
        case 'price':
          return mult * (a.currentPrice - b.currentPrice);
        case 'distance':
          return mult * ((a.deltaPct ?? 0) - (b.deltaPct ?? 0));
        case 'liquidity': {
          const depthA = a.orderBookImbalance?.bidDepthPct ?? 50;
          const depthB = b.orderBookImbalance?.bidDepthPct ?? 50;
          return mult * (depthA - depthB);
        }
        case 'oi': {
          const oiA = a.openInterestUsd ?? 0;
          const oiB = b.openInterestUsd ?? 0;
          return mult * (oiA - oiB);
        }
        case 'turnover': {
          const turnA = a.turnover24hUsd ?? a.volume24hUsd ?? 0;
          const turnB = b.turnover24hUsd ?? b.volume24hUsd ?? 0;
          return mult * (turnA - turnB);
        }
        case 'age':
          return mult * (new Date(a.timestamp).getTime() - new Date(b.timestamp).getTime());
        case 'status':
          return mult * a.status.localeCompare(b.status);
        default:
          return 0;
      }
    });
  }, [events, sortColumn, sortDirection]);

  // Group events into Clusters for Expandable Cluster Rows
  // Replaces inline pill tags with expandable rows that group member events
  const clusterGroups = useMemo(() => {
    const clusterMap: Record<string, HTFEvent[]> = {};
    sortedEvents.forEach((evt) => {
      if (evt.clusterConfluence && evt.clusterConfluence.length > 0) {
        const primaryCluster = evt.clusterConfluence[0];
        if (!clusterMap[primaryCluster]) {
          clusterMap[primaryCluster] = [];
        }
        clusterMap[primaryCluster].push(evt);
      }
    });

    // Only clusters with 2 or more member events form expandable cluster groups
    const multiClusters: { clusterName: string; members: HTFEvent[] }[] = [];
    const groupedEventIds = new Set<string>();

    Object.entries(clusterMap).forEach(([name, members]) => {
      if (members.length >= 2) {
        multiClusters.push({ clusterName: name, members });
        members.forEach((m) => groupedEventIds.add(m.id));
      }
    });

    // Events not in multi-event cluster groups remain standalone
    const standaloneEvents = sortedEvents.filter((e) => !groupedEventIds.has(e.id));

    return { multiClusters, standaloneEvents };
  }, [sortedEvents]);

  const toggleCluster = (clusterName: string) => {
    setExpandedClusters((prev) => ({
      ...prev,
      [clusterName]: !prev[clusterName],
    }));
  };

  // Event rendering helper: rounded rectangle with appropriate color fill per event type
  const renderEventCell = (evt: HTFEvent) => {
    switch (evt.eventType) {
      case 'HIGH BREAK':
        return (
          <span className="inline-flex items-center gap-1.5 px-2 py-1 rounded-md text-xs font-semibold whitespace-nowrap bg-[#34D399]/15 text-[#34D399] border border-[#34D399]/30">
            <span className="text-xs leading-none font-bold">↑</span>
            <span>High Break</span>
          </span>
        );
      case 'LOW BREAK':
        return (
          <span className="inline-flex items-center gap-1.5 px-2 py-1 rounded-md text-xs font-semibold whitespace-nowrap bg-[#F87171]/15 text-[#F87171] border border-[#F87171]/30">
            <span className="text-xs leading-none font-bold">↓</span>
            <span>Low Break</span>
          </span>
        );
      case 'HIGH SWEEP':
        return (
          <span className="inline-flex items-center gap-1.5 px-2 py-1 rounded-md text-xs font-semibold whitespace-nowrap bg-[#fbbf24]/15 text-[#fbbf24] border border-[#fbbf24]/30">
            <span className="text-xs leading-none font-bold">⤾</span>
            <span>High Sweep</span>
          </span>
        );
      case 'LOW SWEEP':
        return (
          <span className="inline-flex items-center gap-1.5 px-2 py-1 rounded-md text-xs font-semibold whitespace-nowrap bg-[#38BDF8]/15 text-[#38BDF8] border border-[#38BDF8]/30">
            <span className="text-xs leading-none font-bold">⤿</span>
            <span>Low Sweep</span>
          </span>
        );
      default:
        return (
          <span className="inline-flex items-center px-2 py-1 rounded-md text-xs font-medium whitespace-nowrap bg-[#1E3A63]/50 text-[#d4e4fa] border border-[#2A4B7C]/50">
            {evt.eventType ?? 'UNVERIFIED'}
          </span>
        );
    }
  };

  // Sort indicator helper
  const renderSortIndicator = (col: SortColumn) => {
    if (sortColumn !== col || sortDirection === 'default') return null;
    return sortDirection === 'asc' ? (
      <ArrowUp className="w-3 h-3 text-[#38BDF8] inline-block ml-1" />
    ) : (
      <ArrowDown className="w-3 h-3 text-[#38BDF8] inline-block ml-1" />
    );
  };

  // Render a single event row
  const renderRow = (evt: HTFEvent, isIndented = false) => {
    const isSelected = selectedEventId === evt.id;
    const isPending = evt.status === 'pending';
    const isStale = evt.status === 'stale';

    const oiVal = evt.openInterestUsd;
    const turnoverVal = evt.turnover24hUsd ?? evt.volume24hUsd;
    const bidDepth = evt.orderBookImbalance?.bidDepthPct;
    const askDepth = evt.orderBookImbalance?.askDepthPct;

    return (
      <tr
        key={evt.id}
        onClick={() => onSelectEvent(evt)}
        className={`group cursor-pointer transition-colors duration-150 select-none ${
          isSelected
            ? 'bg-[#183D6F] border-y border-[#38BDF8]/60 shadow-inner'
            : isIndented
            ? 'bg-[#091A33] hover:bg-[#0F284B]'
            : 'bg-[#0B1F3A] hover:bg-[#0F284B]'
        } ${evt.isNewArrival ? 'border-l-2 border-l-[#38BDF8]' : ''}`}
      >
        {/* 1. Symbol + Market badge + NEW indicator */}
        <td className={`py-2 px-3 ${isIndented ? 'pl-8' : ''}`}>
          <div className="flex items-center gap-2">
            <div className="flex flex-col">
              <div className="flex items-center gap-1.5">
                <span className="font-semibold text-white tracking-tight">
                  {evt.symbol ?? 'UNVERIFIED'}
                </span>
                {/* Temporary subtle NEW badge without jumping rows per PRD 25.1 */}
                {evt.isNewArrival && (
                  <span className="px-1 py-0.5 rounded text-[9px] font-bold tracking-wider bg-[#38BDF8]/20 text-[#38BDF8] border border-[#38BDF8]/40 animate-pulse">
                    NEW
                  </span>
                )}
              </div>
              <span className="text-[10px] text-[#8d90a0] leading-tight">
                [{evt.market === 'Crypto Perps' ? 'Crypto' : evt.market}]
              </span>
            </div>
          </div>
        </td>

        {/* 2. Event */}
        <td className="py-2 px-3">{renderEventCell(evt)}</td>

        {/* 3. Timeframe: e.g. "D", "W", "M", etc. */}
        <td className="py-2 px-3">
          <span className="font-mono-nums text-xs text-[#d4e4fa] font-medium">
            {TIMEFRAME_DISPLAY_MAP[evt.timeframe] || evt.timeframe}
          </span>
        </td>

        {/* 4. Price / Level: current price, HTF level and HIGH or LOW */}
        <td className="py-2 px-3">
          <div className="flex flex-col">
            <span className="font-mono-nums font-semibold text-white">
              ${formatPrice(evt.currentPrice)}
            </span>
            <span className="text-[10px] text-[#8d90a0] font-mono-nums">
              lvl ${formatPrice(evt.referenceLevel)}{' '}
              <span className="font-semibold text-[#c3c6d7]">
                ({evt.referenceType || (evt.eventType?.startsWith('HIGH') ? 'HIGH' : 'LOW')})
              </span>
            </span>
          </div>
        </td>

        {/* 5. Distance: % from the level */}
        <td className="py-2 px-3 font-mono-nums tabular-nums">
          <span
            className={`font-semibold ${
              (evt.deltaPct ?? 0) >= 0 ? 'text-[#34D399]' : 'text-[#F87171]'
            }`}
          >
            {evt.deltaPct === undefined ? 'UNVERIFIED' : evt.deltaPct >= 0 ? `+${evt.deltaPct.toFixed(2)}%` : `${evt.deltaPct.toFixed(2)}%`}
          </span>
        </td>

        {/* 6. Liquidity: orderbook depth breakdown */}
        <td className="py-2 px-3">
          <div className="flex flex-col text-xs font-mono-nums">
            <span className="text-[#d4e4fa]">
              {bidDepth === undefined || askDepth === undefined ? 'UNVERIFIED' : `${bidDepth}% / ${askDepth}%`}
            </span>
            {bidDepth !== undefined && askDepth !== undefined && (
              <div className="w-16 h-1 rounded-full bg-[#1E3A63] flex overflow-hidden mt-0.5">
                <div className="bg-[#34D399] h-full" style={{ width: `${bidDepth}%` }} />
                <div className="bg-[#F87171] h-full" style={{ width: `${askDepth}%` }} />
              </div>
            )}
          </div>
        </td>

        {/* 7. OI: monetary Open Interest formatted with K/M/B */}
        <td className="py-2 px-3 font-mono-nums tabular-nums text-white">
          {oiVal === undefined ? 'UNVERIFIED' : `$${formatCompact(oiVal)}`}
        </td>

        {/* 8. Turnover: monetary trading volume formatted with K/M/B */}
        <td className="py-2 px-3 font-mono-nums tabular-nums font-medium text-white">
          {turnoverVal === undefined ? 'UNVERIFIED' : `$${formatCompact(turnoverVal)}`}
        </td>

        {/* 9. Age: relative time (12s, 4m) updating every 10 to 30s */}
        <td className="py-2 px-3 font-mono-nums text-xs text-[#8d90a0]">
          {formatAge(evt.timestamp)}
        </td>

        {/* 10. Status: a dot plus text */}
        <td className="py-2 px-3">
          <div className="flex items-center gap-1.5">
            <span
              className={`w-2 h-2 rounded-full shrink-0 ${
                isPending
                  ? 'bg-[#fbbf24] animate-pulse'
                  : isStale
                  ? 'bg-[#F59E0B]'
                  : 'bg-[#10B981]'
              }`}
            />
            <span
              className={`text-xs font-medium ${
                isPending
                  ? 'text-[#fbbf24]'
                  : isStale
                  ? 'text-[#F59E0B]'
                  : 'text-[#34D399]'
              }`}
            >
              {isPending
                ? 'Live / Awaiting Close'
                : isStale
                ? 'Stale'
                : 'Active'}
            </span>
          </div>
        </td>
      </tr>
    );
  };

  return (
    <div className="w-full flex-1 flex flex-col overflow-hidden bg-[#0B1F3A]">
      {/* ============================================================== */}
      {/* MOBILE CARDS VIEW (< md)                                       */}
      {/* ============================================================== */}
      <div className="md:hidden flex-1 overflow-y-auto p-3 space-y-2.5">
        {events.length === 0 ? (
          <div className="py-12 text-center text-[#8d90a0]">
            <div className="flex flex-col items-center justify-center gap-3">
              <div className="w-10 h-10 rounded-full bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-[#8d90a0]">
                ✕
              </div>
              <div className="text-sm font-semibold text-white">
                No matching HTF events found
              </div>
              <button
                onClick={onResetFilters}
                className="mt-2 px-3 py-2 rounded bg-[#14335E] text-xs text-[#38BDF8] border border-[#2A4B7C] flex items-center gap-1.5 font-medium min-h-[44px]"
              >
                <ResetIcon className="w-3.5 h-3.5" />
                Reset All Filters
              </button>
            </div>
          </div>
        ) : (
          events.map((evt) => {
            const isSelected = selectedEventId === evt.id;
            const isPending = evt.status === 'pending';
            const turnoverVal = evt.turnover24hUsd ?? evt.volume24hUsd;
            const oiVal = evt.openInterestUsd;

            return (
              <div
                key={evt.id}
                onClick={() => onSelectEvent(evt)}
                className={`rounded-lg border p-3.5 transition-all cursor-pointer relative ${
                  isSelected
                    ? 'bg-[#183D6F] border-[#38BDF8] shadow-md ring-1 ring-[#38BDF8]/40'
                    : 'bg-[#0F284B] border-[#1E3A63] hover:border-[#2A4B7C]'
                } ${evt.isNewArrival ? 'border-l-2 border-l-[#38BDF8]' : ''}`}
              >
                {/* Header: Symbol + Event + Timeframe */}
                <div className="flex items-center justify-between pb-2 border-b border-[#1E3A63]/60">
                  <div className="flex items-center gap-2">
                    <span className="font-bold text-white text-sm">{evt.symbol}</span>
                    <span className="text-[10px] text-[#8d90a0]">
                      [{evt.market === 'Crypto Perps' ? 'Crypto' : evt.market}]
                    </span>
                    {evt.isNewArrival && (
                      <span className="px-1 py-0.5 rounded text-[9px] font-bold bg-[#38BDF8]/20 text-[#38BDF8] border border-[#38BDF8]/40">
                        NEW
                      </span>
                    )}
                  </div>
                  <span className="text-xs font-mono-nums text-[#38BDF8] font-semibold">
                    {TIMEFRAME_DISPLAY_MAP[evt.timeframe] || evt.timeframe}
                  </span>
                </div>

                {/* Event & Status */}
                <div className="flex items-center justify-between py-2">
                  <div>{renderEventCell(evt)}</div>
                  <div className="flex items-center gap-1.5">
                    <span
                      className={`w-2 h-2 rounded-full ${
                        isPending ? 'bg-[#fbbf24] animate-pulse' : 'bg-[#10B981]'
                      }`}
                    />
                    <span
                      className={`text-xs font-medium ${
                        isPending ? 'text-[#fbbf24]' : 'text-[#34D399]'
                      }`}
                    >
                      {isPending ? 'Live / Awaiting Close' : 'Active'}
                    </span>
                  </div>
                </div>

                {/* Metrics Grid */}
                <div className="grid grid-cols-2 gap-2 pt-2 border-t border-[#1E3A63]/60 text-xs">
                  <div>
                    <span className="text-[#8d90a0] block text-[10px]">Price / Level</span>
                    <span className="font-mono-nums font-semibold text-white">
                      ${formatPrice(evt.currentPrice)}
                    </span>
                    <span className="text-[10px] text-[#8d90a0] block font-mono-nums">
                      lvl ${formatPrice(evt.referenceLevel)} (
                      {evt.referenceType || (evt.eventType?.startsWith('HIGH') ? 'HIGH' : 'LOW')})
                    </span>
                  </div>

                  <div className="text-right">
                    <span className="text-[#8d90a0] block text-[10px]">Distance</span>
                    <span
                      className={`font-mono-nums font-semibold text-sm ${
                        (evt.deltaPct ?? 0) >= 0 ? 'text-[#34D399]' : 'text-[#F87171]'
                      }`}
                    >
                      {evt.deltaPct === undefined ? 'UNVERIFIED' : evt.deltaPct >= 0 ? `+${evt.deltaPct.toFixed(2)}%` : `${evt.deltaPct.toFixed(2)}%`}
                    </span>
                  </div>

                  <div>
                    <span className="text-[#8d90a0] block text-[10px]">Turnover / OI</span>
                    <span className="font-mono-nums text-[#d4e4fa]">
                      {turnoverVal === undefined ? 'UNVERIFIED' : `$${formatCompact(turnoverVal)}`} / {oiVal === undefined ? 'UNVERIFIED' : `$${formatCompact(oiVal)}`}
                    </span>
                  </div>

                  <div className="text-right">
                    <span className="text-[#8d90a0] block text-[10px]">Age</span>
                    <span className="font-mono-nums text-[#8d90a0]">
                      {formatAge(evt.timestamp)}
                    </span>
                  </div>
                </div>
              </div>
            );
          })
        )}
      </div>

      {/* ============================================================== */}
      {/* DESKTOP & TABLET TABLE VIEW (>= md)                            */}
      {/* ============================================================== */}
      <div className="hidden md:block flex-1 overflow-auto relative">
        <table className="w-full border-collapse text-left text-xs whitespace-nowrap">
          {/* Frozen Sticky Header per PRD & User Requirement */}
          <thead className="sticky top-0 z-20 bg-[#08162B] border-b border-[#1E3A63] shadow-xs">
            <tr className="text-[#8d90a0] font-medium tracking-wide">
              {/* Column 1: Symbol */}
              <th
                onClick={() => handleSortClick('symbol')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Symbol</span>
                {renderSortIndicator('symbol')}
              </th>

              {/* Column 2: Event */}
              <th
                onClick={() => handleSortClick('event')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Event</span>
                {renderSortIndicator('event')}
              </th>

              {/* Column 3: Timeframe */}
              <th
                onClick={() => handleSortClick('timeframe')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Timeframe</span>
                {renderSortIndicator('timeframe')}
              </th>

              {/* Column 4: Price / Level */}
              <th
                onClick={() => handleSortClick('price')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Price / Level</span>
                {renderSortIndicator('price')}
              </th>

              {/* Column 5: Distance */}
              <th
                onClick={() => handleSortClick('distance')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Distance</span>
                {renderSortIndicator('distance')}
              </th>

              {/* Column 6: Liquidity */}
              <th
                onClick={() => handleSortClick('liquidity')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Liquidity</span>
                {renderSortIndicator('liquidity')}
              </th>

              {/* Column 7: OI */}
              <th
                onClick={() => handleSortClick('oi')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>OI</span>
                {renderSortIndicator('oi')}
              </th>

              {/* Column 8: Turnover */}
              <th
                onClick={() => handleSortClick('turnover')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Turnover</span>
                {renderSortIndicator('turnover')}
              </th>

              {/* Column 9: Age */}
              <th
                onClick={() => handleSortClick('age')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Age</span>
                {renderSortIndicator('age')}
              </th>

              {/* Column 10: Status */}
              <th
                onClick={() => handleSortClick('status')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Status</span>
                {renderSortIndicator('status')}
              </th>
            </tr>
          </thead>

          {/* Table Body */}
          <tbody className="divide-y divide-[#1E3A63]/50">
            {events.length === 0 ? (
              <tr>
                <td colSpan={10} className="py-16 text-center text-[#8d90a0]">
                  <div className="flex flex-col items-center justify-center gap-3">
                    <div className="w-10 h-10 rounded-full bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-[#8d90a0]">
                      ✕
                    </div>
                    <div className="text-sm font-medium text-[#d4e4fa]">
                      No higher timeframe events match the current filter criteria
                    </div>
                    <button
                      onClick={onResetFilters}
                      className="mt-2 px-3 py-1.5 rounded bg-[#14335E] hover:bg-[#183D6F] text-xs text-[#38BDF8] border border-[#2A4B7C] cursor-pointer flex items-center gap-1.5 font-medium"
                    >
                      <ResetIcon className="w-3.5 h-3.5" />
                      Reset All Filters
                    </button>
                  </div>
                </td>
              </tr>
            ) : (
              <>
                {/* 1. Expandable Cluster Rows (PRD Section 6.1 & 15) */}
                {clusterGroups.multiClusters.map(({ clusterName, members }) => {
                  const isExpanded = !!expandedClusters[clusterName];
                  const pendingCount = members.filter((m) => m.status === 'pending').length;
                  const staleCount = members.filter((m) => m.status === 'stale').length;
                  const memberSymbols = Array.from(new Set(members.map((m) => m.symbol))).join(', ');
                  const memberTimeframes = Array.from(
                    new Set(members.map((m) => TIMEFRAME_DISPLAY_MAP[m.timeframe] || m.timeframe))
                  ).join(' · ');

                  return (
                    <React.Fragment key={`cluster-${clusterName}`}>
                      {/* Cluster Parent Row */}
                      <tr
                        onClick={() => toggleCluster(clusterName)}
                        className="bg-[#0C2444] hover:bg-[#102F59] transition-colors cursor-pointer border-t-2 border-[#1E3A63] border-b border-[#2A4B7C]/60 select-none"
                      >
                        <td colSpan={10} className="py-2.5 px-3">
                          <div className="flex items-center justify-between gap-4">
                            <div className="flex items-center gap-2.5">
                              <button
                                type="button"
                                onClick={(e) => {
                                  e.stopPropagation();
                                  toggleCluster(clusterName);
                                }}
                                aria-expanded={isExpanded}
                                aria-label={isExpanded ? 'Collapse cluster' : 'Expand cluster'}
                                className="p-1 rounded bg-[#14335E] hover:bg-[#183D6F] border border-[#2A4B7C] text-[#38BDF8] transition-colors cursor-pointer flex items-center justify-center"
                              >
                                {isExpanded ? (
                                  <ChevronDown className="w-3.5 h-3.5" />
                                ) : (
                                  <ChevronRight className="w-3.5 h-3.5" />
                                )}
                              </button>
                              <div className="flex items-center gap-1.5">
                                <Layers className="w-3.5 h-3.5 text-[#b4c5ff]" />
                                <span className="px-2 py-0.5 rounded text-[11px] font-mono-nums font-semibold bg-[#183D6F] text-[#38BDF8] border border-[#2A4B7C]">
                                  {members.length} events
                                </span>
                              </div>
                              <span className="font-semibold text-white font-mono-nums tracking-tight">
                                {memberSymbols}
                              </span>
                              <span className="text-[11px] font-mono-nums text-[#c3c6d7] bg-[#08162B] px-2 py-0.5 rounded border border-[#1E3A63]">
                                {memberTimeframes}
                              </span>
                            </div>

                            <div className="flex items-center gap-1.5 text-xs">
                              <span
                                className={`w-2 h-2 rounded-full shrink-0 ${
                                  pendingCount > 0
                                    ? 'bg-[#fbbf24] animate-pulse'
                                    : staleCount > 0
                                    ? 'bg-[#F59E0B]'
                                    : 'bg-[#10B981]'
                                }`}
                              />
                              <span
                                className={`text-xs font-medium ${
                                  pendingCount > 0
                                    ? 'text-[#fbbf24]'
                                    : staleCount > 0
                                    ? 'text-[#F59E0B]'
                                    : 'text-[#34D399]'
                                }`}
                              >
                                {pendingCount > 0
                                  ? 'Live / Awaiting Close'
                                  : staleCount > 0
                                  ? 'Stale'
                                  : 'Active'}
                              </span>
                            </div>
                          </div>
                        </td>
                      </tr>

                      {/* Expanded Child Event Rows (same 10-column order as table) */}
                      {isExpanded && members.map((member) => renderRow(member, true))}
                    </React.Fragment>
                  );
                })}

                {/* 2. Standalone Events */}
                {clusterGroups.standaloneEvents.map((evt) => renderRow(evt, false))}
              </>
            )}
          </tbody>
        </table>
      </div>
    </div>
  );
};
