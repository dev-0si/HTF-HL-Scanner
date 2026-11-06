import React, { useState, useEffect, useMemo, useRef } from 'react';
import { CANONICAL_TIMEFRAMES, HTFEvent, SortColumn } from '../types/scanner';
import { useScannerStore } from '../store/useScannerStore';
import { eventDisplayLabel } from '../events/eventLogic';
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
  isLoading: boolean;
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
  isLoading,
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
  const [showLiquidityAmount, setShowLiquidityAmount] = useState(false);
  const liquidityClickTimer = useRef<ReturnType<typeof setTimeout> | null>(null);
  const currentPriceChanges = useRef(new Map<string, { price: number; direction: 'up' | 'down' | null }>());

  // Cycle sorting: Ascending -> Descending -> Scanner Relevance
  const handleSortClick = (col: SortColumn) => {
    cycleSort(col);
  };
  const handleLiquidityClick = () => {
    if (liquidityClickTimer.current) clearTimeout(liquidityClickTimer.current);
    liquidityClickTimer.current = setTimeout(() => {
      cycleSort('liquidity');
      liquidityClickTimer.current = null;
    }, 500);
  };
  const handleLiquidityDoubleClick = () => {
    if (liquidityClickTimer.current) clearTimeout(liquidityClickTimer.current);
    liquidityClickTimer.current = null;
    setShowLiquidityAmount((value) => !value);
  };
  useEffect(() => () => {
    if (liquidityClickTimer.current) clearTimeout(liquidityClickTimer.current);
  }, []);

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
  const formatAge = (isoTimestamp?: string): string => {
    if (!isoTimestamp) return '—';
    const elapsedMs = Math.max(0, nowTimestamp - new Date(isoTimestamp).getTime());
    const suffix = ' ago';
    const seconds = Math.floor(elapsedMs / 1000);
    if (seconds < 60) return `${Math.max(1, seconds)}s${suffix}`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes}m${suffix}`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h${suffix}`;
    const days = Math.floor(hours / 24);
    return `${days}d${suffix}`;
  };

  // Sorted events based on 3-state sort cycle
  const sortedEvents = useMemo(() => {
    if (!sortColumn || sortDirection === 'default') {
      return events; // Default: Scanner relevance order from the filter service.
    }

    const mult = sortDirection === 'asc' ? 1 : -1;
    // Keep unavailable values at the bottom for both sort directions.
    const compareOptionalNumber = (left?: number | null, right?: number | null) => {
      const leftMissing = left == null || !Number.isFinite(left);
      const rightMissing = right == null || !Number.isFinite(right);
      if (leftMissing || rightMissing) {
        if (leftMissing && rightMissing) return 0;
        return leftMissing ? 1 : -1;
      }
      return mult * (left - right);
    };
    return [...events].sort((a, b) => {
      switch (sortColumn) {
        case 'symbol':
          return mult * (a.symbol ?? '').localeCompare(b.symbol ?? '');
        case 'event':
          return mult * (a.eventType ?? '').localeCompare(b.eventType ?? '');
        case 'timeframe':
          return mult * (CANONICAL_TIMEFRAMES.indexOf(a.timeframe) - CANONICAL_TIMEFRAMES.indexOf(b.timeframe));
        case 'price':
          return compareOptionalNumber(a.currentPrice, b.currentPrice);
        case 'distance':
          return compareOptionalNumber(a.deltaPct, b.deltaPct);
        case 'liquidity': {
          const depthA = showLiquidityAmount ? a.liquidityAmountUsd : a.orderBookImbalance?.bidDepthPct;
          const depthB = showLiquidityAmount ? b.liquidityAmountUsd : b.orderBookImbalance?.bidDepthPct;
          return compareOptionalNumber(depthA, depthB);
        }
        case 'oi': {
          return compareOptionalNumber(a.openInterestUsd, b.openInterestUsd);
        }
        case 'turnover': {
          const turnA = a.turnover24hUsd ?? a.volume24hUsd;
          const turnB = b.turnover24hUsd ?? b.volume24hUsd;
          return compareOptionalNumber(turnA, turnB);
        }
        case 'age':
          // Age is elapsed time, so ascending means newest first and descending means oldest first.
          return compareOptionalNumber(
            Number.isFinite(new Date(a.timestamp).getTime())
              ? nowTimestamp - new Date(a.timestamp).getTime()
              : null,
            Number.isFinite(new Date(b.timestamp).getTime())
              ? nowTimestamp - new Date(b.timestamp).getTime()
              : null,
          );
        case 'status':
          return mult * a.status.localeCompare(b.status);
        default:
          return 0;
      }
    });
  }, [events, sortColumn, sortDirection, showLiquidityAmount, nowTimestamp]);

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

  // Show live crossing state until close, then the latest completed outcome.
  const renderEventCell = (evt: HTFEvent) => {
    const isCrossed = evt.lifecycleState === 'LIVE_AWAITING_CLOSE';
    const outcome = evt.latestEventOutcome ?? evt.eventType;
    const display = eventDisplayLabel(evt.referenceType, evt.lifecycleState, outcome);
    const colorClasses = isCrossed
      ? 'bg-[#38BDF8]/15 text-[#38BDF8] border-[#38BDF8]/30'
      : !outcome
      ? 'bg-[#8d90a0]/10 text-[#c3c6d7] border-[#8d90a0]/20'
      : outcome.startsWith('HIGH')
      ? 'bg-[#34D399]/15 text-[#34D399] border-[#34D399]/30'
      : 'bg-[#F87171]/15 text-[#F87171] border-[#F87171]/30';
    return (
      <span className={`inline-flex items-center px-2 py-1 rounded-md text-xs font-semibold whitespace-nowrap border ${colorClasses}`}>
        {display}
      </span>
    );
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
  const renderRow = (evt: HTFEvent, rowNumber: number, isIndented = false) => {
    const isSelected = selectedEventId === evt.id;
    const previousPriceState = currentPriceChanges.current.get(evt.id);
    const priceDirection = previousPriceState
      ? evt.currentPrice > previousPriceState.price
        ? 'up'
        : evt.currentPrice < previousPriceState.price
          ? 'down'
          : previousPriceState.direction
      : null;
    currentPriceChanges.current.set(evt.id, { price: evt.currentPrice, direction: priceDirection });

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
        {/* 1. Row number */}
        <td className="w-10 py-2 px-2 text-right font-mono-nums text-xs text-[#8d90a0] tabular-nums">
          {rowNumber}
        </td>
        {/* 2. Symbol + Market badge + NEW indicator */}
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

        {/* 3. Event */}
        <td className="py-2 px-3">{renderEventCell(evt)}</td>

        {/* 4. Timeframe: e.g. "D", "W", "M", etc. */}
        <td className="py-2 px-3">
          <span className="font-mono-nums text-xs text-[#d4e4fa] font-medium">
            {TIMEFRAME_DISPLAY_MAP[evt.timeframe] || evt.timeframe}
          </span>
        </td>

        {/* 5. Price / Level: current price, HTF level and HIGH or LOW */}
        <td className="py-2 px-3">
          <div className="flex flex-col">
            <span className={`font-mono-nums font-semibold ${
              priceDirection === 'up' ? 'text-[#34D399]' : priceDirection === 'down' ? 'text-[#F87171]' : 'text-white'
            }`}>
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

        {/* 6. Distance: % from the level */}
        <td className="py-2 px-3 font-mono-nums tabular-nums">
          <span
            className={`font-semibold ${
              (evt.deltaPct ?? 0) >= 0 ? 'text-[#34D399]' : 'text-[#F87171]'
            }`}
          >
            {evt.deltaPct === undefined ? 'UNVERIFIED' : evt.deltaPct >= 0 ? `+${evt.deltaPct.toFixed(2)}%` : `${evt.deltaPct.toFixed(2)}%`}
          </span>
        </td>

        {/* 7. Liquidity: orderbook depth breakdown */}
        <td className="py-2 px-3">
          <div className="flex flex-col text-xs font-mono-nums">
            <span className="text-[#d4e4fa]">
              {showLiquidityAmount
                ? (evt.liquidityAmountUsd === undefined ? '—' : `$${formatCompact(evt.liquidityAmountUsd)}`)
                : (bidDepth === undefined || askDepth === undefined ? '—' : `${bidDepth.toFixed(1)}% / ${askDepth.toFixed(1)}%`)}
            </span>
            {!showLiquidityAmount && bidDepth !== undefined && askDepth !== undefined && (
              <div className="w-16 h-1 rounded-full bg-[#1E3A63] flex overflow-hidden mt-0.5">
                <div className="bg-[#34D399] h-full" style={{ width: `${bidDepth}%` }} />
                <div className="bg-[#F87171] h-full" style={{ width: `${askDepth}%` }} />
              </div>
            )}
          </div>
        </td>

        {/* 8. OI: monetary Open Interest formatted with K/M/B */}
        <td className="py-2 px-3 font-mono-nums tabular-nums text-white">
          {oiVal === undefined ? 'UNVERIFIED' : `$${formatCompact(oiVal)}`}
        </td>

        {/* 9. Turnover: monetary trading volume formatted with K/M/B */}
        <td className="py-2 px-3 font-mono-nums tabular-nums font-medium text-white">
          {turnoverVal === undefined ? 'UNVERIFIED' : `$${formatCompact(turnoverVal)}`}
        </td>

        {/* 10. Age: relative time (12s, 4m) updating every 10 to 30s */}
        <td className="py-2 px-3 font-mono-nums text-xs text-[#8d90a0]">
          {formatAge(evt.timestamp)}
        </td>

        {/* 11. Status: a dot plus text */}
        <td className="py-2 px-3">
          <div className="flex items-center gap-1.5">
            <span
              className={`w-2 h-2 rounded-full shrink-0 ${
                evt.currentPrice > evt.referenceLevel
                  ? 'bg-[#10B981]'
                  : evt.currentPrice < evt.referenceLevel
                    ? 'bg-[#F87171]'
                    : 'bg-[#F59E0B]'
              }`}
            />
            <span
              className={`text-xs font-medium ${
                evt.currentPrice > evt.referenceLevel
                  ? 'text-[#34D399]'
                  : evt.currentPrice < evt.referenceLevel
                    ? 'text-[#F87171]'
                    : 'text-[#fbbf24]'
              }`}
            >
              {evt.currentPrice > evt.referenceLevel
                ? 'Above'
                : evt.currentPrice < evt.referenceLevel
                  ? 'Below'
                  : 'At Level'}
            </span>
          </div>
        </td>
      </tr>
    );
  };

  let displayRowNumber = 0;
  return (
    <div className="w-full flex-1 flex flex-col overflow-hidden bg-[#0B1F3A]">
      {/* ============================================================== */}
      {/* MOBILE CARDS VIEW (< md)                                       */}
      {/* ============================================================== */}
      <div className="md:hidden flex-1 overflow-y-auto p-3 space-y-2.5 relative">
        {events.length === 0 && !isLoading ? (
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
          sortedEvents.map((evt, index) => {
            const isSelected = selectedEventId === evt.id;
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
                  } ${evt.isNewArrival ? 'border-l-2 border-l-[#38BDF8]' : ''} ${isLoading ? 'opacity-40' : ''}`}
              >
                {/* Header: Symbol + Event + Timeframe */}
                <div className="flex items-center justify-between pb-2 border-b border-[#1E3A63]/60">
                  <div className="flex items-center gap-2">
                    <span className="w-6 text-right font-mono-nums text-[10px] text-[#8d90a0] tabular-nums">{index + 1}</span>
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
                        evt.currentPrice > evt.referenceLevel
                          ? 'bg-[#10B981]'
                          : evt.currentPrice < evt.referenceLevel
                            ? 'bg-[#F87171]'
                            : 'bg-[#F59E0B]'
                      }`}
                    />
                    <span
                      className={`text-xs font-medium ${
                        evt.currentPrice > evt.referenceLevel
                          ? 'text-[#34D399]'
                          : evt.currentPrice < evt.referenceLevel
                            ? 'text-[#F87171]'
                            : 'text-[#fbbf24]'
                      }`}
                    >
                    {evt.currentPrice > evt.referenceLevel
                      ? 'Above'
                      : evt.currentPrice < evt.referenceLevel
                        ? 'Below'
                        : 'At Level'}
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
        {isLoading && (
          <div aria-hidden="true" className="pointer-events-none absolute inset-x-3 top-3 z-10 space-y-2.5">
            {Array.from({ length: 8 }, (_, row) => (
              <div key={`mobile-skeleton-${row}`} className="h-[138px] animate-pulse rounded-lg border border-[#1E3A63] bg-[#0F284B]/95 p-3">
                <div className="mb-4 flex items-center justify-between gap-3">
                  <span className="h-4 w-28 rounded bg-[#1E3A63]" />
                  <span className="h-4 w-16 rounded bg-[#1E3A63]" />
                </div>
                <div className="mb-3 h-3 w-2/3 rounded bg-[#1E3A63]" />
                <div className="grid grid-cols-2 gap-3">
                  <span className="h-8 rounded bg-[#1E3A63]/70" />
                  <span className="h-8 rounded bg-[#1E3A63]/70" />
                  <span className="h-8 rounded bg-[#1E3A63]/70" />
                  <span className="h-8 rounded bg-[#1E3A63]/70" />
                </div>
              </div>
            ))}
          </div>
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
              {/* Column 1: Row number */}
              <th className="w-10 py-2.5 px-2 text-right text-xs text-[#8d90a0] sticky top-0 bg-[#08162B]">#</th>

              {/* Column 2: Symbol */}
              <th
                onClick={() => handleSortClick('symbol')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Symbol</span>
                {renderSortIndicator('symbol')}
              </th>

              {/* Column 3: Event */}
              <th
                onClick={() => handleSortClick('event')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
                title="Price vs previous completed candle High/Low"
              >
                <span>Event</span>
                {renderSortIndicator('event')}
              </th>

              {/* Column 4: Timeframe */}
              <th
                onClick={() => handleSortClick('timeframe')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Timeframe</span>
                {renderSortIndicator('timeframe')}
              </th>

              {/* Column 5: Price / Level */}
              <th
                onClick={() => handleSortClick('price')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Price / Level</span>
                {renderSortIndicator('price')}
              </th>

              {/* Column 6: Distance */}
              <th
                onClick={() => handleSortClick('distance')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Distance</span>
                {renderSortIndicator('distance')}
              </th>

              {/* Column 7: Liquidity */}
              <th
                onClick={handleLiquidityClick}
                onDoubleClick={handleLiquidityDoubleClick}
                title="Click to sort; double-click to toggle display"
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Liquidity</span>
                {renderSortIndicator('liquidity')}
              </th>

              {/* Column 8: OI */}
              <th
                onClick={() => handleSortClick('oi')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>OI</span>
                {renderSortIndicator('oi')}
              </th>

              {/* Column 9: Turnover */}
              <th
                onClick={() => handleSortClick('turnover')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Turnover</span>
                {renderSortIndicator('turnover')}
              </th>

              {/* Column 10: Age */}
              <th
                onClick={() => handleSortClick('age')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Age</span>
                {renderSortIndicator('age')}
              </th>

              {/* Column 11: Status */}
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
          <tbody className={`divide-y divide-[#1E3A63]/50 ${isLoading && events.length > 0 ? 'opacity-40' : ''}`}>
            {events.length === 0 && !isLoading ? (
              <tr>
                <td colSpan={11} className="py-16 text-center text-[#8d90a0]">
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
                {/* Row numbers follow the visible table order, including expanded cluster children. */}
                {/* 2. Expandable Cluster Rows (PRD Section 6.1 & 15) */}
                {clusterGroups.multiClusters.map(({ clusterName, members }) => {
                  const isExpanded = !!expandedClusters[clusterName];
                  const memberSymbols = Array.from(new Set(members.map((m) => m.symbol))).join(', ');
                  const memberTimeframes = Array.from(
                    new Set(members.map((m) => TIMEFRAME_DISPLAY_MAP[m.timeframe] || m.timeframe))
                  ).join(' · ');

                  const clusterRowNumber = ++displayRowNumber;
                  return (
                    <React.Fragment key={`cluster-${clusterName}`}>
                      {/* Cluster Parent Row */}
                      <tr
                        onClick={() => toggleCluster(clusterName)}
                        className="bg-[#0C2444] hover:bg-[#102F59] transition-colors cursor-pointer border-t-2 border-[#1E3A63] border-b border-[#2A4B7C]/60 select-none"
                      >
                        <td className="w-10 py-2.5 px-2 text-right font-mono-nums text-xs text-[#8d90a0] tabular-nums">{clusterRowNumber}</td>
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
                                  'bg-[#10B981]'
                                }`}
                              />
                              <span
                                className={`text-xs font-medium ${
                                  'text-[#34D399]'
                                }`}
                              >
                                Completed
                              </span>
                            </div>
                          </div>
                        </td>
                      </tr>

                      {/* Expanded Child Event Rows (same 11-column order as table) */}
                      {isExpanded && members.map((member) => renderRow(member, ++displayRowNumber, true))}
                    </React.Fragment>
                  );
                })}

                {/* 2. Standalone Events */}
                {clusterGroups.standaloneEvents.map((evt) => renderRow(evt, ++displayRowNumber, false))}
              </>
            )}
          </tbody>
        </table>
        {isLoading && (
          <div aria-hidden="true" className="pointer-events-none absolute inset-x-0 top-[38px] z-10">
            {Array.from({ length: 8 }, (_, row) => (
              <div key={`table-skeleton-${row}`} className="grid h-10 animate-pulse grid-cols-[2.5rem_minmax(7rem,1.4fr)_minmax(7rem,1fr)_minmax(4rem,0.6fr)_repeat(4,minmax(5rem,1fr))_minmax(6rem,1.1fr)_minmax(5rem,0.9fr)_minmax(5rem,0.8fr)] items-center border-b border-[#1E3A63]/50 px-2">
                {Array.from({ length: 11 }, (_, column) => (
                  <span key={`table-skeleton-${row}-${column}`} className={`mx-2 h-3 rounded bg-[#1E3A63] ${column === 0 ? 'w-4' : column === 1 ? 'w-4/5' : column === 2 ? 'w-3/4' : 'w-2/3'}`} />
                ))}
              </div>
            ))}
          </div>
        )}
      </div>
    </div>
  );
};
