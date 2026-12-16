import React, { useState, useEffect, useMemo, useRef } from 'react';
import { CANONICAL_TIMEFRAMES, HTFEvent, SortColumn } from '../types/scanner';
import { useScannerStore } from '../store/useScannerStore';
import { eventDisplayLabel } from '../events/eventLogic';
import { formatFxPrice, getFxMetricPresentation } from '../fx/fxPresentation.ts';
import { formatScannerEventAge, getScannerAgeAnchorMs } from '../events/ageFormat.ts';
import {
  ChevronRight,
  ChevronDown,
  RotateCcw as ResetIcon,
  Layers,
  ArrowUp,
  ArrowDown,
  ChevronLeft,
  RefreshCw,
} from 'lucide-react';

interface ScannerTableProps {
  events: HTFEvent[];
  selectedClusterCounts: number[];
  isLoading: boolean;
  selectedEventId: string | null;
  onSelectEvent: (event: HTFEvent) => void;
  onTogglePin?: (eventId: string, e: React.MouseEvent) => void;
  onResetFilters: () => void;
  onRefresh: () => void;
  isRefreshing: boolean;
  emptyState?: { title: string; description: string };
}

type TableColumnKey = 'symbol' | 'event' | 'timeframe' | 'price' | 'oi' | 'turnover' | 'age' | 'status';
const TABLE_COLUMNS: { key: TableColumnKey; label: string }[] = [
  { key: 'symbol', label: 'Symbol' },
  { key: 'event', label: 'Event' },
  { key: 'timeframe', label: 'TF' },
  { key: 'price', label: 'Price / Level' },
  { key: 'oi', label: 'OI' },
  { key: 'turnover', label: 'Turnover' },
  { key: 'age', label: 'Age' },
  { key: 'status', label: 'Status' },
];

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

const fiatCodes = new Set(['USD', 'EUR', 'GBP', 'JPY', 'AUD', 'NZD', 'CAD', 'CHF']);

const CurrencyLogo: React.FC<{ code: string }> = ({ code }) => {
  return (
    <span className="inline-flex h-5 w-5 shrink-0 items-center justify-center overflow-hidden rounded-full border border-[#334155] bg-[#17253A]">
      <svg viewBox="0 0 30 30" aria-hidden="true" className="h-full w-full">
        {code === 'USD' && <>
          <rect width="30" height="30" fill="#fff" />
          {[3, 7, 11, 15, 19, 23, 27].map((y) => <rect key={y} y={y} width="30" height="2" fill="#B22234" />)}
          <rect width="14" height="15" fill="#3C3B6E" />
          <g fill="#fff">{[3, 7, 11].map((y) => [3, 7, 11].map((x) => <circle key={`${x}-${y}`} cx={x} cy={y} r=".7" />))}</g>
        </>}
        {code === 'EUR' && <>
          <rect width="30" height="30" fill="#003399" />
          {Array.from({ length: 12 }, (_, i) => <circle key={i} cx={15 + Math.cos(i * Math.PI / 6) * 7} cy={15 + Math.sin(i * Math.PI / 6) * 7} r="1" fill="#FFCC00" />)}
        </>}
        {code === 'GBP' && <>
          <rect width="30" height="30" fill="#012169" />
          <path d="M0 0 30 30M30 0 0 30" stroke="#fff" strokeWidth="6" />
          <path d="M0 0 30 30M30 0 0 30" stroke="#C8102E" strokeWidth="2" />
          <path d="M15 0v30M0 15h30" stroke="#fff" strokeWidth="9" /><path d="M15 0v30M0 15h30" stroke="#C8102E" strokeWidth="4" />
        </>}
        {code === 'JPY' && <><rect width="30" height="30" fill="#fff" /><circle cx="15" cy="15" r="7" fill="#BC002D" /></>}
        {(code === 'AUD' || code === 'NZD') && <>
          <rect width="30" height="30" fill={code === 'AUD' ? '#00008B' : '#00247D'} />
          <path d="M0 0 14 14M14 0 0 14" stroke="#fff" strokeWidth="3" /><path d="M0 0 14 14M14 0 0 14" stroke="#C8102E" strokeWidth="1" />
          <path d="M7 0v14M0 7h14" stroke="#fff" strokeWidth="4" /><path d="M7 0v14M0 7h14" stroke="#C8102E" strokeWidth="2" />
          {code === 'NZD' ? <g fill="#C8102E" stroke="#fff" strokeWidth=".7"><path d="m22 6 1 2 2-.3-1.4 1.5.8 2-1.8-1-1.7 1 .4-2-1.5-1.4 2 .1z"/><path d="m24 16 1 2 2-.3-1.4 1.5.8 2-1.8-1-1.7 1 .4-2-1.5-1.4 2 .1z"/></g> : <g fill="#fff"><circle cx="21" cy="7" r="1"/><circle cx="25" cy="15" r="1"/><circle cx="19" cy="22" r="1"/><circle cx="26" cy="25" r=".8"/></g>}
        </>}
        {code === 'CAD' && <><rect width="30" height="30" fill="#fff" /><path d="M0 0h7v30H0zm23 0h7v30h-7z" fill="#D80621" /><path d="m15 6 2 4 3-1-1 4 3 2-4 2 1 6-4-2-4 2 1-6-4-2 3-2-1-4 3 1z" fill="#D80621" /></>}
        {code === 'CHF' && <><rect width="30" height="30" fill="#D52B1E" /><path d="M12 5h6v7h7v6h-7v7h-6v-7H5v-6h7z" fill="#fff" /></>}
      </svg>
    </span>
  );
};

const SymbolLogo: React.FC<{ symbol?: string; market: HTFEvent['market'] }> = ({ symbol, market }) => {
  const normalizedSymbol = (symbol ?? '').toUpperCase().replace(/^FOREX:/, '').replace(/[^A-Z]/g, '');
  const fiatCurrencyPattern = Array.from(fiatCodes).join('|');
  const fiatPair = normalizedSymbol.match(new RegExp(`^(${fiatCurrencyPattern})(${fiatCurrencyPattern})$`));
  const assetCode = market === 'Forex'
    ? (fiatPair && fiatCodes.has(fiatPair[1]) ? fiatPair[1] : null)
    : market === 'Crypto Perps'
      ? normalizedSymbol.replace(/(USDT|USDC|BUSD|FDUSD|USD)$/, '')
      : null;
  const [imageFailed, setImageFailed] = useState(false);
  const monogram = normalizedSymbol.replace(/(USDT|USDC|BUSD|FDUSD|USD)$/, '').slice(0, 2) || normalizedSymbol.slice(0, 2) || '?';
  const symbolHash = Array.from(normalizedSymbol).reduce((hash, character) => hash * 31 + character.charCodeAt(0), 0);
  const avatarHue = Math.abs(symbolHash) % 360;
  const imageUrl = `https://cdn.jsdelivr.net/npm/cryptocurrency-icons@0.18.1/128/color/${assetCode?.toLowerCase()}.png`;

  useEffect(() => {
    setImageFailed(false);
  }, [symbol, market]);

  if (market === 'Forex' && fiatPair) {
    return (
      <span role="img" aria-label={`${fiatPair[1]} / ${fiatPair[2]} flags`} className="inline-flex h-7 w-7 shrink-0 items-center">
        <span className="-mr-2 z-10"><CurrencyLogo code={fiatPair[1]} /></span>
        <span><CurrencyLogo code={fiatPair[2]} /></span>
      </span>
    );
  }

  return (
    <span
      role="img"
      aria-label={`${symbol ?? 'Unknown symbol'} logo`}
      className="inline-flex h-7 w-7 shrink-0 items-center justify-center overflow-hidden rounded-full border border-[#1E3A63]"
      style={{ backgroundColor: `hsl(${avatarHue} 58% 34%)` }}
    >
      {assetCode && !imageFailed ? (
        <img
          src={imageUrl}
          alt=""
          className="h-full w-full object-cover"
          onError={() => setImageFailed(true)}
        />
      ) : (
        <span aria-hidden="true" className="text-[9px] font-bold tracking-tight text-white">
          {monogram}
        </span>
      )}
    </span>
  );
};

export const ScannerTable: React.FC<ScannerTableProps> = ({
  events,
  selectedClusterCounts,
  isLoading,
  selectedEventId,
  onSelectEvent,
  onResetFilters,
  onRefresh,
  isRefreshing,
  emptyState,
}) => {
  // Sorting state from Zustand store: Ascending -> Descending -> Scanner relevance per PRD 24.1
  const sortColumn = useScannerStore((s) => s.sortColumn);
  const sortDirection = useScannerStore((s) => s.sortDirection);
  const cycleSort = useScannerStore((s) => s.cycleSort);
  const selectedMarket = useScannerStore((s) => s.filters.market);
  const updateFilter = useScannerStore((s) => s.updateFilter);
  const eventOrderVersion = useScannerStore((s) => s.eventOrderVersion);
  const liveStoreEvents = useScannerStore((s) => s.events);
  const liveEventsById = useMemo(() => new Map(liveStoreEvents.map((event) => [event.id, event])), [liveStoreEvents]);
  const tableEventsById = useMemo(() => new Map(events.map((event) => [event.id, event])), [events]);
  const visibleEventIdsKey = events.map((event) => event.id).join('|');

  // Update visible table ages once per second while rows are present.
  const [nowTimestamp, setNowTimestamp] = useState<number>(Date.now());
  useEffect(() => {
    if (events.length === 0) return;
    const interval = setInterval(() => {
      if (!document.hidden) setNowTimestamp(Date.now());
    }, 5000);
    return () => clearInterval(interval);
  }, [events.length]);

  // Expandable clusters state: set of cluster names currently expanded
  const [expandedClusters, setExpandedClusters] = useState<Record<string, boolean>>({});
  const [visibleColumns, setVisibleColumns] = useState<Set<TableColumnKey>>(() => new Set(TABLE_COLUMNS.map((column) => column.key)));
  const [columnsMenuOpen, setColumnsMenuOpen] = useState(false);
  const [currentPage, setCurrentPage] = useState(1);
  const [pageSize, setPageSize] = useState(100);
  const currentPriceChanges = useRef(new Map<string, { price: number; direction: 'up' | 'down' | null }>());
  const visibleColumnCount = TABLE_COLUMNS.filter((column) => visibleColumns.has(column.key)).length;

  const toggleColumn = (key: TableColumnKey) => {
    setVisibleColumns((current) => {
      const next = new Set(current);
      if (next.has(key)) next.delete(key);
      else next.add(key);
      return next;
    });
  };

  useEffect(() => {
    for (const event of events) {
      const previousPriceState = currentPriceChanges.current.get(event.id);
      const direction = previousPriceState
        ? event.currentPrice > previousPriceState.price
          ? 'up'
          : event.currentPrice < previousPriceState.price
            ? 'down'
            : previousPriceState.direction
        : null;
      currentPriceChanges.current.set(event.id, { price: event.currentPrice, direction });
    }
  }, [events]);

  // Cycle sorting: Ascending -> Descending -> Scanner Relevance
  const handleSortClick = (col: SortColumn) => {
    cycleSort(col);
  };

  // Helper: Format price with intelligent precision
  const formatPrice = (price: number): string => {
    const trimTrailingZeros = (value: string) => value.replace(/0+$/, '').replace(/\.$/, '');
    if (price >= 1000) {
      return price.toLocaleString('en-US', { minimumFractionDigits: 2, maximumFractionDigits: 2 });
    } else if (price >= 1) {
      return trimTrailingZeros(price.toFixed(4));
    } else if (price >= 0.001) {
      return trimTrailingZeros(price.toFixed(6));
    } else {
      return trimTrailingZeros(price.toFixed(8));
    }
  };

  // Helper: Format compact number notation (K, M, B) per PRD Section 23.7
  const formatCompact = (val: number): string => {
    if (val >= 1e9) return `${(val / 1e9).toFixed(2)}B`;
    if (val >= 1e6) return `${(val / 1e6).toFixed(1)}M`;
    if (val >= 1e3) return `${(val / 1e3).toFixed(0)}K`;
    return val.toString();
  };

  const renderMarketButton = (event: HTFEvent) => {
    const marketFilter = event.market === 'Forex' ? 'Forex' : 'Crypto';
    const label = marketFilter === 'Forex' ? 'Forex' : 'Crypto';
    const isSelected = selectedMarket === marketFilter;
    const colorClasses = marketFilter === 'Forex'
      ? 'border-[#7A5A00] bg-[#B8860B] text-black hover:bg-[#A37400]'
      : 'border-[#6D28D9] bg-[#4C1D95] text-[#F3E8FF] hover:bg-[#5B21B6]';

    return (
      <button
        type="button"
        aria-label={`Filter table to ${label} events`}
        aria-pressed={isSelected}
        title={`Filter table to ${label} events`}
        onClick={(clickEvent) => {
          clickEvent.stopPropagation();
          updateFilter({ market: marketFilter });
        }}
        className={`inline-flex h-4 w-11 min-h-0 items-center justify-center rounded-full border px-1 text-center text-[9px] font-bold leading-none shadow-sm transition-colors focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-white ${colorClasses} ${isSelected ? 'ring-1 ring-white/60' : ''}`}
      >
        {label}
      </button>
    );
  };

  // Sorted events based on 3-state sort cycle
  const sortedEventIds = useMemo(() => {
    if (!sortColumn || sortDirection === 'default') {
      return events.map((event) => event.id); // Default order is already set by the filter service.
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
        case 'oi': {
          return compareOptionalNumber(a.openInterestUsd, b.openInterestUsd);
        }
        case 'turnover': {
          const turnA = a.turnover24hUsd ?? a.volume24hUsd;
          const turnB = b.turnover24hUsd ?? b.volume24hUsd;
          return compareOptionalNumber(turnA, turnB);
        }
        case 'age': {
          const inverseAgeTimestamp = (event: HTFEvent) => {
            const ageTimestamp = getScannerAgeAnchorMs(event.timeframe, event.age, nowTimestamp);
            return ageTimestamp === null ? null : -ageTimestamp;
          };
          return compareOptionalNumber(
            inverseAgeTimestamp(a),
            inverseAgeTimestamp(b),
          );
        }
        case 'status':
          return mult * a.status.localeCompare(b.status);
        default:
          return 0;
      }
    }).map((event) => event.id);
  }, [visibleEventIdsKey, eventOrderVersion, sortColumn, sortDirection]);
  const sortedEvents = useMemo(
    () => sortedEventIds.map((id) => liveEventsById.get(id) ?? tableEventsById.get(id)).filter((event): event is HTFEvent => Boolean(event)),
    [sortedEventIds, liveEventsById, tableEventsById],
  );
  const tableItems = useMemo(() => {
    const bySymbol = new Map<string, HTFEvent[]>();
    for (const event of sortedEvents) {
      const key = event.symbol?.trim().toUpperCase() || event.id;
      const members = bySymbol.get(key) ?? [];
      members.push(event);
      bySymbol.set(key, members);
    }

    const items: { key: string; symbol: string; members: HTFEvent[]; grouped: boolean }[] = [];
    for (const [key, members] of bySymbol) {
      const distinctTimeframes = new Set(members.map((event) => event.timeframe));
      if (distinctTimeframes.size >= 2) {
        if (selectedClusterCounts.includes(distinctTimeframes.size)) {
          items.push({ key: `symbol:${key}`, symbol: members[0].symbol ?? key, members, grouped: true });
        }
      } else {
        members.forEach((event) => items.push({ key: event.id, symbol: event.symbol ?? key, members: [event], grouped: false }));
      }
    }
    return items;
  }, [sortedEvents, selectedClusterCounts]);
  const pageCount = Math.max(1, Math.ceil(tableItems.length / pageSize));
  const pageItems = tableItems.slice((currentPage - 1) * pageSize, currentPage * pageSize);

  useEffect(() => {
    setCurrentPage(1);
  }, [visibleEventIdsKey, selectedClusterCounts]);

  useEffect(() => {
    if (currentPage > pageCount) setCurrentPage(pageCount);
  }, [currentPage, pageCount]);

  // Keep each qualifying symbol and its timeframe rows together on one page.
  const clusterGroups = useMemo(() => {
    return {
      multiClusters: pageItems.filter((item) => item.grouped),
      standaloneEvents: pageItems.filter((item) => !item.grouped).flatMap((item) => item.members),
    };
  }, [pageItems]);

  const toggleCluster = (clusterName: string) => {
    setExpandedClusters((prev) => ({
      ...prev,
      [clusterName]: !(prev[clusterName] ?? true),
    }));
  };

  const areAllClustersExpanded = clusterGroups.multiClusters.every(
    ({ key }) => expandedClusters[key] ?? true
  );
  const setAllClustersExpanded = () => {
    const nextExpanded = !areAllClustersExpanded;
    setExpandedClusters((prev) => ({
      ...prev,
      ...Object.fromEntries(clusterGroups.multiClusters.map(({ key }) => [key, nextExpanded])),
    }));
  };

  // Show live crossing state until close, then the latest completed outcome.
  const renderEventCell = (evt: HTFEvent) => {
    const isCrossed = evt.lifecycleState === 'LIVE_AWAITING_CLOSE';
    const outcome = evt.latestEventOutcome ?? evt.eventType;
    const display = evt.market === 'Forex' && isCrossed
      ? evt.referenceType === 'HIGH' ? 'High Crossed' : 'Low Crossed'
      : eventDisplayLabel(evt.referenceType, evt.lifecycleState, outcome);
    const showPendingClose = evt.market !== 'Forex' && evt.candleConfirmationPending;
    const displayText = showPendingClose ? `${display} · Pending close` : display;
    const isHighEvent = display.startsWith('High');
    const isLowEvent = display.startsWith('Low');
    const colorClasses = showPendingClose
      ? 'bg-[#78350F]/50 text-[#FCD34D] border-[#D97706]/60'
      : isHighEvent
      ? 'bg-[#064E3B]/70 text-[#6EE7B7] border-[#059669]/60'
      : isLowEvent
      ? 'bg-[#7F1D1D]/70 text-[#FCA5A5] border-[#EF4444]/60'
      : !outcome
      ? 'bg-[#8d90a0]/10 text-[#c3c6d7] border-[#8d90a0]/20'
      : 'bg-[#8d90a0]/10 text-[#c3c6d7] border-[#8d90a0]/20';
    return (
      <span className="inline-flex items-center gap-1.5 whitespace-nowrap">
        {isHighEvent && <ArrowUp className="w-4 h-4 shrink-0 text-[#34D399]" strokeWidth={3.5} aria-hidden="true" />}
        {isLowEvent && <ArrowDown className="w-4 h-4 shrink-0 text-[#F87171]" strokeWidth={3.5} aria-hidden="true" />}
        <span
          title={showPendingClose ? 'Waiting for verified exchange candle data before resolving this event.' : undefined}
          className={`inline-flex items-center px-2 py-1 rounded-md text-xs font-semibold border ${colorClasses}`}
        >
          {displayText}
        </span>
      </span>
    );
  };

  const renderPriceLevel = (evt: HTFEvent, priceColor = 'text-white') => {
    const referenceSide = evt.referenceType || (evt.eventType?.startsWith('HIGH') ? 'HIGH' : 'LOW');
    const sideColor = referenceSide === 'HIGH' ? 'text-[#34D399]' : 'text-[#F87171]';
    return (
      <div className="flex flex-col">
        <span className={`font-mono-nums font-semibold ${priceColor}`}>{evt.market === 'Forex' ? formatFxPrice(evt.symbol, evt.currentPrice, evt.quoteCurrency) : `$${formatPrice(evt.currentPrice)}`}</span>
        <span className="text-[10px] text-[#8d90a0] font-mono-nums">
          lvl {evt.market === 'Forex' ? formatFxPrice(evt.symbol, evt.referenceLevel, evt.quoteCurrency) : `$${formatPrice(evt.referenceLevel)}`}{' '}
          <span className={`font-semibold ${sideColor}`}>({referenceSide})</span>
        </span>
      </div>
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
  const renderRow = (rowEvent: HTFEvent, rowNumber: number, isIndented = false) => {
    const evt = liveEventsById.get(rowEvent.id) ?? rowEvent;
    const showNewBadge = typeof evt.newUntil === 'number' && nowTimestamp < evt.newUntil;
    const isSelected = selectedEventId === evt.id;
    const previousPriceState = currentPriceChanges.current.get(evt.id);
    const priceDirection = previousPriceState
      ? evt.currentPrice > previousPriceState.price
        ? 'up'
        : evt.currentPrice < previousPriceState.price
          ? 'down'
          : previousPriceState.direction
      : null;
    const oiVal = evt.openInterestUsd;
    const oiDirection = evt.openInterestDirection;
    const oiDeltaLabel = evt.openInterestDeltaPct === undefined
      ? ''
      : `${Math.abs(evt.openInterestDeltaPct).toFixed(2)}%`;
    const oiDirectionLabel = oiDirection === 'up'
      ? `OI contracts increased${oiDeltaLabel ? ` ${oiDeltaLabel}` : ''} over the last one-minute sample`
      : oiDirection === 'down'
        ? `OI contracts decreased${oiDeltaLabel ? ` ${oiDeltaLabel}` : ''} over the last one-minute sample`
        : oiDirection === 'flat'
          ? 'OI contracts were unchanged over the last one-minute sample'
          : 'Waiting for a second one-minute OI sample';
    const turnoverVal = evt.turnover24hUsd ?? evt.volume24hUsd;
    const turnoverDirection = evt.turnoverDirection;
    const turnoverDeltaLabel = evt.turnoverDeltaPct === undefined
      ? ''
      : `${Math.abs(evt.turnoverDeltaPct).toFixed(2)}%`;
    const turnoverDirectionLabel = turnoverDirection === 'up'
      ? `24-hour turnover increased${turnoverDeltaLabel ? ` ${turnoverDeltaLabel}` : ''} over the last one-minute sample`
      : turnoverDirection === 'down'
        ? `24-hour turnover decreased${turnoverDeltaLabel ? ` ${turnoverDeltaLabel}` : ''} over the last one-minute sample`
        : turnoverDirection === 'flat'
          ? '24-hour turnover was unchanged over the last one-minute sample'
          : 'Waiting for a second one-minute turnover sample';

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
        } ${showNewBadge ? 'border-l-2 border-l-[#38BDF8]' : ''}`}
      >
        {/* 1. Row number */}
        <td className="w-10 py-2 px-2 text-right font-mono-nums text-xs text-[#8d90a0] tabular-nums">
          {rowNumber}
        </td>
        {/* 2. Symbol + Market badge + NEW indicator */}
        <td hidden={!visibleColumns.has('symbol')} className={`py-2 px-3 ${isIndented ? 'pl-8' : ''}`}>
          <div className="flex items-center gap-2">
            <SymbolLogo key={`${evt.market}:${evt.symbol}`} symbol={evt.symbol} market={evt.market} />
            <div className="flex flex-col">
              <div className="flex items-center gap-1.5">
                <span className="font-semibold text-white tracking-tight">
                  {evt.symbol ?? 'UNVERIFIED'}
                </span>
                {/* Temporary subtle NEW badge without jumping rows per PRD 25.1 */}
                {showNewBadge && (
                  <span className="px-1 py-0.5 rounded text-[9px] font-bold tracking-wider bg-[#38BDF8]/20 text-[#38BDF8] border border-[#38BDF8]/40 animate-pulse">
                    NEW
                  </span>
                )}
              </div>
              {renderMarketButton(evt)}
            </div>
          </div>
        </td>

        {/* 3. Event */}
        <td hidden={!visibleColumns.has('event')} className="py-2 px-3">{renderEventCell(evt)}</td>

        {/* 4. Timeframe: e.g. "D", "W", "M", etc. */}
        <td hidden={!visibleColumns.has('timeframe')} className="py-2 px-3">
          <span className="font-mono-nums text-xs text-[#d4e4fa] font-medium">
            {TIMEFRAME_DISPLAY_MAP[evt.timeframe] || evt.timeframe}
          </span>
        </td>

        {/* 5. Price / Level: current price, HTF level and HIGH or LOW */}
        <td hidden={!visibleColumns.has('price')} className="py-2 px-3">{renderPriceLevel(evt, priceDirection === 'up' ? 'text-[#34D399]' : priceDirection === 'down' ? 'text-[#F87171]' : 'text-white')}</td>

        {/* 6. OI: monetary Open Interest formatted with K/M/B */}
        <td hidden={!visibleColumns.has('oi')} className="py-2 px-3 font-mono-nums tabular-nums text-white">
          <div className="flex items-center gap-1.5">
            <span>{evt.market === 'Forex' ? getFxMetricPresentation(evt).openInterest : oiVal === undefined ? 'UNVERIFIED' : `$${formatCompact(oiVal)}`}</span>
            <span
              title={oiDirectionLabel}
              aria-label={oiDirectionLabel}
              className={`text-[10px] font-semibold ${
                oiDirection === 'up'
                  ? 'text-[#34D399]'
                  : oiDirection === 'down'
                    ? 'text-[#F87171]'
                    : oiDirection === 'flat'
                      ? 'text-[#8d90a0]'
                      : 'text-[#64748B]'
              }`}
            >
              {oiDirection === 'up' ? '▲' : oiDirection === 'down' ? '▼' : oiDirection === 'flat' ? '•' : '—'}
              {oiDeltaLabel ? ` ${oiDeltaLabel}` : ''}
            </span>
          </div>
        </td>

        {/* 7. Turnover: monetary trading volume formatted with K/M/B */}
        <td hidden={!visibleColumns.has('turnover')} className="py-2 px-3 font-mono-nums tabular-nums font-medium text-white">
          <div className="flex items-center gap-1.5">
            <span>{evt.market === 'Forex' ? getFxMetricPresentation(evt).turnover : turnoverVal === undefined ? 'UNVERIFIED' : `$${formatCompact(turnoverVal)}`}</span>
            <span
              title={turnoverDirectionLabel}
              aria-label={turnoverDirectionLabel}
              className={`text-[10px] font-semibold ${
                turnoverDirection === 'up'
                  ? 'text-[#34D399]'
                  : turnoverDirection === 'down'
                    ? 'text-[#F87171]'
                    : turnoverDirection === 'flat'
                      ? 'text-[#8d90a0]'
                      : 'text-[#64748B]'
              }`}
            >
              {turnoverDirection === 'up' ? '▲' : turnoverDirection === 'down' ? '▼' : turnoverDirection === 'flat' ? '•' : '—'}
              {turnoverDeltaLabel ? ` ${turnoverDeltaLabel}` : ''}
            </span>
          </div>
        </td>

        {/* 8. Age: relative time (12s, 4m) updating every 10 to 30s */}
        <td hidden={!visibleColumns.has('age')} className="py-2 px-3 font-mono-nums text-xs text-[#8d90a0]">
          {formatScannerEventAge(evt.timeframe, evt.age, nowTimestamp)}
        </td>

        {/* 9. Status: a dot plus text */}
        <td hidden={!visibleColumns.has('status')} className="py-2 px-3">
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
      <div className="md:hidden flex-1 overflow-y-auto overscroll-contain p-3 space-y-2.5 relative">
        {events.length === 0 && !isLoading ? (
          <div className="py-12 text-center text-[#8d90a0]">
            <div className="flex flex-col items-center justify-center gap-3">
              <div className="w-10 h-10 rounded-full bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-[#8d90a0]">
                ✕
              </div>
              <div className="text-sm font-semibold text-white">
                {emptyState?.title ?? 'No matching HTF events found'}
              </div>
              {emptyState?.description && (
                <p className="max-w-lg text-xs leading-relaxed text-[#8d90a0]">{emptyState.description}</p>
              )}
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
            const showNewBadge = typeof evt.newUntil === 'number' && nowTimestamp < evt.newUntil;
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
                  } ${showNewBadge ? 'border-l-2 border-l-[#38BDF8]' : ''}`}
              >
                {/* Header: Symbol + Event + Timeframe */}
                <div className="flex items-center justify-between pb-2 border-b border-[#1E3A63]/60">
                  <div className="flex items-center gap-2">
                    <span className="w-6 text-right font-mono-nums text-[10px] text-[#8d90a0] tabular-nums">{index + 1}</span>
                    <SymbolLogo key={`${evt.market}:${evt.symbol}`} symbol={evt.symbol} market={evt.market} />
                    <span className="font-bold text-white text-sm">{evt.symbol}</span>
                    {renderMarketButton(evt)}
                    {showNewBadge && (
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
                <div className="grid min-w-0 grid-cols-[minmax(0,1fr)_minmax(0,1.2fr)_auto] gap-1.5 pt-2 border-t border-[#1E3A63]/60 text-xs">
                  <div className="min-w-0">
                    <span className="text-[#8d90a0] block text-[10px]">Price / Level</span>
                    {renderPriceLevel(evt)}
                  </div>

                  <div className="min-w-0">
                    <span className="text-[#8d90a0] block text-[10px]">Turnover / OI</span>
                    <span className="block truncate font-mono-nums text-[#d4e4fa]">
                      {evt.market === 'Forex' ? 'N/A / N/A' : `${turnoverVal === undefined ? 'UNVERIFIED' : `$${formatCompact(turnoverVal)}`} / ${oiVal === undefined ? 'UNVERIFIED' : `$${formatCompact(oiVal)}`}`}
                    </span>
                  </div>

                  <div className="text-left whitespace-nowrap">
                    <span className="text-[#8d90a0] block text-[10px]">Age</span>
                    <span className="font-mono-nums text-[#8d90a0]">
                      {formatScannerEventAge(evt.timeframe, evt.age, nowTimestamp)}
                    </span>
                  </div>
                </div>
              </div>
            );
          })
        )}
        {isLoading && events.length === 0 && (
          <div aria-hidden="true" className="pointer-events-none absolute inset-x-3 top-3 z-10 animate-pulse space-y-2.5">
            {Array.from({ length: 8 }, (_, row) => (
              <div key={`mobile-skeleton-${row}`} className="h-[138px] rounded-lg border border-[#1E3A63] bg-[#0F284B]/95 p-3">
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
      <div className="hidden md:flex md:flex-col flex-1 min-h-0">
        <div className="flex items-center justify-between gap-3 px-4 py-2.5 bg-[#08162B] border-b border-[#1E3A63]">
          <div className="flex items-center gap-3">
            <span className="text-xs font-semibold text-[#d4e4fa]">{events.length} events</span>
            {clusterGroups.multiClusters.length > 0 && (
              <button
                type="button"
                onClick={setAllClustersExpanded}
                className="text-xs font-medium text-[#38BDF8] hover:text-white transition-colors"
                aria-label={areAllClustersExpanded ? 'Collapse all symbol groups' : 'Expand all symbol groups'}
              >
                {areAllClustersExpanded ? 'Collapse all' : 'Expand all'}
              </button>
            )}
          </div>
          <div className="flex items-center gap-2">
            <div className="relative">
              <button
                type="button"
                aria-haspopup="true"
                aria-expanded={columnsMenuOpen}
                onClick={() => setColumnsMenuOpen((open) => !open)}
                className="inline-flex items-center gap-1.5 px-2 py-1 rounded text-xs text-[#c3c6d7] bg-[#0F284B] border border-[#1E3A63] hover:border-[#2A4B7C]"
              >
                Columns <ChevronDown className="w-3.5 h-3.5" />
              </button>
              {columnsMenuOpen && (
                <div className="absolute right-0 top-full mt-1 z-40 min-w-40 rounded border border-[#1E3A63] bg-[#08162B] p-2 shadow-xl">
                  {TABLE_COLUMNS.map((column) => (
                    <label key={column.key} className="flex items-center gap-2 px-1.5 py-1 text-xs text-[#d4e4fa] cursor-pointer hover:bg-[#0F284B] rounded">
                      <input
                        type="checkbox"
                        checked={visibleColumns.has(column.key)}
                        onChange={() => toggleColumn(column.key)}
                        className="accent-[#2563eb]"
                      />
                      {column.label}
                    </label>
                  ))}
                </div>
              )}
            </div>
            <button
              type="button"
              onClick={onRefresh}
              disabled={isRefreshing}
              aria-label="Refresh table and Status"
              title="Refresh table and Status"
              className="inline-flex items-center justify-center p-1.5 rounded bg-[#0F284B] border border-[#1E3A63] hover:border-[#2A4B7C] text-[#c3c6d7] hover:text-white disabled:opacity-50"
            >
              <RefreshCw className={`w-3.5 h-3.5 text-[#38BDF8] ${isRefreshing ? 'animate-spin' : ''}`} />
            </button>
          </div>
        </div>
        <div className="flex-1 overflow-auto overscroll-contain relative">
        <table className="w-full border-collapse text-left text-xs whitespace-nowrap">
          {/* Frozen Sticky Header per PRD & User Requirement */}
          <thead className="sticky top-0 z-20 bg-[#08162B] border-b border-[#1E3A63] shadow-xs">
            <tr className="text-[#8d90a0] font-medium tracking-wide">
              {/* Column 1: Row number */}
              <th className="w-10 py-2.5 px-2 text-right text-xs text-[#8d90a0] sticky top-0 bg-[#08162B]">#</th>

              {/* Column 2: Symbol */}
              <th
                hidden={!visibleColumns.has('symbol')}
                onClick={() => handleSortClick('symbol')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Symbol</span>
                {renderSortIndicator('symbol')}
              </th>

              {/* Column 3: Event */}
              <th
                hidden={!visibleColumns.has('event')}
                onClick={() => handleSortClick('event')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
                title="Price vs previous completed candle High/Low"
              >
                <span>Event</span>
                {renderSortIndicator('event')}
              </th>

              {/* Column 4: Timeframe */}
              <th
                hidden={!visibleColumns.has('timeframe')}
                onClick={() => handleSortClick('timeframe')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Timeframe</span>
                {renderSortIndicator('timeframe')}
              </th>

              {/* Column 5: Price / Level */}
              <th
                hidden={!visibleColumns.has('price')}
                onClick={() => handleSortClick('price')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Price / Level</span>
                {renderSortIndicator('price')}
              </th>

              {/* Column 6: OI */}
              <th
                hidden={!visibleColumns.has('oi')}
                onClick={() => handleSortClick('oi')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>OI</span>
                {renderSortIndicator('oi')}
              </th>

              {/* Column 8: Turnover */}
              <th
                hidden={!visibleColumns.has('turnover')}
                onClick={() => handleSortClick('turnover')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Turnover</span>
                {renderSortIndicator('turnover')}
              </th>

              {/* Column 9: Age */}
              <th
                hidden={!visibleColumns.has('age')}
                onClick={() => handleSortClick('age')}
                className="py-2.5 px-3 cursor-pointer hover:text-white transition-colors sticky top-0 bg-[#08162B]"
              >
                <span>Age</span>
                {renderSortIndicator('age')}
              </th>

              {/* Column 10: Status */}
              <th
                hidden={!visibleColumns.has('status')}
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
            {events.length === 0 && !isLoading ? (
              <tr>
                <td colSpan={visibleColumnCount + 1} className="py-16 text-center text-[#8d90a0]">
                  <div className="flex flex-col items-center justify-center gap-3">
                    <div className="w-10 h-10 rounded-full bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-[#8d90a0]">
                      ✕
                    </div>
                    <div className="text-sm font-medium text-[#d4e4fa]">
                      {emptyState?.title ?? 'No higher timeframe events match the current filter criteria'}
                    </div>
                    {emptyState?.description && (
                      <p className="max-w-xl whitespace-normal text-xs leading-relaxed text-[#8d90a0]">{emptyState.description}</p>
                    )}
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
                {/* Expandable groups: one symbol with active events on 2+ timeframes. */}
                {clusterGroups.multiClusters.map(({ key: clusterName, symbol, members }) => {
                  const isExpanded = expandedClusters[clusterName] ?? true;
                  const timeframeCount = new Set(members.map((member) => member.timeframe)).size;
                  const timeframeBadgeTones: Record<number, { backgroundColor: string; color: string; borderColor: string }> = {
                    2: { backgroundColor: '#324A5F', color: '#FFFFFF', borderColor: '#324A5F' },
                    3: { backgroundColor: '#1B2A41', color: '#FFFFFF', borderColor: '#1B2A41' },
                    4: { backgroundColor: '#FB6376', color: '#1F2937', borderColor: '#FB6376' },
                    5: { backgroundColor: '#5D2A42', color: '#FFFFFF', borderColor: '#5D2A42' },
                    6: { backgroundColor: '#000000', color: '#FFFFFF', borderColor: '#000000' },
                  };
                  const timeframeBadgeTone = timeframeBadgeTones[Math.min(timeframeCount, 6)] ?? timeframeBadgeTones[2];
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
                        <td colSpan={visibleColumnCount} className="py-2.5 px-3">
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
                                <span
                                  style={timeframeBadgeTone}
                                  className="px-2 py-0.5 rounded text-[11px] font-mono-nums font-semibold border"
                                >
                                  {timeframeCount} timeframes
                                </span>
                              </div>
                              <SymbolLogo symbol={symbol} market={members[0].market} />
                              <span className="font-semibold text-white font-mono-nums tracking-tight">
                                {symbol}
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

                      {/* Expanded Child Event Rows (same 9-column order as table) */}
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
        {isLoading && events.length === 0 && (
          <div aria-hidden="true" className="pointer-events-none absolute inset-x-0 top-[38px] z-10 animate-pulse">
            {Array.from({ length: 8 }, (_, row) => (
              <div key={`table-skeleton-${row}`} className="grid h-10 grid-cols-[2.5rem_minmax(7rem,1.4fr)_minmax(7rem,1fr)_minmax(4rem,0.6fr)_repeat(2,minmax(5rem,1fr))_minmax(6rem,1.1fr)_minmax(5rem,0.9fr)_minmax(5rem,0.8fr)] items-center border-b border-[#1E3A63]/50 px-2">
                {Array.from({ length: 9 }, (_, column) => (
                  <span key={`table-skeleton-${row}-${column}`} className={`mx-2 h-3 rounded bg-[#1E3A63] ${column === 0 ? 'w-4' : column === 1 ? 'w-4/5' : column === 2 ? 'w-3/4' : 'w-2/3'}`} />
                ))}
              </div>
            ))}
          </div>
        )}
        </div>
        <div className="flex items-center justify-between gap-3 px-4 py-2 bg-[#08162B] border-t border-[#1E3A63] text-xs">
          <div className="flex items-center gap-3">
            <span className="text-[#8d90a0]">
              Showing {tableItems.length === 0 ? 0 : (currentPage - 1) * pageSize + 1}–{Math.min(currentPage * pageSize, tableItems.length)} of {tableItems.length} rows
            </span>
            <label className="flex items-center gap-1.5 text-[#8d90a0]">
              Rows per page
              <select
                value={pageSize}
                onChange={(event) => {
                  setPageSize(Number(event.target.value));
                  setCurrentPage(1);
                }}
                aria-label="Rows per page"
                className="rounded border border-[#1E3A63] bg-[#0F284B] px-1.5 py-1 text-[#d4e4fa]"
              >
                {[100, 200, 500].map((size) => <option key={size} value={size}>{size}</option>)}
              </select>
            </label>
          </div>
          <div className="flex items-center gap-1">
            <button type="button" aria-label="Previous page" disabled={currentPage === 1} onClick={() => setCurrentPage((page) => Math.max(1, page - 1))} className="p-1 rounded border border-[#1E3A63] text-[#c3c6d7] disabled:opacity-40">
              <ChevronLeft className="w-3.5 h-3.5" />
            </button>
            {Array.from({ length: pageCount }, (_, index) => index + 1).map((page) => (
              <button key={page} type="button" aria-label={`Page ${page}`} aria-current={currentPage === page ? 'page' : undefined} onClick={() => setCurrentPage(page)} className={`min-w-6 px-1.5 py-1 rounded border text-xs ${currentPage === page ? 'bg-[#2563eb] text-white border-[#2563eb]' : 'text-[#c3c6d7] border-[#1E3A63]'}`}>
                {page}
              </button>
            ))}
            <button type="button" aria-label="Next page" disabled={currentPage === pageCount} onClick={() => setCurrentPage((page) => Math.min(pageCount, page + 1))} className="p-1 rounded border border-[#1E3A63] text-[#c3c6d7] disabled:opacity-40">
              <ChevronRight className="w-3.5 h-3.5" />
            </button>
          </div>
        </div>
      </div>
    </div>
  );
};
