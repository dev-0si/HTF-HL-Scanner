import React, { useState, useEffect } from 'react';
import { HTFEvent, TIMEFRAME_LABELS } from '../types/scanner';
import {
  X,
  ChevronDown,
  ChevronRight,
  ChevronLeft,
} from 'lucide-react';
import { EventChart } from './EventChart';

interface EventDetailDrawerProps {
  event: HTFEvent | null;
  events?: HTFEvent[];
  onSelectEvent?: (event: HTFEvent) => void;
  onClose: () => void;
  onTogglePin?: (eventId: string) => void;
  onOpenAlertModal?: (event: HTFEvent) => void;
}

export const EventDetailDrawer: React.FC<EventDetailDrawerProps> = ({
  event,
  events = [],
  onSelectEvent,
  onClose,
}) => {
  const [isTechDetailsOpen, setIsTechDetailsOpen] = useState(false);

  const currentIndex = event ? events.findIndex((e) => e.id === event.id) : -1;
  const hasPrevious = currentIndex > 0;
  const hasNext = currentIndex !== -1 && currentIndex < events.length - 1;

  const handlePrevious = () => {
    if (hasPrevious && onSelectEvent) {
      onSelectEvent(events[currentIndex - 1]);
    }
  };

  const handleNext = () => {
    if (hasNext && onSelectEvent) {
      onSelectEvent(events[currentIndex + 1]);
    }
  };

  // Keyboard navigation: Left/Up = Previous, Right/Down = Next, Escape = Close (PRD 26.7 & design.md 16.8 / 25)
  useEffect(() => {
    if (!event) return;

    const handleKeyDown = (e: KeyboardEvent) => {
      const target = e.target as HTMLElement | null;
      if (
        target &&
        (target.tagName === 'INPUT' ||
          target.tagName === 'TEXTAREA' ||
          target.tagName === 'SELECT' ||
          target.isContentEditable)
      ) {
        return;
      }

      if (e.key === 'Escape') {
        e.preventDefault();
        onClose();
      } else if (e.key === 'ArrowLeft' || e.key === 'ArrowUp') {
        if (hasPrevious && onSelectEvent) {
          e.preventDefault();
          onSelectEvent(events[currentIndex - 1]);
        }
      } else if (e.key === 'ArrowRight' || e.key === 'ArrowDown') {
        if (hasNext && onSelectEvent) {
          e.preventDefault();
          onSelectEvent(events[currentIndex + 1]);
        }
      }
    };

    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [event, events, currentIndex, hasPrevious, hasNext, onSelectEvent, onClose]);

  if (!event) return null;

  const formatPrice = (price: number): string => {
    if (price >= 1000) {
      return price.toLocaleString('en-US', {
        minimumFractionDigits: 2,
        maximumFractionDigits: 2,
      });
    } else if (price >= 1) {
      return price.toFixed(2);
    } else if (price >= 0.001) {
      return price.toFixed(4);
    } else {
      return price.toFixed(8);
    }
  };

  const formatCompactUsd = (val?: number): string => {
    if (val === undefined) return '-';
    if (val >= 1e9) return `$${(val / 1e9).toFixed(2)}B`;
    if (val >= 1e6) return `$${(val / 1e6).toFixed(1)}M`;
    if (val >= 1e3) return `$${(val / 1e3).toFixed(0)}K`;
    return `$${val.toFixed(0)}`;
  };

  const tfFullName = TIMEFRAME_LABELS[event.timeframe] || event.timeframe;
  const refSide =
    event.referenceType || (event.eventType?.startsWith('HIGH') ? 'HIGH' : 'LOW');
  const refSideLabel = refSide === 'HIGH' ? 'High' : 'Low';
  const marketLabel = event.market === 'Crypto Perps' ? 'Crypto' : event.market;

  // PRD 26.4 & design.md 16.4 exact plain-English summary wording:
  // Example: "Daily High detected near $67,530."
  const plainEnglishSummary = `${tfFullName} ${refSideLabel} detected near $${formatPrice(
    event.referenceLevel
  )}.`;

  const turnoverVal = event.turnover24hUsd ?? event.volume24hUsd;
  const oiVal = event.openInterestUsd;
  const absoluteDistance = Math.abs(event.currentPrice - event.referenceLevel);
  const bidDepth = event.orderBookImbalance?.bidDepthPct;
  const askDepth = event.orderBookImbalance?.askDepthPct;

  const referenceHigh =
    refSide === 'HIGH'
      ? `$${formatPrice(event.referenceLevel)}`
      : '—';
  const referenceLow =
    refSide === 'LOW'
      ? `$${formatPrice(event.referenceLevel)}`
      : '—';

  const statusText = 'Completed';
  const outcomeLabels: Record<string, string> = {
    'HIGH BREAK': 'High Break',
    'HIGH SWEEP': 'High Sweep',
    'LOW BREAK': 'Low Break',
    'LOW SWEEP': 'Low Sweep',
  };

  return (
    <>
      {/* Backdrop for mobile / smaller viewports */}
      <div
        className="fixed inset-0 bg-black/50 backdrop-blur-xs z-40 xl:hidden"
        onClick={onClose}
        aria-hidden="true"
      />

      {/* Drawer Container: full-screen on mobile, ~400px right-side drawer on desktop (PRD 26.1 & 26.2) */}
      <aside
        aria-label="Event Detail Drawer"
        className="fixed inset-0 z-50 md:fixed md:top-[68px] md:right-0 md:bottom-0 md:left-auto md:w-[400px] xl:relative xl:top-auto xl:right-auto xl:bottom-auto xl:left-auto xl:w-[400px] xl:shrink-0 bg-[#0F284B] border-l border-[#1E3A63] flex flex-col h-full shadow-2xl overflow-hidden animate-in slide-in-from-right duration-150"
      >
        {/* ============================================================== */}
        {/* 1. HEADER: symbol, market badge, event type, timeframe, NEW    */}
        {/*    (PRD Section 26.3 & design.md Section 16.4)                 */}
        {/* ============================================================== */}
        <div className="p-4 bg-[#08162B] border-b border-[#1E3A63] shrink-0 flex items-start justify-between gap-3">
          <div className="space-y-1">
            <div className="flex items-center gap-2 flex-wrap">
              <h2 className="font-display font-bold text-base text-white tracking-tight">
                  {event.symbol ?? '-'}
              </h2>
              <span className="px-1.5 py-0.5 rounded text-[11px] font-medium bg-[#14335E] border border-[#2A4B7C] text-[#d4e4fa]">
                [{marketLabel}]
              </span>
              {event.isNewArrival && (
                <span className="px-1.5 py-0.5 rounded text-[10px] font-bold tracking-wider bg-[#38BDF8]/20 text-[#38BDF8] border border-[#38BDF8]/40">
                  NEW
                </span>
              )}
            </div>

            <div className="flex items-center gap-1.5 text-xs text-[#38BDF8] font-mono-nums font-medium">
              <span>{event.latestEventOutcome ? outcomeLabels[event.latestEventOutcome] ?? '—' : '—'}</span>
              <span className="text-[#8d90a0]">·</span>
              <span>{event.timeframe}</span>
              <span className="text-[#8d90a0]">·</span>
              <span className="text-[#c3c6d7]">{tfFullName}</span>
            </div>
          </div>

          <button
            onClick={onClose}
            type="button"
            className="p-1.5 rounded hover:bg-[#14335E] text-[#8d90a0] hover:text-white transition-colors cursor-pointer"
            title="Close (Esc)"
            aria-label="Close drawer"
          >
            <X className="w-4 h-4" />
          </button>
        </div>

        {/* Scrollable Content Body */}
        <div className="flex-1 overflow-y-auto p-4 space-y-4 text-xs">
          {/* ============================================================== */}
          {/* 2. PLAIN-ENGLISH SUMMARY (PRD Section 26.4 & design.md 16.4)   */}
          {/* ============================================================== */}
          <div className="p-3 rounded bg-[#08162B] border border-[#1E3A63] space-y-1.5">
            <p className="text-sm font-semibold text-white leading-snug">
              {plainEnglishSummary}
            </p>
            <div className="flex items-center gap-2 text-[11px] font-mono-nums">
              <span
                className={`w-2 h-2 rounded-full shrink-0 ${
                  event.status === 'pending'
                    ? 'bg-[#fbbf24] animate-pulse'
                    : event.status === 'stale'
                    ? 'bg-[#F59E0B]'
                    : 'bg-[#10B981]'
                }`}
              />
              <span
                className={
                  event.status === 'pending'
                    ? 'text-[#fbbf24] font-semibold'
                    : event.status === 'stale'
                    ? 'text-[#F59E0B] font-medium'
                    : 'text-[#34D399] font-medium'
                }
              >
                {statusText}
              </span>
            </div>
          </div>

          {/* ============================================================== */}
          {/* 3. CHART AREA (PRD Section 26.5 & design.md Section 17)        */}
          {/* ============================================================== */}
          <EventChart event={event} />

          {/* ============================================================== */}
          {/* 4. COMPACT TECHNICAL METRICS (design.md Section 18)            */}
          {/*    Fields: HTF Level, Current Price, Distance to Level,        */}
          {/*    Liquidity, Open Interest, Turnover                          */}
          {/* ============================================================== */}
          <div className="rounded bg-[#08162B] border border-[#1E3A63] divide-y divide-[#1E3A63]/60">
            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">HTF Level</span>
              <span className="font-mono-nums font-semibold text-white">
                ${formatPrice(event.referenceLevel)} ({refSide})
              </span>
            </div>

            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">Current Price</span>
              <span className="font-mono-nums font-semibold text-white">
                ${formatPrice(event.currentPrice)}
              </span>
            </div>

            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">Distance to Level</span>
              <span
                className={`font-mono-nums font-semibold ${
                  (event.deltaPct ?? 0) >= 0 ? 'text-[#34D399]' : 'text-[#F87171]'
                }`}
              >
                {event.deltaPct === undefined ? '-'
                  : event.deltaPct >= 0
                  ? `+${event.deltaPct.toFixed(2)}%`
                  : `${event.deltaPct.toFixed(2)}%`}{' '}
                <span className="text-[#8d90a0] font-normal">
                  (${formatPrice(absoluteDistance)})
                </span>
              </span>
            </div>

            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">Liquidity</span>
              <span className="font-mono-nums text-[#d4e4fa]">
                {bidDepth === undefined || askDepth === undefined ? '-' : `${bidDepth}% / ${askDepth}%`}
              </span>
            </div>

            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">Open Interest</span>
              <span className="font-mono-nums font-semibold text-white">
                {formatCompactUsd(oiVal)}
              </span>
            </div>

            <div className="px-3 py-2 flex items-center justify-between">
              <span className="text-[#8d90a0]">Turnover</span>
              <span className="font-mono-nums font-semibold text-white">
                {formatCompactUsd(turnoverVal)}
              </span>
            </div>
          </div>

          {/* ============================================================== */}
          {/* 5. COLLAPSIBLE TECHNICAL DETAILS (PRD Section 26.6)            */}
          {/* ============================================================== */}
          <div className="rounded bg-[#08162B] border border-[#1E3A63] overflow-hidden">
            <button
              type="button"
              onClick={() => setIsTechDetailsOpen((prev) => !prev)}
              aria-expanded={isTechDetailsOpen}
              className="w-full px-3 py-2.5 flex items-center justify-between text-left font-semibold text-white hover:bg-[#14335E]/50 transition-colors cursor-pointer"
            >
              <span>Technical Details</span>
              {isTechDetailsOpen ? (
                <ChevronDown className="w-4 h-4 text-[#38BDF8]" />
              ) : (
                <ChevronRight className="w-4 h-4 text-[#8d90a0]" />
              )}
            </button>

            {isTechDetailsOpen && (
              <div className="px-3 py-2.5 border-t border-[#1E3A63] divide-y divide-[#1E3A63]/50 text-[11px]">
                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Trigger Price</span>
                  <span className="font-mono-nums text-white">
                    {event.breachPrice === undefined ? '-' : `$${formatPrice(event.breachPrice)}`}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Current Price</span>
                  <span className="font-mono-nums text-white">
                    ${formatPrice(event.currentPrice)}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Reference High</span>
                  <span className="font-mono-nums text-white">{referenceHigh}</span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Reference Low</span>
                  <span className="font-mono-nums text-white">{referenceLow}</span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Turnover</span>
                  <span className="font-mono-nums text-white">
                    {turnoverVal === undefined ? '-' : `$${turnoverVal.toLocaleString('en-US')}`}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">OI</span>
                  <span className="font-mono-nums text-white">
                    {oiVal === undefined ? '-' : `$${oiVal.toLocaleString('en-US')}`}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Depth / Liquidity</span>
                  <span className="font-mono-nums text-white">
                    {bidDepth === undefined || askDepth === undefined ? '-' : `${bidDepth}% Bid / ${askDepth}% Ask`}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Event Timestamp</span>
                  <span className="font-mono-nums text-white">
                    {new Date(event.timestamp).toISOString().replace('T', ' ').substring(0, 19)} UTC
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Last Update</span>
                  <span className="font-mono-nums text-white">
                    {event.relativeTime} ago
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Event Status</span>
                  <span className="font-mono-nums text-white">{statusText}</span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Cluster Membership</span>
                  <span className="font-mono-nums text-white">
                    {event.clusterConfluence?.[0] || 'Standalone'}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Active Provider</span>
                  <span className="font-mono-nums text-white">MEXC</span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Timeframe Health</span>
                  <span className="font-mono-nums text-[#34D399]">HEALTHY</span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Freshness</span>
                  <span className="font-mono-nums text-[#34D399]">
                    {event.status === 'stale' ? 'STALE' : 'FRESH'}
                  </span>
                </div>

                <div className="py-1.5 flex items-center justify-between">
                  <span className="text-[#8d90a0]">Recovery / Degraded State</span>
                  <span className="font-mono-nums text-white">Nominal</span>
                </div>
              </div>
            )}
          </div>
        </div>

        {/* ============================================================== */}
        {/* 6. FOOTER NAVIGATION: Previous / Next (PRD 26.7 & design.md)   */}
        {/* ============================================================== */}
        <div className="p-3 bg-[#08162B] border-t border-[#1E3A63] shrink-0 flex items-center justify-between gap-2">
          <button
            type="button"
            onClick={handlePrevious}
            disabled={!hasPrevious}
            className="flex-1 py-2 px-3 rounded bg-[#14335E] hover:bg-[#183D6F] disabled:opacity-40 disabled:cursor-not-allowed text-xs font-medium text-white border border-[#2A4B7C] transition-colors cursor-pointer flex items-center justify-center gap-1.5"
          >
            <ChevronLeft className="w-4 h-4 text-[#38BDF8]" />
            <span>Previous</span>
          </button>

          {events.length > 0 && currentIndex !== -1 && (
            <span className="text-[11px] font-mono-nums text-[#8d90a0] px-2">
              {currentIndex + 1} / {events.length}
            </span>
          )}

          <button
            type="button"
            onClick={handleNext}
            disabled={!hasNext}
            className="flex-1 py-2 px-3 rounded bg-[#14335E] hover:bg-[#183D6F] disabled:opacity-40 disabled:cursor-not-allowed text-xs font-medium text-white border border-[#2A4B7C] transition-colors cursor-pointer flex items-center justify-center gap-1.5"
          >
            <span>Next</span>
            <ChevronRight className="w-4 h-4 text-[#38BDF8]" />
          </button>
        </div>
      </aside>
    </>
  );
};
