import React, { useState, useRef, useEffect } from 'react';
import {
  ScannerFilterState,
  Timeframe,
  MarketTab,
  EventTypeButton,
  RankingOption,
  CANONICAL_TIMEFRAMES,
  TURNOVER_PRESETS,
  OI_PRESETS,
  PRESET_THRESHOLD_VALUES,
  DataQualityState,
} from '../types/scanner';
import { saveTimeframe } from '../services/scannerFilterService';
import {
  Search,
  ChevronDown,
  ChevronUp,
  RefreshCw,
  AlertTriangle,
  Sliders,
  Check,
  ShieldCheck,
  ShieldAlert,
  Database,
  Layers,
} from 'lucide-react';

interface MainControlFilterProps {
  filters: ScannerFilterState;
  resultCount: number;
  onChangeFilter: (updated: Partial<ScannerFilterState>) => void;
  onRefreshReconcile: () => void;
  isReconciling?: boolean;
}

export const MainControlFilter: React.FC<MainControlFilterProps> = ({
  filters,
  resultCount,
  onChangeFilter,
  onRefreshReconcile,
  isReconciling = false,
}) => {
  const [isMoreFiltersOpen, setIsMoreFiltersOpen] = useState(false);
  const [showQualityMenu, setShowQualityMenu] = useState(false);
  const [hoveredQualityState, setHoveredQualityState] = useState<DataQualityState | null>(null);
  const qualityMenuRef = useRef<HTMLDivElement>(null);

  // Close quality menu on outside click
  useEffect(() => {
    if (!showQualityMenu) return;
    const handleClickOutside = (e: MouseEvent) => {
      if (qualityMenuRef.current && !qualityMenuRef.current.contains(e.target as Node)) {
        setShowQualityMenu(false);
        setHoveredQualityState(null);
      }
    };
    document.addEventListener('mousedown', handleClickOutside);
    return () => document.removeEventListener('mousedown', handleClickOutside);
  }, [showQualityMenu]);

  // Timeframes: All + 7 Canonical HTFs
  const timeframes: (Timeframe | 'ALL')[] = ['ALL', ...CANONICAL_TIMEFRAMES];

  // Market tabs: All, Forex, Crypto per PRD 22.3
  const marketTabs: { id: MarketTab; label: string }[] = [
    { id: 'ALL', label: 'All' },
    { id: 'Forex', label: 'Forex' },
    { id: 'Crypto', label: 'Crypto' },
  ];

  // Event type buttons: All, High, Low per PRD 22.3 & design.md 10.3
  const eventTypeButtons: { id: EventTypeButton; label: string }[] = [
    { id: 'ALL', label: 'All' },
    { id: 'High', label: 'High' },
    { id: 'Low', label: 'Low' },
  ];

  // Ranking options per PRD 7.8, 22.3 & design.md 10.4
  const rankingOptions: { id: RankingOption; label: string }[] = [
    { id: 'relevance', label: 'Scanner relevance' },
    { id: 'turnover', label: 'Highest Turnover' },
    { id: 'oi', label: 'Highest OI' },
    { id: 'distance', label: 'Largest Distance (Δ %)' },
    { id: 'recency', label: 'Most Recent' },
  ];

  // Data quality indicator states per design.md Section 19 & PRD 14.3, 28
  const dataQualityStates: {
    id: DataQualityState;
    label: string;
    dotColor: string;
    textColor: string;
    description: string;
  }[] = [
    {
      id: 'FRESH',
      label: 'FRESH',
      dotColor: 'bg-[#10B981]',
      textColor: 'text-[#34D399]',
      description: 'Feeds and calculations are live and current.',
    },
    {
      id: 'STALE',
      label: 'STALE',
      dotColor: 'bg-[#F59E0B]',
      textColor: 'text-[#fbbf24]',
      description: 'Exceeded freshness threshold. Values may lag current market.',
    },
    {
      id: 'RECOVERING',
      label: 'RECOVERING',
      dotColor: 'bg-[#38BDF8]',
      textColor: 'text-[#38BDF8]',
      description: 'Restoring live feeds and reconciling missed data.',
    },
    {
      id: 'DISCONNECTED',
      label: 'DISCONNECTED',
      dotColor: 'bg-[#EF4444]',
      textColor: 'text-[#F87171]',
      description: 'Market feed connection lost. Updates paused.',
    },
    {
      id: 'INVALID',
      label: 'INVALID',
      dotColor: 'bg-[#DC2626]',
      textColor: 'text-[#EF4444]',
      description: 'Failed integrity check; data cannot be relied upon.',
    },
  ];

  const currentQuality =
    dataQualityStates.find((q) => q.id === filters.dataQuality) || dataQualityStates[0];

  const handleTimeframeChange = (tf: Timeframe | 'ALL') => {
    saveTimeframe(tf);
    onChangeFilter({ timeframe: tf });
  };

  // Count active non-default items in More Filters to badge the trigger
  let moreFiltersActiveCount = 0;
  if (!filters.systemSafetyEnabled) moreFiltersActiveCount++;
  if (!filters.turnoverEnabled || filters.turnoverPreset !== '$1M+') moreFiltersActiveCount++;
  if (!filters.oiEnabled || filters.oiPreset !== '$1M+') moreFiltersActiveCount++;
  if (filters.qualificationMode === 'AND') moreFiltersActiveCount++;

  return (
    <div className="w-full bg-[#08162B] border-b border-[#1E3A63] text-xs">
      {/* ============================================================== */}
      {/* 1. CONTROLS ROW                                                */}
      {/* ============================================================== */}
      <div className="px-3 sm:px-4 py-2.5 flex flex-wrap items-center justify-start gap-2.5">
        {/* Left cluster: Symbol search, Market tabs, Event type buttons, Timeframe buttons */}
        <div className="flex flex-wrap items-center gap-2 lg:gap-2.5">
          {/* Symbol search per PRD 10.1 & 22.3 */}
          <div className="relative min-w-[140px] sm:min-w-[170px] max-w-[210px]">
            <Search className="w-3.5 h-3.5 text-[#8d90a0] absolute left-2.5 top-1/2 -translate-y-1/2" />
            <input
              type="text"
              value={filters.searchQuery}
              onChange={(e) => onChangeFilter({ searchQuery: e.target.value })}
              placeholder="Search symbol..."
              className="w-full bg-[#0F284B] border border-[#1E3A63] focus:border-[#38BDF8] rounded pl-8 pr-6 py-1.5 text-xs text-[#d4e4fa] placeholder-[#8d90a0] outline-none transition-colors"
            />
            {filters.searchQuery && (
              <button
                type="button"
                onClick={() => onChangeFilter({ searchQuery: '' })}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-xs text-[#8d90a0] hover:text-white p-0.5 cursor-pointer"
                title="Clear search"
              >
                ✕
              </button>
            )}
          </div>

          {/* Market Tabs: All / Forex / Crypto per PRD 22.3 & design.md 10.2 */}
          <div className="flex items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63]">
            {marketTabs.map((tab) => {
              const isActive = filters.market === tab.id;
              return (
                <button
                  key={tab.id}
                  onClick={() => onChangeFilter({ market: tab.id })}
                  type="button"
                  className={`px-2 py-1 text-xs font-medium rounded transition-colors cursor-pointer whitespace-nowrap ${
                    isActive
                      ? 'bg-[#14335E] text-white font-semibold shadow-xs border border-[#2A4B7C]'
                      : 'text-[#c3c6d7] hover:text-white hover:bg-[#14335E]/40'
                  }`}
                >
                  {tab.label}
                </button>
              );
            })}
          </div>

          {/* Event Type Buttons: All / High / Low per PRD 22.3 & design.md 10.3 */}
          <div className="flex items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63]">
            {eventTypeButtons.map((btn) => {
              const isActive = filters.eventType === btn.id;
              return (
                <button
                  key={btn.id}
                  onClick={() => onChangeFilter({ eventType: btn.id })}
                  type="button"
                  className={`px-2 py-1 text-xs font-medium rounded transition-colors cursor-pointer whitespace-nowrap ${
                    isActive
                      ? 'bg-[#14335E] text-white font-semibold shadow-xs border border-[#2A4B7C]'
                      : 'text-[#c3c6d7] hover:text-white hover:bg-[#14335E]/40'
                  }`}
                >
                  {btn.label}
                </button>
              );
            })}
          </div>

          {/* Timeframe Buttons: All / 1Y / 6M / 3M / M / W / D / 4H per PRD 22.3 */}
          <div className="flex items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63] overflow-x-auto">
            {timeframes.map((tf) => {
              const isActive = filters.timeframe === tf;
              return (
                <button
                  key={tf}
                  onClick={() => handleTimeframeChange(tf)}
                  type="button"
                  className={`px-1.5 sm:px-2 py-1 text-xs font-medium rounded font-mono-nums transition-colors cursor-pointer whitespace-nowrap ${
                    isActive
                      ? 'bg-[#2563eb] text-white font-semibold'
                      : 'text-[#c3c6d7] hover:text-white hover:bg-[#14335E]'
                  }`}
                >
                  {tf}
                </button>
              );
            })}
          </div>
        </div>

        {/* Right cluster: Ranking control, More Filters, Result count, Refresh/Reconcile, Data Quality */}
        <div className="flex flex-wrap items-center justify-start gap-2 lg:gap-2.5">
          {/* Ranking control (default: Scanner relevance per PRD 7.8 & 22.3) */}
          <div className="flex items-center gap-1.5 bg-[#0F284B] px-2 py-1 rounded border border-[#1E3A63]">
            <span className="text-[11px] text-[#8d90a0] font-medium hidden sm:inline">Sort:</span>
            <select
              value={filters.ranking}
              onChange={(e) => onChangeFilter({ ranking: e.target.value as RankingOption })}
              className="bg-transparent text-xs text-[#d4e4fa] font-medium outline-none cursor-pointer pr-1"
            >
              {rankingOptions.map((opt) => (
                <option key={opt.id} value={opt.id} className="bg-[#08162B] text-[#d4e4fa]">
                  {opt.label}
                </option>
              ))}
            </select>
          </div>

          {/* More Filters Toggle */}
          <button
            type="button"
            onClick={() => setIsMoreFiltersOpen((prev) => !prev)}
            className={`flex items-center gap-1.5 px-2.5 py-1 rounded text-xs font-medium border cursor-pointer transition-colors ${
              isMoreFiltersOpen || moreFiltersActiveCount > 0
                ? 'bg-[#14335E] text-[#38BDF8] border-[#2A4B7C]'
                : 'bg-[#0F284B] text-[#c3c6d7] border-[#1E3A63] hover:text-white'
            }`}
            title="Toggle client-side liquidity and qualification filters"
          >
            <Sliders className="w-3.5 h-3.5" />
            <span>More Filters</span>
            {moreFiltersActiveCount > 0 && (
              <span className="w-4 h-4 rounded-full bg-[#2563eb] text-white text-[10px] font-bold flex items-center justify-center font-mono-nums">
                {moreFiltersActiveCount}
              </span>
            )}
            {isMoreFiltersOpen ? (
              <ChevronUp className="w-3.5 h-3.5" />
            ) : (
              <ChevronDown className="w-3.5 h-3.5" />
            )}
          </button>

          {/* Result Count per PRD 22.3 & design.md 10.5 */}
          <span className="text-xs font-mono-nums text-[#8d90a0] px-1 whitespace-nowrap">
            <span className="text-white font-semibold">{resultCount}</span> events
          </span>

          {/* Manual Refresh / Reconciliation Button per PRD 22.3 & design.md 10.6 */}
          <button
            type="button"
            onClick={onRefreshReconcile}
            disabled={isReconciling}
            className={`flex items-center gap-1 px-2 py-1 rounded bg-[#0F284B] border border-[#1E3A63] hover:border-[#2A4B7C] text-[#c3c6d7] hover:text-white transition-colors cursor-pointer disabled:opacity-50`}
            title="Manual refresh / reconciliation"
          >
            <RefreshCw
              className={`w-3.5 h-3.5 text-[#38BDF8] ${isReconciling ? 'animate-spin' : ''}`}
            />
            <span className="hidden sm:inline text-xs">Reconcile</span>
          </button>

          {/* Data Quality Indicator per PRD 22.3, 28 & design.md Section 19 */}
          <div className="relative" ref={qualityMenuRef}>
            <button
              type="button"
              onClick={() => setShowQualityMenu((prev) => !prev)}
              className="flex items-center gap-1.5 px-2.5 py-1 rounded bg-[#0F284B] border border-[#1E3A63] hover:border-[#2A4B7C] cursor-pointer transition-colors"
              title="Data Quality State (click to preview/switch all 5 states)"
            >
              <span className={`w-2 h-2 rounded-full ${currentQuality.dotColor}`} />
              <span className={`font-semibold tracking-wider text-[11px] font-mono-nums ${currentQuality.textColor}`}>
                {currentQuality.label}
              </span>
              <ChevronDown className="w-3 h-3 text-[#8d90a0]" />
            </button>

            {/* Dropdown Menu to preview/switch each of the 5 Data Quality States */}
            {showQualityMenu && (
              <div className="absolute right-0 top-full mt-1 w-64 bg-[#08162B] border border-[#2A4B7C] rounded shadow-2xl p-1.5 z-40 animate-in fade-in duration-100">
                <div className="px-2 py-1 text-[10px] font-semibold text-[#8d90a0] border-b border-[#1E3A63] uppercase tracking-wider flex items-center justify-between">
                  <span>Data Quality (5 States)</span>
                  <span className="text-[9px] text-[#38BDF8] font-mono-nums">Dev Preview</span>
                </div>

                <div className="py-1 space-y-0.5">
                  {dataQualityStates.map((state) => {
                    const isSelected = filters.dataQuality === state.id;
                    const isHovered = hoveredQualityState === state.id;
                    return (
                      <button
                        key={state.id}
                        type="button"
                        onClick={() => {
                          onChangeFilter({ dataQuality: state.id });
                          setShowQualityMenu(false);
                          setHoveredQualityState(null);
                        }}
                        onMouseEnter={() => setHoveredQualityState(state.id)}
                        onMouseLeave={() => setHoveredQualityState(null)}
                        className={`w-full flex items-center justify-between px-2 py-1.5 text-xs rounded text-left transition-colors cursor-pointer ${
                          isSelected
                            ? 'bg-[#14335E] text-white font-semibold'
                            : isHovered
                            ? 'bg-[#0F284B] text-white'
                            : 'text-[#c3c6d7] hover:bg-[#0F284B] hover:text-white'
                        }`}
                      >
                        <div className="flex items-center gap-2">
                          <span className={`w-2 h-2 rounded-full ${state.dotColor}`} />
                          <span className={`font-mono-nums ${state.textColor} font-medium text-[11px]`}>
                            {state.label}
                          </span>
                        </div>
                        {isSelected && <Check className="w-3.5 h-3.5 text-[#38BDF8]" />}
                      </button>
                    );
                  })}
                </div>

                {(() => {
                  const activeDisplayState =
                    dataQualityStates.find(
                      (s) => s.id === (hoveredQualityState || filters.dataQuality)
                    ) || currentQuality;
                  return (
                    <div className="mt-1 pt-1.5 px-2 pb-1.5 border-t border-[#1E3A63] bg-[#050f1d] rounded text-[11px]">
                      <div className="flex items-center gap-1.5 font-medium mb-0.5">
                        <span className={`w-1.5 h-1.5 rounded-full ${activeDisplayState.dotColor}`} />
                        <span className={`text-[11px] font-semibold ${activeDisplayState.textColor}`}>
                          {activeDisplayState.label}
                        </span>
                      </div>
                      <p className="text-[#a0a5b8] text-[11px] leading-snug">
                        {activeDisplayState.description}
                      </p>
                    </div>
                  );
                })()}
              </div>
            )}
          </div>
        </div>
      </div>

      {/* ============================================================== */}
      {/* 2. MORE FILTERS COLLAPSIBLE SECTION (Expands downward)          */}
      {/* ============================================================== */}
      {isMoreFiltersOpen && (
        <div className="px-3 sm:px-4 py-3 bg-[#071324] border-t border-[#1E3A63] space-y-3 animate-in slide-in-from-top-1 duration-150">
          <div className="grid grid-cols-1 md:grid-cols-3 gap-3">
            {/* Column 1: System Safety Turnover (PRD Section 7.3) */}
            <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-col justify-between gap-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  {filters.systemSafetyEnabled ? (
                    <ShieldCheck className="w-4 h-4 text-[#34D399]" />
                  ) : (
                    <ShieldAlert className="w-4 h-4 text-[#F59E0B]" />
                  )}
                  <span className="font-semibold text-white text-xs">System Safety</span>
                </div>

                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.systemSafetyEnabled}
                    onChange={(e) => onChangeFilter({ systemSafetyEnabled: e.target.checked })}
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.systemSafetyEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              <div className="flex items-center justify-between text-xs pt-1 border-t border-[#1E3A63]/60">
                <span className="text-[#8d90a0]">Floor Threshold:</span>
                <span className="font-mono-nums font-semibold text-white">
                  $500K+ 24h Turnover
                </span>
              </div>

              {/* Warning when disabled per PRD Section 7.3 */}
              {!filters.systemSafetyEnabled && (
                <div className="bg-[#F59E0B]/10 border border-[#F59E0B]/40 rounded p-1.5 flex items-start gap-1.5 text-[11px] text-[#fbbf24]">
                  <AlertTriangle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
                  <span>Warning: Extremely illiquid markets may become visible.</span>
                </div>
              )}
            </div>

            {/* Column 2: Turnover Filter (PRD Section 7.4) */}
            <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-col justify-between gap-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  <Database className="w-4 h-4 text-[#38BDF8]" />
                  <span className="font-semibold text-white text-xs">Turnover</span>
                </div>

                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.turnoverEnabled}
                    onChange={(e) => onChangeFilter({ turnoverEnabled: e.target.checked })}
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.turnoverEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              {/* Presets: $500K+, $1M+, $5M+, $10M+, $50M+, $100M+, Custom per PRD 7.4 */}
              <div className="space-y-1.5 pt-1 border-t border-[#1E3A63]/60">
                <div className="flex flex-wrap items-center gap-1">
                  {TURNOVER_PRESETS.map((p) => {
                    const isSelected = filters.turnoverPreset === p;
                    return (
                      <button
                        key={p}
                        type="button"
                        disabled={!filters.turnoverEnabled}
                        onClick={() => {
                          const val = PRESET_THRESHOLD_VALUES[p] ?? filters.turnoverThreshold;
                          onChangeFilter({ turnoverPreset: p, turnoverThreshold: val });
                        }}
                        className={`px-1.5 py-0.5 rounded text-[11px] font-mono-nums transition-colors cursor-pointer ${
                          !filters.turnoverEnabled
                            ? 'opacity-40 cursor-not-allowed bg-[#0F284B] text-[#8d90a0]'
                            : isSelected
                            ? 'bg-[#2563eb] text-white font-semibold'
                            : 'bg-[#0F284B] text-[#c3c6d7] hover:bg-[#14335E]'
                        }`}
                      >
                        {p}
                      </button>
                    );
                  })}
                </div>

                {filters.turnoverPreset === 'Custom' && filters.turnoverEnabled && (
                  <div className="flex items-center gap-1.5 pt-1">
                    <span className="text-[11px] text-[#8d90a0]">$</span>
                    <input
                      type="number"
                      value={filters.turnoverCustom}
                      onChange={(e) =>
                        onChangeFilter({ turnoverCustom: Math.max(0, Number(e.target.value)) })
                      }
                      className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-0.5 text-xs text-white font-mono-nums outline-none"
                      placeholder="e.g. 2500000"
                    />
                  </div>
                )}
              </div>
            </div>

            {/* Column 3: OI Filter (PRD Section 7.5) */}
            <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-col justify-between gap-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  <Layers className="w-4 h-4 text-[#b4c5ff]" />
                  <span className="font-semibold text-white text-xs">Open Interest (OI)</span>
                </div>

                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.oiEnabled}
                    onChange={(e) => onChangeFilter({ oiEnabled: e.target.checked })}
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.oiEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              {/* Presets: $500K+, $1M+, $5M+, $10M+, $50M+, $100M+, Custom per PRD 7.5 */}
              <div className="space-y-1.5 pt-1 border-t border-[#1E3A63]/60">
                <div className="flex flex-wrap items-center gap-1">
                  {OI_PRESETS.map((p) => {
                    const isSelected = filters.oiPreset === p;
                    return (
                      <button
                        key={p}
                        type="button"
                        disabled={!filters.oiEnabled}
                        onClick={() => {
                          const val = PRESET_THRESHOLD_VALUES[p] ?? filters.oiThreshold;
                          onChangeFilter({ oiPreset: p, oiThreshold: val });
                        }}
                        className={`px-1.5 py-0.5 rounded text-[11px] font-mono-nums transition-colors cursor-pointer ${
                          !filters.oiEnabled
                            ? 'opacity-40 cursor-not-allowed bg-[#0F284B] text-[#8d90a0]'
                            : isSelected
                            ? 'bg-[#2563eb] text-white font-semibold'
                            : 'bg-[#0F284B] text-[#c3c6d7] hover:bg-[#14335E]'
                        }`}
                      >
                        {p}
                      </button>
                    );
                  })}
                </div>

                {filters.oiPreset === 'Custom' && filters.oiEnabled && (
                  <div className="flex items-center gap-1.5 pt-1">
                    <span className="text-[11px] text-[#8d90a0]">$</span>
                    <input
                      type="number"
                      value={filters.oiCustom}
                      onChange={(e) =>
                        onChangeFilter({ oiCustom: Math.max(0, Number(e.target.value)) })
                      }
                      className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-0.5 text-xs text-white font-mono-nums outline-none"
                      placeholder="e.g. 2500000"
                    />
                  </div>
                )}
              </div>
            </div>
          </div>

          {/* Qualification Logic Switch (PRD Section 7.6) */}
          <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-wrap items-center justify-between gap-2">
            <div className="flex items-center gap-2">
              <span className="text-[#8d90a0] text-xs font-medium">Qualification Logic:</span>
              <div className="flex items-center gap-1 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63]">
                <button
                  type="button"
                  onClick={() => onChangeFilter({ qualificationMode: 'OR' })}
                  className={`px-2.5 py-1 text-xs font-medium rounded transition-colors cursor-pointer ${
                    filters.qualificationMode === 'OR'
                      ? 'bg-[#14335E] text-white font-semibold border border-[#2A4B7C]'
                      : 'text-[#c3c6d7] hover:text-white'
                  }`}
                >
                  Default (OR)
                </button>
                <button
                  type="button"
                  onClick={() => onChangeFilter({ qualificationMode: 'AND' })}
                  className={`px-2.5 py-1 text-xs font-medium rounded transition-colors cursor-pointer ${
                    filters.qualificationMode === 'AND'
                      ? 'bg-[#2563eb] text-white font-semibold shadow-xs'
                      : 'text-[#c3c6d7] hover:text-white'
                  }`}
                >
                  Advanced (AND)
                </button>
              </div>
            </div>

            <div className="text-[11px] font-mono-nums text-[#8d90a0]">
              Formula:{' '}
              <span className="text-[#38BDF8] font-semibold">
                {filters.qualificationMode === 'OR'
                  ? 'Safety Pass AND (Turnover Pass OR OI Pass)'
                  : 'Safety Pass AND (Turnover Pass AND OI Pass)'}
              </span>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
