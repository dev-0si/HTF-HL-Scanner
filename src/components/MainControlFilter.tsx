import React, { useState } from 'react';
import {
  ScannerFilterState,
  Timeframe,
  MarketTab,
  EventTypeButton,
  CANONICAL_TIMEFRAMES,
  TURNOVER_PRESETS,
  OI_PRESETS,
  PRESET_THRESHOLD_VALUES,
} from '../types/scanner';
import { saveTimeframe } from '../services/scannerFilterService';
import {
  Search,
  ChevronDown,
  ChevronUp,
  Sliders,
  Database,
  Layers,
} from 'lucide-react';

interface MainControlFilterProps {
  filters: ScannerFilterState;
  onChangeFilter: (updated: Partial<ScannerFilterState>) => void;
  selectedClusterCounts: number[];
  onChangeClusterCounts: (counts: number[]) => void;
}

export const MainControlFilter: React.FC<MainControlFilterProps> = ({
  filters,
  onChangeFilter,
  selectedClusterCounts,
  onChangeClusterCounts,
}) => {
  const [isMoreFiltersOpen, setIsMoreFiltersOpen] = useState(false);
  const [filtersLocked, setFiltersLocked] = useState(false);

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

  const handleTimeframeChange = (tf: Timeframe | 'ALL') => {
    saveTimeframe(tf);
    onChangeFilter({ timeframe: tf });
  };

  return (
    <div className="w-full bg-[#08162B] border-b border-[#1E3A63] text-xs">
      {/* ============================================================== */}
      {/* 1. CONTROLS ROW                                                */}
      {/* ============================================================== */}
      <div className="px-3 sm:px-4 py-2 sm:py-2.5 flex flex-wrap items-center justify-start gap-2 sm:gap-2.5">
        {/* Left cluster: Symbol search, Market tabs, Event type buttons, Timeframe buttons */}
        <div className="flex w-full flex-wrap items-center gap-2 lg:gap-2.5 sm:w-auto md:grid md:w-full md:flex-none md:grid-cols-[minmax(0,210px)_auto] md:gap-x-2.5 md:gap-y-2 lg:flex lg:w-auto lg:flex-none">
          {/* Symbol search per PRD 10.1 & 22.3 */}
          <div className="relative min-w-0 flex-1 max-w-none sm:flex-none sm:min-w-[170px] sm:max-w-[210px] md:w-full lg:w-auto">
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
          <div className="flex items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63] shrink-0">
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

          <div className="flex w-full min-w-0 max-w-full items-center gap-1.5 sm:w-auto sm:gap-2 lg:gap-2.5 md:col-span-2 md:w-full lg:col-span-1 lg:w-auto">
          {/* Event type and timeframe controls stay together on phones. */}
          <div className="flex shrink-0 items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63]">
            {eventTypeButtons.map((btn) => {
              const isActive = filters.eventType === btn.id;
              return (
                <button
                  key={btn.id}
                  onClick={() => onChangeFilter({ eventType: btn.id })}
                  type="button"
                  className={`px-1 sm:px-2 py-1 text-xs font-medium rounded transition-colors cursor-pointer whitespace-nowrap ${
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
          <div className="flex min-w-0 flex-1 items-center gap-0.5 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63] overflow-x-auto [scrollbar-width:none] [&::-webkit-scrollbar]:hidden sm:flex-none md:flex-1 lg:flex-none">
            {timeframes.map((tf) => {
              const isActive = filters.timeframe === tf;
              return (
                <button
                  key={tf}
                  onClick={() => handleTimeframeChange(tf)}
                  type="button"
                  className={`flex-1 px-[2px] sm:px-2 py-1 text-center text-xs font-medium rounded font-mono-nums transition-colors cursor-pointer whitespace-nowrap ${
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
          {/* Tablet-only Filter button shares the second control row. */}
          <button
            type="button"
            onClick={() => {
              if (isMoreFiltersOpen) setIsMoreFiltersOpen(false);
              else {
                setFiltersLocked(false);
                setIsMoreFiltersOpen(true);
              }
            }}
            className={`hidden shrink-0 items-center gap-1.5 rounded border px-2.5 py-1 text-xs font-medium transition-colors md:flex lg:hidden ${
              isMoreFiltersOpen
                ? 'bg-[#14335E] text-[#38BDF8] border-[#2A4B7C]'
                : 'bg-[#0F284B] text-[#c3c6d7] border-[#1E3A63] hover:text-white'
            }`}
            title="Toggle scanner filters"
          >
            <Sliders className="w-3.5 h-3.5" />
            <span>Filter</span>
            {isMoreFiltersOpen ? <ChevronUp className="w-3.5 h-3.5" /> : <ChevronDown className="w-3.5 h-3.5" />}
          </button>
          </div>
        </div>

        {/* Right cluster: More Filters, Result count, Refresh/Reconcile */}
        <div className="flex w-full flex-wrap items-center justify-end gap-2 sm:w-auto sm:justify-start lg:gap-2.5 md:hidden lg:flex">
          {/* More Filters Toggle */}
          <button
            type="button"
            onClick={() => {
              if (isMoreFiltersOpen) setIsMoreFiltersOpen(false);
              else {
                setFiltersLocked(false);
                setIsMoreFiltersOpen(true);
              }
            }}
            className={`flex items-center gap-1.5 px-2.5 py-1 rounded text-xs font-medium border cursor-pointer transition-colors ${
            isMoreFiltersOpen
                ? 'bg-[#14335E] text-[#38BDF8] border-[#2A4B7C]'
                : 'bg-[#0F284B] text-[#c3c6d7] border-[#1E3A63] hover:text-white'
            }`}
            title="Toggle scanner filters"
          >
            <Sliders className="w-3.5 h-3.5" />
            <span>Filter</span>
            {isMoreFiltersOpen ? (
              <ChevronUp className="w-3.5 h-3.5" />
            ) : (
              <ChevronDown className="w-3.5 h-3.5" />
            )}
          </button>

        </div>
      </div>

      {/* ============================================================== */}
      {/* 2. MORE FILTERS COLLAPSIBLE SECTION (Expands downward)          */}
      {/* ============================================================== */}
      {isMoreFiltersOpen && (
        <div className="px-3 sm:px-4 py-3 bg-[#071324] border-t border-[#1E3A63] space-y-3 animate-in slide-in-from-top-1 duration-150">
          <div className="grid grid-cols-1 md:grid-cols-2 xl:grid-cols-3 gap-3">
            {/* Cluster timeframe count filter */}
            <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-col gap-2">
              <div className="flex items-center gap-1.5">
                <Layers className="w-4 h-4 text-[#b4c5ff]" />
                <span className="font-semibold text-white text-xs">Clusters</span>
              </div>
              <div className="grid grid-cols-2 gap-x-3 gap-y-1 border-t border-[#1E3A63]/60 pt-2">
                {[6, 5, 4, 3, 2].map((count) => (
                  <label key={count} className="flex items-center gap-1.5 cursor-pointer text-[11px] text-[#c3c6d7]">
                    <input
                      type="checkbox"
                      disabled={filtersLocked}
                      checked={selectedClusterCounts.includes(count)}
                      onChange={(e) => onChangeClusterCounts(
                        e.target.checked
                          ? [...selectedClusterCounts, count].sort((a, b) => a - b)
                          : selectedClusterCounts.filter((value) => value !== count)
                      )}
                      className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                    />
                    <span>{count} Timeframe{count === 1 ? '' : 's'}</span>
                  </label>
                ))}
              </div>
            </div>

            {/* Turnover Filter (PRD Section 7.4) */}
            <div className="bg-[#0A1A31] border border-[#1E3A63] rounded p-2.5 flex flex-col justify-between gap-2">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  <Database className="w-4 h-4 text-[#38BDF8]" />
                  <span className="font-semibold text-white text-xs">Turnover</span>
                </div>

                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    disabled={filtersLocked}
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
                        disabled={filtersLocked || !filters.turnoverEnabled}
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
                      disabled={filtersLocked}
                      value={filters.turnoverCustom || ''}
                      onChange={(e) =>
                        onChangeFilter({ turnoverCustom: e.target.value === '' ? 0 : Math.max(0, Number(e.target.value)) })
                      }
                      className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-0.5 text-xs text-white font-mono-nums outline-none"
                      placeholder="Enter threshold"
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
                    disabled={filtersLocked}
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
                        disabled={filtersLocked || !filters.oiEnabled}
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
                      disabled={filtersLocked}
                      value={filters.oiCustom || ''}
                      onChange={(e) =>
                        onChangeFilter({ oiCustom: e.target.value === '' ? 0 : Math.max(0, Number(e.target.value)) })
                      }
                      className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-0.5 text-xs text-white font-mono-nums outline-none"
                      placeholder="Enter threshold"
                    />
                  </div>
                )}
              </div>
            </div>
          </div>
          <div className="flex justify-end">
            <button
              type="button"
              onClick={() => {
                setFiltersLocked(true);
                setIsMoreFiltersOpen(false);
              }}
              className="px-2.5 py-1 rounded border border-[#1E3A63] bg-[#0F284B] text-xs text-[#c3c6d7] hover:text-white hover:border-[#2A4B7C] transition-colors cursor-pointer"
              title="Save criteria, lock the filters and close this panel"
            >Save</button>
          </div>
        </div>
      )}
    </div>
  );
};
