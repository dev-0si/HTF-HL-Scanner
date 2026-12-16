import React from 'react';
import { ScannerSummaryMetrics } from '../types/scanner';
import { Activity, Layers, ChartCandlestick } from 'lucide-react';

interface CompactSummaryProps {
  metrics: ScannerSummaryMetrics;
}

export const CompactSummary: React.FC<CompactSummaryProps> = ({ metrics }) => {
  return (
    <div className="w-full bg-[#0F284B] border-b border-[#1E3A63] px-3 sm:px-4 py-2 sm:py-2.5">
      <div className="flex items-center justify-between gap-3 text-xs">
        {/* Compact Metrics: Active Events, Clusters, Markets as small metrics */}
        <div className="grid w-full grid-cols-[max-content_max-content] justify-start gap-x-5 gap-y-2 sm:flex sm:w-auto sm:items-center sm:gap-6 sm:divide-x sm:divide-[#1E3A63]/70">
          {/* 1. Active Events */}
          <div className="col-span-2 flex min-w-0 items-center justify-start gap-2 sm:col-span-1">
            <span className="text-[#8d90a0] flex shrink-0 items-center gap-1.5 font-medium">
              <Activity className="w-3.5 h-3.5 shrink-0 text-[#38BDF8]" />
              <span>Active Events</span>
            </span>
            <div className="flex shrink-0 items-center gap-1 font-mono-nums sm:gap-1.5">
              <span className="text-white font-bold text-xs sm:text-sm">
                {metrics.activeEventsCount}
              </span>
              <span className="text-[#8d90a0] text-[10px]">·</span>
              <span className="text-[#34D399] font-medium text-[11px]" title="High levels crossed">
                {metrics.highBreaksCount} High
              </span>
              <span className="text-[#8d90a0] text-[10px]">·</span>
              <span className="text-[#F87171] font-medium text-[11px]" title="Low levels crossed">
                {metrics.lowBreaksCount} Low
              </span>
            </div>
          </div>

          {/* 2. Clusters */}
          <div className="flex min-w-0 items-center justify-start gap-2 sm:pl-6">
            <span className="text-[#8d90a0] flex min-w-0 items-center gap-1.5 font-medium">
              <Layers className="w-3.5 h-3.5 shrink-0 text-[#b4c5ff]" />
              <span>Clusters</span>
            </span>
            <span className="font-mono-nums text-white font-bold text-xs sm:text-sm">
              {metrics.activeClustersCount}
            </span>
          </div>

          {/* 3. Markets */}
          <div className="flex min-w-0 items-center justify-start gap-2 sm:pl-6">
            <span className="text-[#8d90a0] flex min-w-0 items-center gap-1.5 font-medium">
              <ChartCandlestick className="w-3.5 h-3.5 shrink-0 text-[#6bd8cb]" />
              <span>Symbols</span>
            </span>
            <span className="font-mono-nums text-white font-bold text-xs sm:text-sm">
              {metrics.marketsMonitoredCount}
            </span>
          </div>
        </div>
      </div>
    </div>
  );
};
