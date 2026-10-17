import React from 'react';
import { ScannerSummaryMetrics } from '../types/scanner';
import { Activity, Layers, Globe } from 'lucide-react';
import { useScannerStore } from '../store/useScannerStore';

interface CompactSummaryProps {
  metrics: ScannerSummaryMetrics;
}

export const CompactSummary: React.FC<CompactSummaryProps> = ({ metrics }) => {
  const clusterCount = useScannerStore((state) => state.clusterCount);
  return (
    <div className="w-full bg-[#0F284B] border-b border-[#1E3A63] px-3 sm:px-4 py-2">
      <div className="flex items-center justify-between gap-3 text-xs">
        {/* Compact Metrics: Active Events, Clusters, Markets as small metrics */}
        <div className="flex items-center gap-3 sm:gap-6 divide-x divide-[#1E3A63]/70">
          {/* 1. Active Events */}
          <div className="flex items-center gap-2">
            <span className="text-[#8d90a0] flex items-center gap-1.5 font-medium">
              <Activity className="w-3.5 h-3.5 text-[#38BDF8]" />
              <span>Active Events</span>
            </span>
            <div className="flex items-center gap-1.5 font-mono-nums">
              <span className="text-white font-bold text-xs sm:text-sm">
                {metrics.activeEventsCount}
              </span>
              <span className="text-[#8d90a0] text-[10px]">·</span>
              <span className="text-[#34D399] font-medium text-[11px]" title="High breaks & sweeps">
                {metrics.highBreaksCount} High
              </span>
              <span className="text-[#8d90a0] text-[10px]">·</span>
              <span className="text-[#F87171] font-medium text-[11px]" title="Low breaks & sweeps">
                {metrics.lowBreaksCount} Low
              </span>
            </div>
          </div>

          {/* 2. Clusters */}
          <div className="pl-3 sm:pl-6 flex items-center gap-2">
            <span className="text-[#8d90a0] flex items-center gap-1.5 font-medium">
              <Layers className="w-3.5 h-3.5 text-[#b4c5ff]" />
              <span>Clusters</span>
            </span>
            <span className="font-mono-nums text-white font-bold text-xs sm:text-sm">
              {clusterCount}
            </span>
          </div>

          {/* 3. Markets */}
          <div className="pl-3 sm:pl-6 flex items-center gap-2">
            <span className="text-[#8d90a0] flex items-center gap-1.5 font-medium">
              <Globe className="w-3.5 h-3.5 text-[#6bd8cb]" />
              <span>Markets</span>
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
