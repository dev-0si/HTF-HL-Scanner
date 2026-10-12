import React from 'react';
import { ScannerFilterState } from '../types/scanner';
import { X, Filter } from 'lucide-react';
import { useScannerStore } from '../store/useScannerStore';

interface ActiveFilterChipsProps {
  filters?: ScannerFilterState;
  onResetFilters?: () => void;
  onRemoveFilter?: (key: keyof ScannerFilterState, defaultValue: any) => void;
}

export const ActiveFilterChips: React.FC<ActiveFilterChipsProps> = ({
  onResetFilters,
  onRemoveFilter,
}) => {
  const activeChips = useScannerStore((s) => s.activeChips);
  const storeResetFilters = useScannerStore((s) => s.resetFilters);
  const storeRemoveSingleFilter = useScannerStore((s) => s.removeSingleFilter);

  if (activeChips.length === 0) {
    return null;
  }

  const handleRemove = (key: keyof ScannerFilterState, def: any) => {
    if (onRemoveFilter) {
      onRemoveFilter(key, def);
    } else {
      storeRemoveSingleFilter(key, def);
    }
  };

  const handleReset = () => {
    if (onResetFilters) {
      onResetFilters();
    } else {
      storeResetFilters();
    }
  };

  return (
    <div className="w-full bg-[#08162B] border-b border-[#1E3A63] px-3 sm:px-4 py-1.5 flex flex-wrap items-center justify-between gap-2">
      <div className="flex flex-wrap items-center gap-1.5 text-xs">
        <span className="text-[#8d90a0] flex items-center gap-1 mr-1 text-[11px] font-medium">
          <Filter className="w-3 h-3 text-[#38BDF8]" />
          <span>Active:</span>
        </span>

        {activeChips.map((chip) => (
          <span
            key={chip.id}
            className="inline-flex items-center gap-1.5 px-2 py-0.5 rounded text-[11px] font-medium bg-[#14335E] border border-[#2A4B7C] text-[#d4e4fa] animate-in fade-in duration-100"
          >
            <span>{chip.label}</span>
            <button
              type="button"
              onClick={() => handleRemove(chip.key, chip.def)}
              className="hover:text-white hover:bg-[#1E3A63] rounded p-0.5 transition-colors cursor-pointer"
              title={`Remove ${chip.label}`}
            >
              <X className="w-3 h-3" />
            </button>
          </span>
        ))}
      </div>

      {/* Clear Filters Button per PRD 22.5 & design.md 10.9 */}
      <button
        type="button"
        onClick={handleReset}
        className="text-[11px] font-medium text-[#38BDF8] hover:text-white hover:underline transition-colors cursor-pointer px-1.5 py-0.5 whitespace-nowrap ml-auto"
      >
        Clear Filters
      </button>
    </div>
  );
};
