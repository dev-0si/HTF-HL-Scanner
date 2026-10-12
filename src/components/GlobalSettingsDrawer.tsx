import React, { useEffect } from 'react';
import {
  ScannerFilterState,
  TURNOVER_PRESETS,
  OI_PRESETS,
  PRESET_THRESHOLD_VALUES,
} from '../types/scanner';
import {
  X,
  ShieldCheck,
  ShieldAlert,
  AlertTriangle,
  Database,
  Layers,
} from 'lucide-react';

interface GlobalSettingsDrawerProps {
  isOpen: boolean;
  onClose: () => void;
  filters: ScannerFilterState;
  onChangeFilter: (updated: Partial<ScannerFilterState>) => void;
}

export const GlobalSettingsDrawer: React.FC<GlobalSettingsDrawerProps> = ({
  isOpen,
  onClose,
  filters,
  onChangeFilter,
}) => {
  // Close by Escape per PRD Section 21.4 & design.md Section 6.2
  useEffect(() => {
    if (!isOpen) return;
    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        e.preventDefault();
        onClose();
      }
    };
    window.addEventListener('keydown', handleKeyDown);
    return () => window.removeEventListener('keydown', handleKeyDown);
  }, [isOpen, onClose]);

  if (!isOpen) return null;

  return (
    <div className="fixed inset-0 z-50 flex justify-end">
      {/* Outside-click backdrop per PRD 21.4 */}
      <div
        className="fixed inset-0 bg-black/50 backdrop-blur-xs"
        onClick={onClose}
        aria-hidden="true"
      />

      {/* Right-side settings drawer approximately 360-400px wide per PRD 21.4 & design.md 6.2 */}
      <aside
        aria-label="Global Settings Drawer"
        className="relative w-full max-w-[380px] sm:w-[380px] bg-[#0F284B] border-l border-[#1E3A63] h-full flex flex-col justify-between shadow-2xl z-50 overflow-y-auto animate-in slide-in-from-right duration-150"
      >
        <div>
          {/* Drawer Header */}
          <div className="p-4 bg-[#08162B] border-b border-[#1E3A63] sticky top-0 z-10 flex items-center justify-between">
            <h2 className="font-display font-semibold text-sm text-white">
              Settings
            </h2>
            <button
              type="button"
              onClick={onClose}
              className="p-1.5 rounded hover:bg-[#14335E] text-[#8d90a0] hover:text-white transition-colors cursor-pointer"
              aria-label="Close settings"
              title="Close (Esc)"
            >
              <X className="w-4 h-4" />
            </button>
          </div>

          {/* Drawer Body — strictly PRD Section 7 & 36 defined settings */}
          <div className="p-4 space-y-4 text-xs">
            {/* 1. System Safety (PRD Section 7.3 & 36) */}
            <div className="bg-[#08162B] border border-[#1E3A63] rounded p-3 space-y-2.5">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  {filters.systemSafetyEnabled ? (
                    <ShieldCheck className="w-4 h-4 text-[#34D399]" />
                  ) : (
                    <ShieldAlert className="w-4 h-4 text-[#F59E0B]" />
                  )}
                  <span className="font-semibold text-white">System Safety</span>
                </div>
                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.systemSafetyEnabled}
                    onChange={(e) =>
                      onChangeFilter({ systemSafetyEnabled: e.target.checked })
                    }
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.systemSafetyEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              <div className="flex items-center justify-between pt-2 border-t border-[#1E3A63]/60">
                <span className="text-[#8d90a0]">Default threshold</span>
                <span className="font-mono-nums font-semibold text-white">
                  $500K+ 24h Turnover
                </span>
              </div>

              {!filters.systemSafetyEnabled && (
                <div className="bg-[#F59E0B]/10 border border-[#F59E0B]/40 rounded p-2 flex items-start gap-1.5 text-[11px] text-[#fbbf24]">
                  <AlertTriangle className="w-3.5 h-3.5 shrink-0 mt-0.5" />
                  <span>
                    Warning: Extremely illiquid markets may become visible.
                  </span>
                </div>
              )}
            </div>

            {/* 2. Qualification Mode (PRD Section 7.6 & 36) */}
            <div className="bg-[#08162B] border border-[#1E3A63] rounded p-3 space-y-2.5">
              <div className="flex items-center justify-between">
                <span className="font-semibold text-white">
                  Liquidity Qualification
                </span>
                <div className="flex items-center gap-1 bg-[#0F284B] p-0.5 rounded border border-[#1E3A63]">
                  <button
                    type="button"
                    onClick={() => onChangeFilter({ qualificationMode: 'OR' })}
                    className={`px-2.5 py-1 text-xs font-medium rounded transition-colors cursor-pointer ${
                      filters.qualificationMode === 'OR'
                        ? 'bg-[#2563eb] text-white font-semibold'
                        : 'text-[#c3c6d7] hover:text-white'
                    }`}
                  >
                    OR (Default)
                  </button>
                  <button
                    type="button"
                    onClick={() => onChangeFilter({ qualificationMode: 'AND' })}
                    className={`px-2.5 py-1 text-xs font-medium rounded transition-colors cursor-pointer ${
                      filters.qualificationMode === 'AND'
                        ? 'bg-[#2563eb] text-white font-semibold'
                        : 'text-[#c3c6d7] hover:text-white'
                    }`}
                  >
                    AND (Advanced)
                  </button>
                </div>
              </div>

              <div className="pt-2 border-t border-[#1E3A63]/60 text-[11px] font-mono-nums text-[#8d90a0]">
                {filters.qualificationMode === 'OR'
                  ? 'Safety Pass AND (Turnover Pass OR OI Pass)'
                  : 'Safety Pass AND (Turnover Pass AND OI Pass)'}
              </div>
            </div>

            {/* 3. User Turnover Filter (PRD Section 7.4 & 36) */}
            <div className="bg-[#08162B] border border-[#1E3A63] rounded p-3 space-y-2.5">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  <Database className="w-4 h-4 text-[#38BDF8]" />
                  <span className="font-semibold text-white">
                    User Turnover Filter
                  </span>
                </div>
                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.turnoverEnabled}
                    onChange={(e) =>
                      onChangeFilter({ turnoverEnabled: e.target.checked })
                    }
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.turnoverEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              <div className="pt-2 border-t border-[#1E3A63]/60 space-y-2">
                <div className="flex flex-wrap items-center gap-1">
                  {TURNOVER_PRESETS.map((p) => {
                    const isSelected = filters.turnoverPreset === p;
                    return (
                      <button
                        key={p}
                        type="button"
                        disabled={!filters.turnoverEnabled}
                        onClick={() => {
                          const val =
                            PRESET_THRESHOLD_VALUES[p] ??
                            filters.turnoverThreshold;
                          onChangeFilter({
                            turnoverPreset: p,
                            turnoverThreshold: val,
                          });
                        }}
                        className={`px-2 py-1 rounded text-[11px] font-mono-nums transition-colors cursor-pointer ${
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

                {filters.turnoverPreset === 'Custom' &&
                  filters.turnoverEnabled && (
                    <div className="flex items-center gap-1.5">
                      <span className="text-[11px] text-[#8d90a0]">$</span>
                      <input
                        type="number"
                        value={filters.turnoverCustom}
                        onChange={(e) =>
                          onChangeFilter({
                            turnoverCustom: Math.max(0, Number(e.target.value)),
                          })
                        }
                        className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-1 text-xs text-white font-mono-nums outline-none"
                        placeholder="1000000"
                      />
                    </div>
                  )}
              </div>
            </div>

            {/* 4. User OI Filter (PRD Section 7.5 & 36) */}
            <div className="bg-[#08162B] border border-[#1E3A63] rounded p-3 space-y-2.5">
              <div className="flex items-center justify-between">
                <div className="flex items-center gap-1.5">
                  <Layers className="w-4 h-4 text-[#b4c5ff]" />
                  <span className="font-semibold text-white">
                    User OI Filter
                  </span>
                </div>
                <label className="flex items-center gap-1.5 cursor-pointer">
                  <input
                    type="checkbox"
                    checked={filters.oiEnabled}
                    onChange={(e) =>
                      onChangeFilter({ oiEnabled: e.target.checked })
                    }
                    className="w-3.5 h-3.5 rounded accent-[#2563eb] cursor-pointer"
                  />
                  <span className="text-[11px] text-[#c3c6d7]">
                    {filters.oiEnabled ? 'Enabled' : 'Disabled'}
                  </span>
                </label>
              </div>

              <div className="pt-2 border-t border-[#1E3A63]/60 space-y-2">
                <div className="flex flex-wrap items-center gap-1">
                  {OI_PRESETS.map((p) => {
                    const isSelected = filters.oiPreset === p;
                    return (
                      <button
                        key={p}
                        type="button"
                        disabled={!filters.oiEnabled}
                        onClick={() => {
                          const val =
                            PRESET_THRESHOLD_VALUES[p] ?? filters.oiThreshold;
                          onChangeFilter({
                            oiPreset: p,
                            oiThreshold: val,
                          });
                        }}
                        className={`px-2 py-1 rounded text-[11px] font-mono-nums transition-colors cursor-pointer ${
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
                  <div className="flex items-center gap-1.5">
                    <span className="text-[11px] text-[#8d90a0]">$</span>
                    <input
                      type="number"
                      value={filters.oiCustom}
                      onChange={(e) =>
                        onChangeFilter({
                          oiCustom: Math.max(0, Number(e.target.value)),
                        })
                      }
                      className="w-full bg-[#0F284B] border border-[#1E3A63] rounded px-2 py-1 text-xs text-white font-mono-nums outline-none"
                      placeholder="1000000"
                    />
                  </div>
                )}
              </div>
            </div>
          </div>
        </div>

        {/* Drawer Footer */}
        <div className="p-3 bg-[#08162B] border-t border-[#1E3A63] flex justify-end">
          <button
            type="button"
            onClick={onClose}
            className="px-4 py-1.5 rounded bg-[#2563eb] hover:bg-[#1d4ed8] text-white text-xs font-semibold transition-colors cursor-pointer"
          >
            Done
          </button>
        </div>
      </aside>
    </div>
  );
};
