import { useState } from 'react';
import { BarChart2, ClipboardList, Globe2 } from 'lucide-react';
import { AppShell } from './layouts/AppShell';
import { ScannerDashboard } from './pages/ScannerDashboard';
import { GlobalSettingsDrawer } from './components/GlobalSettingsDrawer';
import { useScannerStore } from './store/useScannerStore';

const FX_PAIR_TABS = [
  { id: 'majors', label: '8 Majors', icon: BarChart2 },
  { id: 'fundamental', label: 'Fundamental Analyst', icon: Globe2 },
  { id: 'cot', label: 'COT Data', icon: ClipboardList },
] as const;

type FXPairTabId = (typeof FX_PAIR_TABS)[number]['id'];

function FXPairSelection({
  activeSection,
  onSectionChange,
}: {
  activeSection: FXPairTabId;
  onSectionChange: (section: FXPairTabId) => void;
}) {
  const activeTab = FX_PAIR_TABS.find((tab) => tab.id === activeSection)!;

  return (
    <section className="flex min-h-0 flex-1 flex-col overflow-hidden p-5 sm:p-6" aria-label="FX Pair Selection">
      <div className="mb-5">
        <div className="flex flex-wrap gap-2" role="tablist" aria-label="FX Pair Selection sections">
          {FX_PAIR_TABS.map((tab) => {
            const isSelected = activeSection === tab.id;
            return (
              <button
                key={tab.id}
                id={`fx-tab-${tab.id}`}
                type="button"
                role="tab"
                aria-selected={isSelected}
                aria-controls={`fx-panel-${tab.id}`}
                onClick={() => onSectionChange(tab.id)}
                className={`inline-flex min-h-11 shrink-0 items-center gap-2 rounded-md border px-4 text-sm font-semibold transition-all ${
                  isSelected
                    ? 'border-[#38BDF8] bg-[#14335E] text-white shadow-[0_0_14px_rgba(56,189,248,0.28)]'
                    : 'border-[#1E3A63] bg-[#08162B] text-[#8d90a0] hover:border-[#2A4B7C] hover:bg-[#0F284B] hover:text-[#d4e4fa]'
                }`}
              >
                <tab.icon className={`h-4 w-4 ${isSelected ? 'text-[#38BDF8]' : ''}`} />
                {tab.label}
              </button>
            );
          })}
        </div>
      </div>

      <div
        id={`fx-panel-${activeSection}`}
        role="tabpanel"
        aria-labelledby={`fx-tab-${activeSection}`}
        className="min-h-0 flex-1 rounded-lg border border-[#1E3A63] bg-[#08162B]/50"
        aria-label={`${activeTab.label} panel`}
      >
        <div className="flex h-full items-center justify-center p-6 text-sm text-[#8d90a0]">
          {activeTab.label} is parked for later.
        </div>
      </div>
    </section>
  );
}

export default function App() {
  const [activeTab, setActiveTab] = useState('htf-scanner');
  const [activeFxPairSection, setActiveFxPairSection] = useState<FXPairTabId>('majors');
  const [isSettingsOpen, setIsSettingsOpen] = useState(false);

  const filters = useScannerStore((s) => s.filters);
  const updateFilter = useScannerStore((s) => s.updateFilter);

  // Derive header title and description based on current page
  let pageTitle = 'HTF High/Low Scanner';
  let pageDescription = 'Forex + Crypto Perpetuals';

  if (activeTab === 'home') {
    pageTitle = FX_PAIR_TABS.find((tab) => tab.id === activeFxPairSection)?.label ?? 'FX Pair Selection';
    pageDescription = 'FX Pair Selection';
  } else if (activeTab === 'tool-engulfing') {
    pageTitle = 'Completed Engulfing Scanner';
    pageDescription = 'Tool #2 — Engulfing Structure Scanner';
  } else if (activeTab === 'tool-stochastics') {
    pageTitle = '4 Stochastics Scanner';
    pageDescription = 'Tool #3 — Multi-Stochastic Alignment';
  }

  return (
    <AppShell
      activeTab={activeTab}
      onTabChange={(tab) => setActiveTab(tab)}
      onOpenSettings={() => setIsSettingsOpen(true)}
      pageTitle={pageTitle}
      pageDescription={pageDescription}
    >
      {activeTab === 'htf-scanner' ? (
        <ScannerDashboard />
      ) : activeTab === 'home' ? (
        <FXPairSelection
          activeSection={activeFxPairSection}
          onSectionChange={setActiveFxPairSection}
        />
      ) : (
        <div className="flex-1 flex flex-col items-center justify-center p-8 text-center text-[#8d90a0]">
          <div className="w-12 h-12 rounded-lg bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-white mb-3 text-lg font-semibold">
            T#
          </div>
          <h2 className="text-base font-semibold text-white mb-1">
            {pageTitle}
          </h2>
          <p className="text-xs text-[#8d90a0] max-w-sm mb-4">
            {activeTab.startsWith('tool-')
              ? `${pageTitle} is defined as a future expansion tool in PRD Section 43. Tool #1 (HTF High/Low Scanner) is active now.`
              : `The ${pageTitle} module is part of the multi-page surveillance shell. You can return to Tool #1 (HTF High/Low Scanner) anytime.`}
          </p>
          <button
            onClick={() => setActiveTab('htf-scanner')}
            className="px-3.5 py-1.5 rounded bg-[#2563eb] text-white text-xs font-semibold hover:bg-[#1d4ed8] transition-colors cursor-pointer"
          >
            Open HTF High/Low Scanner (Tool #1)
          </button>
        </div>
      )}

      {/* Global Settings Drawer (360-400px right-side drawer per PRD 21.4 & design.md 6.2) */}
      <GlobalSettingsDrawer
        isOpen={isSettingsOpen}
        onClose={() => setIsSettingsOpen(false)}
        filters={filters}
        onChangeFilter={updateFilter}
      />
    </AppShell>
  );
}
