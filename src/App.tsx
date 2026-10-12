import { useState } from 'react';
import { AppShell } from './layouts/AppShell';
import { ScannerDashboard } from './pages/ScannerDashboard';
import { GlobalSettingsDrawer } from './components/GlobalSettingsDrawer';
import { useScannerStore } from './store/useScannerStore';

export default function App() {
  const [activeTab, setActiveTab] = useState('htf-scanner');
  const [isSettingsOpen, setIsSettingsOpen] = useState(false);

  const filters = useScannerStore((s) => s.filters);
  const updateFilter = useScannerStore((s) => s.updateFilter);

  // Derive header title and description based on current page
  let pageTitle = 'HTF High/Low Scanner';
  let pageDescription = 'Forex + Crypto Perpetuals';

  if (activeTab === 'home') {
    pageTitle = 'Home';
    pageDescription = 'Institutional Surveillance Terminal';
  } else if (activeTab === 'charts') {
    pageTitle = 'Charts';
    pageDescription = 'Multi-Timeframe Market Structure';
  } else if (activeTab === 'events') {
    pageTitle = 'Events';
    pageDescription = 'Chronological Historical Breach Log';
  } else if (activeTab === 'tool-engulfing') {
    pageTitle = 'Completed Engulfing Scanner';
    pageDescription = 'Tool #2 — Engulfing Structure Scanner';
  } else if (activeTab === 'tool-stochastics') {
    pageTitle = '4 Stochastics Scanner';
    pageDescription = 'Tool #3 — Multi-Stochastic Alignment';
  }

  // Connection status reflects data quality when on scanner pages (PRD 21.3 & 28)
  const connectionStatus =
    filters.dataQuality === 'DISCONNECTED'
      ? 'OFFLINE'
      : filters.dataQuality === 'RECOVERING'
      ? 'RECONNECTING'
      : 'LIVE';

  return (
    <AppShell
      activeTab={activeTab}
      onTabChange={(tab) => setActiveTab(tab)}
      onOpenSettings={() => setIsSettingsOpen(true)}
      connectionStatus={connectionStatus}
      pageTitle={pageTitle}
      pageDescription={pageDescription}
    >
      {activeTab === 'htf-scanner' ? (
        <ScannerDashboard />
      ) : (
        <div className="flex-1 flex flex-col items-center justify-center p-8 text-center text-[#8d90a0]">
          <div className="w-12 h-12 rounded-lg bg-[#0F284B] border border-[#1E3A63] flex items-center justify-center text-white mb-3 text-lg font-semibold">
            {activeTab === 'home'
              ? 'HM'
              : activeTab === 'charts'
              ? 'CH'
              : activeTab === 'events'
              ? 'EV'
              : 'T#'}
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
