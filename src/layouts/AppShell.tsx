import React, { useState, useEffect, useRef } from 'react';
import {
  Home,
  BarChart2,
  Sliders,
  Activity,
  Clock,
  Settings,
  ChevronLeft,
  ChevronRight,
  HelpCircle,
  Menu,
  X,
} from 'lucide-react';

export interface AppShellProps {
  children: React.ReactNode;
  activeTab?: string;
  onTabChange?: (tab: string) => void;
  onOpenSettings?: () => void;
  connectionStatus?: 'LIVE' | 'RECONNECTING' | 'OFFLINE';
  pageTitle?: string;
  pageDescription?: string;
}

export const SCANNER_TOOLS = [
  { id: 'htf-scanner', label: 'HTF High/Low Scanner', isCurrent: true },
  { id: 'tool-engulfing', label: 'Completed Engulfing Scanner', isCurrent: false },
  { id: 'tool-stochastics', label: '4 Stochastics Scanner', isCurrent: false },
] as const;

export const AppShell: React.FC<AppShellProps> = ({
  children,
  activeTab = 'htf-scanner',
  onTabChange,
  onOpenSettings,
  connectionStatus = 'LIVE',
  pageTitle = 'HTF High/Low Scanner',
  pageDescription = 'Forex + Crypto Perpetuals',
}) => {
  const [isSidebarCollapsed, setIsSidebarCollapsed] = useState(() => {
    if (typeof window !== 'undefined') {
      const saved = window.localStorage.getItem('htf_sidebar_collapsed');
      if (saved !== null) return saved === 'true';
      return window.innerWidth < 1200;
    }
    return false;
  });

  const [isMobileMenuOpen, setIsMobileMenuOpen] = useState(false);
  const [isToolsSubmenuOpen, setIsToolsSubmenuOpen] = useState(false);
  const [currentTimeUtc, setCurrentTimeUtc] = useState('');
  const [showHelpModal, setShowHelpModal] = useState(false);

  const toolsButtonRef = useRef<HTMLButtonElement | null>(null);
  const toolsMenuRef = useRef<HTMLDivElement | null>(null);

  // Determine whether current page is a scanner page (connection status only on scanner pages per PRD 21.3)
  const isScannerPage = activeTab === 'htf-scanner' || activeTab.startsWith('tool-');

  // Remember sidebar collapse state
  const handleToggleSidebar = () => {
    setIsSidebarCollapsed((prev) => {
      const next = !prev;
      if (typeof window !== 'undefined') {
        window.localStorage.setItem('htf_sidebar_collapsed', String(next));
      }
      return next;
    });
  };

  // Live UTC Clock (Single UTC clock replacing session clocks per PRD 21.2)
  useEffect(() => {
    const updateTime = () => {
      const now = new Date();
      setCurrentTimeUtc(now.toISOString().substring(11, 19) + ' UTC');
    };
    updateTime();
    const interval = setInterval(updateTime, 1000);
    return () => clearInterval(interval);
  }, []);

  // Close floating tools submenu on outside click or Escape
  useEffect(() => {
    const handleOutsideClick = (e: MouseEvent) => {
      if (
        toolsMenuRef.current &&
        !toolsMenuRef.current.contains(e.target as Node) &&
        toolsButtonRef.current &&
        !toolsButtonRef.current.contains(e.target as Node)
      ) {
        setIsToolsSubmenuOpen(false);
      }
    };

    const handleKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        setIsToolsSubmenuOpen(false);
      }
    };

    document.addEventListener('mousedown', handleOutsideClick);
    document.addEventListener('keydown', handleKeyDown);
    return () => {
      document.removeEventListener('mousedown', handleOutsideClick);
      document.removeEventListener('keydown', handleKeyDown);
    };
  }, []);

  // Primary navigation order specified in PRD Section 20.1 & design.md Section 4.3: Home → Charts → Tools → Events
  const navItems = [
    { id: 'home', label: 'Home', icon: Home },
    { id: 'charts', label: 'Charts', icon: BarChart2 },
    { id: 'tools', label: 'Tools', icon: Sliders, isTools: true },
    { id: 'events', label: 'Events', icon: Activity },
  ];

  const handleSelectNav = (id: string) => {
    if (id === 'tools') {
      // PRD 20.2: Tools has no landing page. Clicking Tools opens floating submenu immediately.
      setIsToolsSubmenuOpen((prev) => !prev);
      return;
    }

    setIsToolsSubmenuOpen(false);
    if (onTabChange) {
      onTabChange(id);
    }
  };

  const handleSelectTool = (toolId: string) => {
    setIsToolsSubmenuOpen(false);
    setIsMobileMenuOpen(false);
    if (onTabChange) {
      onTabChange(toolId);
    }
  };

  return (
    <div className="flex flex-col h-screen w-screen overflow-hidden bg-[#0B1F3A] text-[#d4e4fa]">
      {/* ================================================================ */}
      {/* GLOBAL HEADER (Fixed 64px to 72px Height) — PRD Section 21.1    */}
      {/* ================================================================ */}
      <header className="h-[68px] shrink-0 bg-[#08162B] border-b border-[#1E3A63] px-3 sm:px-5 flex items-center justify-between z-30 select-none">
        {/* Left Zone: Mobile toggle, branding & Page Title with Short Description */}
        <div className="flex items-center gap-3">
          {/* Mobile menu toggle button */}
          <button
            onClick={() => setIsMobileMenuOpen(!isMobileMenuOpen)}
            className="md:hidden p-2 rounded hover:bg-[#14335E] text-[#8d90a0] hover:text-white transition-colors cursor-pointer min-h-[44px] min-w-[44px] flex items-center justify-center"
            title="Open navigation menu"
            aria-label="Toggle navigation menu"
          >
            <Menu className="w-5 h-5 text-[#38BDF8]" />
          </button>

          {/* Compact Logo Mark */}
          <div className="flex items-center gap-2.5">
            <div className="w-7 h-7 rounded bg-[#14335E] border border-[#2A4B7C] flex items-center justify-center font-bold text-white text-xs shadow-xs">
              <span className="text-[#38BDF8]">HTF</span>
            </div>
            <div className="flex flex-col">
              <h1 className="font-display font-bold text-sm sm:text-base text-white tracking-tight leading-tight">
                {pageTitle}
              </h1>
              <p className="text-[11px] text-[#8d90a0] leading-none mt-0.5">
                {pageDescription}
              </p>
            </div>
          </div>
        </div>

        {/* Right Zone: Connection Status (scanner pages only) + Single UTC Clock + Settings Gear */}
        <div className="flex items-center gap-2 sm:gap-3.5">
          {/* Realtime Connection Status: Shown ONLY on scanner pages per PRD Section 21.3 */}
          {isScannerPage && (
            <div
              className="flex items-center gap-1.5 px-2.5 py-1 rounded bg-[#0F284B] border border-[#1E3A63] text-xs"
              title={`Scanner Connection: ${connectionStatus}`}
            >
              <span className="relative flex h-2 w-2">
                {connectionStatus === 'LIVE' && (
                  <span className="animate-ping absolute inline-flex h-full w-full rounded-full bg-[#10B981] opacity-75" />
                )}
                <span
                  className={`relative inline-flex rounded-full h-2 w-2 ${
                    connectionStatus === 'LIVE'
                      ? 'bg-[#10B981]'
                      : connectionStatus === 'RECONNECTING'
                      ? 'bg-[#F59E0B] animate-pulse'
                      : 'bg-[#EF4444]'
                  }`}
                />
              </span>
              <span
                className={`font-semibold tracking-wider text-[11px] font-mono-nums ${
                  connectionStatus === 'LIVE'
                    ? 'text-[#34D399]'
                    : connectionStatus === 'RECONNECTING'
                    ? 'text-[#fbbf24]'
                    : 'text-[#F87171]'
                }`}
              >
                {connectionStatus}
              </span>
            </div>
          )}

          {/* Single Live UTC Clock — Always visible near far-right per PRD Section 21.2 */}
          <div className="flex items-center gap-1.5 text-xs font-mono-nums text-[#d4e4fa] bg-[#0F284B] px-2.5 py-1.5 rounded border border-[#1E3A63]">
            <Clock className="w-3.5 h-3.5 text-[#38BDF8]" />
            <span>{currentTimeUtc}</span>
          </div>

          {/* Settings Gear — Accesses Global Settings Drawer per PRD Section 21.4 */}
          <button
            onClick={() => onOpenSettings && onOpenSettings()}
            type="button"
            className="p-2 rounded hover:bg-[#14335E] text-[#8d90a0] hover:text-white transition-colors cursor-pointer min-h-[44px] min-w-[44px] flex items-center justify-center border border-transparent hover:border-[#2A4B7C]"
            title="Open Settings"
            aria-label="Open Settings"
          >
            <Settings className="w-4 h-4 text-[#8d90a0] hover:text-white" />
          </button>
        </div>
      </header>

      {/* ================================================================ */}
      {/* MOBILE NAVIGATION DRAWER (Slide-out drawer per PRD Section 20.4) */}
      {/* ================================================================ */}
      {isMobileMenuOpen && (
        <div className="md:hidden fixed inset-0 z-50 flex">
          <div
            className="fixed inset-0 bg-black/75 backdrop-blur-xs"
            onClick={() => setIsMobileMenuOpen(false)}
          />
          <div className="relative w-64 max-w-[80vw] bg-[#08162B] border-r border-[#1E3A63] h-full flex flex-col justify-between p-4 z-50 animate-in slide-in-from-left duration-200">
            <div className="space-y-4">
              <div className="flex items-center justify-between pb-3 border-b border-[#1E3A63]">
                <div className="flex items-center gap-2 font-display font-bold text-white text-base">
                  <span className="w-2.5 h-2.5 rounded-xs bg-[#38BDF8]" />
                  HTF High/Low Scanner
                </div>
                <button
                  onClick={() => setIsMobileMenuOpen(false)}
                  className="p-1.5 text-[#8d90a0] hover:text-white cursor-pointer min-h-[36px] min-w-[36px] flex items-center justify-center"
                >
                  <X className="w-4 h-4" />
                </button>
              </div>

              {/* Navigation Items (Home, Charts, Tools Submenu, Events) */}
              <div className="space-y-1">
                {navItems.map((item) => {
                  const isCurrentActive =
                    item.id === 'tools'
                      ? isScannerPage
                      : activeTab === item.id;

                  return (
                    <div key={item.id} className="space-y-1">
                      <button
                        onClick={() => {
                          if (item.id === 'tools') {
                            setIsToolsSubmenuOpen(!isToolsSubmenuOpen);
                          } else {
                            handleSelectNav(item.id);
                            setIsMobileMenuOpen(false);
                          }
                        }}
                        className={`w-full flex items-center justify-between px-3 py-2.5 rounded text-xs transition-colors cursor-pointer min-h-[44px] ${
                          isCurrentActive
                            ? 'bg-[#14335E] text-white font-semibold border-l-2 border-l-[#38BDF8] border border-[#2A4B7C]'
                            : 'text-[#8d90a0] hover:text-[#d4e4fa] hover:bg-[#0F284B]'
                        }`}
                      >
                        <div className="flex items-center gap-2.5">
                          <item.icon className="w-4 h-4 text-[#38BDF8]" />
                          <span>{item.label}</span>
                        </div>
                        {item.isTools && (
                          <ChevronRight
                            className={`w-3.5 h-3.5 transition-transform ${
                              isToolsSubmenuOpen ? 'rotate-90' : ''
                            }`}
                          />
                        )}
                      </button>

                      {/* Mobile Tools Submenu Accordion */}
                      {item.isTools && isToolsSubmenuOpen && (
                        <div className="pl-6 space-y-1 pt-1 pb-1 border-l border-[#1E3A63] ml-3">
                          {SCANNER_TOOLS.map((tool) => (
                            <button
                              key={tool.id}
                              onClick={() => handleSelectTool(tool.id)}
                              className={`w-full flex items-center px-2.5 py-2 rounded text-xs text-left cursor-pointer min-h-[36px] ${
                                activeTab === tool.id
                                  ? 'bg-[#183D6F] text-[#38BDF8] font-semibold'
                                  : 'text-[#8d90a0] hover:text-white'
                              }`}
                            >
                              <span>{tool.label}</span>
                            </button>
                          ))}
                        </div>
                      )}
                    </div>
                  );
                })}
              </div>
            </div>

            {/* Mobile Footer: Help / Documentation */}
            <div className="pt-3 border-t border-[#1E3A63] space-y-2">
              <button
                onClick={() => {
                  setIsMobileMenuOpen(false);
                  setShowHelpModal(true);
                }}
                className="w-full flex items-center gap-2 py-2 text-xs text-[#8d90a0] hover:text-white cursor-pointer min-h-[40px]"
              >
                <HelpCircle className="w-4 h-4 text-[#38BDF8]" />
                <span>Help / Documentation</span>
              </button>
            </div>
          </div>
        </div>
      )}

      {/* ================================================================ */}
      {/* BODY WITH LEFT SIDEBAR (Desktop 220-240px -> 56px)              */}
      {/* ================================================================ */}
      <div className="flex flex-1 overflow-hidden relative">
        <aside
          className={`hidden md:flex shrink-0 bg-[#08162B] border-r border-[#1E3A63] flex-col justify-between transition-all duration-200 z-20 relative select-none ${
            isSidebarCollapsed ? 'w-14' : 'w-[230px]'
          }`}
        >
          {/* Sidebar Top: Collapse Toggle & Navigation Items */}
          <div className="p-2.5 space-y-3">
            {/* Collapse / Expand Edge Arrow — PRD Section 20.3 */}
            <div className="flex items-center justify-end px-1">
              <button
                onClick={handleToggleSidebar}
                className="p-1 rounded hover:bg-[#14335E] text-[#8d90a0] hover:text-white transition-colors cursor-pointer"
                title={isSidebarCollapsed ? 'Expand Sidebar (230px)' : 'Collapse to Rail (56px)'}
                aria-label="Toggle sidebar collapse"
              >
                {isSidebarCollapsed ? (
                  <ChevronRight className="w-4 h-4" />
                ) : (
                  <ChevronLeft className="w-4 h-4" />
                )}
              </button>
            </div>

            {/* Primary Navigation List: Home → Charts → Tools → Events */}
            <nav className="space-y-1">
              {navItems.map((item) => {
                const isToolsItem = item.isTools;
                const isCurrentActive = isToolsItem
                  ? isScannerPage
                  : activeTab === item.id;

                return (
                  <div key={item.id} className="relative">
                    <button
                      ref={isToolsItem ? toolsButtonRef : undefined}
                      onClick={() => handleSelectNav(item.id)}
                      className={`w-full flex items-center gap-3 px-2.5 py-2 rounded text-xs transition-colors cursor-pointer group ${
                        isCurrentActive
                          ? 'bg-[#14335E] text-white font-medium border-l-2 border-l-[#38BDF8] border-y border-r border-transparent'
                          : 'text-[#8d90a0] hover:text-[#d4e4fa] hover:bg-[#0F284B]'
                      }`}
                      title={isSidebarCollapsed ? item.label : undefined}
                    >
                      <item.icon
                        className={`w-4 h-4 shrink-0 transition-colors ${
                          isCurrentActive
                            ? 'text-[#38BDF8]'
                            : 'text-[#8d90a0] group-hover:text-[#38BDF8]'
                        }`}
                      />

                      {!isSidebarCollapsed && (
                        <div className="flex items-center justify-between flex-1 truncate">
                          <span>{item.label}</span>
                          {isToolsItem && (
                            <ChevronRight
                              className={`w-3.5 h-3.5 text-[#8d90a0] transition-transform ${
                                isToolsSubmenuOpen ? 'rotate-90 text-[#38BDF8]' : ''
                              }`}
                            />
                          )}
                        </div>
                      )}
                    </button>
                  </div>
                );
              })}
            </nav>
          </div>

          {/* Floating Tools Submenu: PRD Section 20.2 & design.md 4.5
              Opens floating submenu immediately (even when collapsed) */}
          {isToolsSubmenuOpen && (
            <div
              ref={toolsMenuRef}
              className={`absolute top-20 z-50 w-64 bg-[#08162B] border border-[#2A4B7C] rounded-lg shadow-2xl p-2 animate-in fade-in duration-150 ${
                isSidebarCollapsed ? 'left-16' : 'left-[235px]'
              }`}
            >
              <div className="px-2.5 py-1.5 border-b border-[#1E3A63] flex items-center justify-between">
                <span className="text-[10px] font-semibold uppercase tracking-wider text-[#8d90a0]">
                  Scanner Tools
                </span>
                <span className="text-[9px] text-[#38BDF8] font-mono-nums">3 Tools</span>
              </div>

              <div className="space-y-1 pt-1.5">
                {SCANNER_TOOLS.map((tool) => {
                  const isSelected = activeTab === tool.id;

                  return (
                    <button
                      key={tool.id}
                      onClick={() => handleSelectTool(tool.id)}
                      className={`w-full flex items-center px-2.5 py-2 rounded text-xs text-left transition-colors cursor-pointer ${
                        isSelected
                          ? 'bg-[#14335E] text-[#38BDF8] font-semibold border border-[#2A4B7C]'
                          : 'text-[#c3c6d7] hover:bg-[#0F284B] hover:text-white'
                      }`}
                    >
                      <div className="flex items-center gap-2">
                        <span
                          className={`w-1.5 h-1.5 rounded-full ${
                            tool.isCurrent ? 'bg-[#38BDF8]' : 'bg-[#8d90a0]'
                          }`}
                        />
                        <span className="truncate">{tool.label}</span>
                      </div>
                    </button>
                  );
                })}
              </div>
            </div>
          )}

          {/* Sidebar Footer: Help / Documentation (No Settings in sidebar per PRD 20.3) */}
          <div className="p-2.5 border-t border-[#1E3A63]">
            <button
              onClick={() => setShowHelpModal(true)}
              className="w-full flex items-center gap-3 px-2.5 py-2 rounded text-xs text-[#8d90a0] hover:text-white hover:bg-[#0F284B] transition-colors cursor-pointer group"
              title="Help / Documentation"
            >
              <HelpCircle className="w-4 h-4 shrink-0 text-[#8d90a0] group-hover:text-[#38BDF8]" />
              {!isSidebarCollapsed && (
                <span className="truncate">Help / Documentation</span>
              )}
            </button>
          </div>
        </aside>

        {/* Main Application Worksurface */}
        <main className="flex-1 flex flex-col h-full overflow-hidden bg-[#0B1F3A] relative">
          {children}
        </main>
      </div>

      {/* Help / Documentation Methodology Modal */}
      {showHelpModal && (
        <div className="fixed inset-0 z-50 flex items-center justify-center bg-black/75 p-4 backdrop-blur-xs">
          <div className="w-full max-w-lg bg-[#0F284B] border border-[#2A4B7C] rounded-lg shadow-2xl p-5 space-y-4 animate-in fade-in duration-150">
            <div className="flex items-center justify-between border-b border-[#1E3A63] pb-3">
              <div className="flex items-center gap-2">
                <HelpCircle className="w-4 h-4 text-[#38BDF8]" />
                <h3 className="font-display font-semibold text-base text-white">
                  Help / Documentation — HTF High/Low Scanner
                </h3>
              </div>
              <button
                onClick={() => setShowHelpModal(false)}
                className="text-[#8d90a0] hover:text-white cursor-pointer p-1"
              >
                ✕
              </button>
            </div>
            <div className="text-xs text-[#c3c6d7] space-y-3 leading-relaxed">
              <p>
                <strong className="text-white">1. Tool Purpose:</strong> The HTF High/Low Scanner identifies live price crossings of the most recently completed higher-timeframe candle's High and Low reference levels.
              </p>
              <p>
                <strong className="text-white">2. Canonical Timeframes:</strong> Exactly 7 canonical HTFs are supported: <code>1Y</code>, <code>6M</code>, <code>3M</code>, <code>M</code>, <code>W</code>, <code>D</code>, and <code>4H</code>.
              </p>
              <p>
                <strong className="text-white">3. Break vs. Sweep Definitions:</strong>
              </p>
              <ul className="list-disc pl-5 space-y-1 text-[#8d90a0]">
                <li><strong className="text-white">HIGH BREAK:</strong> Cross above High + candle close above High.</li>
                <li><strong className="text-white">HIGH SWEEP:</strong> Cross above High + candle close below High.</li>
                <li><strong className="text-white">LOW BREAK:</strong> Cross below Low + candle close below Low.</li>
                <li><strong className="text-white">LOW SWEEP:</strong> Cross below Low + candle close above Low.</li>
              </ul>
              <p>
                <strong className="text-white">4. Pending State:</strong> An immediate crossing marks the event as <code>LIVE / AWAITING CLOSE</code> until the HTF candle closes. Repeated recrosses never duplicate the event.
              </p>
            </div>
            <div className="pt-2 border-t border-[#1E3A63] flex justify-end">
              <button
                onClick={() => setShowHelpModal(false)}
                className="px-4 py-1.5 rounded bg-[#2563eb] hover:bg-[#1d4ed8] text-white text-xs font-semibold cursor-pointer"
              >
                Close Documentation
              </button>
            </div>
          </div>
        </div>
      )}
    </div>
  );
};
