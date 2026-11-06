import { HTFEvent } from '../types/scanner';

export const INITIAL_MOCK_EVENTS: HTFEvent[] = [
  {
    id: 'evt-btc-d-hb',
    symbol: 'BTCUSDT',
    displayName: 'BTC/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: 'D',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 68450.0,
    referenceType: 'HIGH',
    currentPrice: 68892.5,
    breachPrice: 68475.0,
    deltaPct: 0.65,
    volume24hUsd: 3840000000,
    volumeSpikeRatio: 3.8,
    openInterestDeltaPct: 5.4,
    fundingRatePct: 0.0125,
    clusterConfluence: ['CL-01', 'Daily Range High', 'Weekly Untested Level'],
    confluenceScore: 5,
    timestamp: new Date(Date.now() - 14000).toISOString(),
    relativeTime: '14s',
    isPinned: true,
    structureNotes: 'Clean daily break above August liquidity pool at $68,450. Open interest expansion indicates aggressive buy absorption with completed daily candle close above reference High.',
    orderBookImbalance: {
      bidDepthPct: 62,
      askDepthPct: 38,
    },
    multiTimeframeStatus: {
      '4H': 'Bullish',
      'D': 'Breakout',
      'W': 'Bullish',
      'M': 'Bullish',
    },
    recentPrices: [68120, 68250, 68340, 68420, 68450, 68620, 68892],
  },
  {
    id: 'evt-eth-4h-pending-hb',
    symbol: 'ETHUSDT',
    displayName: 'ETH/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: '4H',
    eventType: 'HIGH BREAK',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 3540.0,
    referenceType: 'HIGH',
    currentPrice: 3584.2,
    breachPrice: 3544.8,
    deltaPct: 1.25,
    volume24hUsd: 1420000000,
    volumeSpikeRatio: 2.9,
    openInterestDeltaPct: 3.8,
    fundingRatePct: 0.0092,
    clusterConfluence: ['CL-01', '4H Resistance High', 'Options Gamma Flip'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 48000).toISOString(),
    relativeTime: '48s',
    isPinned: false,
    isNewArrival: true,
    structureNotes: 'Immediate crossing of 4H High level at $3,540. Candle is currently forming; event remains pending until 4H candle closes to confirm Break vs Sweep.',
    orderBookImbalance: {
      bidDepthPct: 58,
      askDepthPct: 42,
    },
    multiTimeframeStatus: {
      '4H': 'Breakout',
      'D': 'Bullish',
      'W': 'Ranging',
      'M': 'Ranging',
    },
    recentPrices: [3490, 3510, 3530, 3540, 3560, 3575, 3584],
  },
  {
    id: 'evt-sol-w-hb',
    symbol: 'SOLUSDT',
    displayName: 'SOL/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: 'W',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 184.5,
    referenceType: 'HIGH',
    currentPrice: 187.15,
    breachPrice: 184.8,
    deltaPct: 1.44,
    volume24hUsd: 840000000,
    volumeSpikeRatio: 4.2,
    openInterestDeltaPct: 7.1,
    fundingRatePct: 0.016,
    clusterConfluence: ['CL-01', 'Weekly High Breach', 'DEX Volume Surge'],
    confluenceScore: 5,
    timestamp: new Date(Date.now() - 110000).toISOString(),
    relativeTime: '1m',
    isPinned: true,
    structureNotes: 'Decisive Weekly expansion piercing the multi-week compression high at $184.50. Candle closed above the level confirming weekly high break.',
    orderBookImbalance: {
      bidDepthPct: 67,
      askDepthPct: 33,
    },
    multiTimeframeStatus: {
      '4H': 'Bullish',
      'D': 'Bullish',
      'W': 'Breakout',
      'M': 'Bullish',
    },
    recentPrices: [178.5, 180.2, 182.1, 184.5, 185.9, 186.8, 187.15],
  },
  {
    id: 'evt-avax-4h-sweep',
    symbol: 'AVAXUSDT',
    displayName: 'AVAX/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: '4H',
    eventType: 'HIGH SWEEP',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 28.5,
    referenceType: 'HIGH',
    currentPrice: 28.32,
    breachPrice: 28.75,
    deltaPct: -0.63,
    volume24hUsd: 210000000,
    volumeSpikeRatio: 3.1,
    openInterestDeltaPct: -2.4,
    fundingRatePct: 0.005,
    clusterConfluence: ['4H Equal Highs Sweep', 'Liquidity Wick Rejection', 'Negative Delta Divergence'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 165000).toISOString(),
    relativeTime: '2m',
    isPinned: false,
    structureNotes: 'Price spiked above prior 4H High to $28.75 and retreated back below $28.50. Currently tracking as a High Sweep pending 4H candle close.',
    orderBookImbalance: {
      bidDepthPct: 39,
      askDepthPct: 61,
    },
    multiTimeframeStatus: {
      '4H': 'Bearish',
      'D': 'Ranging',
      'W': 'Bearish',
      'M': 'Bearish',
    },
    recentPrices: [27.9, 28.2, 28.5, 28.75, 28.55, 28.4, 28.32],
  },
  {
    id: 'evt-eurusd-d-lb',
    symbol: 'EURUSD',
    displayName: 'EUR/USD',
    market: 'Forex',
    quoteCurrency: 'USD',
    timeframe: 'D',
    eventType: 'LOW BREAK',
    status: 'confirmed',
    referenceLevel: 1.0825,
    referenceType: 'LOW',
    currentPrice: 1.0788,
    breachPrice: 1.0821,
    deltaPct: -0.34,
    volume24hUsd: 14500000000,
    volumeSpikeRatio: 2.1,
    openInterestDeltaPct: 1.8,
    fundingRatePct: undefined,
    clusterConfluence: ['CL-02', 'Daily Low Breach', 'ECB Dovish Re-pricing'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 240000).toISOString(),
    relativeTime: '4m',
    isPinned: false,
    structureNotes: 'Daily low breach through 1.0825 institutional demand block. Daily session finalized with close below reference Low, confirming Low Break.',
    orderBookImbalance: {
      bidDepthPct: 44,
      askDepthPct: 56,
    },
    multiTimeframeStatus: {
      '4H': 'Bearish',
      'D': 'Breakout',
      'W': 'Bearish',
      'M': 'Bearish',
    },
    recentPrices: [1.085, 1.0838, 1.0825, 1.0815, 1.0802, 1.0794, 1.0788],
  },
  {
    id: 'evt-gbpusd-4h-ls',
    symbol: 'GBPUSD',
    displayName: 'GBP/USD',
    market: 'Forex',
    quoteCurrency: 'USD',
    timeframe: '4H',
    eventType: 'LOW SWEEP',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 1.294,
    referenceType: 'LOW',
    currentPrice: 1.2948,
    breachPrice: 1.2928,
    deltaPct: 0.06,
    volume24hUsd: 11200000000,
    volumeSpikeRatio: 2.8,
    openInterestDeltaPct: -1.2,
    fundingRatePct: undefined,
    clusterConfluence: ['CL-02', 'London Session Low Sweep', 'BoE Policy Pricing'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 320000).toISOString(),
    relativeTime: '5m',
    isPinned: false,
    structureNotes: 'Price spiked below 4H Low to 1.2928 and rebounded back above 1.2940. Pending final Low Sweep confirmation at 4H candle close.',
    orderBookImbalance: {
      bidDepthPct: 61,
      askDepthPct: 39,
    },
    multiTimeframeStatus: {
      '4H': 'Bullish',
      'D': 'Ranging',
      'W': 'Bullish',
      'M': 'Bullish',
    },
    recentPrices: [1.2965, 1.2952, 1.294, 1.2928, 1.2936, 1.2944, 1.2948],
  },
  {
    id: 'evt-xauusd-w-hb',
    symbol: 'XAUUSD',
    displayName: 'XAU/USD (Gold)',
    market: 'Forex',
    quoteCurrency: 'USD',
    timeframe: 'W',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 2685.0,
    referenceType: 'HIGH',
    currentPrice: 2718.5,
    breachPrice: 2688.0,
    deltaPct: 1.25,
    volume24hUsd: 18500000000,
    volumeSpikeRatio: 3.4,
    openInterestDeltaPct: 4.8,
    fundingRatePct: undefined,
    clusterConfluence: ['All-Time High Breach', 'Central Bank Inflow Hub', 'Real Yield Compression'],
    confluenceScore: 5,
    timestamp: new Date(Date.now() - 480000).toISOString(),
    relativeTime: '8m',
    isPinned: true,
    structureNotes: 'Weekly candle closed at fresh highs above the previous Weekly High at $2,685. Validated institutional accumulation and trend expansion.',
    orderBookImbalance: {
      bidDepthPct: 68,
      askDepthPct: 32,
    },
    multiTimeframeStatus: {
      'D': 'Bullish',
      'W': 'Breakout',
      'M': 'Bullish',
      '3M': 'Bullish',
      '1Y': 'Bullish',
    },
    recentPrices: [2660, 2672, 2685, 2694, 2705, 2712, 2718.5],
  },
  {
    id: 'evt-spx-m-hb',
    symbol: 'SPX',
    displayName: 'S&P 500 Index',
    market: 'Indices',
    quoteCurrency: 'USD',
    timeframe: 'M',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 5750.0,
    referenceType: 'HIGH',
    currentPrice: 5824.2,
    breachPrice: 5755.0,
    deltaPct: 1.29,
    volume24hUsd: 22000000000,
    volumeSpikeRatio: 2.2,
    openInterestDeltaPct: 3.1,
    fundingRatePct: undefined,
    clusterConfluence: ['Monthly Range High', 'Quarterly Expansion Zone', 'Mega-Cap Earnings Lift'],
    confluenceScore: 5,
    timestamp: new Date(Date.now() - 650000).toISOString(),
    relativeTime: '10m',
    isPinned: false,
    structureNotes: 'Completed monthly candle closed well above 5,750 previous Monthly High. Structural continuation on broad market breadth.',
    orderBookImbalance: {
      bidDepthPct: 58,
      askDepthPct: 42,
    },
    multiTimeframeStatus: {
      'W': 'Bullish',
      'M': 'Breakout',
      '3M': 'Bullish',
      '1Y': 'Bullish',
    },
    recentPrices: [5710, 5732, 5750, 5775, 5795, 5812, 5824.2],
  },
  {
    id: 'evt-ndx-3m-hb',
    symbol: 'NDX',
    displayName: 'Nasdaq 100',
    market: 'Indices',
    quoteCurrency: 'USD',
    timeframe: '3M',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 20100.0,
    referenceType: 'HIGH',
    currentPrice: 20528.0,
    breachPrice: 20120.0,
    deltaPct: 2.13,
    volume24hUsd: 19400000000,
    volumeSpikeRatio: 2.6,
    openInterestDeltaPct: 4.2,
    fundingRatePct: undefined,
    clusterConfluence: ['3-Month Calendar High', 'Tech Cycle Acceleration', 'Systematic CTA Inflows'],
    confluenceScore: 5,
    timestamp: new Date(Date.now() - 850000).toISOString(),
    relativeTime: '14m',
    isPinned: false,
    structureNotes: 'Quarterly calendar period candle closed definitively above previous 3M High at 20,100, finalizing High Break confirmation.',
    orderBookImbalance: {
      bidDepthPct: 64,
      askDepthPct: 36,
    },
    multiTimeframeStatus: {
      'M': 'Bullish',
      '3M': 'Breakout',
      '6M': 'Bullish',
      '1Y': 'Bullish',
    },
    recentPrices: [19850, 20010, 20100, 20240, 20380, 20490, 20528],
  },
  {
    id: 'evt-usdjpy-6m-hb',
    symbol: 'USDJPY',
    displayName: 'USD/JPY',
    market: 'Forex',
    quoteCurrency: 'JPY',
    timeframe: '6M',
    eventType: 'HIGH BREAK',
    status: 'confirmed',
    referenceLevel: 151.9,
    referenceType: 'HIGH',
    currentPrice: 154.2,
    breachPrice: 152.05,
    deltaPct: 1.51,
    volume24hUsd: 16800000000,
    volumeSpikeRatio: 2.5,
    openInterestDeltaPct: 3.6,
    fundingRatePct: undefined,
    clusterConfluence: ['6-Month Calendar High', 'Rate Differential Driver', 'MoF Surveillance Level'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 1100000).toISOString(),
    relativeTime: '18m',
    isPinned: false,
    structureNotes: '6M calendar period closed above previous multi-year High at 151.90. Macro carry divergence confirmed.',
    orderBookImbalance: {
      bidDepthPct: 57,
      askDepthPct: 43,
    },
    multiTimeframeStatus: {
      'W': 'Bullish',
      'M': 'Bullish',
      '3M': 'Bullish',
      '6M': 'Breakout',
      '1Y': 'Bullish',
    },
    recentPrices: [150.2, 151.1, 151.9, 152.7, 153.4, 153.9, 154.2],
  },
  {
    id: 'evt-wti-1y-lb',
    symbol: 'USOIL',
    displayName: 'WTI Crude Oil',
    market: 'Commodities',
    quoteCurrency: 'USD',
    timeframe: '1Y',
    eventType: 'LOW BREAK',
    status: 'confirmed',
    referenceLevel: 67.5,
    referenceType: 'LOW',
    currentPrice: 65.8,
    breachPrice: 67.35,
    deltaPct: -2.52,
    volume24hUsd: 13200000000,
    volumeSpikeRatio: 2.4,
    openInterestDeltaPct: -1.8,
    fundingRatePct: undefined,
    clusterConfluence: ['Yearly Low Breach', 'OPEC Supply Quota Shift', 'Global Demand Revision'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 1450000).toISOString(),
    relativeTime: '24m',
    isPinned: false,
    structureNotes: 'Decisive Yearly low penetration below $67.50 reference level, with multi-month continuation.',
    orderBookImbalance: {
      bidDepthPct: 41,
      askDepthPct: 59,
    },
    multiTimeframeStatus: {
      'M': 'Bearish',
      '3M': 'Bearish',
      '6M': 'Bearish',
      '1Y': 'Breakout',
    },
    recentPrices: [71.2, 69.4, 67.5, 66.9, 66.4, 66.1, 65.8],
  },
  {
    id: 'evt-link-d-ls',
    symbol: 'LINKUSDT',
    displayName: 'LINK/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: 'D',
    eventType: 'LOW SWEEP',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 10.8,
    referenceType: 'LOW',
    currentPrice: 10.92,
    breachPrice: 10.65,
    deltaPct: 1.11,
    volume24hUsd: 185000000,
    volumeSpikeRatio: 3.3,
    openInterestDeltaPct: -2.1,
    fundingRatePct: 0.007,
    clusterConfluence: ['Daily Range Low Sweep', 'Stop Run Below $10.80', 'Aggressive Limit Bid Absorption'],
    confluenceScore: 4,
    timestamp: new Date(Date.now() - 1800000).toISOString(),
    relativeTime: '30m',
    isPinned: false,
    structureNotes: 'Price wicked down through Daily Low to $10.65 before snapping back above $10.80. Pending Daily close to finalize Low Sweep outcome.',
    orderBookImbalance: {
      bidDepthPct: 63,
      askDepthPct: 37,
    },
    multiTimeframeStatus: {
      '4H': 'Bullish',
      'D': 'Ranging',
      'W': 'Bullish',
      'M': 'Ranging',
    },
    recentPrices: [11.1, 10.95, 10.8, 10.65, 10.74, 10.86, 10.92],
  },
];

export const SIMULATED_NEW_CANDIDATES: Omit<HTFEvent, 'id' | 'timestamp' | 'relativeTime'>[] = [
  {
    symbol: 'SUIUSDT',
    displayName: 'SUI/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: '4H',
    eventType: 'HIGH BREAK',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 2.15,
    referenceType: 'HIGH',
    currentPrice: 2.22,
    breachPrice: 2.155,
    deltaPct: 3.25,
    volume24hUsd: 490000000,
    volumeSpikeRatio: 4.5,
    openInterestDeltaPct: 9.2,
    fundingRatePct: 0.018,
    clusterConfluence: ['4H High Breach', 'Layer 1 Beta Outperformance', 'DEX Volume Influx'],
    confluenceScore: 5,
    structureNotes: 'Instant crossing of previous 4H High at $2.15. Price is advancing with heavy volume; awaiting 4H candle close for confirmation.',
    orderBookImbalance: { bidDepthPct: 71, askDepthPct: 29 },
    multiTimeframeStatus: {
      '4H': 'Breakout',
      'D': 'Bullish',
      'W': 'Bullish',
      'M': 'Bullish',
    },
    recentPrices: [2.08, 2.11, 2.15, 2.17, 2.19, 2.21, 2.22],
  },
  {
    symbol: 'AUDUSD',
    displayName: 'AUD/USD',
    market: 'Forex',
    quoteCurrency: 'USD',
    timeframe: 'D',
    eventType: 'LOW BREAK',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 0.662,
    referenceType: 'LOW',
    currentPrice: 0.6598,
    breachPrice: 0.6618,
    deltaPct: -0.33,
    volume24hUsd: 7800000000,
    volumeSpikeRatio: 2.4,
    openInterestDeltaPct: 1.9,
    fundingRatePct: undefined,
    clusterConfluence: ['Daily Low Cross', 'Commodity Price Softness', 'RBA Hold Assessment'],
    confluenceScore: 4,
    structureNotes: 'Price moved below yesterday Daily Low at 0.6620. Pending Daily close to confirm Break vs Sweep.',
    orderBookImbalance: { bidDepthPct: 42, askDepthPct: 58 },
    multiTimeframeStatus: {
      '4H': 'Bearish',
      'D': 'Breakout',
      'W': 'Bearish',
      'M': 'Bearish',
    },
    recentPrices: [0.6645, 0.6632, 0.662, 0.6612, 0.6606, 0.6601, 0.6598],
  },
  {
    symbol: 'DOGEUSDT',
    displayName: 'DOGE/USDT',
    market: 'Crypto Perps',
    quoteCurrency: 'USDT',
    timeframe: 'W',
    eventType: 'HIGH SWEEP',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 0.145,
    referenceType: 'HIGH',
    currentPrice: 0.1438,
    breachPrice: 0.1482,
    deltaPct: -0.83,
    volume24hUsd: 720000000,
    volumeSpikeRatio: 3.6,
    openInterestDeltaPct: -3.1,
    fundingRatePct: 0.009,
    clusterConfluence: ['Weekly Range High Sweep', 'Retail Liquidity Wick', 'Funding Mean Reversion'],
    confluenceScore: 4,
    structureNotes: 'Punctured Weekly High to $0.1482 before retreating. Live and awaiting weekly candle close.',
    orderBookImbalance: { bidDepthPct: 40, askDepthPct: 60 },
    multiTimeframeStatus: {
      '4H': 'Ranging',
      'D': 'Ranging',
      'W': 'Bearish',
      'M': 'Bullish',
    },
    recentPrices: [0.138, 0.142, 0.145, 0.1482, 0.146, 0.1445, 0.1438],
  },
  {
    symbol: 'HG1!',
    displayName: 'Copper Futures',
    market: 'Commodities',
    quoteCurrency: 'USD',
    timeframe: '3M',
    eventType: 'HIGH BREAK',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 4.45,
    referenceType: 'HIGH',
    currentPrice: 4.56,
    breachPrice: 4.46,
    deltaPct: 2.47,
    volume24hUsd: 5800000000,
    volumeSpikeRatio: 2.7,
    openInterestDeltaPct: 3.4,
    fundingRatePct: undefined,
    clusterConfluence: ['3M Calendar High Breach', 'Grid Infrastructure Demand', 'Smelter Capacity Tightness'],
    confluenceScore: 5,
    structureNotes: 'Active crossing above previous 3-Month calendar high. Awaiting quarter candle close for Break confirmation.',
    orderBookImbalance: { bidDepthPct: 65, askDepthPct: 35 },
    multiTimeframeStatus: {
      'M': 'Bullish',
      '3M': 'Breakout',
      '6M': 'Bullish',
      '1Y': 'Bullish',
    },
    recentPrices: [4.38, 4.41, 4.45, 4.48, 4.51, 4.54, 4.56],
  },
  {
    symbol: 'DXY',
    displayName: 'US Dollar Index',
    market: 'Forex',
    quoteCurrency: 'USD',
    timeframe: '6M',
    eventType: 'LOW SWEEP',
    status: 'pending', // Historical mock row retained for fixture coverage.
    referenceLevel: 100.2,
    referenceType: 'LOW',
    currentPrice: 100.42,
    breachPrice: 99.85,
    deltaPct: 0.22,
    volume24hUsd: 12500000000,
    volumeSpikeRatio: 2.2,
    openInterestDeltaPct: -1.5,
    fundingRatePct: undefined,
    clusterConfluence: ['6M Multi-Year Low Sweep', 'Macro Yield Floor', 'Global Liquidity Inflection'],
    confluenceScore: 5,
    structureNotes: 'Breached 6M calendar low to 99.85 and recovered back above 100.20. Live awaiting 6M period close.',
    orderBookImbalance: { bidDepthPct: 62, askDepthPct: 38 },
    multiTimeframeStatus: {
      'M': 'Bullish',
      '3M': 'Ranging',
      '6M': 'Bullish',
      '1Y': 'Ranging',
    },
    recentPrices: [100.9, 100.5, 100.2, 99.85, 100.1, 100.32, 100.42],
  },
];

let candidateIndex = 0;

export function generateSimulatedEvent(): HTFEvent {
  const template = SIMULATED_NEW_CANDIDATES[candidateIndex % SIMULATED_NEW_CANDIDATES.length];
  candidateIndex++;

  return {
    ...(template as HTFEvent),
    id: `evt-sim-${(template.symbol ?? 'unknown').toLowerCase()}-${template.timeframe.toLowerCase()}-${template.referenceType?.toLowerCase() || 'lvl'}`,
    timestamp: new Date().toISOString(),
    relativeTime: '2s',
    status: 'pending', // Historical mock row retained for fixture coverage.
    isNewArrival: true,
  };
}

// ============================================================================
// MOCK CANDLE DATA GENERATOR (PHASE 2 TEMPORARY MOCK DATA)
// Clearly marked as mock data so the real FastAPI / MEXC REST historical
// and WebSocket K-line backend can replace it in Phase 6.
// ============================================================================
import { MockCandlePoint, Timeframe } from '../types/scanner';

const TIMEFRAME_INTERVAL_SECONDS: Record<Timeframe, number> = {
  '4H': 4 * 3600,
  'D': 24 * 3600,
  'W': 7 * 24 * 3600,
  'M': 30 * 24 * 3600,
  '3M': 90 * 24 * 3600,
  '6M': 180 * 24 * 3600,
  '1Y': 365 * 24 * 3600,
};

export function getMockCandlesForEvent(event: HTFEvent): MockCandlePoint[] {
  const stepSec = TIMEFRAME_INTERVAL_SECONDS[event.timeframe] || 24 * 3600;
  const baseEventTimeSec = Math.floor(new Date(event.timestamp).getTime() / 1000);
  // Align to clean step interval
  const endBucketSec = Math.floor(baseEventTimeSec / stepSec) * stepSec;

  const ref = event.referenceLevel;
  const isHighRef =
    event.referenceType === 'HIGH' ||
    event.eventType === 'HIGH BREAK' ||
    event.eventType === 'HIGH SWEEP';

  // Build 28 historical candles leading up to the reference candle + event crossing candle
  const totalBars = 28;
  const candles: MockCandlePoint[] = [];

  // Deterministic pseudo-random helper seeded by symbol + timeframe
  const seedStr = `${event.symbol ?? ''}-${event.timeframe}`;
  let seed = 0;
  for (let i = 0; i < seedStr.length; i++) {
    seed = (seed * 31 + seedStr.charCodeAt(i)) % 100000;
  }
  const nextRand = () => {
    seed = (seed * 16807 + 11) % 2147483647;
    return (seed % 1000) / 1000;
  };

  const recentPrices = event.recentPrices ?? [];
  const recentLen = recentPrices.length;
  const historyBarsCount = totalBars - recentLen;

  // Starting price slightly inside the range before approaching the reference level
  let prevClose = isHighRef ? ref * 0.965 : ref * 1.035;

  for (let i = 0; i < totalBars; i++) {
    const barTime = endBucketSec - (totalBars - 1 - i) * stepSec;

    if (i < historyBarsCount) {
      // Historical context bars prior to recentPrices
      const progress = i / Math.max(1, historyBarsCount);
      const targetMid = isHighRef
        ? ref * (0.965 + 0.025 * progress)
        : ref * (1.035 - 0.025 * progress);
      const open = prevClose;
      const noise = (nextRand() - 0.48) * ref * 0.006;
      let close = targetMid + noise;

      // Ensure historical bars prior to reference level don't prematurely breach the reference level
      if (isHighRef) {
        close = Math.min(close, ref * 0.996);
      } else {
        close = Math.max(close, ref * 1.004);
      }

      const wickUp = ref * (0.002 + nextRand() * 0.004);
      const wickDown = ref * (0.002 + nextRand() * 0.004);
      let high = Math.max(open, close) + wickUp;
      let low = Math.min(open, close) - wickDown;

      if (isHighRef) {
        high = Math.min(high, ref * 0.9985);
      } else {
        low = Math.max(low, ref * 1.0015);
      }

      candles.push({
        time: barTime,
        open,
        high,
        low,
        close,
      });
      prevClose = close;
    } else {
      // Final bars derived directly from event.recentPrices
      const recentIdx = i - historyBarsCount;
      const targetClose =
        recentIdx === recentLen - 1
          ? event.currentPrice
          : recentPrices[recentIdx];
      const open = prevClose;
      const close = targetClose;

      const spread = Math.abs(close - open) || ref * 0.0025;
      let high = Math.max(open, close) + spread * (0.35 + nextRand() * 0.4);
      let low = Math.min(open, close) - spread * (0.35 + nextRand() * 0.4);

      // Reference candle (the completed candle right before the crossing) sets the exact reference High or Low
      if (recentIdx === 2) {
        if (isHighRef) {
          high = ref;
        } else {
          low = ref;
        }
      }

      // Crossing / latest candle includes breachPrice in its wick/body
      if (recentIdx === recentLen - 1) {
        if (event.breachPrice !== undefined) {
          high = Math.max(high, event.breachPrice, close, open);
          low = Math.min(low, event.breachPrice, close, open);
        }
      }

      candles.push({
        time: barTime,
        open,
        high,
        low,
        close,
      });
      prevClose = close;
    }
  }

  return candles;
}
