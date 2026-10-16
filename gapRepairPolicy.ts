export type GapRepairPrimary = 'MEXC' | 'BINANCE';
export type GapRepairActiveSource = 'BINANCE' | 'BINANCE_FALLBACK' | null;
export type GapRepairCandleSource = 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | string | null;

export function selectGapRepairSource(
  primary: GapRepairPrimary,
  activeSource: GapRepairActiveSource,
): GapRepairPrimary | null {
  return activeSource === 'BINANCE_FALLBACK' ? null : primary;
}

export function binanceGapHasBinanceBorders(
  beforeSource: GapRepairCandleSource,
  afterSource: GapRepairCandleSource,
): boolean {
  return beforeSource === 'BINANCE' && afterSource === 'BINANCE';
}

export function isGapRepairCandidateEligible(
  primary: GapRepairPrimary,
  activeSource: GapRepairActiveSource,
  binanceSymbol: string | null,
  beforeSource: GapRepairCandleSource,
  afterSource: GapRepairCandleSource,
): boolean {
  const repairSource = selectGapRepairSource(primary, activeSource);
  if (repairSource === null) return false;
  if (repairSource === 'MEXC') return true;
  return Boolean(binanceSymbol) && binanceGapHasBinanceBorders(beforeSource, afterSource);
}
