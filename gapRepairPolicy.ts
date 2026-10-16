export type GapRepairPrimary = 'MEXC' | 'BINANCE';
export type GapRepairActiveSource = 'BINANCE' | 'BINANCE_FALLBACK' | null;
export type GapRepairCandleSource = 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | string | null;

export function selectBackfillSource(
  primary: GapRepairPrimary,
  activeSource: GapRepairActiveSource,
): 'MEXC' | null {
  return primary === 'MEXC' && activeSource !== 'BINANCE_FALLBACK' ? 'MEXC' : null;
}

export function resolveDerivedCandleSource(
  sources: readonly ('MEXC' | 'BINANCE' | 'BINANCE_FALLBACK')[],
): 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | null {
  if (sources.length === 0) return null;
  if (sources.includes('BINANCE_FALLBACK')) return 'BINANCE_FALLBACK';
  const hasMexc = sources.includes('MEXC');
  const hasBinance = sources.includes('BINANCE');
  if (hasMexc && hasBinance) return null;
  return hasBinance ? 'BINANCE' : 'MEXC';
}

export function resolveDerivedFormingCandleSource(
  sources: readonly ('MEXC' | 'BINANCE' | 'BINANCE_FALLBACK')[],
): 'MEXC' | 'BINANCE' | 'BINANCE_FALLBACK' | 'MIXED' | null {
  if (sources.length === 0) return null;
  if (sources.includes('BINANCE_FALLBACK')) return 'BINANCE_FALLBACK';
  const hasMexc = sources.includes('MEXC');
  const hasBinance = sources.includes('BINANCE');
  if (hasMexc && hasBinance) return 'MIXED';
  return hasBinance ? 'BINANCE' : 'MEXC';
}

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
