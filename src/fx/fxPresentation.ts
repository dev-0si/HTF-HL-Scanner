import { PRESET_THRESHOLD_VALUES, type HTFEvent, type ScannerFilterState } from '../types/scanner.ts';

export function formatFxPrice(symbol: string | undefined, price: number, quoteCurrency?: string): string {
  const quote = quoteCurrency ?? symbol?.replace(/[^A-Z]/gi, '').slice(-3)?.toUpperCase() ?? '';
  const digits = quote === 'JPY' ? 3 : 5;
  return new Intl.NumberFormat('en-US', { minimumFractionDigits: 2, maximumFractionDigits: digits }).format(price);
}

export function getFxMetricPresentation(event: HTFEvent): { openInterest: string; turnover: string } {
  if (event.market === 'Forex') return { openInterest: 'N/A', turnover: 'N/A' };
  return { openInterest: 'UNVERIFIED', turnover: 'UNVERIFIED' };
}

export function passesFxMetricFilters(event: HTFEvent, filters: ScannerFilterState): boolean {
  if (event.market === 'Forex') return true;
  const turnover = event.turnover24hUsd ?? event.volume24hUsd ?? 0;
  const oi = event.openInterestUsd;
  const turnoverTarget = filters.turnoverPreset === 'Custom' ? filters.turnoverCustom : (PRESET_THRESHOLD_VALUES[filters.turnoverPreset] ?? filters.turnoverThreshold);
  const oiTarget = filters.oiPreset === 'Custom' ? filters.oiCustom : (PRESET_THRESHOLD_VALUES[filters.oiPreset] ?? filters.oiThreshold);
  return (!filters.turnoverEnabled || turnover >= turnoverTarget) && (!filters.oiEnabled || (oi !== undefined && oi >= oiTarget));
}
