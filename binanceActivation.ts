import type { BinanceProviderHealthWriter } from './binanceHealth';

export type BinanceActiveSource = 'BINANCE' | 'BINANCE_FALLBACK';

export interface BinanceActivationRunner {
  setSourceLabelResolver(resolver: () => BinanceActiveSource): void;
  start(): void;
  stop(): void;
}

export function isBinanceActivationEnabled(value: string | undefined): boolean {
  return value?.trim().toLowerCase() === 'true';
}

export type BinanceLiveSource = 'BINANCE' | 'BINANCE_FALLBACK' | null;

export function shouldWriteBinanceLiveData(
  enabled: boolean,
  activeSource: BinanceLiveSource,
  eventSource: Exclude<BinanceLiveSource, null>
): boolean {
  return enabled && activeSource !== null && activeSource === eventSource;
}

export function clearInactiveBinanceTickers<T extends { source: string }>(
  tickers: Map<string, T>,
  activeSource: BinanceLiveSource
): void {
  if (activeSource !== null) return;
  for (const [key, ticker] of tickers) {
    if (ticker.source === 'BINANCE' || ticker.source === 'BINANCE_FALLBACK') tickers.delete(key);
  }
}

export class BinanceActivationController {
  private source: BinanceActiveSource | null = null;

  constructor(
    private readonly enabled: boolean,
    private readonly runners: readonly BinanceActivationRunner[],
    private readonly health: Pick<BinanceProviderHealthWriter, 'activate' | 'deactivate' | 'setActivationFlags'>,
  ) {
    for (const runner of runners) {
      runner.setSourceLabelResolver(() => this.source ?? 'BINANCE');
    }
  }

  get activeSource(): BinanceActiveSource | null { return this.source; }
  get isEnabled(): boolean { return this.enabled; }

  async transition(next: BinanceActiveSource | null): Promise<void> {
    if (!this.enabled || next === this.source) return;

    if (next === null) {
      if (this.source === null) return;
      for (const runner of this.runners) runner.stop();
      await this.health.setActivationFlags(false, false);
      this.source = null;
      this.health.deactivate();
      return;
    }

    const wasInactive = this.source === null;
    if (wasInactive) await this.health.activate();
    this.source = next;
    await this.health.setActivationFlags(next === 'BINANCE', next === 'BINANCE_FALLBACK');
    if (wasInactive) {
      for (const runner of this.runners) runner.start();
    }
  }
}
