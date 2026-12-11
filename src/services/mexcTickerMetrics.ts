export interface CachedTickerMetrics {
  volume24: number;
  amount24: number;
  holdVol: number | null;
}

export interface BulkTickerMetricUpdate {
  volume24?: number | string | null;
  amount24?: number | string | null;
  holdVol?: number | string | null;
}

function finiteMetric(value: number | string | null | undefined): number | undefined {
  if (value === null || value === undefined || value === '') return undefined;
  const parsed = Number(value);
  return Number.isFinite(parsed) ? parsed : undefined;
}

export function mergeBulkTickerMetrics<T extends CachedTickerMetrics>(
  current: T,
  update: BulkTickerMetricUpdate
): T {
  const volume24 = finiteMetric(update.volume24);
  const amount24 = finiteMetric(update.amount24);
  const holdVol = finiteMetric(update.holdVol);

  return {
    ...current,
    ...(volume24 !== undefined ? { volume24 } : {}),
    ...(amount24 !== undefined ? { amount24 } : {}),
    ...(holdVol !== undefined ? { holdVol } : {}),
  };
}
