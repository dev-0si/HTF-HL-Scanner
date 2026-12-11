export type MetricDirection = 'up' | 'down' | 'flat';
export type OpenInterestDirection = MetricDirection;
export type TurnoverDirection = MetricDirection;

export interface MetricTrend {
  direction: MetricDirection | null;
  deltaPct: number | null;
}

export type OpenInterestTrend = MetricTrend;
export type TurnoverTrend = MetricTrend;

export function calculateMetricTrend(
  previousValue: number | null | undefined,
  currentValue: number | null | undefined
): MetricTrend {
  if (
    previousValue === null || previousValue === undefined ||
    currentValue === null || currentValue === undefined ||
    !Number.isFinite(previousValue) || !Number.isFinite(currentValue)
  ) {
    return { direction: null, deltaPct: null };
  }

  if (currentValue === previousValue) {
    return { direction: 'flat', deltaPct: 0 };
  }

  const direction = currentValue > previousValue ? 'up' : 'down';
  const deltaPct = previousValue === 0
    ? null
    : ((currentValue - previousValue) / previousValue) * 100;

  return { direction, deltaPct };
}

export const calculateOpenInterestTrend = calculateMetricTrend;
