export type ReferenceSide = 'HIGH' | 'LOW';
export type FinalEventOutcome =
  | 'HIGH BREAK'
  | 'HIGH SWEEP'
  | 'LOW BREAK'
  | 'LOW SWEEP'
  | 'SAME_LEVEL';

export function eventDisplayLabel(
  referenceSide: ReferenceSide | undefined,
  lifecycleState: string | null | undefined,
  latestOutcome: string | null | undefined
): string {
  if (lifecycleState === 'LIVE_AWAITING_CLOSE') {
    return referenceSide === 'HIGH' ? 'High Crossed' : 'Low Crossed';
  }
  const labels: Record<string, string> = {
    'HIGH BREAK': 'High Break',
    'HIGH SWEEP': 'High Sweep',
    'LOW BREAK': 'Low Break',
    'LOW SWEEP': 'Low Sweep',
  };
  return latestOutcome ? labels[latestOutcome] ?? '—' : '—';
}

export interface PureCrossDetectorState {
  armed: boolean;
  lastTickPrice: number | null;
}

export interface PureCrossCheckInput {
  side: ReferenceSide;
  referenceLevel: number;
  prevState: PureCrossDetectorState;
  newPrice: number;
  hasActiveEvent: boolean;
  currentRecrossCount: number;
}

export interface PureCrossCheckOutput {
  nextState: PureCrossDetectorState;
  crossed: boolean;
  action: 'NONE' | 'CREATE_EVENT' | 'INCREMENT_RECROSS';
  nextRecrossCount: number;
}

export function evaluateTickCrossPure(input: PureCrossCheckInput): PureCrossCheckOutput {
  const { side, referenceLevel, prevState, newPrice, hasActiveEvent, currentRecrossCount } = input;
  const isInside = side === 'HIGH' ? newPrice <= referenceLevel : newPrice >= referenceLevel;

  if (prevState.armed && prevState.lastTickPrice !== null) {
    const prevWasInside = side === 'HIGH'
      ? prevState.lastTickPrice <= referenceLevel
      : prevState.lastTickPrice >= referenceLevel;
    const nowBeyond = side === 'HIGH' ? newPrice > referenceLevel : newPrice < referenceLevel;

    if (prevWasInside && nowBeyond) {
      return {
        nextState: { armed: false, lastTickPrice: newPrice },
        crossed: true,
        action: hasActiveEvent ? 'INCREMENT_RECROSS' : 'CREATE_EVENT',
        nextRecrossCount: hasActiveEvent ? currentRecrossCount + 1 : currentRecrossCount,
      };
    }
  }

  return {
    nextState: { armed: isInside ? true : prevState.armed, lastTickPrice: newPrice },
    crossed: false,
    action: 'NONE',
    nextRecrossCount: currentRecrossCount,
  };
}

export function computeEventDistancePure(
  currentPrice: number,
  referenceLevel: number
): { distanceAbs: number; distancePct: number } {
  const distanceAbs = Math.abs(currentPrice - referenceLevel);
  const distancePct = referenceLevel > 0 ? (distanceAbs / referenceLevel) * 100 : 0;
  return {
    distanceAbs: Number(distanceAbs.toFixed(10)),
    distancePct: Number(distancePct.toFixed(4)),
  };
}

export function classifyEventOutcomePure(
  side: ReferenceSide,
  referenceLevel: number,
  closePrice: number
): FinalEventOutcome {
  if (closePrice === referenceLevel) return 'SAME_LEVEL';
  if (side === 'HIGH') return closePrice > referenceLevel ? 'HIGH BREAK' : 'HIGH SWEEP';
  return closePrice < referenceLevel ? 'LOW BREAK' : 'LOW SWEEP';
}
