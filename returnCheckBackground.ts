export interface ReturnCheckResult {
  pass: boolean;
  reason?: string;
  checkedPairs: number;
  returnCheckRestCallCount?: number;
  checked?: number;
  skippedContractMissing?: number;
  skippedNoDataBoth?: number;
  failed?: number;
  durationMs?: number;
}

export interface ReturnCheckBackgroundState {
  inFlight: boolean;
  generation: number;
  startedAtMs: number;
  timedOut: boolean;
  completedAtMs: number;
  lastResult: ReturnCheckResult | null;
  lastRestCallCount: number;
  budgetMs: number;
  alreadyRunningLogged: boolean;
}

export interface ReturnCheckBackgroundDeps {
  evaluateReconcile: (returnEnteredAtMs: number) => Promise<ReturnCheckResult>;
  countInScopeRestCalls: (fallbackSinceMs: number) => number;
  now: () => number;
  log: (consoleMessage: string, collectorType: string, collectorMessage?: string, level?: 'warn') => void;
  baseBudgetMs: number;
  msPerRestCall: number;
  returnBlockedLoggedReasons: Set<string>;
  getFallbackActiveEnteredAtMs: () => number | null;
}

export function createReturnCheckBackground(deps: ReturnCheckBackgroundDeps) {
  const state: ReturnCheckBackgroundState = {
    inFlight: false,
    generation: 0,
    startedAtMs: 0,
    timedOut: false,
    completedAtMs: 0,
    lastResult: null,
    lastRestCallCount: 0,
    budgetMs: deps.baseBudgetMs,
    alreadyRunningLogged: false,
  };

  function start(returnEnteredAtMs: number): void {
    if (state.inFlight) {
      if (!state.alreadyRunningLogged) {
        state.alreadyRunningLogged = true;
        const skipLog = 'return_check_already_running';
        deps.log(`[ReturnCheck] ${skipLog}`, 'RETURN_CHECK_ALREADY_RUNNING', skipLog, 'warn');
      }
      return;
    }
    state.alreadyRunningLogged = false;
    const fallbackSinceMs = deps.getFallbackActiveEnteredAtMs() ?? returnEnteredAtMs;
    const inScopeRestCalls = deps.countInScopeRestCalls(fallbackSinceMs);
    state.budgetMs = Math.max(
      deps.baseBudgetMs,
      inScopeRestCalls * deps.msPerRestCall
    );
    const budgetLog = `return_check_budget: in_scope_rest_calls=${inScopeRestCalls} budget_ms=${state.budgetMs} (max(${deps.baseBudgetMs}, ${inScopeRestCalls} x ${deps.msPerRestCall}))`;
    deps.log(`[ReturnCheck] ${budgetLog}`, 'RETURN_CHECK_BUDGET', budgetLog);
    state.inFlight = true;
    state.timedOut = false;
    state.startedAtMs = deps.now();
    const startedAtMs = state.startedAtMs;
    const myGeneration = state.generation;
    void (async () => {
      try {
        const result = await deps.evaluateReconcile(returnEnteredAtMs);
        if (myGeneration !== state.generation) {
          deps.log('[ReturnCheck] return_check_stale_discarded', 'RETURN_CHECK_STALE_DISCARDED', 'return_check_stale_discarded', 'warn');
          return;
        }
        result.durationMs = deps.now() - startedAtMs;
        state.lastResult = result;
        state.lastRestCallCount = result.returnCheckRestCallCount ?? 0;
        if (!result.pass && result.reason) {
          if (!deps.returnBlockedLoggedReasons.has(result.reason)) {
            deps.returnBlockedLoggedReasons.add(result.reason);
            const blockedLog = `return blocked: ${result.reason}`;
            deps.log(`[Failover] ${blockedLog}`, 'RETURN_BLOCKED', blockedLog, 'warn');
          }
        } else if (result.pass) {
          deps.returnBlockedLoggedReasons.clear();
        }
      } catch (err) {
        if (myGeneration !== state.generation) {
          deps.log('[ReturnCheck] return_check_stale_discarded', 'RETURN_CHECK_STALE_DISCARDED', 'return_check_stale_discarded', 'warn');
          return;
        }
        const reason = `return_check_error:${err instanceof Error ? err.message : String(err)}`;
        if (!deps.returnBlockedLoggedReasons.has(reason)) {
          deps.returnBlockedLoggedReasons.add(reason);
          deps.log(`[Failover] return blocked: ${reason}`, 'RETURN_BLOCKED', `return blocked: ${reason}`, 'warn');
        }
        state.lastResult = { pass: false, reason, checkedPairs: 0, returnCheckRestCallCount: 0, failed: 1 };
      } finally {
        state.inFlight = false;
        if (myGeneration === state.generation) {
          state.completedAtMs = deps.now();
        }
      }
    })();
  }

  function reset(): void {
    state.generation++;
    state.timedOut = false;
    state.completedAtMs = 0;
    state.lastResult = null;
  }

  return {
    start,
    reset,
    getState: () => state,
  };
}
