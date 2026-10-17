import assert from 'node:assert/strict';
import { createReturnCheckBackground, type ReturnCheckResult } from './returnCheckBackground.ts';

type Deferred<T> = { promise: Promise<T>; resolve: (value: T) => void; reject: (error: Error) => void };
function deferred<T>(): Deferred<T> {
  let resolve!: (value: T) => void;
  let reject!: (error: Error) => void;
  const promise = new Promise<T>((res, rej) => { resolve = res; reject = rej; });
  return { promise, resolve, reject };
}

function makeHarness(options: {
  evaluate?: (enteredAt: number) => Promise<ReturnCheckResult>;
  count?: (since: number) => number;
  now?: () => number;
} = {}) {
  const logs: Array<{ type: string; message?: string }> = [];
  const blockedReasons = new Set<string>();
  const background = createReturnCheckBackground({
    evaluateReconcile: options.evaluate ?? (async () => ({ pass: true, checkedPairs: 1, returnCheckRestCallCount: 1 })),
    countInScopeRestCalls: options.count ?? (() => 4),
    now: options.now ?? (() => 1_000),
    log: (_consoleMessage, type, message) => logs.push({ type, message }),
    baseBudgetMs: 120_000,
    msPerRestCall: 1_500,
    returnBlockedLoggedReasons: blockedReasons,
    getFallbackActiveEnteredAtMs: () => 500,
  });
  return { background, logs, blockedReasons };
}

async function settle(): Promise<void> {
  await Promise.resolve();
  await Promise.resolve();
}

async function main(): Promise<void> {
  {
    const pending = deferred<ReturnCheckResult>();
    const { background, logs } = makeHarness({ evaluate: () => pending.promise });
    background.start(400);
    assert.equal(background.getState().generation, 0);
    background.reset();
    pending.resolve({ pass: true, checkedPairs: 1, returnCheckRestCallCount: 3 });
    await settle();
    assert.equal(background.getState().lastResult, null);
    assert.equal(background.getState().completedAtMs, 0);
    assert.equal(background.getState().inFlight, false);
    assert.equal(logs.filter((item) => item.type === 'RETURN_CHECK_STALE_DISCARDED').length, 1);
    console.log('PASS T1 stale result discarded after reset (generation guard)');
  }

  {
    const pending = deferred<ReturnCheckResult>();
    const { background, logs } = makeHarness({ evaluate: () => pending.promise, count: () => 100 });
    background.start(900);
    background.start(900);
    assert.equal(background.getState().budgetMs, 150_000);
    assert.equal(logs.filter((item) => item.type === 'RETURN_CHECK_BUDGET').length, 1);
    assert.equal(logs.filter((item) => item.type === 'RETURN_CHECK_ALREADY_RUNNING').length, 1);
    pending.resolve({ pass: true, checkedPairs: 2, returnCheckRestCallCount: 100 });
    await settle();
    assert.equal(background.getState().lastRestCallCount, 100);
    console.log('PASS T2 budget scaling and already-running log');
  }

  {
    let clock = 10_000;
    let calls = 0;
    const { background } = makeHarness({ now: () => clock, evaluate: async () => {
      calls++;
      return { pass: false, reason: 'temporary', checkedPairs: 1 };
    } });
    background.start(1);
    await settle();
    assert.equal(background.getState().completedAtMs, 10_000);
    const nextEligibleAt = background.getState().completedAtMs + 10_000;
    const tick = () => { if (clock >= nextEligibleAt) background.start(1); };
    clock = nextEligibleAt - 1;
    tick();
    await settle();
    assert.equal(calls, 1);
    clock = nextEligibleAt;
    tick();
    await settle();
    assert.equal(calls, 2);
    console.log('PASS T3 fake-clock 10 s retry boundary (caller cooldown)');
  }

  {
    const { background, logs } = makeHarness({ evaluate: async () => ({ pass: false, reason: 'same-reason', checkedPairs: 1 }) });
    background.start(1);
    await settle();
    background.start(1);
    await settle();
    assert.equal(logs.filter((item) => item.type === 'RETURN_BLOCKED').length, 1);
    assert.equal(background.getState().lastResult?.reason, 'same-reason');
    console.log('PASS T4 RETURN_BLOCKED dedupe');
  }

  {
    const { background, logs } = makeHarness({ evaluate: async () => { throw new Error('boom'); } });
    background.start(1);
    await settle();
    assert.equal(background.getState().lastResult?.reason, 'return_check_error:boom');
    assert.equal(background.getState().lastResult?.failed, 1);
    assert.equal(background.getState().inFlight, false);
    assert.equal(logs.filter((item) => item.type === 'RETURN_BLOCKED').length, 1);
    console.log('PASS T5 thrown reconcile recorded as RETURN_BLOCKED');
  }
}

main().catch((error) => {
  console.error(`FAIL runtime test: ${error instanceof Error ? error.stack : String(error)}`);
  process.exitCode = 1;
});
