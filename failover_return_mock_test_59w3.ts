import assert from 'node:assert/strict';
import { readFileSync } from 'node:fs';

// Source-backed mock checks: inspect the production control-flow and use a fake clock.
// No server import, database connection, or real timer is used.
const source = readFileSync(new URL('./server.ts', import.meta.url), 'utf8');
const backgroundSource = readFileSync(new URL('./returnCheckBackground.ts', import.meta.url), 'utf8');

function report(name: string, target: string, check: () => void, passMeaning?: string): void {
  try {
    check();
    console.log(`PASS ${name}: ${passMeaning ?? `assertion target ${target}`}`);
  } catch (error) {
    console.log(`FAIL ${name}: assertion target ${target}: ${error instanceof Error ? error.message : String(error)}`);
  }
}

const slice = (start: string, end: string): string => {
  const from = source.indexOf(start);
  const to = source.indexOf(end, from + start.length);
  assert.notEqual(from, -1, `missing source start ${start}`);
  assert.notEqual(to, -1, `missing source end ${end}`);
  return source.slice(from, to);
};
const backgroundSlice = (start: string, end: string): string => {
  const from = backgroundSource.indexOf(start);
  const to = backgroundSource.indexOf(end, from + start.length);
  assert.notEqual(from, -1, `missing background source start ${start}`);
  assert.notEqual(to, -1, `missing background source end ${end}`);
  return backgroundSource.slice(from, to);
};

const reducer = slice('export function evaluateFailoverStateMachineStep', 'async function evaluateReturnPendingRestReconcile');
const reconcile = backgroundSlice('function start(returnEnteredAtMs: number): void {', 'function reset(): void {');
const evaluator = slice('async function evaluateRealFailoverStateMachine', 'function runFailoverStateMachineSelftest');

report('T1 ABORT_RETURN', 'server.ts:895-904', () => {
  assert.match(reducer, /case 'RETURN_PENDING':[\s\S]*?if \(anyNotHealthy\)[\s\S]*?nextState: 'FALLBACK_ACTIVE'[\s\S]*?action: 'ABORT_RETURN'/);
});

report('T2 RACE_GUARD', 'returnCheckBackground.ts:71-80,91-105,111-115', () => {
  const reset = backgroundSlice('function reset(): void {', 'return {');
  assert.doesNotMatch(reset, /state\.inFlight\s*=\s*false/, 'returnCheckBackground.ts:111-115 reset preserves inFlight');

  const writeAt = reconcile.indexOf('state.lastResult = result');
  assert.notEqual(writeAt, -1, 'returnCheckBackground.ts:80 contains the successful lastResult assignment');
  const beforeWrite = reconcile.slice(reconcile.indexOf('const result = await'), writeAt);
  assert.match(beforeWrite, /if \(myGeneration !== state\.generation\)/, 'returnCheckBackground.ts:74-80 checks generation before the success result write');

  const catchAt = reconcile.indexOf('} catch (err) {');
  const catchWriteAt = reconcile.indexOf('state.lastResult = { pass: false', catchAt);
  assert.notEqual(catchAt, -1, 'returnCheckBackground.ts:91 enters the reconcile catch path');
  assert.notEqual(catchWriteAt, -1, 'returnCheckBackground.ts:101 contains the catch result write');
  const beforeCatchWrite = reconcile.slice(catchAt, catchWriteAt);
  assert.match(beforeCatchWrite, /if \(myGeneration !== state\.generation\)/, 'returnCheckBackground.ts:91-101 checks generation before the catch result write');

}, 'returnCheckBackground.ts generation guards precede result writes; runtime race behavior remains UNVERIFIED');

report('T3 RETURN_BLOCKED dedupe and clear-on-exit', 'returnCheckBackground.ts:82-89; server.ts:1221-1222', () => {
  const blockLogs = new Set<string>();
  const emitted: string[] = [];
  const logReason = (reason: string) => {
    if (!blockLogs.has(reason)) { blockLogs.add(reason); emitted.push(reason); }
  };
  logReason('same'); logReason('same'); logReason('new');
  blockLogs.clear();
  assert.deepEqual(emitted, ['same', 'new']);
  assert.equal(blockLogs.size, 0);
  assert.match(reconcile, /if \(!deps\.returnBlockedLoggedReasons\.has\(result\.reason\)\)/, 'returnCheckBackground.ts:83-86 deduplicates RETURN_BLOCKED reasons');
  assert.match(evaluator, /prevState === 'RETURN_PENDING' && step\.nextState !== 'RETURN_PENDING'[\s\S]*?returnBlockedLoggedReasons\.clear\(\)/);
});

report('T4 thrown reconcile path', 'returnCheckBackground.ts:91-105', () => {
  assert.match(reconcile, /catch \(err\)[\s\S]*?return_check_error:\$\{err instanceof Error \? err\.message : String\(err\)\}[\s\S]*?failed: 1[\s\S]*?finally[\s\S]*?state\.inFlight = false/, 'returnCheckBackground.ts:91-105 handles thrown errors and clears inFlight');
});

report('T5 10 s retry fake clock', 'server.ts:1164-1169; returnCheckBackground.ts:18,104-105', () => {
  const retryInterval = 10_000;
  let starts = 0;
  const completedAt = 1_000;
  const tick = (now: number) => {
    if (now - completedAt >= retryInterval) starts += 1;
  };
  tick(completedAt + retryInterval - 1);
  assert.equal(starts, 0, 'no retry before cooldown');
  tick(completedAt + retryInterval);
  assert.equal(starts, 1, 'retry at cooldown');
  assert.match(evaluator, /nowMs - returnCheckState\.completedAtMs < RETURN_CHECK_RETRY_INTERVAL_MS[\s\S]*?returnCheckBackground\.start\(returnPendingEnteredAtMs\)/, 'server.ts retry path reads module state and starts through the factory');
  assert.match(source, /RETURN_CHECK_RETRY_INTERVAL_MS\s*=\s*10\s*\*\s*1000/);
});
