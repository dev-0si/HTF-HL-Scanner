import http from 'http';
import { setTimeout } from 'timers/promises';

async function getState() {
  return new Promise<any>((resolve, reject) => {
    const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-state', method: 'GET' }, (res) => {
      let data = '';
      res.on('data', (chunk) => data += chunk);
      res.on('end', () => { try { resolve(JSON.parse(data)); } catch(e) { reject(e); } });
    });
    req.on('error', reject);
    req.end();
  });
}

async function post(path: string, body: any) {
  return new Promise<any>((resolve, reject) => {
    const data = JSON.stringify(body);
    const req = http.request({ hostname: 'localhost', port: 3000, path, method: 'POST', headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) } }, (res) => {
      let d = '';
      res.on('data', (chunk) => d += chunk);
      res.on('end', () => resolve(JSON.parse(d || '{}')));
    });
    req.on('error', reject);
    req.write(data);
    req.end();
  });
}

async function getLog() {
  return new Promise<any>((resolve, reject) => {
    const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/collector-log', method: 'GET' }, (res) => {
      let data = '';
      res.on('data', (chunk) => data += chunk);
      res.on('end', () => { try { resolve(JSON.parse(data)); } catch(e) { reject(e); } });
    });
    req.on('error', reject);
    req.end();
  });
}

async function main() {
  // ===== TEST 1: Outage on/off cycle =====
  console.log('=== TEST 1: Outage on/off cycle ===');
  const state0 = await getState();
  console.log('Initial:', state0.current);

  await post('/api/v1/_test/simulate-outage', { on: true });
  console.log('Outage ON');
  await setTimeout(45000);
  const state1 = await getState();
  console.log('After 45s outage on:', state1.current);

  const offTime = Date.now();
  await post('/api/v1/_test/simulate-outage', { on: false });
  console.log('Outage OFF');

  let reachedPrimary = false;
  for (let i = 0; i < 20; i++) {
    await setTimeout(5000);
    const state = await getState();
    const elapsed = Math.round((Date.now() - offTime) / 1000);
    console.log(`${elapsed}s: ${state.current}`);
    if (state.current === 'PRIMARY_OK' && elapsed > 5) {
      console.log(`Test 1 RESULT: PRIMARY_OK reached in ${elapsed}s after outage off`);
      reachedPrimary = true;
      break;
    }
  }

  const log1 = await getLog();
  const rc1 = log1.events.filter((e: any) => e.event === 'RETURN_CHECK_RUN' || (e.message && e.message.includes('REST calls')));
  console.log('ReturnCheck runs during Test 1:', rc1.length);

  // ===== TEST 2: Force continuity failure =====
  console.log('\n=== TEST 2: Force continuity failure ===');
  await post('/api/v1/_test/force-return-fail', { on: true });
  console.log('Forced return check failure enabled');
  await setTimeout(15000);
  const state2 = await getState();
  console.log('State after force-fail setup:', state2.current);

  // If not in RETURN_PENDING, trigger an outage cycle to enter it
  if (state2.current !== 'RETURN_PENDING') {
    console.log('Triggering outage to reach RETURN_PENDING...');
    await post('/api/v1/_test/simulate-outage', { on: true });
    await setTimeout(45000);
    await post('/api/v1/_test/simulate-outage', { on: false });
    console.log('Outage OFF for Test 2');
    await setTimeout(90000);
    const state3 = await getState();
    console.log('State after outage cycle:', state3.current);
  }

  // Check for "return blocked" count
  const log2 = await getLog();
  const blocked2 = log2.events.filter((e: any) => e.event === 'RETURN_BLOCKED' || (e.message && e.message.includes('return blocked')));
  console.log('Return blocked events (Test 2):', blocked2.length);
  blocked2.forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));

  // Clear the flag
  console.log('Clearing force-return-fail flag...');
  await post('/api/v1/_test/force-return-fail', { on: false });

  // Wait for PRIMARY_OK
  const clearTime = Date.now();
  for (let i = 0; i < 20; i++) {
    await setTimeout(5000);
    const state = await getState();
    const elapsed = Math.round((Date.now() - clearTime) / 1000);
    console.log(`After clear ${elapsed}s: ${state.current}`);
    if (state.current === 'PRIMARY_OK') {
      console.log(`Test 2 RESULT: PRIMARY_OK reached in ${elapsed}s after clearing flag`);
      break;
    }
  }

  console.log('\n=== DONE ===');
  process.exit(0);
}

main().catch(e => { console.error('ERR:', e.message); process.exit(1); });
