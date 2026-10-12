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

async function main() {
  const state0 = await getState();
  console.log('Initial:', state0.current);

  console.log('=== TEST 1: Outage cycle ===');
  console.log('Outage ON');
  await post('/api/v1/_test/simulate-outage', { on: true });
  await setTimeout(40000);
  const state1 = await getState();
  console.log('After 40s:', state1.current);

  console.log('Outage OFF');
  const offTime = Date.now();
  await post('/api/v1/_test/simulate-outage', { on: false });
  const state2 = await getState();
  console.log('After off (immediately):', state2.current);

  for (let i = 0; i < 15; i++) {
    await setTimeout(5000);
    const state = await getState();
    const elapsed = Math.round((Date.now() - offTime) / 1000);
    console.log(`${elapsed}s: ${state.current}`);
    if (state.current === 'PRIMARY_OK' && elapsed > 5) {
      console.log('PRIMARY_OK reached');
      break;
    }
  }
}

main().catch(e => console.error('ERR:', e.message));
