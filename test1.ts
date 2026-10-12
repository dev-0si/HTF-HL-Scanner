import http from 'http';

async function getState() {
  return new Promise<any>((resolve) => {
    const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-state', method: 'GET' }, (res) => {
      let data = '';
      res.on('data', (chunk) => data += chunk);
      res.on('end', () => resolve(JSON.parse(data)));
    });
    req.end();
  });
}

async function post(path: string, body: any) {
  return new Promise<any>((resolve) => {
    const data = JSON.stringify(body);
    const req = http.request({ hostname: 'localhost', port: 3000, path, method: 'POST', headers: { 'Content-Type': 'application/json', 'Content-Length': Buffer.byteLength(data) } }, (res) => {
      let d = '';
      res.on('data', (chunk) => d += chunk);
      res.on('end', () => resolve(JSON.parse(d)));
    });
    req.write(data);
    req.end();
  });
}

async function main() {
  // Test 1: Outage on → FALLBACK_ACTIVE → off → wait for PRIMARY_OK
  console.log('=== TEST 1 ===');
  console.log('Outage ON');
  await post('/api/v1/_test/simulate-outage', { on: true });
  await new Promise(r => setTimeout(r, 35000));
  let state = await getState();
  console.log('After 35s:', state.current);

  console.log('Outage OFF');
  const offTime = new Date();
  await post('/api/v1/_test/simulate-outage', { on: false });
  state = await getState();
  console.log('State after off:', state.current);

  // Wait for PRIMARY_OK
  while (true) {
    await new Promise(r => setTimeout(r, 5000));
    state = await getState();
    const elapsed = Math.round((new Date().getTime() - offTime.getTime()) / 1000);
    if (state.current === 'PRIMARY_OK') {
      console.log(`PRIMARY_OK reached at ${elapsed}s after outage off`);
      break;
    }
    if (elapsed > 120) {
      console.log(`TIMEOUT at ${elapsed}s, still ${state.current}`);
      break;
    }
  }
}

main().catch(e => console.error('ERR:', e.message));
