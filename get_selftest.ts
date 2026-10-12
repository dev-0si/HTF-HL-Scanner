import http from 'http';
const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-selftest', method: 'GET' }, (res) => {
  let data = '';
  res.on('data', (chunk) => data += chunk);
  res.on('end', () => {
    try {
      const parsed = JSON.parse(data);
      console.log('Failover selftest:', JSON.stringify(parsed, null, 2));
    } catch {
      console.log('Raw:', data.substring(0, 500));
    }
  });
});
req.on('error', (e) => console.log('ERR:', e.message));
req.end();
