import http from 'http';
const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/failover-selftest', method: 'GET' }, (res) => {
  let data = '';
  res.on('data', (chunk) => data += chunk);
  res.on('end', () => console.log(data));
});
req.end();
req.on('error', (e) => console.log('ERR:', e.message));
