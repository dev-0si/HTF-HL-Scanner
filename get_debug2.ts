import http from 'http';
const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/collector-log', method: 'GET' }, (res) => {
  let data = '';
  res.on('data', (chunk) => data += chunk);
  res.on('end', () => {
    const parsed = JSON.parse(data);
    const events = parsed.events;
    // Show all events in last 15 seconds
    const now = Date.now();
    const recent = events.filter((e: any) => new Date(e.timestamp).getTime() > now - 30000);
    console.log('Recent events (last 30s):', recent.length);
    recent.forEach((e: any) => console.log(`  ${e.timestamp} [${e.event}] ${e.message?.substring(0, 200)}`));
    // Also show all RETURN_BLOCKED
    const blocked = events.filter((e: any) => e.event === 'RETURN_BLOCKED' || (e.message && e.message.includes('return blocked')));
    console.log('\nALL return blocked:', blocked.length);
    blocked.forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
  });
});
req.end();
