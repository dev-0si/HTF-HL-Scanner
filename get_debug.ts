import http from 'http';
const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/collector-log', method: 'GET' }, (res) => {
  let data = '';
  res.on('data', (chunk) => data += chunk);
  res.on('end', () => {
    const parsed = JSON.parse(data);
    const events = parsed.events;
    const debug = events.filter((e: any) => e.message && e.message.includes('DEBUG'));
    console.log('DEBUG events:', debug.length);
    debug.slice(-10).forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
    const skipped = events.filter((e: any) => e.event === 'RETURN_CHECK_SKIPPED');
    console.log('SKIPPED events:', skipped.length);
    skipped.forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
    const blocked = events.filter((e: any) => e.message && e.message.includes('return blocked'));
    console.log('BLOCKED events:', blocked.length);
    blocked.forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
  });
});
req.end();
