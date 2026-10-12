import http from 'http';
const req = http.request({ hostname: 'localhost', port: 3000, path: '/api/v1/_test/collector-log', method: 'GET' }, (res) => {
  let data = '';
  res.on('data', (chunk) => data += chunk);
  res.on('end', () => {
    const parsed = JSON.parse(data);
    const events = parsed.events;
    const blocked = events.filter((e: any) => e.message && e.message.includes('return blocked'));
    console.log('Return blocked events:', blocked.length);
    blocked.slice(-5).forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
    const skipped = events.filter((e: any) => e.event === 'RETURN_CHECK_SKIPPED');
    console.log('Skipped events:', skipped.length);
    skipped.slice(-5).forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message}`));
    const rechecks = events.filter((e: any) => e.message && e.message.includes('ReturnCheck'));
    console.log('ReturnCheck events:', rechecks.length);
    rechecks.slice(-5).forEach((e: any) => console.log(`  ${e.timestamp}: ${e.message?.substring(0, 200)}`));
  });
});
req.end();
