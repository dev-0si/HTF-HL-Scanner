import 'dotenv/config';
async function main() {
  const res = await fetch('https://contract.mexc.com/api/v1/contract/kline/SKHYSTOCK_USDT?interval=Week1&limit=5');
  const data = await res.json();
  console.log('Success:', data.success);
  if (data.success) {
    const times = data.data.time;
    const opens = data.data.open;
    const now = Date.now();
    console.log('Now:', now, new Date(now).toISOString());
    times.forEach((t: number, i: number) => {
      const openMs = t * 1000;
      // W candle closes 7 days later
      const closeMs = openMs + 7 * 24 * 3600 * 1000;
      const isCompleted = closeMs <= now;
      const isFuture = openMs > now + 60_000;
      console.log(`Candle ${i}: open=${new Date(openMs).toISOString()} close=${new Date(closeMs).toISOString()} completed=${isCompleted} future=${isFuture} open=${opens[i]}`);
    });
  }
}
main().catch(e => console.error('ERR:', e.message));
