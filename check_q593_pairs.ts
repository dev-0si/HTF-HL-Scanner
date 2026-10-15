import 'dotenv/config';

const SYMBOLS = ['AMZNSTOCK_USDT', 'SNDKSTOCK_USDT'];

async function main() {
  for (const sym of SYMBOLS) {
    const res = await fetch(`https://contract.mexc.com/api/v1/contract/kline/${sym}?interval=Week1&limit=5`);
    const data = await res.json();
    console.log(`== ${sym} 1w: success=${data.success} code=${data.code ?? 'n/a'} message=${data.message ?? 'n/a'}`);
    if (data.success && data.data?.time) {
      const now = Date.now();
      const times: number[] = data.data.time;
      times.forEach((t: number, i: number) => {
        const openMs = t * 1000;
        const closeMs = openMs + 7 * 24 * 3600 * 1000;
        const isCompleted = closeMs <= now;
        console.log(`   bar ${i}: open=${new Date(openMs).toISOString()} close=${new Date(closeMs).toISOString()} completed=${isCompleted}`);
      });
    }
  }
}
main().catch((e) => console.error('ERR:', e.message));
