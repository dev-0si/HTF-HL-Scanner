import 'dotenv/config';
async function main() {
  for (const sym of ['SKHYUSDT', 'SKHYSTOCK_USDT', 'SKHY_USDT', 'SNDKUSDT', 'SNDKSTOCK_USDT']) {
    const res = await fetch(`https://contract.mexc.com/api/v1/contract/kline/${sym}?interval=Week1&limit=2`);
    const data = await res.json();
    const success = data?.success ?? 'unknown';
    const code = data?.code ?? 'unknown';
    const msg = data?.message ?? '';
    console.log(`${sym}: success=${success} code=${code} message='${msg?.substring(0,50)}'`);
  }
}
main().catch(e => console.error('ERR:', e.message));
