import 'dotenv/config';
async function main() {
  const symbols = ['SKHYSTOCK_USDT', 'SNDK_USDT'];
  for (const sym of symbols) {
    const res = await fetch(`https://contract.mexc.com/api/v1/contract/kline/${sym}?interval=Week1&limit=5`);
    const data = await res.json();
    console.log(`${sym} W:`, JSON.stringify(data).substring(0, 200));
  }
}
main().catch(e => console.error('ERR:', e.message));
