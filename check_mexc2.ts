import 'dotenv/config';
async function main() {
  const res = await fetch('https://contract.mexc.com/api/v1/contract/kline/SKHYSTOCK_USDT_PERP?interval=Week1&limit=5');
  const data = await res.json();
  console.log('SKHYSTOCK_USDT_PERP W:', JSON.stringify(data).substring(0, 200));
}
main().catch(e => console.error('ERR:', e.message));
