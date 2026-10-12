import 'dotenv/config';
async function main() {
  const res = await fetch('https://contract.mexc.com/api/v1/contract/kline/SNDK_USDT?interval=Week1&limit=5');
  const data = await res.json();
  console.log('SNDK W response:', JSON.stringify(data));
  const res2 = await fetch('https://contract.mexc.com/api/v1/contract/kline/AMZNSTOCK_USDT?interval=Week1&limit=5');
  const data2 = await res2.json();
  console.log('AMZNSTOCK W response:', JSON.stringify(data2));
}
main().catch(e => console.error('ERR:', e.message));
