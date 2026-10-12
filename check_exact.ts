const url = 'https://contract.mexc.com/api/v1/contract/kline/SKHYSTOCK_USDT?interval=Week1';
async function main() {
  const res = await fetch(url, { headers: { Accept: 'application/json' } });
  const payload = await res.json();
  console.log('Full response keys:', Object.keys(payload));
  console.log('success:', payload.success);
  console.log('code:', payload.code);
  console.log('data keys:', payload.data ? Object.keys(payload.data) : 'no data');
  if (payload.data?.time) {
    console.log('times length:', payload.data.time.length);
    console.log('times:', payload.data.time.slice(0, 3));
  } else {
    console.log('no times array');
    console.log('data:', JSON.stringify(payload.data).substring(0, 200));
  }
}
main().catch(e => console.error('ERR:', e.message));
