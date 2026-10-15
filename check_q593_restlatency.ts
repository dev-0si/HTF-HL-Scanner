async function main() {
  for (const sym of ['BTC_USDT', 'AMZNSTOCK_USDT', 'SNDKSTOCK_USDT']) {
    const t0 = Date.now();
    try {
      const res = await fetch(`https://contract.mexc.com/api/v1/contract/kline/${sym}?interval=Hour4&limit=5`, { signal: AbortSignal.timeout(15000) });
      const data = await res.json();
      console.log(`${sym} Hour4: ${Date.now() - t0}ms success=${data.success} code=${data.code ?? 'n/a'}`);
    } catch (e) {
      console.log(`${sym} Hour4: FAILED after ${Date.now() - t0}ms: ${e instanceof Error ? e.message : String(e)}`);
    }
  }
}
main();
