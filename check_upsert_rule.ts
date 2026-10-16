import 'dotenv/config';

async function main(): Promise<void> {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  const client = await pool.connect();
  const openTime = new Date('2099-01-01T00:00:00.000Z');
  const timeframe = '4H';
  let instrumentId: string | undefined;
  let transactionStarted = false;

  const upsertSql = `
        INSERT INTO candles (
          instrument_id,
          timeframe,
          candle_open_time,
          candle_close_time,
          open_price,
          high_price,
          low_price,
          close_price,
          volume_contracts,
          turnover_usd,
          is_completed,
          is_reference_candle,
          source,
          is_reconciled_correction,
          updated_at
        )
        VALUES (
          $1::varchar(64),
          $2::varchar(4),
          $3::timestamptz,
          $4::timestamptz,
          $5::numeric,
          $6::numeric,
          $7::numeric,
          $8::numeric,
          $9::numeric,
          $10::numeric,
          TRUE,
          FALSE,
          $11::varchar(32),
          FALSE,
          NOW()
        )
        ON CONFLICT (instrument_id, timeframe, candle_open_time) DO UPDATE SET
          candle_close_time = EXCLUDED.candle_close_time,
          open_price = EXCLUDED.open_price,
          high_price = EXCLUDED.high_price,
          low_price = EXCLUDED.low_price,
          close_price = EXCLUDED.close_price,
          volume_contracts = EXCLUDED.volume_contracts,
          turnover_usd = EXCLUDED.turnover_usd,
          is_completed = TRUE,
          source = EXCLUDED.source,
          updated_at = NOW()
        WHERE candles.source = EXCLUDED.source
        RETURNING candle_id::text AS candle_id
      `;

  try {
    await client.query('BEGIN');
    transactionStarted = true;

    const instrument = await client.query<{ instrument_id: string }>(
      'SELECT instrument_id FROM instruments ORDER BY instrument_id LIMIT 1'
    );
    if (instrument.rows.length === 0) throw new Error('No instrument available for candle FK');
    instrumentId = instrument.rows[0].instrument_id;

    const existing = await client.query(
      `SELECT 1 FROM candles
       WHERE instrument_id = $1 AND timeframe = $2
         AND candle_open_time >= $3::timestamptz
         AND candle_open_time < $3::timestamptz + INTERVAL '12 hours'
       LIMIT 1`,
      [instrumentId, timeframe, openTime.toISOString()]
    );
    if (existing.rows.length > 0) throw new Error('Test candle key already exists; aborting');

    const cases = [
      { n: 1, initialSource: 'MEXC', nextSource: 'BINANCE', original: 10, next: 20, timeOffset: 0 },
      { n: 2, initialSource: 'BINANCE', nextSource: 'BINANCE_FALLBACK', original: 30, next: 40, timeOffset: 14400 },
      { n: 3, initialSource: 'BINANCE', nextSource: 'BINANCE', original: 50, next: 60, timeOffset: 28800 },
    ] as const;

    for (const testCase of cases) {
      const caseOpenTime = new Date(openTime.getTime() + testCase.timeOffset * 1000);
      const params = (source: string, value: number) => [
        instrumentId,
        timeframe,
        caseOpenTime.toISOString(),
        new Date(caseOpenTime.getTime() + 4 * 60 * 60 * 1000).toISOString(),
        value,
        value + 1,
        value - 1,
        value,
        value + 2,
        value + 3,
        source,
      ];
      await client.query(upsertSql, params(testCase.initialSource, testCase.original));
      await client.query(upsertSql, params(testCase.nextSource, testCase.next));
      const selected = await client.query(
        `SELECT instrument_id, timeframe, candle_open_time, open_price, high_price,
                low_price, close_price, volume_contracts, turnover_usd, source
         FROM candles
         WHERE instrument_id = $1 AND timeframe = $2 AND candle_open_time = $3::timestamptz`,
        [instrumentId, timeframe, caseOpenTime.toISOString()]
      );
      const row = selected.rows[0];
      const expectedValue = testCase.n === 3 ? testCase.next : testCase.original;
      const expectedSource = testCase.n === 3 ? testCase.nextSource : testCase.initialSource;
      const passed = row?.source === expectedSource
        && Number(row?.open_price) === expectedValue
        && Number(row?.high_price) === expectedValue + 1
        && Number(row?.low_price) === expectedValue - 1
        && Number(row?.close_price) === expectedValue
        && Number(row?.volume_contracts) === expectedValue + 2
        && Number(row?.turnover_usd) === expectedValue + 3;
      console.log(`CASE ${testCase.n} ${passed ? 'PASS' : 'FAIL'} ${JSON.stringify(row ?? null)}`);
    }
  } finally {
    if (transactionStarted) await client.query('ROLLBACK');
    if (instrumentId) {
      const count = await client.query<{ count: string }>(
        `SELECT COUNT(*)::text AS count FROM candles
         WHERE instrument_id = $1 AND timeframe = $2
           AND candle_open_time >= $3::timestamptz
           AND candle_open_time < $3::timestamptz + INTERVAL '12 hours'`,
        [instrumentId, timeframe, openTime.toISOString()]
      );
      console.log(`POST_ROLLBACK_ROWS ${count.rows[0]?.count ?? 'UNVERIFIED'}`);
    }
    client.release();
    await pool.end();
  }
}

main().catch((error) => {
  console.error('ERR:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
