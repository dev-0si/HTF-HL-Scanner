import 'dotenv/config';

async function main(): Promise<void> {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  const client = await pool.connect();
  const timeframe = '4H';
  const baseTime = new Date('2099-01-01T00:00:00.000Z');
  const windowEnd = new Date(baseTime.getTime() + 48 * 60 * 60 * 1000);
  let transactionStarted = false;
  let instrumentId: string | undefined;
  let allCasesPassed = true;

  const borderSelectionSql = `SELECT
           (SELECT source FROM candles
            WHERE instrument_id = $1 AND timeframe = $2
              AND candle_open_time = $3::timestamptz - CASE $2
                WHEN '4H' THEN INTERVAL '4 hours'
                WHEN 'D' THEN INTERVAL '1 day'
                WHEN 'W' THEN INTERVAL '7 days'
                WHEN 'M' THEN INTERVAL '1 month' END
              AND is_completed = TRUE) AS before_source,
           (SELECT source FROM candles
            WHERE instrument_id = $1 AND timeframe = $2
              AND candle_open_time = $4::timestamptz + CASE $2
                WHEN '4H' THEN INTERVAL '4 hours'
                WHEN 'D' THEN INTERVAL '1 day'
                WHEN 'W' THEN INTERVAL '7 days'
                WHEN 'M' THEN INTERVAL '1 month' END
              AND is_completed = TRUE) AS after_source`;

  const repairInsertSql = `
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
              source
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, FALSE, $11)
            ON CONFLICT (instrument_id, timeframe, candle_open_time) DO NOTHING
            RETURNING candle_id;
          `;

  const repairedGapUpdateSql = `
          UPDATE candle_gaps
          SET
            status = 'REPAIRED',
            repair_attempt_count = $1::integer,
            last_attempt_at = NOW(),
            last_attempt_exchange = $4::varchar(16),
            repaired_at = NOW(),
            repair_source = $4::varchar(32),
            notes = $2::text,
            updated_at = NOW()
          WHERE gap_id = $3::bigint
        `;

  const insertCandle = async (openTime: Date, price: number, source: string) => client.query(
    repairInsertSql,
    [
      instrumentId,
      timeframe,
      openTime,
      new Date(openTime.getTime() + 4 * 60 * 60 * 1000),
      price,
      price + 1,
      price - 1,
      price,
      price + 2,
      price + 3,
      source,
    ]
  );

  const createGap = async (gapOpen: Date) => {
    const result = await client.query<{ gap_id: string }>(
      `INSERT INTO candle_gaps (
         instrument_id, timeframe, gap_start_open_time, gap_end_open_time,
         missing_candle_count, status
       ) VALUES ($1, $2, $3, $3, 1, 'OPEN')
       RETURNING gap_id::text AS gap_id`,
      [instrumentId, timeframe, gapOpen]
    );
    return result.rows[0].gap_id;
  };

  const getGap = (gapId: string) => client.query(
    `SELECT gap_id::text AS gap_id, status, repair_attempt_count,
            repair_source, last_attempt_exchange
     FROM candle_gaps WHERE gap_id = $1::bigint`,
    [gapId]
  );

  const getCandle = (openTime: Date) => client.query(
    `SELECT candle_id::text AS candle_id, candle_open_time, open_price,
            high_price, low_price, close_price, source
     FROM candles
     WHERE instrument_id = $1 AND timeframe = $2 AND candle_open_time = $3`,
    [instrumentId, timeframe, openTime]
  );

  const seedBorders = async (gapOpen: Date, beforeSource: string | null, afterSource: string | null, price: number) => {
    if (beforeSource) await insertCandle(new Date(gapOpen.getTime() - 4 * 60 * 60 * 1000), price, beforeSource);
    if (afterSource) await insertCandle(new Date(gapOpen.getTime() + 4 * 60 * 60 * 1000), price, afterSource);
  };

  const selectBorders = async (gapOpen: Date) => {
    const result = await client.query<{ before_source: string | null; after_source: string | null }>(
      borderSelectionSql,
      [instrumentId, timeframe, gapOpen, gapOpen]
    );
    return result.rows[0];
  };

  const reportCase = (n: number, passed: boolean, rows: unknown) => {
    allCasesPassed = allCasesPassed && passed;
    console.log(`CASE ${n} ${passed ? 'PASS' : 'FAIL'} ${JSON.stringify(rows)}`);
  };

  try {
    await client.query('BEGIN');
    transactionStarted = true;

    const existingCandles = await client.query(
      `SELECT 1 FROM candles
       WHERE timeframe = $1 AND candle_open_time >= $2 AND candle_open_time < $3
       LIMIT 1`,
      [timeframe, baseTime, windowEnd]
    );
    const existingGaps = await client.query(
      `SELECT 1 FROM candle_gaps
       WHERE timeframe = $1 AND gap_start_open_time >= $2 AND gap_start_open_time < $3
       LIMIT 1`,
      [timeframe, baseTime, windowEnd]
    );
    if (existingCandles.rows.length > 0 || existingGaps.rows.length > 0) {
      throw new Error('Test time window already has candle or candle_gaps rows; aborting');
    }

    const instruments = await client.query<{ instrument_id: string }>(
      'SELECT instrument_id FROM instruments ORDER BY instrument_id LIMIT 1'
    );
    if (instruments.rows.length === 0) throw new Error('No instrument available for candle/gap FK');
    instrumentId = instruments.rows[0].instrument_id;

    const cases = [
      { n: 1, offsetHours: 4, before: 'BINANCE', after: 'BINANCE', price: 10 },
      { n: 2, offsetHours: 16, before: 'MEXC', after: 'BINANCE', price: 20 },
      { n: 3, offsetHours: 28, before: 'BINANCE', after: null, price: 30 },
      { n: 4, offsetHours: 40, before: 'BINANCE', after: 'BINANCE', price: 40 },
    ] as const;

    for (const testCase of cases) {
      const gapOpen = new Date(baseTime.getTime() + testCase.offsetHours * 60 * 60 * 1000);
      await seedBorders(gapOpen, testCase.before, testCase.after, testCase.price);
      const gapId = await createGap(gapOpen);

      if (testCase.n === 4) await insertCandle(gapOpen, 444, 'MEXC');

      const borders = await selectBorders(gapOpen);
      const selected = borders?.before_source === 'BINANCE' && borders?.after_source === 'BINANCE';
      let insertReturnedRows = 0;
      if (selected) {
        const insertResult = await insertCandle(gapOpen, testCase.price + 5, 'BINANCE');
        insertReturnedRows = insertResult.rows.length;
      }

      if (testCase.n === 1) {
        await client.query(repairedGapUpdateSql, [
          1,
          'BINANCE fully repaired: inserted 1/1 candles',
          gapId,
          'BINANCE',
        ]);
      }

      const candleRes = await getCandle(gapOpen);
      const gapRes = await getGap(gapId);
      const candle = candleRes.rows[0] ?? null;
      const gap = gapRes.rows[0] ?? null;
      const passed = testCase.n === 1
        ? selected && insertReturnedRows === 1 && candle?.source === 'BINANCE'
          && gap?.status === 'REPAIRED' && gap?.repair_source === 'BINANCE'
          && gap?.last_attempt_exchange === 'BINANCE'
        : testCase.n === 2 || testCase.n === 3
          ? !selected && candle === null && gap?.status === 'OPEN'
            && Number(gap?.repair_attempt_count) === 0
            && gap?.repair_source === null && gap?.last_attempt_exchange === null
          : selected && insertReturnedRows === 0 && candle?.source === 'MEXC'
            && Number(candle?.open_price) === 444 && gap?.status === 'OPEN'
            && Number(gap?.repair_attempt_count) === 0;
      reportCase(testCase.n, passed, { borders, insertReturnedRows, candle, gap });
    }
    if (!allCasesPassed) process.exitCode = 1;
  } finally {
    if (transactionStarted) await client.query('ROLLBACK');
    const postRollback = await client.query<{ count: string }>(
      `SELECT (
         (SELECT COUNT(*) FROM candles
          WHERE timeframe = $1 AND candle_open_time >= $2 AND candle_open_time < $3)
         +
         (SELECT COUNT(*) FROM candle_gaps
          WHERE timeframe = $1 AND gap_start_open_time >= $2 AND gap_start_open_time < $3)
       )::text AS count`,
      [timeframe, baseTime, windowEnd]
    );
    console.log(`POST_ROLLBACK_ROWS ${postRollback.rows[0]?.count ?? 'UNVERIFIED'}`);
    client.release();
    await pool.end();
  }
}

main().catch((error) => {
  console.error('ERR:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
