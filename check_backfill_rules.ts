import 'dotenv/config';

async function main(): Promise<void> {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  const client = await pool.connect();
  const baseTime = new Date('2098-01-01T00:00:00.000Z');
  const windowEnd = new Date('2098-05-01T00:00:00.000Z');
  const backfillTf = '4H';
  const derivedTf = '3M';
  let transactionStarted = false;
  let instrumentId: string | undefined;
  let allCasesPassed = true;

  const backfillUpsertSql = `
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
      SELECT
        $1::varchar(64),
        $2::varchar(4),
        u.candle_open_time,
        u.candle_close_time,
        u.open_price,
        u.high_price,
        u.low_price,
        u.close_price,
        u.volume_contracts,
        u.turnover_usd,
        TRUE,
        FALSE,
        u.source,
        FALSE,
        NOW()
      FROM UNNEST(
        $3::timestamptz[],
        $4::timestamptz[],
        $5::numeric[],
        $6::numeric[],
        $7::numeric[],
        $8::numeric[],
        $9::numeric[],
        $10::numeric[],
        $11::boolean[],
        $12::varchar(32)[]
      ) AS u(
        candle_open_time,
        candle_close_time,
        open_price,
        high_price,
        low_price,
        close_price,
        volume_contracts,
        turnover_usd,
        is_completed,
        source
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
      RETURNING (EXTRACT(EPOCH FROM candle_open_time) * 1000)::bigint::text AS candle_open_ms
    `;

  const derivedUpsertSql = `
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
          SELECT
            $1::varchar(64),
            $2::varchar(4),
            u.candle_open_time,
            u.candle_close_time,
            u.open_price,
            u.high_price,
            u.low_price,
            u.close_price,
            u.volume_contracts,
            u.turnover_usd,
            TRUE,
            FALSE,
            u.source,
            FALSE,
            NOW()
          FROM UNNEST(
            $3::timestamptz[],
            $4::timestamptz[],
            $5::numeric[],
            $6::numeric[],
            $7::numeric[],
            $8::numeric[],
            $9::numeric[],
            $10::numeric[],
            $11::varchar(32)[]
          ) AS u(
            candle_open_time,
            candle_close_time,
            open_price,
            high_price,
            low_price,
            close_price,
            volume_contracts,
            turnover_usd,
            source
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
        `;

  const referenceUpdateSql = `
        WITH latest_completed AS (
          SELECT candle_id
          FROM candles
          WHERE instrument_id = $1::varchar(64)
            AND timeframe = $2::varchar(4)
            AND is_completed = TRUE
          ORDER BY candle_open_time DESC
          LIMIT 1
        )
        UPDATE candles AS c
        SET
          is_reference_candle = (c.candle_id = (SELECT candle_id FROM latest_completed)),
          updated_at = NOW()
        WHERE c.instrument_id = $1::varchar(64)
          AND c.timeframe = $2::varchar(4)
          AND c.is_reference_candle IS DISTINCT FROM (c.candle_id = (SELECT candle_id FROM latest_completed))
      `;

  const seedCandle = async (
    timeframe: string,
    openTime: Date,
    price: number,
    source: string,
    isReference = false,
  ) => {
    const closeTime = timeframe === derivedTf
      ? new Date(Date.UTC(openTime.getUTCFullYear(), openTime.getUTCMonth() + 3, 1))
      : new Date(openTime.getTime() + 4 * 60 * 60 * 1000);
    return client.query(
    `INSERT INTO candles (
       instrument_id, timeframe, candle_open_time, candle_close_time,
       open_price, high_price, low_price, close_price,
       volume_contracts, turnover_usd, is_completed, is_reference_candle, source
     ) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, TRUE, $11, $12)`,
    [instrumentId, timeframe, openTime, closeTime,
      price, price + 2, price - 2, price + 1, price + 3, price + 4, isReference, source],
  );
  };

  const runBackfillUpsert = (openTime: Date, price: number, source: string) => {
    const closeTime = new Date(openTime.getTime() + 4 * 60 * 60 * 1000);
    return client.query<{ candle_open_ms: string }>(backfillUpsertSql, [
      instrumentId,
      backfillTf,
      [openTime],
      [closeTime],
      [price],
      [price + 2],
      [price - 2],
      [price + 1],
      [price + 3],
      [price + 4],
      [true],
      [source],
    ]);
  };

  const runDerivedUpsert = (openTime: Date, price: number, source: string) => {
    const closeTime = new Date(Date.UTC(openTime.getUTCFullYear(), openTime.getUTCMonth() + 3, 1));
    return client.query(derivedUpsertSql, [
      instrumentId,
      derivedTf,
      [openTime],
      [closeTime],
      [price],
      [price + 2],
      [price - 2],
      [price + 1],
      [price + 3],
      [price + 4],
      [source],
    ]);
  };

  const getCandle = (timeframe: string, openTime: Date) => client.query(
    `SELECT candle_id::text AS candle_id, candle_open_time, open_price,
            is_reference_candle, source
     FROM candles
     WHERE instrument_id = $1 AND timeframe = $2 AND candle_open_time = $3`,
    [instrumentId, timeframe, openTime],
  );

  const reportCase = (n: number, passed: boolean, rows: unknown) => {
    allCasesPassed = allCasesPassed && passed;
    console.log(`CASE ${n} ${passed ? 'PASS' : 'FAIL'} ${JSON.stringify(rows)}`);
  };

  try {
    await client.query('BEGIN');
    transactionStarted = true;

    const instruments = await client.query<{ instrument_id: string }>(
      'SELECT instrument_id FROM instruments ORDER BY instrument_id LIMIT 1',
    );
    if (instruments.rows.length === 0) throw new Error('No instrument available for candle FK');
    instrumentId = instruments.rows[0].instrument_id;

    const existingRows = await client.query(
      `SELECT 1 FROM candles
       WHERE instrument_id = $1 AND candle_open_time >= $2 AND candle_open_time < $3
       LIMIT 1`,
      [instrumentId, baseTime, windowEnd],
    );
    if (existingRows.rows.length > 0) {
      throw new Error('Test time window already has candle rows; aborting');
    }

    const case1Time = new Date(baseTime.getTime());
    await seedCandle(backfillTf, case1Time, 10, 'BINANCE');
    await runBackfillUpsert(case1Time, 20, 'MEXC');
    const case1 = await getCandle(backfillTf, case1Time);
    reportCase(1, case1.rows[0]?.source === 'BINANCE' && Number(case1.rows[0]?.open_price) === 10, case1.rows);

    const case2Time = new Date(baseTime.getTime() + 4 * 60 * 60 * 1000);
    await seedCandle(backfillTf, case2Time, 30, 'MEXC');
    await runBackfillUpsert(case2Time, 40, 'MEXC');
    const case2 = await getCandle(backfillTf, case2Time);
    reportCase(2, case2.rows[0]?.source === 'MEXC' && Number(case2.rows[0]?.open_price) === 40, case2.rows);

    const case3Time = new Date('2098-01-01T00:00:00.000Z');
    await seedCandle(derivedTf, case3Time, 50, 'MEXC');
    await runDerivedUpsert(case3Time, 60, 'BINANCE');
    const case3 = await getCandle(derivedTf, case3Time);
    reportCase(3, case3.rows[0]?.source === 'MEXC' && Number(case3.rows[0]?.open_price) === 50, case3.rows);

    const case4Time = new Date('2098-04-01T00:00:00.000Z');
    await seedCandle(derivedTf, case4Time, 70, 'MEXC');
    await runDerivedUpsert(case4Time, 80, 'MEXC');
    const case4 = await getCandle(derivedTf, case4Time);
    reportCase(4, case4.rows[0]?.source === 'MEXC' && Number(case4.rows[0]?.open_price) === 80, case4.rows);

    const referenceTime = new Date(baseTime.getTime() + 8 * 60 * 60 * 1000);
    const skippedTime = new Date(baseTime.getTime() + 12 * 60 * 60 * 1000);
    const writtenTime = new Date(baseTime.getTime() + 16 * 60 * 60 * 1000);
    await seedCandle(backfillTf, referenceTime, 90, 'MEXC', true);
    await seedCandle(backfillTf, skippedTime, 100, 'BINANCE');
    const skippedUpsert = await runBackfillUpsert(skippedTime, 110, 'MEXC');
    if (skippedUpsert.rows.some((row) => Number(row.candle_open_ms) === skippedTime.getTime())) {
      await client.query(referenceUpdateSql, [instrumentId, backfillTf]);
    }
    const skippedReference = await client.query(
      `SELECT candle_open_time FROM candles
       WHERE instrument_id = $1 AND timeframe = $2 AND is_reference_candle = TRUE
       ORDER BY candle_open_time DESC LIMIT 1`,
      [instrumentId, backfillTf],
    );
    const skippedBar = await getCandle(backfillTf, skippedTime);
    const skippedStayedUnreferenced = skippedBar.rows[0]?.is_reference_candle === false;

    const writtenUpsert = await runBackfillUpsert(writtenTime, 120, 'MEXC');
    if (writtenUpsert.rows.some((row) => Number(row.candle_open_ms) === writtenTime.getTime())) {
      await client.query(referenceUpdateSql, [instrumentId, backfillTf]);
    }
    const writtenReference = await client.query(
      `SELECT candle_open_time FROM candles
       WHERE instrument_id = $1 AND timeframe = $2 AND is_reference_candle = TRUE
       ORDER BY candle_open_time DESC LIMIT 1`,
      [instrumentId, backfillTf],
    );
    const writtenBar = await getCandle(backfillTf, writtenTime);
    const case5Passed = skippedUpsert.rows.length === 0
      && skippedStayedUnreferenced
      && new Date(skippedReference.rows[0]?.candle_open_time).getTime() === referenceTime.getTime()
      && writtenUpsert.rows.some((row) => Number(row.candle_open_ms) === writtenTime.getTime())
      && new Date(writtenReference.rows[0]?.candle_open_time).getTime() === writtenTime.getTime()
      && writtenBar.rows[0]?.is_reference_candle === true;
    reportCase(5, case5Passed, {
      skippedUpsertRows: skippedUpsert.rows,
      skippedReference: skippedReference.rows,
      skippedBar: skippedBar.rows,
      writtenUpsertRows: writtenUpsert.rows,
      writtenReference: writtenReference.rows,
      writtenBar: writtenBar.rows,
    });

    if (!allCasesPassed) process.exitCode = 1;
  } finally {
    try {
      if (transactionStarted) await client.query('ROLLBACK');
      if (instrumentId) {
        const postRollback = await client.query<{ count: string }>(
          `SELECT COUNT(*)::text AS count FROM candles
           WHERE instrument_id = $1 AND candle_open_time >= $2 AND candle_open_time < $3`,
          [instrumentId, baseTime, windowEnd],
        );
        console.log(`POST_ROLLBACK_ROWS ${postRollback.rows[0]?.count ?? 'UNVERIFIED'}`);
      } else {
        console.log('POST_ROLLBACK_ROWS UNVERIFIED');
      }
    } finally {
      client.release();
      await pool.end();
    }
  }
}

main().catch((error) => {
  console.error('ERR:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
