import 'dotenv/config';

async function main(): Promise<void> {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const constraints = await pool.query(
      `SELECT conname, pg_get_constraintdef(oid) AS definition
       FROM pg_constraint
       WHERE conrelid = 'candle_gaps'::regclass
       ORDER BY conname;`
    );
    console.log(`GAPS_CONSTRAINTS ${JSON.stringify(constraints.rows)}`);

    const columns = await pool.query(
      `SELECT column_name, data_type, is_nullable, column_default
       FROM information_schema.columns
       WHERE table_schema = current_schema() AND table_name = 'candle_gaps'
       ORDER BY ordinal_position;`
    );
    console.log(`GAPS_COLUMNS ${JSON.stringify(columns.rows)}`);

    const counts = await pool.query(
      `SELECT status, repair_source, COUNT(*)::text AS count
       FROM candle_gaps
       GROUP BY 1, 2
       ORDER BY 1, 2;`
    );
    console.log(`GAPS_COUNTS ${JSON.stringify(counts.rows)}`);

    const binanceColumns = await pool.query(
      `SELECT column_name, data_type, is_nullable
       FROM information_schema.columns
       WHERE table_schema = current_schema()
         AND table_name = 'instruments'
         AND column_name ILIKE '%binance%'
       ORDER BY ordinal_position;`
    );
    console.log(`INSTRUMENT_BINANCE_COLS ${JSON.stringify(binanceColumns.rows)}`);
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error('ERR:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
