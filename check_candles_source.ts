import 'dotenv/config';

async function main(): Promise<void> {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const sourceColumn = await pool.query(
      `SELECT column_name, data_type, is_nullable
       FROM information_schema.columns
       WHERE table_name = 'candles' AND column_name = 'source';`
    );
    console.log(`SOURCE_COLUMN ${JSON.stringify(sourceColumn.rows)}`);

    if (sourceColumn.rows.length > 0) {
      const counts = await pool.query(
        `SELECT source, COUNT(*) FROM candles GROUP BY source;`
      );
      console.log(`COUNTS_BY_SOURCE ${JSON.stringify(counts.rows)}`);
    }
  } finally {
    await pool.end();
  }
}

main().catch((error) => {
  console.error('ERR:', error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
