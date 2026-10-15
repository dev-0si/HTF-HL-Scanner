import 'dotenv/config';

const SINCE = process.argv[2] ?? '2026-10-13T19:27:30Z';

async function main() {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  const res = await pool.query(
    `SELECT COUNT(*)::text AS count, COALESCE(MIN(detected_at)::text, 'none') AS first_detected
     FROM candle_gaps WHERE detected_at > $1::timestamptz;`,
    [SINCE]
  );
  console.log(`candle_gaps detected after ${SINCE}:`, JSON.stringify(res.rows[0]));
  await pool.end();
}
main().catch((e) => console.error('ERR:', e.message));
