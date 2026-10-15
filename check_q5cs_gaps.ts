import 'dotenv/config';

const SINCE = process.argv[2] ?? '2026-10-14T15:59:00Z';

async function main() {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  try {
    const r = await pool.query(
      `SELECT COUNT(*)::text AS count,
              COALESCE(MIN(detected_at)::text, 'none') AS min_detected,
              COALESCE(MAX(detected_at)::text, 'none') AS max_detected
         FROM candle_gaps WHERE status = 'OPEN' AND detected_at > $1::timestamptz;`,
      [SINCE]
    );
    console.log(`OPEN gaps detected after ${SINCE}:`, JSON.stringify(r.rows[0]));
  } catch (e) {
    console.log('QUERY FAIL:', e instanceof Error ? e.message : String(e));
  }
  await pool.end();
}
main();
