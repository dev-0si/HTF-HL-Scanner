import 'dotenv/config';

async function main() {
  const { Pool } = await import('pg');
  const pool = new Pool({ connectionString: process.env.DATABASE_URL });
  const elig = await pool.query(
    `SELECT COUNT(*)::text AS count FROM instruments WHERE is_binance_fallback_eligible = TRUE AND binance_symbol IS NOT NULL AND status = 'ACTIVE';`
  );
  console.log('binance fallback eligible active instruments:', elig.rows[0].count);
  const openGaps = await pool.query(
    `SELECT COUNT(*)::text AS count FROM candle_gaps WHERE status = 'OPEN' AND detected_at > NOW() - INTERVAL '1 hour';`
  );
  console.log('OPEN gaps detected in last hour:', openGaps.rows[0].count);
  await pool.end();
}
main().catch((e) => console.error('ERR:', e.message));
