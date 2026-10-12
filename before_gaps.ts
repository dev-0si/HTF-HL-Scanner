import 'dotenv/config';
import { Pool } from 'pg';
const p = new Pool({ connectionString: process.env.DATABASE_URL });
async function main() {
  const g = await p.query('SELECT status, COUNT(*)::text as count FROM candle_gaps GROUP BY status ORDER BY status');
  console.log('BEFORE TESTS - candle_gaps:');
  g.rows.forEach((row: any) => console.log(`  ${row.status}=${row.count}`));
  await p.end();
}
main().catch(e => console.error('ERR:', e.message));
