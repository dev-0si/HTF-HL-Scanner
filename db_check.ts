import 'dotenv/config';
import { Pool } from 'pg';
const p = new Pool({ connectionString: process.env.DATABASE_URL });
async function main() {
  const r = await p.query(`SELECT instrument_id, mexc_symbol FROM instruments WHERE instrument_id LIKE '%SKHY%' OR mexc_symbol LIKE '%SKHY%' OR mexc_symbol LIKE '%SNDK%'`);
  console.log('SKHY/SNDK instruments:');
  r.rows.forEach((row: any) => console.log(`  ${row.instrument_id} mexc_symbol=${row.mexc_symbol}`));
  const r2 = await p.query(`SELECT DISTINCT mexc_symbol FROM instruments WHERE mexc_symbol ILIKE '%SKHY%' OR mexc_symbol ILIKE '%SNDK%' OR mexc_symbol ILIKE '%AMZN%'`);
  console.log('SKHY/SNDK/AMZN mexc_symbols:', r2.rows);
  await p.end();
}
main().catch(e => console.error('ERR:', e.message));
