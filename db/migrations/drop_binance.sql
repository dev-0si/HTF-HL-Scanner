-- Remove Binance-specific schema support. This migration is intentionally not executed here.
BEGIN;

ALTER TABLE IF EXISTS instruments DROP COLUMN IF EXISTS binance_symbol;
ALTER TABLE IF EXISTS instruments DROP COLUMN IF EXISTS is_binance_fallback_eligible;
ALTER TABLE IF EXISTS provider_health DROP COLUMN IF EXISTS is_primary_active;
ALTER TABLE IF EXISTS provider_health DROP COLUMN IF EXISTS is_fallback_active;
ALTER TABLE IF EXISTS scanner_settings DROP COLUMN IF EXISTS primary_exchange;

ALTER TABLE IF EXISTS candles DROP CONSTRAINT IF EXISTS candles_source_check;
ALTER TABLE IF EXISTS candles ADD CONSTRAINT candles_source_check
  CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS active_events DROP CONSTRAINT IF EXISTS active_events_source_check;
ALTER TABLE IF EXISTS active_events ADD CONSTRAINT active_events_source_check
  CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS event_history DROP CONSTRAINT IF EXISTS event_history_source_check;
ALTER TABLE IF EXISTS event_history ADD CONSTRAINT event_history_source_check
  CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS liquidity_snapshots DROP CONSTRAINT IF EXISTS liquidity_snapshots_source_check;
ALTER TABLE IF EXISTS liquidity_snapshots ADD CONSTRAINT liquidity_snapshots_source_check
  CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS provider_health DROP CONSTRAINT IF EXISTS provider_health_provider_check;
ALTER TABLE IF EXISTS provider_health ADD CONSTRAINT provider_health_provider_check
  CHECK (provider IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS data_quality_history DROP CONSTRAINT IF EXISTS data_quality_history_source_check;
ALTER TABLE IF EXISTS data_quality_history ADD CONSTRAINT data_quality_history_source_check
  CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')) NOT VALID;
ALTER TABLE IF EXISTS candle_gaps DROP CONSTRAINT IF EXISTS candle_gaps_last_attempt_exchange_check;
ALTER TABLE IF EXISTS candle_gaps ADD CONSTRAINT candle_gaps_last_attempt_exchange_check
  CHECK (last_attempt_exchange IS NULL OR last_attempt_exchange = 'MEXC') NOT VALID;
ALTER TABLE IF EXISTS candle_gaps DROP CONSTRAINT IF EXISTS candle_gaps_repair_source_check;
ALTER TABLE IF EXISTS candle_gaps ADD CONSTRAINT candle_gaps_repair_source_check
  CHECK (repair_source IS NULL OR repair_source = 'MEXC') NOT VALID;

COMMIT;
