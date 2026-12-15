-- ============================================================================
-- HTF High/Low Scanner (Tool #1) — PostgreSQL Database Schema Draft
-- ============================================================================
-- Standard PostgreSQL only (portable across Neon, Supabase, self-hosted, RDS).
-- No Neon-specific extensions or features. No Cloudflare D1.
-- Based on PRD Section 2, 3, 4, 5, 6, 7, 8, 14, 15, 16, 18, and 40.
-- ============================================================================

-- ============================================================================
-- 1. instruments (PRD Sections 2.3, 8.3, 8.4, 18.4, 40)
-- ============================================================================
CREATE TABLE IF NOT EXISTS instruments (
    instrument_id VARCHAR(64) PRIMARY KEY, -- Normalized internal identity (e.g., 'CRYPTO:BTC_USDT_PERP', 'FOREX:EUR_USD')
    market_type VARCHAR(16) NOT NULL
        CHECK (market_type IN ('FOREX', 'CRYPTO')),
    display_symbol VARCHAR(32) NOT NULL,   -- UI presentation symbol (e.g., 'BTCUSDT', 'EURUSD')
    mexc_symbol VARCHAR(64),               -- Exchange symbol on primary provider (e.g., 'BTC_USDT')
    tiingo_symbol TEXT,                    -- Forex symbol on Tiingo if applicable
    twelvedata_symbol TEXT,                -- Forex symbol on Twelve Data if applicable
    base_asset VARCHAR(32) NOT NULL,
    quote_asset VARCHAR(32) NOT NULL,
    settlement_asset VARCHAR(32),
    contract_size NUMERIC(28, 10),         -- Required for monetary OI conversion (PRD 7.5 & 8.3)
    contract_type VARCHAR(32) NOT NULL,    -- e.g., 'PERPETUAL', 'SPOT_FX', 'CFD_INDEX', 'CFD_METAL'
    is_perpetual BOOLEAN NOT NULL DEFAULT TRUE,
    status VARCHAR(32) NOT NULL
        CHECK (status IN ('ACTIVE', 'INACTIVE', 'SUSPENDED', 'DELISTED')),
    is_public_api_available BOOLEAN NOT NULL DEFAULT TRUE,
    normalization_metadata JSONB,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================================
-- 2. candles (PRD Sections 3, 11, 12, 13.3, 15, 16.1, 18.4, 18.5)
-- ============================================================================
CREATE TABLE IF NOT EXISTS candles (
    candle_id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    timeframe VARCHAR(4) NOT NULL
        CHECK (timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    candle_open_time TIMESTAMPTZ NOT NULL,
    candle_close_time TIMESTAMPTZ NOT NULL,
    open_price NUMERIC(28, 10) NOT NULL,
    high_price NUMERIC(28, 10) NOT NULL,
    low_price NUMERIC(28, 10) NOT NULL,
    close_price NUMERIC(28, 10) NOT NULL,
    volume_contracts NUMERIC(28, 8),       -- Volume = contracts (PRD 7.1)
    turnover_usd NUMERIC(28, 4),           -- Turnover = monetary value (PRD 7.1)
    is_completed BOOLEAN NOT NULL DEFAULT FALSE,
    is_reference_candle BOOLEAN NOT NULL DEFAULT FALSE, -- Most recently completed HTF candle (PRD 3.2)
    source VARCHAR(32) NOT NULL
        CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')),
    is_reconciled_correction BOOLEAN NOT NULL DEFAULT FALSE, -- Controlled correction flag (PRD 13.3)
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    -- Database-enforced canonical candle uniqueness (PRD Section 16.1 & 18.5)
    CONSTRAINT uq_candles_instrument_tf_open
        UNIQUE (instrument_id, timeframe, candle_open_time),
    CONSTRAINT chk_candles_high_low
        CHECK (high_price >= low_price)
);

-- Persistent rolling-window and burst pacing for Tiingo FX history REST calls.
-- The FX history collector also creates this table on demand for existing deployments.
CREATE TABLE IF NOT EXISTS tiingo_fx_history_request_log (
    request_started_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- ============================================================================
-- 3. active_events (PRD Sections 2.2, 4, 5, 16.2, 18.4, 18.6, 40)
-- ============================================================================
CREATE TABLE IF NOT EXISTS active_events (
    event_id UUID PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    market_type VARCHAR(16) NOT NULL
        CHECK (market_type IN ('FOREX', 'CRYPTO')),
    timeframe VARCHAR(4) NOT NULL
        CHECK (timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    reference_side VARCHAR(4) NOT NULL
        CHECK (reference_side IN ('HIGH', 'LOW')),
    reference_candle_open_time TIMESTAMPTZ NOT NULL,
    reference_level NUMERIC(28, 10) NOT NULL,
    reference_high NUMERIC(28, 10) NOT NULL,
    reference_low NUMERIC(28, 10) NOT NULL,
    forming_candle_open_time TIMESTAMPTZ NOT NULL,
    trigger_price NUMERIC(28, 10) NOT NULL,
    current_price NUMERIC(28, 10) NOT NULL,
    distance_pct NUMERIC(12, 4) NOT NULL,
    distance_abs NUMERIC(28, 10) NOT NULL,
    -- Stays empty (NULL) while pending (LIVE_AWAITING_CLOSE) and is set at HTF candle close (PRD 2.2, 4, 5.2, 5.3)
    event_type VARCHAR(16)
        CHECK (event_type IS NULL OR event_type IN ('HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP')),
    lifecycle_state VARCHAR(24) NOT NULL DEFAULT 'LIVE_AWAITING_CLOSE'
        CHECK (lifecycle_state IN ('LIVE_AWAITING_CLOSE')),
    final_outcome VARCHAR(16)
        CHECK (final_outcome IS NULL OR final_outcome IN ('HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP')),
    recross_count INTEGER NOT NULL DEFAULT 0, -- Tracks recrosses without creating duplicate events (PRD 5.4)
    detected_at TIMESTAMPTZ NOT NULL,
    last_updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ,
    turnover_24h_usd NUMERIC(28, 4),
    open_interest_usd NUMERIC(28, 4),
    open_interest_contracts NUMERIC(28, 8),
    bid_depth_10_usd NUMERIC(28, 4),
    ask_depth_10_usd NUMERIC(28, 4),
    is_liquidity_qualified BOOLEAN NOT NULL DEFAULT TRUE,
    scanner_relevance_score NUMERIC(12, 4) NOT NULL DEFAULT 0,
    source VARCHAR(32) NOT NULL
        CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')),
    timeframe_health VARCHAR(16) NOT NULL
        CHECK (timeframe_health IN ('HEALTHY', 'DEGRADED', 'STALE', 'RECOVERING', 'UNAVAILABLE')),
    data_quality VARCHAR(16) NOT NULL
        CHECK (data_quality IN ('FRESH', 'STALE', 'RECOVERING', 'DISCONNECTED', 'INVALID')),
    initial_oi_usd NUMERIC(28, 4), initial_oi_noted_at TIMESTAMPTZ,
    initial_turnover_usd NUMERIC(28, 4), initial_turnover_noted_at TIMESTAMPTZ,
    initial_liquidity_usd NUMERIC(28, 4), initial_liquidity_noted_at TIMESTAMPTZ,
    initial_liquidity_is_placeholder BOOLEAN NOT NULL DEFAULT FALSE,
    baseline_source VARCHAR(16) CHECK (baseline_source IS NULL OR baseline_source IN ('LIVE_TICK', 'CATCHUP')),
    current_oi_usd NUMERIC(28, 4), current_turnover_usd NUMERIC(28, 4), current_liquidity_usd NUMERIC(28, 4)

    -- Duplicate prevention (PRD Section 5.4 & 16.2):
    -- Repeated recrosses of the same reference level during the same HTF candle
    -- must never create duplicate active events; High and Low remain independent.
    CONSTRAINT uq_active_events_lifecycle
        UNIQUE (instrument_id, timeframe, forming_candle_open_time, reference_side)
);

-- ============================================================================
-- 4. event_history (PRD Sections 5.5, 18.4, 18.7, 39)
-- ============================================================================
-- Append-only chronological record of events. Previous events are never overwritten,
-- and liquidity changes never delete historical events.
CREATE TABLE IF NOT EXISTS event_history (
    history_id BIGSERIAL PRIMARY KEY,
    event_id UUID NOT NULL UNIQUE,
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    market_type VARCHAR(16) NOT NULL
        CHECK (market_type IN ('FOREX', 'CRYPTO')),
    timeframe VARCHAR(4) NOT NULL
        CHECK (timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    reference_side VARCHAR(4) NOT NULL
        CHECK (reference_side IN ('HIGH', 'LOW')),
    reference_candle_open_time TIMESTAMPTZ NOT NULL,
    reference_level NUMERIC(28, 10) NOT NULL,
    reference_high NUMERIC(28, 10) NOT NULL,
    reference_low NUMERIC(28, 10) NOT NULL,
    event_candle_open_time TIMESTAMPTZ NOT NULL,
    event_candle_close_time TIMESTAMPTZ,
    trigger_price NUMERIC(28, 10) NOT NULL,
    close_price NUMERIC(28, 10),
    max_excursion_price NUMERIC(28, 10),
    final_distance_pct NUMERIC(12, 4) NOT NULL,
    final_distance_abs NUMERIC(28, 10) NOT NULL,
    event_type VARCHAR(16) NOT NULL
        CHECK (event_type IN ('HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP')),
    lifecycle_state VARCHAR(24)
        CHECK (lifecycle_state IS NULL OR lifecycle_state IN ('LIVE_AWAITING_CLOSE')),
    final_outcome VARCHAR(16)
        CHECK (final_outcome IS NULL OR final_outcome IN ('HIGH BREAK', 'HIGH SWEEP', 'LOW BREAK', 'LOW SWEEP')),
    recross_count INTEGER NOT NULL DEFAULT 0,
    detected_at TIMESTAMPTZ NOT NULL,
    resolved_at TIMESTAMPTZ,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    turnover_24h_usd_at_event NUMERIC(28, 4),
    open_interest_usd_at_event NUMERIC(28, 4),
    open_interest_contracts_at_event NUMERIC(28, 8),
    bid_depth_10_usd_at_event NUMERIC(28, 4),
    ask_depth_10_usd_at_event NUMERIC(28, 4),
    qualified_at_detection BOOLEAN NOT NULL DEFAULT TRUE,
    source VARCHAR(32) NOT NULL
        CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')),
    data_quality_at_event VARCHAR(16) NOT NULL
        CHECK (data_quality_at_event IN ('FRESH', 'STALE', 'RECOVERING', 'DISCONNECTED', 'INVALID')),
    initial_oi_usd NUMERIC(28, 4), initial_oi_noted_at TIMESTAMPTZ,
    initial_turnover_usd NUMERIC(28, 4), initial_turnover_noted_at TIMESTAMPTZ,
    initial_liquidity_usd NUMERIC(28, 4), initial_liquidity_noted_at TIMESTAMPTZ,
    initial_liquidity_is_placeholder BOOLEAN NOT NULL DEFAULT FALSE,
    baseline_source VARCHAR(16) CHECK (baseline_source IS NULL OR baseline_source IN ('LIVE_TICK', 'CATCHUP')),
    current_oi_usd NUMERIC(28, 4), current_turnover_usd NUMERIC(28, 4), current_liquidity_usd NUMERIC(28, 4)
);

-- ============================================================================
-- 5. event_clusters (PRD Sections 6, 6.1, 18.4, 18.8)
-- ============================================================================
-- Separate relationship entity over nearby levels/events.
-- Individual events are never merged, deleted, or overwritten when clustered.
CREATE TABLE IF NOT EXISTS event_clusters (
    cluster_id UUID PRIMARY KEY,
    cluster_status VARCHAR(24) NOT NULL
        CHECK (cluster_status IN ('ACTIVE', 'LIVE_AWAITING_CLOSE', 'STALE', 'RESOLVED')),
    member_count INTEGER NOT NULL DEFAULT 0
        CHECK (member_count >= 0),
    proximity_tolerance_pct NUMERIC(8, 4) NOT NULL,
    anchor_price_low NUMERIC(28, 10),
    anchor_price_high NUMERIC(28, 10),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

-- ============================================================================
-- 6. cluster_members (PRD Sections 6, 6.1, 18.4, 18.8)
-- ============================================================================
-- Relational join table linking clusters to member events without modifying
-- or replacing the underlying events.
CREATE TABLE IF NOT EXISTS cluster_members (
    cluster_member_id BIGSERIAL PRIMARY KEY,
    cluster_id UUID NOT NULL REFERENCES event_clusters(cluster_id) ON DELETE CASCADE,
    event_id UUID NOT NULL, -- Logical FK to active_events.event_id / event_history.event_id
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    timeframe VARCHAR(4) NOT NULL
        CHECK (timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    reference_side VARCHAR(4) NOT NULL
        CHECK (reference_side IN ('HIGH', 'LOW')),
    reference_level NUMERIC(28, 10) NOT NULL,
    distance_to_cluster_readout_pct NUMERIC(10, 4),
    joined_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),

    CONSTRAINT uq_cluster_members_cluster_event
        UNIQUE (cluster_id, event_id)
);

-- ============================================================================
-- 7. liquidity_snapshots (PRD Sections 7.1-7.8, 10.3, 18.4, 18.9)
-- ============================================================================
CREATE TABLE IF NOT EXISTS liquidity_snapshots (
    snapshot_id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    snapshot_time TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    volume_24h_contracts NUMERIC(28, 8) NOT NULL, -- MEXC volume24 (raw contract volume, PRD 7.2)
    turnover_24h_usd NUMERIC(28, 4) NOT NULL,     -- MEXC amount24 (primary monetary metric, PRD 7.2)
    raw_hold_vol NUMERIC(28, 8),                  -- MEXC holdVol (raw exchange-reported holdings, PRD 7.2 & 7.5)
    open_interest_usd NUMERIC(28, 4),             -- Normalized monetary OI respecting contract_size (PRD 7.5)
    bid_depth_10_usd NUMERIC(28, 4),              -- 10-level order-book bid depth (PRD 10.3)
    ask_depth_10_usd NUMERIC(28, 4),              -- 10-level order-book ask depth (PRD 10.3)
    spread_bps NUMERIC(10, 4),
    is_depth_subscribed BOOLEAN NOT NULL DEFAULT FALSE,
    is_orderbook_fresh BOOLEAN NOT NULL DEFAULT TRUE,
    passes_default_safety BOOLEAN NOT NULL,       -- Default $500K+ 24h Turnover (PRD 7.3)
    passes_default_turnover BOOLEAN NOT NULL,     -- Default $1M+ 24h Turnover (PRD 7.4)
    passes_default_oi BOOLEAN NOT NULL,           -- Default $1M+ OI (PRD 7.5)
    source VARCHAR(32) NOT NULL
        CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA'))
);

-- ============================================================================
-- 8. provider_health (PRD Sections 12, 14.1-14.10, 18.4, 18.10)
-- ============================================================================
CREATE TABLE IF NOT EXISTS provider_health (
    health_id BIGSERIAL PRIMARY KEY,
    provider VARCHAR(32) NOT NULL
        CHECK (provider IN ('MEXC', 'TIINGO', 'TWELVEDATA')),
    component VARCHAR(32) NOT NULL
        CHECK (component IN (
            'OVERALL',
            'REST',
            'PRICE_WS',
            'DEPTH_WS',
            'KLINE_1Y',
            'KLINE_6M',
            'KLINE_3M',
            'KLINE_M',
            'KLINE_W',
            'KLINE_D',
            'KLINE_4H'
        )),
    timeframe VARCHAR(4)
        CHECK (timeframe IS NULL OR timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    health_state VARCHAR(16) NOT NULL
        CHECK (health_state IN ('HEALTHY', 'DEGRADED', 'STALE', 'RECOVERING', 'UNAVAILABLE')),
    provider_session_id VARCHAR(128),             -- Session identity for duplicate/late rejection (PRD 16.4)
    last_usable_event_at TIMESTAMPTZ,
    reconnect_count INTEGER NOT NULL DEFAULT 0,
    error_reason TEXT,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================================
-- 9. data_quality_history (PRD Sections 12, 13.1, 15, 18.4, 18.10, 28)
-- ============================================================================
CREATE TABLE IF NOT EXISTS data_quality_history (
    quality_id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) REFERENCES instruments(instrument_id) ON DELETE RESTRICT, -- NULL indicates system/global scope
    timeframe VARCHAR(4)
        CHECK (timeframe IS NULL OR timeframe IN ('1Y', '6M', '3M', 'M', 'W', 'D', '4H')),
    quality_state VARCHAR(16) NOT NULL
        CHECK (quality_state IN ('FRESH', 'STALE', 'RECOVERING', 'DISCONNECTED', 'INVALID')),
    previous_quality_state VARCHAR(16)
        CHECK (previous_quality_state IS NULL OR previous_quality_state IN ('FRESH', 'STALE', 'RECOVERING', 'DISCONNECTED', 'INVALID')),
    source VARCHAR(32) NOT NULL
        CHECK (source IN ('MEXC', 'TIINGO', 'TWELVEDATA')),
    reason TEXT,
    reconciliation_status VARCHAR(32)
        CHECK (reconciliation_status IS NULL OR reconciliation_status IN ('PENDING', 'IN_PROGRESS', 'VERIFIED', 'FAILED')),
    transitioned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    resolved_at TIMESTAMPTZ
);

-- ============================================================================
-- TARGETED COMPOSITE INDEXES (PRD Section 18.12)
-- ============================================================================

-- 1. Candle retrieval & reference candle lookups
CREATE INDEX IF NOT EXISTS idx_candles_instrument_tf_open_desc
    ON candles (instrument_id, timeframe, candle_open_time DESC);

CREATE INDEX IF NOT EXISTS idx_candles_reference_lookup
    ON candles (instrument_id, timeframe, is_reference_candle)
    WHERE is_reference_candle = TRUE;

-- 2. Active event queries (scanner load, timeframe/market filtering, ranking)
CREATE INDEX IF NOT EXISTS idx_active_events_tf_market_ranking
    ON active_events (timeframe, market_type, scanner_relevance_score DESC, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_active_events_instrument_tf
    ON active_events (instrument_id, timeframe);

CREATE INDEX IF NOT EXISTS idx_active_events_lifecycle_status
    ON active_events (lifecycle_state, data_quality, detected_at DESC);

-- 3. Event history queries (chronological audit & Events page pagination/filtering)
CREATE INDEX IF NOT EXISTS idx_event_history_instrument_tf_detected_desc
    ON event_history (instrument_id, timeframe, detected_at DESC);

CREATE INDEX IF NOT EXISTS idx_event_history_market_type_detected_desc
    ON event_history (market_type, event_type, detected_at DESC);

-- 4. Cluster membership & active cluster lookups
CREATE INDEX IF NOT EXISTS idx_cluster_members_cluster_instrument_tf
    ON cluster_members (cluster_id, instrument_id, timeframe);

CREATE INDEX IF NOT EXISTS idx_cluster_members_event_lookup
    ON cluster_members (event_id, cluster_id);

CREATE INDEX IF NOT EXISTS idx_event_clusters_status_updated_desc
    ON event_clusters (cluster_status, updated_at DESC);

-- 5. Liquidity queries (latest snapshot per instrument & turnover ranking)
CREATE INDEX IF NOT EXISTS idx_liquidity_snapshots_instrument_time_desc
    ON liquidity_snapshots (instrument_id, snapshot_time DESC);

CREATE INDEX IF NOT EXISTS idx_liquidity_snapshots_time_turnover_desc
    ON liquidity_snapshots (snapshot_time DESC, turnover_24h_usd DESC);

-- 6. Timeframe / instrument & provider health lookups
CREATE INDEX IF NOT EXISTS idx_instruments_market_status
    ON instruments (market_type, status);

CREATE INDEX IF NOT EXISTS idx_instruments_mexc_symbol
    ON instruments (mexc_symbol)
    WHERE mexc_symbol IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_instruments_tiingo_symbol
    ON instruments (tiingo_symbol)
    WHERE tiingo_symbol IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_instruments_twelvedata_symbol
    ON instruments (twelvedata_symbol)
    WHERE twelvedata_symbol IS NOT NULL;

CREATE INDEX IF NOT EXISTS idx_provider_health_provider_component_time_desc
    ON provider_health (provider, component, recorded_at DESC);

CREATE INDEX IF NOT EXISTS idx_data_quality_history_instrument_tf_time_desc
    ON data_quality_history (instrument_id, timeframe, transitioned_at DESC);

-- ============================================================================
-- 10. candle_gaps (Reconciliation & Gap Tracking)
-- ============================================================================
CREATE TABLE IF NOT EXISTS candle_gaps (
    gap_id BIGSERIAL PRIMARY KEY,
    instrument_id VARCHAR(64) NOT NULL REFERENCES instruments(instrument_id) ON DELETE RESTRICT,
    timeframe VARCHAR(4) NOT NULL CHECK (timeframe IN ('4H', 'D', 'W', 'M')),
    gap_start_open_time TIMESTAMPTZ NOT NULL,
    gap_end_open_time TIMESTAMPTZ NOT NULL,
    missing_candle_count INTEGER NOT NULL CHECK (missing_candle_count > 0),
    status VARCHAR(16) NOT NULL DEFAULT 'OPEN'
        CHECK (status IN ('OPEN', 'REPAIRED', 'UNRECOVERABLE')),
    detected_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_attempt_at TIMESTAMPTZ,
    last_attempt_exchange VARCHAR(16)
        CHECK (last_attempt_exchange IS NULL OR last_attempt_exchange IN ('MEXC')),
    repair_attempt_count INTEGER NOT NULL DEFAULT 0 CHECK (repair_attempt_count >= 0),
    repaired_at TIMESTAMPTZ,
    repair_source VARCHAR(32)
        CHECK (repair_source IS NULL OR repair_source IN ('MEXC')),
    notes TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_candle_gaps_inst_tf_start UNIQUE (instrument_id, timeframe, gap_start_open_time),
    CONSTRAINT chk_candle_gaps_open_times CHECK (gap_end_open_time >= gap_start_open_time)
);

CREATE INDEX IF NOT EXISTS idx_candle_gaps_status_timeframe
    ON candle_gaps (status, timeframe);

CREATE INDEX IF NOT EXISTS idx_candle_gaps_instrument_timeframe
    ON candle_gaps (instrument_id, timeframe);

-- ============================================================================
-- 11. scanner_settings
-- ============================================================================
CREATE TABLE IF NOT EXISTS scanner_settings (
    setting_id INT PRIMARY KEY DEFAULT 1 CHECK (setting_id = 1),
    liquidity_threshold NUMERIC CHECK (liquidity_threshold IS NULL OR liquidity_threshold > 0),
    oi_threshold NUMERIC CHECK (oi_threshold IS NULL OR oi_threshold > 0),
    turnover_threshold NUMERIC CHECK (turnover_threshold IS NULL OR turnover_threshold > 0),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
