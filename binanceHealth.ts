import type { BinanceFormingCandle } from './binanceKlines';
import type { BinanceConnectionStatus } from './binanceWs';
import type { BinanceDepthBook, BinancePriceTicker } from './binanceWs';

export const BINANCE_HEALTH_ROW_DEFINITIONS = [
  { component: 'REST', timeframe: null },
  { component: 'PRICE_WS', timeframe: null },
  { component: 'DEPTH_WS', timeframe: null },
  { component: 'KLINE_4H', timeframe: '4H' },
  { component: 'KLINE_D', timeframe: 'D' },
  { component: 'KLINE_W', timeframe: 'W' },
  { component: 'KLINE_M', timeframe: 'M' },
  { component: 'KLINE_3M', timeframe: '3M' },
  { component: 'KLINE_6M', timeframe: '6M' },
  { component: 'KLINE_1Y', timeframe: '1Y' },
] as const;

export type BinanceHealthComponent = typeof BINANCE_HEALTH_ROW_DEFINITIONS[number]['component'];
export type BinanceHealthState = 'HEALTHY' | 'DEGRADED' | 'UNAVAILABLE';

export interface BinanceHealthRow {
  health_id: string;
  provider: 'BINANCE';
  component: BinanceHealthComponent;
  timeframe: string | null;
  health_state: BinanceHealthState;
  is_primary_active: boolean;
  is_fallback_active: boolean;
  provider_session_id: string | null;
  last_usable_event_at: string | null;
  reconnect_count: number;
  error_reason: string | null;
  recorded_at: string;
}

export interface BinanceHealthRowSeed {
  provider: 'BINANCE';
  component: BinanceHealthComponent;
  timeframe: string | null;
  health_state: BinanceHealthState;
  reconnect_count: number;
  error_reason: string | null;
  last_usable_event_at: string | null;
}

export interface BinanceHealthRowUpdate {
  health_state: BinanceHealthState;
  reconnect_count: number;
  error_reason: string | null;
  last_usable_event_at: string | null;
}

export interface BinanceHealthPersistence {
  findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null>;
  insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow>;
  update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow>;
  updateActivationFlags(healthId: string, isPrimaryActive: boolean, isFallbackActive: boolean): Promise<BinanceHealthRow>;
}

/** SQL adapter; the writer stays OFF until explicitly activated by the caller. */
export class SqlBinanceHealthPersistence implements BinanceHealthPersistence {
  constructor(private readonly db: {
    query<T = Record<string, unknown>>(sql: string, values?: unknown[]): Promise<{ rows: T[] }>;
  }) {}

  async findLatest(component: BinanceHealthComponent): Promise<BinanceHealthRow | null> {
    const result = await this.db.query<BinanceHealthRow>(
      `SELECT health_id, provider, component, timeframe, health_state,
              is_primary_active, is_fallback_active, provider_session_id,
              last_usable_event_at, reconnect_count, error_reason, recorded_at
       FROM provider_health
       WHERE provider = 'BINANCE' AND component = $1
       ORDER BY recorded_at DESC
       LIMIT 1`,
      [component],
    );
    return result.rows[0] ?? null;
  }

  async insert(seed: BinanceHealthRowSeed): Promise<BinanceHealthRow> {
    const result = await this.db.query<BinanceHealthRow>(
      `INSERT INTO provider_health (
         provider, component, timeframe, health_state, reconnect_count,
         error_reason, last_usable_event_at
       ) VALUES ($1, $2, $3, $4, $5, $6, $7)
       RETURNING health_id, provider, component, timeframe, health_state,
                 is_primary_active, is_fallback_active, provider_session_id,
                 last_usable_event_at, reconnect_count, error_reason, recorded_at`,
      [seed.provider, seed.component, seed.timeframe, seed.health_state,
        seed.reconnect_count, seed.error_reason, seed.last_usable_event_at],
    );
    const row = result.rows[0];
    if (!row) throw new Error(`BINANCE provider_health insert returned no row for ${seed.component}`);
    return row;
  }

  async update(healthId: string, update: BinanceHealthRowUpdate): Promise<BinanceHealthRow> {
    const result = await this.db.query<BinanceHealthRow>(
      `UPDATE provider_health
       SET health_state = $2, reconnect_count = $3, error_reason = $4,
           last_usable_event_at = $5, recorded_at = NOW()
       WHERE health_id = $1
       RETURNING health_id, provider, component, timeframe, health_state,
                 is_primary_active, is_fallback_active, provider_session_id,
                 last_usable_event_at, reconnect_count, error_reason, recorded_at`,
      [healthId, update.health_state, update.reconnect_count, update.error_reason,
        update.last_usable_event_at],
    );
    const row = result.rows[0];
    if (!row) throw new Error(`BINANCE provider_health update found no row ${healthId}`);
    return row;
  }

  async updateActivationFlags(
    healthId: string,
    isPrimaryActive: boolean,
    isFallbackActive: boolean,
  ): Promise<BinanceHealthRow> {
    const result = await this.db.query<BinanceHealthRow>(
      `UPDATE provider_health
       SET is_primary_active = $2, is_fallback_active = $3, recorded_at = NOW()
       WHERE health_id = $1 AND provider = 'BINANCE'
       RETURNING health_id, provider, component, timeframe, health_state,
                 is_primary_active, is_fallback_active, provider_session_id,
                 last_usable_event_at, reconnect_count, error_reason, recorded_at`,
      [healthId, isPrimaryActive, isFallbackActive],
    );
    const row = result.rows[0];
    if (!row) throw new Error(`BINANCE provider_health flag update found no row ${healthId}`);
    return row;
  }
}

export interface BinanceHealthObservation {
  reconnectCount?: number;
  errorReason?: string | null;
  lastUsableEventAt?: Date | string | null;
}

/**
 * Writes BINANCE provider_health rows only after activation. Reuses the MEXC
 * component/timeframe keys while leaving primary/fallback flags at DB defaults.
 */
export class BinanceProviderHealthWriter {
  private active = false;
  private activation: Promise<void> | null = null;
  private readonly rows = new Map<BinanceHealthComponent, BinanceHealthRow>();
  private readonly pending = new Map<BinanceHealthComponent, Promise<void>>();

  constructor(private readonly persistence: BinanceHealthPersistence) {}

  get isActive(): boolean { return this.active; }

  activate(): Promise<void> {
    if (this.active) return Promise.resolve();
    if (this.activation) return this.activation;
    this.activation = (async () => {
      for (const definition of BINANCE_HEALTH_ROW_DEFINITIONS) {
        const component = definition.component;
        const existing = await this.persistence.findLatest(component);
        const row = existing ?? await this.persistence.insert({
          provider: 'BINANCE',
          component,
          timeframe: definition.timeframe,
          health_state: 'UNAVAILABLE',
          reconnect_count: 0,
          error_reason: null,
          last_usable_event_at: null,
        });
        this.rows.set(component, row);
      }
      this.active = true;
    })().finally(() => { this.activation = null; });
    return this.activation;
  }

  deactivate(): void { this.active = false; }

  async setActivationFlags(isPrimaryActive: boolean, isFallbackActive: boolean): Promise<void> {
    if (!this.active) return;
    for (const definition of BINANCE_HEALTH_ROW_DEFINITIONS) {
      const row = this.rows.get(definition.component);
      if (!row || (row.is_primary_active === isPrimaryActive && row.is_fallback_active === isFallbackActive)) continue;
      const updated = await this.persistence.updateActivationFlags(
        row.health_id,
        isPrimaryActive,
        isFallbackActive,
      );
      this.rows.set(definition.component, updated);
    }
  }

  reportComponent(
    component: BinanceHealthComponent,
    healthState: BinanceHealthState,
    observation: BinanceHealthObservation = {},
  ): Promise<void> {
    if (!this.active) return Promise.resolve();
    if (component === 'KLINE_M') {
      return this.enqueue(component, async () => {
        await this.reportOne(component, healthState, observation);
        for (const derived of ['KLINE_3M', 'KLINE_6M', 'KLINE_1Y'] as const) {
          await this.reportOne(derived, healthState, observation);
        }
      });
    }
    return this.enqueue(component, () => this.reportOne(component, healthState, observation));
  }

  observeManagerState(
    component: BinanceHealthComponent,
    status: Pick<BinanceConnectionStatus, 'health' | 'consecutiveFailures' | 'reconnectCount' | 'lastError'>,
  ): Promise<void> {
    if (status.consecutiveFailures >= 5 || status.health === 'UNAVAILABLE') {
      return this.reportComponent(component, 'UNAVAILABLE', {
        reconnectCount: status.reconnectCount,
        errorReason: status.lastError,
      });
    }
    if (status.health === 'CONNECTED') {
      return this.reportComponent(component, 'HEALTHY', {
        reconnectCount: status.reconnectCount,
        errorReason: null,
      });
    }
    return Promise.resolve();
  }

  observeKlineState(candle: Pick<BinanceFormingCandle, 'timeframe' | 'quality' | 'updatedAtIso'>): Promise<void> {
    const component = `KLINE_${candle.timeframe}` as BinanceHealthComponent;
    if (!this.rows.has(component)) return Promise.resolve();
    return this.reportComponent(component, candle.quality, { lastUsableEventAt: candle.updatedAtIso });
  }

  observePriceState(ticker: Pick<BinancePriceTicker, 'quality' | 'updatedAtIso'>): Promise<void> {
    return this.reportComponent('PRICE_WS', ticker.quality, { lastUsableEventAt: ticker.updatedAtIso });
  }

  observeDepthState(book: Pick<BinanceDepthBook, 'quality' | 'updatedAtMs'>): Promise<void> {
    return this.reportComponent('DEPTH_WS', book.quality, {
      ...(book.quality === 'HEALTHY' ? { lastUsableEventAt: new Date(book.updatedAtMs) } : {}),
    });
  }

  observeRestState(healthState: BinanceHealthState, observation: BinanceHealthObservation = {}): Promise<void> {
    return this.reportComponent('REST', healthState, observation);
  }

  private enqueue(component: BinanceHealthComponent, action: () => Promise<void>): Promise<void> {
    const previous = this.pending.get(component) ?? Promise.resolve();
    const next = previous.then(action);
    this.pending.set(component, next);
    return next.finally(() => {
      if (this.pending.get(component) === next) this.pending.delete(component);
    });
  }

  private async reportOne(
    component: BinanceHealthComponent,
    healthState: BinanceHealthState,
    observation: BinanceHealthObservation,
  ): Promise<void> {
    if (!this.active) return;
    const row = this.rows.get(component);
    if (!row) return;
    const reconnectCount = observation.reconnectCount ?? row.reconnect_count;
    const errorReason = observation.errorReason === undefined ? row.error_reason : observation.errorReason;
    const lastUsableEventAt = observation.lastUsableEventAt === undefined
      ? row.last_usable_event_at
      : observation.lastUsableEventAt instanceof Date
        ? observation.lastUsableEventAt.toISOString()
        : observation.lastUsableEventAt;
    const stateChanged = row.health_state !== healthState;
    const counterChanged = row.reconnect_count !== reconnectCount;
    row.error_reason = errorReason;
    row.last_usable_event_at = lastUsableEventAt;
    if (!stateChanged && !counterChanged) return;
    const updated = await this.persistence.update(row.health_id, {
      health_state: healthState,
      reconnect_count: reconnectCount,
      error_reason: errorReason,
      last_usable_event_at: lastUsableEventAt,
    });
    this.rows.set(component, updated);
  }
}
