# HTF HL Scanner: MVP (single source of truth)

Old PRD, roadmap.md and DECISIONS.md are IGNORED. Only this file guides the build.
Marker key: LOCKED = confirmed by the user. OPEN = unconfirmed. UNVERIFIED = not proven in code or docs.

## 1. Purpose (LOCKED)
Show live HTF high/low cross events in a table. One user (the owner), no login, no alerts.

## 2. Scope (LOCKED)
- Market: MEXC futures only.
- Remove all Binance code (feeds, REST, exchange-info, failover, diagnostics). Leave DB columns untouched.
- Keep the stack: Node (Express, ws, pg), React/TS/Vite, Neon Postgres.
- Out of scope: Binance, forex, clusters, trend arrows/% and drawer baselines, alerts, login, off-cap Liquidity refresh, the old catch-up path (replaced by scan-time rebuild).

## 3. Timeframes and reference candle (LOCKED)
- Timeframes: 4H, D, W, M, 3M, 6M, 1Y.
- Reference candle = the fully completed previous candle on that timeframe. Its High and Low are the tracked levels.
- MEXC native intervals: Hour4, Day1, Week1, Month1. 3M, 6M and 1Y are NOT native: derive them from Month1.
- 3M/6M/1Y align to the UTC calendar: quarters start Jan/Apr/Jul/Oct, halves start Jan/Jul, year = calendar year.
- UNVERIFIED: that MEXC monthly candles start at UTC midnight. Check one candle timestamp first.
- Symbols with no reference candle are skipped (not counted as failures).

## 4. Event types (LOCKED)
Strict comparison (> and <) everywhere.
- Crossed: the current candle (still open) has gone beyond the reference High or Low.
- Break: the candle closed beyond the reference level (close > ref High, or close < ref Low).
- Sweep: the candle wicked beyond the reference level but closed at or inside it.
- When a timeframe's candle closes, an open Crossed event resolves to Break or Sweep.
- A Break/Sweep event stays as it is until the new current candle (same timeframe) crosses the reference High or Low. (Interpretation of the user's answer: the new reference is the candle that just closed. Confirm.)

## 5. Status and Age (LOCKED)
- Status = Above or Below the reference level. It flips when price returns across the level.
- Age = time of the FIRST cross after the reference candle closed. It never resets when Status flips.
- Age precision = 1 minute (start of the Min1 candle where the level first broke).
- Age is rebuilt from MEXC candle history on every Scan, so it is accurate after sleep or restart.
- Method: refresh only expired reference candles; read the current candle's high/low/close; drill down (Week1/Day1 -> Hour4 -> Min60 -> Min1) only for symbols that crossed.
- UNVERIFIED: whether MEXC candle highs/lows use last-trade price. Check one known cross against the MEXC chart.
- Rate limit: 20 kline requests per 2 s, max 2000 points per request. Use start/end parameters.

## 6. Filters (partly OPEN)
- Metrics: Liquidity, OI, Turnover. Default 100,000 each (LOCKED).
- All three thresholds must be set; Scan is blocked otherwise (LOCKED earlier).
- OPEN: qualification rule. All three >= threshold (AND), or any one (OR)? Presets: filter or sort?

## 7. Scan (LOCKED)
- Scan button. One scan at a time (409). No auto-retry. Result line auto-hides after 10 s.
- Target scan time: 2 minutes or less. Cache reference candles in Neon; first scan after an empty DB is slower and shows progress.
- Liquidity is fetched at scan time (UNVERIFIED, not yet audited).

## 8. Live mode (LOCKED design)
- After a Scan, one MEXC ticker stream turns on. No depth, kline or Binance sockets, no timers.
- The server compares ticks to cached reference levels in memory and sends the browser only changes (Above/Below flips, new crosses). No DB write per tick.
- Pauses when the tab is hidden; auto-stops after about 30 minutes without interaction; visible Live indicator.
- Fallback if too heavy: subscribe only to crossed symbols and those within a few percent of a level.

## 9. Data usage (LOCKED)
- Zero idle traffic: no sockets or timers at startup.
- Remove the 30 s SELECT 1 keepalive (keeps Neon awake and burns free compute hours).
- Measure with Windows Settings > Network & internet > Data usage (node.exe), idle 10 min, then one scan.

## 10. Hosting (LOCKED)
- Now: run on the owner's PC.
- Later: Render free (non-US region) + Neon; benchmark one cold scan. Fallback: Google Cloud Run (instance-based billing).
- Prove MEXC reachability from the host with one ping before deploying anything else.

## 11. Build order
1. Remove Binance; scan-only startup (collector gated off).
2. Scan-time cross detection, Break/Sweep, true Age.
3. Status and UI wiring; live mode.
4. Deploy.

## 12. Rules
- Evidence: raw output with file:line, otherwise UNVERIFIED.
- Confirm with the user after each phase before locking.
