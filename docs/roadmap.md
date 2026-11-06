# HTF HL Scanner roadmap

## Execution rule

Codex works one phase at a time. After the phase gate, Codex replies with the validation report and STOPS. The next phase starts only when the user says so. Only the user marks a phase VERIFIED or LOCKED. Codex may mark implementation CODE-DONE, but must not mark VERIFIED or LOCKED.

Each task is `ID | goal | files | verification (exact command + expected raw output) | runner | depends on | docs/MVP.md cite`. Run only the listed verification after implementation. Commands are PowerShell from the repository root unless stated otherwise. An expected output containing `<...>` means that value is variable; the literal prefix/suffix and successful exit status are expected.

## Phase 1 — MVP-1c close-out and idle traffic

Status: [x] VERIFIED — user-reported: tsc 0, Vite build 0, Neon check found 0 Binance columns or CHECK constraints.

1. `MVP-1c-1 | Remove the 30-second collector-lock SELECT 1 keepalive. | server.ts:8429-8436 | Verify: git grep -n -E "collectorLockKeepaliveInterval|COLLECTOR_LOCK_KEEPALIVE_INTERVAL_MS|Keepalive SELECT 1" -- server.ts; expected: NO_MATCHES (or evidence only for unrelated names, reviewed and reported). | Runner: Codex | Depends on: none | docs/MVP.md:56-59`
   - Exact command: `$m = git grep -n -E "collectorLockKeepaliveInterval|COLLECTOR_LOCK_KEEPALIVE_INTERVAL_MS|Keepalive SELECT 1" -- server.ts; if ($LASTEXITCODE -eq 1) { 'NO_MATCHES' } else { $m }`
   - Expected raw output: `NO_MATCHES`.
2. `MVP-1c-2 | Remove the temporary /api/v1/_test/* probe routes and their probe-only WebSockets. | server.ts:11009-11666, 11977-12935 | Verify: $m = git grep -n -E "api/v1/_test/|runStep56KlineProbeSuite|runStep56KlineProbe2" -- server.ts; expected: NO_MATCHES. | Runner: Codex | Depends on: none | docs/MVP.md:56-59`
   - Exact command: `$m = git grep -n -E "api/v1/_test/|runStep56KlineProbeSuite|runStep56KlineProbe2" -- server.ts; if ($LASTEXITCODE -eq 1) { 'NO_MATCHES' } else { $m }`
   - Expected raw output: `NO_MATCHES`.
3. `MVP-1c-3 | Record the bootstrapCollector call sites and effective default gate; check runtime environment injection before enabling the collector. | server.ts:8382-8385, 8295-8300, 14107-14113; .env | Verify: git grep -n -E "bootstrapCollector\\(|COLLECTOR_ENABLED" -- server.ts; expected: call-site lines and the gate at 8383. Also run the .env-only check below; expected in this checkout: .env:COLLECTOR_ENABLED absent. | Runner: Codex for repository and .env inspection; user for service/IDE process environment | Depends on: none | docs/MVP.md:56-59, 66-70`
   - Exact command: `git grep -n -E "bootstrapCollector\\(|COLLECTOR_ENABLED" -- server.ts`
   - Expected raw output includes `server.ts:8383` (gate), `server.ts:8298` (lock recovery), and `server.ts:14109` (server startup).
   - Exact .env command: `$p='.env'; if (Test-Path -LiteralPath $p) { $m=Select-String -LiteralPath $p -Pattern '^\s*COLLECTOR_ENABLED\s*='; if ($m) { $m | ForEach-Object { '{0}:{1}:{2}' -f $p,$_.LineNumber,$_.Line } } else { '.env:COLLECTOR_ENABLED absent' } } else { '.env absent' }`
   - Expected raw output in this checkout: `.env:COLLECTOR_ENABLED absent`. This does not establish the environment inherited by an already-running or externally launched Node process.
4. `MVP-1c-4 | Measure node.exe network usage while idle and after one scan; record the measured values. | no repository files; Windows Settings > Network & internet > Data usage | Verify: user records the node.exe reading after 10 idle minutes and after one scan; expected: two user-reported readings, no fixed numeric value specified by MVP. | Runner: user | Depends on: MVP-1c-1, MVP-1c-2, MVP-1c-3 | docs/MVP.md:56-59`
   - Exact command: none (Windows Settings measurement).
   - Expected raw output: user-supplied node.exe usage readings for idle 10 min and one scan.

### PHASE GATE — Codex-run checks

- `git grep -n -E "collectorLockKeepaliveInterval|COLLECTOR_LOCK_KEEPALIVE_INTERVAL_MS|Keepalive SELECT 1" -- server.ts` returns no matches.
- `git grep -n -E "api/v1/_test/|runStep56KlineProbeSuite|runStep56KlineProbe2" -- server.ts` returns no matches.
- `git grep -n -E "bootstrapCollector\\(|COLLECTOR_ENABLED" -- server.ts` shows the gate and all call sites; the effective process environment is reported separately by the user.

## Phase 2 — MEXC-only, scan-only startup

Status: [x] VERIFIED — user-confirmed; Binance database columns were dropped by user via `db/migrations/drop_binance.sql` on Neon.

1. `MVP-2-1 | Remove Binance feeds, REST, exchange-info, failover, and diagnostics; user has dropped all Binance DB columns using db/migrations/drop_binance.sql on Neon. | server.ts, src/**, package.json and directly referenced source/config files; db/migrations/drop_binance.sql | Verify: $m = git grep -n -i "binance" -- server.ts src package.json; expected: NO_MATCHES (review any documentation-only or historical references separately). | Runner: Codex | Depends on: Phase 1 | docs/MVP.md:9-13, 66-68` — CODE-DONE; Phase 2 user-VERIFIED.
   - Exact command: `$m = git grep -n -i "binance" -- server.ts src package.json; if ($LASTEXITCODE -eq 1) { 'NO_MATCHES' } else { $m }`
   - Expected raw output: `NO_MATCHES` for the specified runtime/build scope.
2. `MVP-2-2 | Ensure startup is scan-only and all collector sockets/timers stay behind the explicit COLLECTOR_ENABLED gate. | server.ts | Verify: git grep -n -E "COLLECTOR_ENABLED|connectMexc(Price|Depth|Kline)Ws|setInterval|new WebSocket" -- server.ts; expected: startup gate before collector boot and no ungated collector startup path. | Runner: Codex | Depends on: MVP-1c-3 | docs/MVP.md:50-59, 66-68` — CODE-DONE; verification UNVERIFIED (collector gate lines printed; user has not marked it verified).
   - Exact command: `git grep -n -E "COLLECTOR_ENABLED|connectMexc(Price|Depth|Kline)Ws|setInterval|new WebSocket" -- server.ts`
   - Expected raw output: line-numbered matches, with collector-started sockets and timers called only from the gated collector bootstrap path; report any unmatched call path explicitly.
3. `MVP-2-3 | Verify whether MEXC Month1 candle timestamps start at UTC midnight before relying on derived calendar candles. | MEXC public kline endpoint; no repository file | Verify: run the command below and inspect the latest returned Month1 candle time; expected: timestamp is the first day of a month at 00:00:00Z, or record the observed mismatch. | Runner: user (MEXC fetch); Codex supplies comparison | Depends on: MVP-2-2 | docs/MVP.md:18-20` — USER-VERIFIED (BTC_USDT latest Month1 candle: `1793491200` = `2026-11-01T00:00:00Z`); CODE-DONE (no code change; verification task complete).
   - Exact command: `$r = Invoke-RestMethod 'https://contract.mexc.com/api/v1/contract/kline/BTC_USDT?interval=Month1'; if ($r.success -ne $true) { throw ($r | ConvertTo-Json -Compress) }; $i = $r.data.time.Count - 1; [pscustomobject]@{ interval='Month1'; time=$r.data.time[$i]; utc=[DateTimeOffset]::FromUnixTimeSeconds([long]$r.data.time[$i]).UtcDateTime.ToString('yyyy-MM-ddTHH:mm:ssZ') } | ConvertTo-Json -Compress`
   - Expected raw output: `{"interval":"Month1","time":<unix-seconds>,"utc":"YYYY-MM-01T00:00:00Z"}`. Observed: `{"interval":"Month1","time":1793491200,"utc":"2026-11-01T00:00:00Z"}`.
   - Endpoint reference: [MEXC Get Candlestick Data](https://www.mexc.com/api-docs/futures/market-endpoints/get-candlestick-data) (Month1, `start`/`end` seconds, response `time`).

### PHASE GATE — Codex-run checks

- Runtime-source grep confirms no Binance code in the specified runtime/build scope.
- Static call-path review confirms the collector remains explicitly gated and no socket/timer starts outside the collector path.
- Monthly timestamp result is supplied by the user before any behavior depending on UTC-midnight alignment is locked.

#### Phase 2 validation report

- MVP-2-1: user-VERIFIED as part of Phase 2 close-out; all Binance DB columns were dropped by the user via `db/migrations/drop_binance.sql` on Neon.
- MVP-2-2: CODE-DONE; verification remains UNVERIFIED as directed. Environment gate: `server.ts:8383-8385`; collector becomes active after the lock at `server.ts:8402-8409`; MEXC feed connections start at `server.ts:8507-8509`; the Depth, Price, and K-line connection functions guard on `collectorActive` at `server.ts:1585-1587`, `server.ts:4064-4066`, and `server.ts:5308-5310`. K-line pacer checks the same gate at `server.ts:4646-4648`. Test probe sockets at `server.ts:11061`, `server.ts:12050`, and `server.ts:12205` are request-triggered test routes, not collector startup connections.
- MVP-2-3: USER-VERIFIED — BTC_USDT Month1 time `1793491200` = `2026-11-01T00:00:00Z`.
- User confirmed Phase 2 VERIFIED; Phase 4 reachability checks remain for their later phase.

## Phase 3 — Scan-time detection, Break/Sweep, and true Age

Status: [x] CODE-DONE — Codex implementation complete; user scan/chart verification pending.

1. `MVP-3-1 | Refresh only expired reference candles, cache them in Neon, and skip symbols without a reference candle. | server.ts, DB query/schema files if required | Verify: inspect the scan path and run the focused scan verification; expected: expired references refreshed, cached references reused, and no-reference symbols skipped without incrementing failures. | Runner: Codex for source inspection; user for server/SQL-backed scan | Depends on: Phase 2 | docs/MVP.md:15-21, 35-38, 45-48, 66-68` — CODE-DONE.
   - Exact command: `git grep -n -E "reference candle|reference_candle|expired|scan" -- server.ts`
   - Expected raw output: line-numbered scan-path evidence; observed scan behavior and database results are user-run.
2. `MVP-3-2 | Implement strict crossed, Break, and Sweep classification and resolve open Crossed events when the timeframe candle closes; a Break/Sweep stays until the new current candle crosses the new reference candle's High or Low. | server.ts, src/events/eventLogic.ts, src/store/liveEventState.ts | Verify: run focused event cases at equality, beyond-high, beyond-low, wick-through-and-close-inside, candle close, and next-reference crossing; expected: strict >/< outcomes, correct Break/Sweep persistence until the new reference is crossed. | Runner: Codex for source review; user for server/data-backed cases | Depends on: MVP-3-1 | docs/MVP.md:23-29; user-confirmed Q-2` — CODE-DONE (existing implementation inspected: strict comparison; close resolves active Crossed into event_history; API returns latest history; live reducer retains resolved Break/Sweep until superseded by a new event).
   - Exact command: `git grep -n -E "Crossed|Break|Sweep|refHigh|refLow" -- server.ts`
   - Expected raw output: matching implementation lines; case outcomes supplied by the user-run focused verification.
3. `MVP-3-3 | Rebuild Age from MEXC candle history at one-minute precision on every Scan, drilling down only for crossed symbols. | server.ts | Verify: run one scan with a known cross and compare Age to the start of its Min1 candle; expected: matching minute and no reset after a status flip. | Runner: user (server and MEXC data) | Depends on: MVP-3-1, MVP-3-2 | docs/MVP.md:31-38; user-approved interval ladder` — CODE-DONE (MEXC interval drill-down implemented; user-run scan verification pending).
   - Candidate-cross interval ladder (user-approved): 4H: Min60 -> Min1; D: Hour4 -> Min60 -> Min1; W: Day1 -> Hour4 -> Min60 -> Min1; M/3M/6M/1Y: Day1 from the period start (reference from Month1) -> Hour4 -> Min60 -> Min1. Fetch Min1 only for symbols that actually crossed.
   - Exact command: `npm start` then trigger Scan in the browser; verify one known-cross symbol and compare Age with its returned Min1 candle open timestamp.
   - Expected raw output: scan result plus the matching Min1 candle timestamp.
 4. `MVP-3-4 | Change threshold qualification SQL from OR to AND: Liquidity, OI, and Turnover must each meet their own minimum; each accepts a preset or custom value and an unset value defaults to 100,000. | server.ts:516-529 and threshold UI/service source | Verify: git grep -n -E "liquidity_threshold|oi_threshold|turnover_threshold" -- server.ts src; expected: all three >= comparisons joined by AND, with NULL defaulting to 100,000. | Runner: Codex for source; user for focused UI/scan behavior | Depends on: Phase 2 | docs/MVP.md:40-43; user decision in this roadmap` — CODE-DONE.
   - Exact command: `git grep -n -E "liquidity_threshold|oi_threshold|turnover_threshold" -- server.ts src`
   - Expected raw output: matching threshold query/UI lines showing all three comparisons joined by AND and NULL thresholds defaulting to 100,000; user verifies metric minima in the focused UI/scan flow.
 5. `MVP-3-5 | Compare MEXC candle high/low data with one known cross on the MEXC chart to determine whether candle extrema use last-trade price. | MEXC public kline endpoint and MEXC chart; no repository file | Verify: run the command below for the chart candle's symbol, interval, and open time; compare returned `high`/`low` with chart values and record match/mismatch. | Runner: user (MEXC fetch/chart); Codex supplies command and expected fields | Depends on: MVP-3-2 | docs/MVP.md:35-38` — CODE-DONE (source task complete; user performs chart comparison).
   - User steps: identify a known cross and record its MEXC symbol, interval, and candle open time; open that same candle on the MEXC chart and record chart High/Low; replace `$symbol`, `$interval`, `$start`, and `$end` below (`$start` is candle open time in Unix seconds; `$end` is start plus interval seconds); run the command in PowerShell; compare API `high`/`low` with chart High/Low and report which fields match.
   - Exact command (Hour4 example values; replace with the known chart candle): `$symbol='BTC_USDT'; $interval='Hour4'; $start=1761868800; $end=1761883200; $r=Invoke-RestMethod "https://contract.mexc.com/api/v1/contract/kline/$symbol?interval=$interval&start=$start&end=$end"; if($r.success -ne $true){throw ($r|ConvertTo-Json -Compress)}; [pscustomobject]@{symbol=$symbol;interval=$interval;time=$r.data.time;high=$r.data.high;low=$r.data.low;realHigh=$r.data.realHigh;realLow=$r.data.realLow}|ConvertTo-Json -Compress`
   - Expected raw output: JSON with `success=true`, `code=0`, and the selected candle's `time`, `high`, `low`, `realHigh`, and `realLow` arrays. Compare `high`/`low` against the same MEXC chart candle; report which fields agree.
   - Endpoint reference: [MEXC Get Candlestick Data](https://www.mexc.com/api-docs/futures/market-endpoints/get-candlestick-data).
 6. `MVP-3-6 | Show the first-scan progress line as “Stage: n of N symbols, elapsed mm:ss” for contracts, candles, and Min1 drill-down. | server.ts, src/** | Verify: with an empty database, perform one scan; expected: the exact progress-line format appears for stages `contracts`, `candles`, and `Min1 drill-down`, with n/N and elapsed mm:ss updated. | Runner: user (server, database, browser); Codex for source review | Depends on: MVP-3-1 | docs/MVP.md:45-48; user answer Q-9` — CODE-DONE (source implemented; scan/UI verification pending).
   - Exact command: `npm start` (then trigger Scan in the browser against an empty database).
   - Expected raw output/UI line: `Stage: <stage>, n of N symbols, elapsed mm:ss`; stage names in order: `contracts`, `candles`, `Min1 drill-down`.
8. `MVP-3-SCAN-FRESH-DATA-IMPL | Scan-local contract, ticker, and depth REST data; fail-closed contract exclusion; OI/Turnover then Liquidity thresholds; 3-minute process depth cache and capped 4/s depth fetch stage; expose per-symbol liquidity status and progress. | server.ts | Verify: source review and TypeScript check; user verifies a live Scan. | Depends on: Phase 3 Age logic | docs/MVP.md: Scan` — CODE-DONE (live Scan verification pending).
7. `MVP-3-7 | Count Scan-triggered MEXC REST requests by interval and time one cold Scan against the two-minute target. | server.ts | Verify: user runs one cold Scan; expected: per-interval request counts, total requests, and total elapsed seconds, with whether elapsed time is <=120 seconds. Count only Scan-triggered MEXC REST requests; exclude WebSocket and background traffic. | Runner: Codex for instrumentation; user runs Scan | Depends on: MVP-3-3, MVP-3-6 | docs/MVP.md:38, 45-48; user-approved request-count scope` — CODE-DONE (source implemented; user cold-scan output pending).
   - Expected raw output: `Cold scan: Min1=<count> Min60=<count> Hour4=<count> Day1=<count> Week1=<count> Month1=<count> total_requests=<count> elapsed_seconds=<seconds> target_120s=<YES|NO>`.
   - Command: `npm start` then trigger one cold Scan in the browser and copy the `[Scanner] Cold scan:` line from the server output. This is user-run; Codex must not start the server.

#### MVP-3-7 request-count decision (user-approved)

- Count only MEXC REST requests triggered by a Scan. Exclude WebSocket requests and background traffic.

### PHASE GATE — Codex-run checks

- Static source review shows strict comparisons, scan-time reference refresh/cache use, and Age reconstruction at Min1 precision.
- Threshold SQL uses the resolved AND rule and NULL defaults; preset/custom minimums are independent, and no metric/preset-sort work is in MVP (`server.ts:522-529`; roadmap threshold decisions below).
- MEXC timestamp and price-source checks are supplied by the user where the implementation depends on them.
- First-scan progress reports all three resolved stages and the required line format (docs/MVP.md:45-48; Q-9).
- Cold-scan instrumentation reports Scan-triggered MEXC REST counts per interval and total elapsed time against 120 seconds (MVP-3-7).

#### Phase 3 validation report

- Codex check: `npx tsc --noEmit` — exit 0.
- Static source evidence: threshold qualification helper `server.ts:523-530`; SQL AND/defaults `server.ts:534-540`; progress stages `server.ts:8846-8909,9021-9041`; progress route `server.ts:9395-9402`; Scan-only REST accounting `server.ts:28-36,2204,2348,9424-9437`; dashboard line `src/pages/ScannerDashboard.tsx:156-170`.
- User checks required: MVP-3-5 follow the PowerShell/chart steps above; MVP-3-6 run `npm start`, trigger one Scan with an empty database, and report all three displayed stages; MVP-3-7 run `npm start`, trigger one cold Scan, and paste the `[Scanner] Cold scan: Min1=<n> Min60=<n> Hour4=<n> Day1=<n> Week1=<n> Month1=<n> total_requests=<n> elapsed_seconds=<seconds> target_120s=<YES|NO>` server output. Codex did not start the server or run SQL/Vite build.

#### Phase 3 threshold decisions (user-confirmed)

- Liquidity, OI, and Turnover each have an independent minimum, selected as a preset (including values such as 500k, 5M, or 10M) or entered as a custom value.
- An unset metric minimum defaults to 100,000.
- A symbol qualifies only when all three metrics meet their own minimums (AND).
- These decisions replace the earlier rules that all three thresholds must be set before Scan and that presets only sort displayed symbols. Metric sorting is outside the MVP.

## Phase 4 — Status, UI wiring, and live mode

Status: [ ] TODO

1. `MVP-4-1 | Wire Above/Below status and keep Age tied to the first cross after reference close, including status flips. | server.ts, src/** | Verify: inspect the status transition path and run focused flip cases; expected: status flips on return across the level while Age remains unchanged. | Runner: Codex for source; user for UI/server cases | Depends on: Phase 3 | docs/MVP.md:31-35, 69`
   - Exact command: `git grep -n -E "Above|Below|age|status" -- server.ts src`
   - Expected raw output: line-numbered status/Age implementation matches; observed flip cases supplied by user.
2. `MVP-4-2 | Start one MEXC ticker stream after Scan, pause it while the tab is hidden, auto-stop after about 30 minutes without interaction, and show Live state. | server.ts, src/** | Verify: run the UI flow and inspect socket behavior; expected: one ticker stream after Scan, pause on hidden tab, stop after idle timeout, visible Live indicator, and no database write per tick. | Runner: user (browser and server) | Depends on: MVP-4-1 | docs/MVP.md:50-54`
   - Exact command: `git grep -n -E "visibilitychange|hidden|Live|ticker|WebSocket|setTimeout|setInterval" -- server.ts src`
   - Expected raw output: line-numbered implementation matches; browser/socket observations supplied by user.
 3. `MVP-4-3 | Use one config constant for the live fallback cutoff: subscribe to crossed symbols and symbols within 1% of a reference level. | server.ts, src/** | Verify: git grep -n -E "NEAR_LEVEL|0\\.01|crossed" -- server.ts src; expected: one shared 1% config constant controls the near-level fallback, with crossed symbols also subscribed. | Runner: Codex for source; user for focused live-mode behavior | Depends on: MVP-4-2 | docs/MVP.md:50-54; user answer Q-6`
   - Exact command: `git grep -n -E "NEAR_LEVEL|0\\.01|crossed" -- server.ts src`
   - Expected raw output: one configured 1% cutoff referenced by the near-level subscription logic; crossed-symbol subscriptions remain included.
 4. `MVP-4-4 | Verify whether Liquidity is fetched from MEXC during a scan by comparing one scan's top-10 depth inputs with a timestamped public depth response. | server.ts, src/**, MEXC public depth endpoint | Verify: during a single Scan, capture its depth fetch/result for BTC_USDT and run the command below; expected: record the MEXC timestamp, top bid/ask depth rows, scan time, and whether the scan used this fresh response. | Runner: user (MEXC fetch and scan); Codex supplies command and expected fields | Depends on: Phase 3 | docs/MVP.md:45-48`
   - Exact command: `$r=Invoke-RestMethod 'https://contract.mexc.com/api/v1/contract/depth/BTC_USDT?limit=10'; if($r.success -ne $true){throw ($r|ConvertTo-Json -Compress)}; [pscustomobject]@{timestamp=$r.data.timestamp;bids=@($r.data.bids).Count;asks=@($r.data.asks).Count;topBid=$r.data.bids[0];topAsk=$r.data.asks[0]}|ConvertTo-Json -Compress`
   - Expected raw output: JSON with `success=true`, `code=0`, positive `timestamp`, and bid/ask rows; compare its timestamp and rows with the single scan's captured fetch/result. This standalone fetch alone does not prove the scanner used it.
   - Endpoint reference: [MEXC Get Contract Order Book Depth](https://www.mexc.com/api-docs/futures/market-endpoints/get-contract-order-book-depth).

### PHASE GATE — Codex-run checks

- Static source review confirms status and Age behavior, one post-Scan ticker stream, visibility pause, inactivity stop, Live indicator, and no per-tick database write.
- Static source review confirms a single 1% near-level constant and crossed-symbol fallback (docs/MVP.md:50-54; Q-6).
- User reports browser/server behavior for scan, hidden-tab pause, and inactivity stop.
- Liquidity scan-time behavior is compared against the timestamped MEXC fetch (docs/MVP.md:45-48; MVP-4-4).

## Phase 5 — Local run, deployment, and cold-scan benchmark

Status: [ ] TODO

1. `MVP-5-1 | Build and run on the owner's PC via npm start on one fixed port; set COLLECTOR_ENABLED=true only for a scan session. | package.json:6-12, server.ts, src/**, run configuration | Verify: npm run build, then user starts one server with the fixed port and enables the collector only for a scan session; expected: successful build and server listening on the same port each run. | Runner: user (Vite build and server process) | Depends on: Phases 1-4 | docs/MVP.md:9-13, 56-62, 66-70; user answer Q-8`
   - Exact command: `npm run build`
   - Expected raw output: successful Vite build summary and exit code 0.
   - Startup command: `npm start` (`package.json:9` is `"start": "node server.ts"`). `package.json:6-12` contains no port assignment, so `PORT: UNVERIFIED from package.json`; keep one fixed port in runtime configuration and record its evidence when selected. Set `COLLECTOR_ENABLED=true` only during the scan session.
2. `MVP-5-2 | Repeatedly prove target-host reachability using HTTPS GET to MEXC's public contract ping endpoint and WebSocket connect plus ping to the specified futures socket. | no repository files | Verify: repeat both commands from the target host and record every attempt; expected: HTTPS returns success/code 0 and the socket returns WS_OPEN then WS_PONG on repeated attempts. | Runner: user (network commands on target host) | Depends on: MVP-5-1 | docs/MVP.md:61-64; user answer Q-7`
   - Note: the user's network previously blocked TCP 443 to contract.mexc.com, then connected; repeat these checks from the target host to catch intermittent reachability.
   - Exact HTTPS command: `curl.exe -sS https://contract.mexc.com/api/v1/contract/ping`
   - Expected raw output: `{"success":true,"code":0,"data":<unix-milliseconds>}`.
   - Exact WebSocket command (run from the project directory with `ws` installed): `node --input-type=module -e 'import WebSocket from "ws"; const ws=new WebSocket("wss://contract.mexc.com/edge"); const timer=setTimeout(()=>{console.error("WS_TIMEOUT");ws.terminate();process.exitCode=1},15000); ws.on("open",()=>{console.log("WS_OPEN");ws.send(JSON.stringify({method:"ping"}))}); ws.on("message",data=>{const m=JSON.parse(data.toString());if(m.channel==="pong"){console.log("WS_PONG");clearTimeout(timer);ws.close()}}); ws.on("error",e=>{console.error("WS_ERROR:"+e.message);clearTimeout(timer);process.exitCode=1})'`
   - Expected raw output: `WS_OPEN` followed by `WS_PONG`.
   - Endpoint references: [MEXC Get Server Time / contract ping](https://www.mexc.com/api-docs/futures/market-endpoints/get-server-time), [MEXC WebSocket native endpoint](https://www.mexc.com/api-docs/futures/websocket-api/native-ws-endpoint), [MEXC WebSocket ping/pong](https://www.mexc.com/api-docs/futures/websocket-api/command-details-for-data-exchange).
3. `MVP-5-3 | Deploy to Render free in a non-US region with Neon, or use the documented Cloud Run fallback if selected. | deployment configuration and required source files | Verify: user performs deployment and records service health and Neon connectivity; expected: successful deployed service health response. | Runner: user (deployment, server, SQL, spawned processes) | Depends on: MVP-5-2 and user hosting choice | docs/MVP.md:61-64, 70`
   - Exact command: deployment-specific command UNVERIFIED until the user selects the host and deployment method.
   - Expected raw output: successful deployment result and health response.
4. `MVP-5-4 | Benchmark one cold scan on the deployed host against the two-minute target. | no repository files unless a benchmark report is requested | Verify: trigger one scan on a cold deployment and record elapsed time and outcome; expected: one recorded cold-scan result, with target <= 2 minutes. | Runner: user (deployed server and database) | Depends on: MVP-5-3 | docs/MVP.md:45-48, 61-64`
   - Exact command: deployment-specific scan request UNVERIFIED until the host URL and scan interface are selected.
   - Expected raw output: cold scan elapsed time, scan outcome, and whether it met the <= 2 minute target.

### PHASE GATE — Codex-run checks

- `npm run build` has a user-provided successful result; runtime uses `npm start` and one recorded fixed port.
- Static deployment configuration matches the chosen host and does not reintroduce Binance or idle collector startup.
- User supplies one-host ping result, deployed health response, and one cold-scan benchmark before the phase can be user-marked VERIFIED/LOCKED.

## QUESTIONS — decisions resolved; verification pending where noted

- `Q-1 | RESOLVED — user observed BTC_USDT Month1 time 1793491200 = 2026-11-01T00:00:00Z; see MVP-2-3.` Source: docs/MVP.md:18-20; user-provided fetch result.
- `Q-2 | RESOLVED — reference candle means the fully completed previous candle; when a timeframe candle closes, it becomes the new reference. A Break/Sweep stays until the new current candle on that timeframe crosses the new reference candle's High or Low.` Source: docs/MVP.md:17, 28-29; user-confirmed clarification.
- `Q-3 | OPEN — verification task MVP-3-5: compare one known candle's high/low with the MEXC chart to determine whether extrema use last-trade price.` Source: docs/MVP.md:35-38.
- `Q-4 | RESOLVED — qualification is Liquidity AND OI AND Turnover, each >= its user-editable threshold; defaults are 100,000 each. Presets sort displayed symbols only and never filter. Liquidity/OI/Turnover trend tracking after Scan is Version 2 and outside MVP.` Source: docs/MVP.md:40-43; user answer Q-4.
- `Q-5 | OPEN — verification task MVP-4-4: compare a scan-time Liquidity fetch with a timestamped MEXC depth response.` Source: docs/MVP.md:45-48.
- `Q-6 | RESOLVED — “near a level” means within 1%; use one configuration constant.` Source: docs/MVP.md:50-54; user answer Q-6.
- `Q-7 | RESOLVED — from the target host, HTTPS GET MEXC public contract ping plus connect and ping on wss://contract.mexc.com/edge.` Verification: MVP-5-2. Source: docs/MVP.md:61-64; user answer Q-7.
- `Q-8 | RESOLVED — use npm start (package.json:9, node server.ts), one fixed port, and COLLECTOR_ENABLED=true only for a scan session. UNVERIFIED: numeric port is not assigned by package.json:6-12; record runtime port evidence in MVP-5-1.` Source: user answer Q-8.
- `Q-9 | RESOLVED — first-scan progress line is “Stage: n of N symbols, elapsed mm:ss”; stages are contracts, candles, Min1 drill-down. Verification task MVP-3-6.` Source: docs/MVP.md:45-48; user answer Q-9.
