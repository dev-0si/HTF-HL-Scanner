$ErrorActionPreference = 'Continue'
$failed = $false

function Invoke-Check([string]$Name, [string]$Executable, [string[]]$Arguments) {
    & $Executable @Arguments
    $code = $LASTEXITCODE
    if ($null -eq $code) { $code = 0 }
    $status = if ($code -eq 0) { 'PASS' } else { 'FAIL' }
    Write-Output ("{0} {1} exit={2}" -f $status, $Name, $code)
    if ($code -ne 0) { $script:failed = $true }
}

function Invoke-Info([string]$Name, [string]$Executable, [string[]]$Arguments) {
    $output = & $Executable @Arguments 2>&1
    $code = $LASTEXITCODE
    if ($null -eq $code) { $code = 0 }
    foreach ($line in $output) { Write-Output $line }
    if (($output -join "`n") -match 'ERR:|QUERY FAIL:') { Write-Output "INFO-FAIL $Name" }
    Write-Output ("INFO {0} exit={1} (no PASS/FAIL assertion)" -f $Name, $code)
    if ($code -ne 0) { $script:failed = $true }
}

Invoke-Check 'tsc' 'npx' @('tsc', '--noEmit')

$mockTests = @(
    'binance_activation_mock_test_59w2f1.ts',
    'binance_backfill_rules_mock_test_59w2f3b.ts',
    'binance_depth_mock_test_59w2d.ts',
    'binance_forming_label_mock_test_59w2f3c.ts',
    'binance_gap_repair_mock_test_59w2f3.ts',
    'binance_health_mock_test_59w2e.ts',
    'binance_kline_mock_test_59w2b.ts',
    'binance_price_mock_test_59w2c.ts',
    'binance_ticker_candle_mock_test_59w2f2.ts',
    'binance_ws_mock_test_59w2a.ts'
)
$dbChecks = @(
    'check_backfill_rules.ts',
    'check_candles_source.ts',
    'check_gap_repair_rule.ts',
    'check_gaps_constraints.ts',
    'check_upsert_rule.ts'
)
$dbInfoChecks = @(
    'check_q593_eligibility.ts',
    'check_q593_gaps.ts',
    'check_q5cs_gaps.ts'
)

foreach ($file in $mockTests) { Invoke-Check $file 'npx' @('tsx', $file) }
foreach ($file in $dbChecks) { Invoke-Check $file 'npx' @('tsx', $file) }
foreach ($file in $dbInfoChecks) { Invoke-Info $file 'npx' @('tsx', $file) }

if ($failed) { exit 1 }
exit 0
