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

foreach ($file in $mockTests) { Invoke-Check $file 'npx' @('tsx', $file) }
foreach ($file in $dbChecks) { Invoke-Check $file 'npx' @('tsx', $file) }

if ($failed) { exit 1 }
exit 0
