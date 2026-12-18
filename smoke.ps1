$ErrorActionPreference = 'Stop'
Set-Location $PSScriptRoot
foreach ($port in 8082,8083) {
    $health = Invoke-RestMethod "http://127.0.0.1:$port/actuator/health"
    if ($health.status -ne 'UP') { throw "Service $port is unhealthy" }
}
$jobs = (Invoke-RestMethod 'http://127.0.0.1:8081/jobs/overview').jobs
if (-not ($jobs | Where-Object { $_.name -eq 'SentinelPay' -and $_.state -eq 'RUNNING' })) {
    throw 'SentinelPay job is not running'
}
. "$PSScriptRoot/demo.ps1"
$api = 'http://127.0.0.1:8083/api/v1/alerts'
$deadline = [DateTime]::UtcNow.AddSeconds(90)
do {
    Start-Sleep -Seconds 3
    $rows = Invoke-RestMethod "${api}?size=100"
    $mine = @($rows | Where-Object { $_.transaction_id -like "$run-*" })
} until ($mine.Count -ge 6 -or [DateTime]::UtcNow -ge $deadline)
$mine | Format-Table transaction_id,triggered_rule,status,risk_score
foreach ($rule in 'VELOCITY_SPIKE','IMPOSSIBLE_TRAVEL','BEHAVIORAL_AMOUNT_SPIKE') {
    if ($rule -notin $mine.triggered_rule) { throw "Missing $rule" }
}
$case = $mine | Where-Object { $_.transaction_id -eq "$run-2002-3" }
$path = "$api/$($case.id)"
$challenge = Invoke-RestMethod "$path/verify-otp" -Method Post -Body '{}' -ContentType application/json
$body = @{code=$challenge.demoCode} | ConvertTo-Json
$result = Invoke-RestMethod "$path/verify-otp" -Method Post -Body $body -ContentType application/json
if ($result.status -ne 'CLEARED' -or $result.history.Count -ne 2) { throw 'OTP audit failed' }
$blocked = $mine | Where-Object { $_.transaction_id -eq "$run-3003-1" }
if ($blocked.status -ne 'AUTO_BLOCKED') { throw 'Travel case was not blocked' }
$result = Invoke-RestMethod "$api/$($blocked.id)/decision" -Method Patch -Body '{"status":"CONFIRMED_FRAUD"}' -ContentType application/json
if ($result.status -ne 'CONFIRMED_FRAUD' -or $result.history.Count -ne 2) { throw 'Decision audit failed' }
Write-Host 'SentinelPay smoke test passed'
