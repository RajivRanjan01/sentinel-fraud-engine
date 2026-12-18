$ErrorActionPreference = 'Stop'
$uri = 'http://127.0.0.1:8082/api/v1/transactions'
$run = [guid]::NewGuid().ToString()
$start = [DateTime]::UtcNow.AddSeconds(0)

function Send-Payment($card, $second, $amount=10, $latitude=0) {
    $id = "$run-$card-$second"
    $payment = @{
        transactionId=$id; cardId="$run-$card"; accountId="demo"
        merchantId="store"; merchantCategory="food"; currency="USD"
        amount=$amount; latitude=$latitude; longitude=0
        eventTimestamp=$start.AddSeconds($second).ToString("o")
    }
    Invoke-RestMethod -Method Post -Uri $uri -Headers @{'Idempotency-Key'=$id} -ContentType application/json -Body ($payment | ConvertTo-Json)
}

Send-Payment 1001 0
try { Send-Payment 1001 0 } catch {
    if ([int]$_.Exception.Response.StatusCode -ne 409) { throw }
    Write-Host "Duplicate suppressed (409)"
}
0..3 | ForEach-Object { Send-Payment 2002 $_ }
Send-Payment 3003 0
Send-Payment 3003 1 10 40
0..4 | ForEach-Object { Send-Payment 4004 $_ }
Send-Payment 4004 5 100
Start-Sleep -Seconds 12
Send-Payment 5005 12
Write-Host "Run ID $run"
