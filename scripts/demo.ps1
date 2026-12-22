#Requires -Version 5.1
. "$PSScriptRoot/ingestion-common.ps1"

$port = if ($env:QUARKUS_HTTP_PORT) { [int]$env:QUARKUS_HTTP_PORT } else { 3000 }
$baseUrl = "http://localhost:$port"
Invoke-IngestionRun -Mode demo -Database fdj_demo -Port $port -Records {
    for ($i = 1; $i -le 4; $i++) {
        $user = if ($i -eq 2) { 'u2' } else { 'u1' }
        $hour = [Math]::Max(0, $i - 2)
        @{ participationId = "p$i"; userId = $user; drawId = 'd1'
           participatedAt = "2026-01-01T0${hour}:00:00Z"; winning = ($i -eq 1)
        } | ConvertTo-Json -Compress
    }
} -Check {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        if ($app.HasExited) { throw 'Application exited before the demo was ready' }
        try {
            $stats = Invoke-RestMethod "$baseUrl/draws/d1/statistics" -TimeoutSec 3
            if ($stats.totalParticipations -eq 4) { break }
        } catch { # The HTTP server may still be starting.
        }
        if ($timer.Elapsed.TotalSeconds -ge 60) { throw "Timed out waiting for four participations at $baseUrl" }
        Start-Sleep 1
    }
    Write-Host @"

API ready on port $port. Open any of these links in your browser.

  $baseUrl/users/u1/participations
  $baseUrl/users/u1/statistics
  $baseUrl/draws/d1/winners
  $baseUrl/draws/d1/statistics

Press Ctrl+C to stop the application and remove the demo containers and data.
"@
    while (!$app.WaitForExit(500)) {}
    if ($app.ExitCode -ne 0) { throw "Application exited with code $($app.ExitCode)" }
}
