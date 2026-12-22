#Requires -Version 5.1
[CmdletBinding()]
param([ValidatePattern('^[1-9][0-9]*$')][string]$RecordCount = '100000')
. "$PSScriptRoot/ingestion-common.ps1"
$expected = [int]$RecordCount

function Show-PerformanceReport {
    $received = $batches = $total = $maximum = 0
    $minimum = [long]::MaxValue
    foreach ($line in [IO.File]::ReadLines($log)) {
        if ($line -notmatch '(\d\d:\d\d:\d\d)[.,](\d{3}).*ParticipationConsumer.*Batch (received|finished): (\d+) records(?: in (\d+) ms)?') { continue }
        $time = [TimeSpan]::Parse("$($Matches[1]).$($Matches[2])").TotalMilliseconds
        if ($Matches[3] -eq 'received') {
            if ($received -eq 0) { $start = $time }
            $received++
        } else {
            if (!$Matches[5]) { throw "Missing batch latency in $line" }
            $finish = $time
            $total += [int]$Matches[4]
            $latency = [long]$Matches[5]
            $minimum = [Math]::Min($minimum, $latency)
            $maximum = [Math]::Max([long]$maximum, $latency)
            $batches++
        }
    }
    if ($total -ne $expected -or $received -ne $batches) {
        throw 'Incomplete batch logs, cannot calculate throughput'
    }
    $duration = $finish - $start
    if ($duration -lt 0) { $duration += 86400000 }
    $limit = if ($env:KAFKA_MAX_POLL_RECORDS) { $env:KAFKA_MAX_POLL_RECORDS } else { 100 }
    Write-Host @"
========== PERFORMANCE REPORT ==========
Total records         : $total
Max batch size        : $limit
Total batches         : $batches
Total duration        : $duration ms
Min batch latency     : $minimum ms
Max batch latency     : $maximum ms
Required throughput   : 1000 records/sec
"@
    if ($duration -gt 0) {
        $rate = $total * 1000.0 / $duration
        $result = if ($rate -ge 1000) { 'PASS' } else { 'FAIL' }
        Write-Host ('Throughput            : {0:F2} records/sec' -f $rate)
        Write-Host "Performance target    : $result"
    } else { Write-Host 'Throughput unavailable (below clock resolution)' }
    Write-Host '========================================'
}

Invoke-IngestionRun -Mode perf -Database fdj -Port 0 -Records {
    Write-Host "Publishing $expected records before starting the consumer..."
    for ($i = 1; $i -le $expected; $i++) {
        $winning = if ($i % 2) { 'true' } else { 'false' }
        '{"participationId":"p' + $i + '","userId":"u' + $i + '","drawId":"d1","participatedAt":"2026-01-01T00:00:00Z","winning":' + $winning + '}'
    }
} -Check {
    $timer = [Diagnostics.Stopwatch]::StartNew()
    while ($true) {
        if ($app.HasExited) { Get-Content $log -Tail 30; throw 'Application exited during ingestion' }
        # The group may not exist yet while the application starts.
        $rows = docker compose -p $project exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --timeout 30000 --describe --group $group
        if ($LASTEXITCODE -eq 0 -and ($rows -match "^\s*$group\s+$topic\s+0\s+$expected\s+$expected\s+0(\s|$)")) { break }
        if ($timer.Elapsed.TotalSeconds -ge (600 + [Math]::Floor($expected / 1000))) {
            throw "Timed out waiting for partition 0 to commit offset $expected"
        }
        Start-Sleep 1
    }
    Invoke-Compose exec -T mongodb mongosh --quiet $Database --eval "const stored = db.participations.countDocuments({}); print(stored); if (stored !== $expected) quit(1)"
    Write-Host "PASS: $expected participations stored and offset $expected committed"
    Show-PerformanceReport
}
