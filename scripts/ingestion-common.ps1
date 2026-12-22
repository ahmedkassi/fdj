# Shared by demo.ps1 and ingestion-performance.ps1.
$ErrorActionPreference = 'Stop'
$PSNativeCommandUseErrorActionPreference = $false
$topic = 'participations'
$group = 'draw-participation-service'

function Invoke-Compose {
    docker compose -p $project @args
    if ($LASTEXITCODE -ne 0) { throw "Docker Compose failed ($LASTEXITCODE): $args" }
}

function Invoke-IngestionRun {
    param([string]$Mode, [string]$Database, [int]$Port, [scriptblock]$Records, [scriptblock]$Check)

    $project = "fdj-$Mode-$([guid]::NewGuid().ToString('N'))"
    $app = $null
    $log = $null
    $started = $false
    Push-Location "$PSScriptRoot/.."
    try {
        mvn -q -DskipTests package
        if ($LASTEXITCODE -ne 0) { throw 'Maven build failed' }

        $started = $true
        Invoke-Compose up -d --wait
        Invoke-Compose exec -T mongodb mongosh --quiet $Database --file /init.js
        Invoke-Compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --create --topic $topic --partitions 1 --replication-factor 1
        & $Records | docker compose -p $project exec -T kafka /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server localhost:9092 --topic $topic
        if ($LASTEXITCODE -ne 0) { throw 'Kafka publishing failed' }

        $options = @{
            FilePath = 'java'
            ArgumentList = @(
                '-Dquarkus.http.host=127.0.0.1'
                "-Dquarkus.http.port=$Port"
                "-Dquarkus.mongodb.database=$Database"
                '-Dquarkus.mongodb.connection-string=mongodb://localhost:27017/?replicaSet=rs0'
                '-Dquarkus.console.color=false'
                '-jar'
                'target/quarkus-app/quarkus-run.jar'
            )
            NoNewWindow = $true
            PassThru = $true
        }
        if ($Mode -eq 'perf') {
            $log = [IO.Path]::GetTempFileName()
            $options.RedirectStandardOutput = $log
        }
        $app = Start-Process @options
        & $Check
    } finally {
        try {
            if ($app -and !$app.HasExited) { $app.Kill(); $app.WaitForExit() }
        } finally {
            if ($log) { Remove-Item -LiteralPath $log -ErrorAction SilentlyContinue }
            try {
                if ($started) { Invoke-Compose down -v }
            } finally { Pop-Location }
        }
    }
}
