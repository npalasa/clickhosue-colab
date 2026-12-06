param(
    [int]$EventsPerSecond = 0,
    [string]$Topics = ""
)

$ErrorActionPreference = "Stop"

$PocDir = Split-Path -Parent $MyInvocation.MyCommand.Path
$ProducerDir = Join-Path $PocDir "telemetrey-producer"
$EnvFile = Join-Path $ProducerDir "src\.env"
$ExePath = "d:\AssetSense\Learning\ClickHouse\.t\release\telemetrey-producer.exe"

if (Test-Path $EnvFile) {
    Get-Content $EnvFile | ForEach-Object {
        $line = $_.Trim()
        if ($line -and -not $line.StartsWith("#") -and $line.Contains("=")) {
            $parts = $line.Split("=", 2)
            $key = $parts[0].Trim()
            $val = $parts[1].Trim()
            if (-not (Test-Path "Env:$key")) {
                Set-Item -Path "Env:$key" -Value $val
            }
        }
    }
}

if (-not $env:KAFKA_BOOTSTRAP_SERVERS) { $env:KAFKA_BOOTSTRAP_SERVERS = "localhost:9092" }
if (-not $env:KAFKA_TOPIC) { $env:KAFKA_TOPIC = "loadtest_db.condition_data_click_house" }
if (-not $env:MAX_IN_FLIGHT) { $env:MAX_IN_FLIGHT = "10000" }
if ($EventsPerSecond -gt 0) { $env:EVENTS_PER_SECOND = "$EventsPerSecond" }
if ($Topics) { $env:KAFKA_TOPICS = $Topics }

if (-not (Test-Path $ExePath)) {
    Write-Host "Building telemetrey-producer in release mode..."
    Push-Location $ProducerDir
    try {
        cargo build --release
    } finally {
        Pop-Location
    }
}

Write-Host "Running $ExePath"
& $ExePath
