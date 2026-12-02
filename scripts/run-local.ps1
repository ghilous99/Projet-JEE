
param(
    [ValidateSet("GATE", "NAIVE", "PAIR_NOLOCK", "PAIR_LOCK", "TOKEN", "ZOOKEEPER")] [string]$Mode = "TOKEN",
    [int]$Philosophers = 5,
    [int]$Seconds = 25,
    [string[]]$Extra = @(),
    [int]$SupervisorLatencyMs = 2,
    [switch]$Keep
)
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$java = Join-Path $env:JAVA_HOME "bin\java.exe"
if (-not (Test-Path $java)) { $java = "C:\Program Files\Java\jdk-21\bin\java.exe" }
$logs = Join-Path $root "logs\$Mode"
New-Item -ItemType Directory -Force $logs | Out-Null
$procs = @()

function Start-Svc($name, $jar, $argList) {
    Start-Process $java -ArgumentList (@("-XX:TieredStopAtLevel=1", "-jar", $jar) + $argList) -PassThru -WindowStyle Hidden `
        -RedirectStandardOutput "$logs\$name.log" -RedirectStandardError "$logs\$name.err"
}
function Wait-Http($url) {
    for ($i = 0; $i -lt 90; $i++) { try { Invoke-RestMethod $url -TimeoutSec 2 | Out-Null; return } catch { Start-Sleep -Milliseconds 500 } }
    throw "$url ne répond pas"
}

$procs += Start-Svc "monitor" "$root\monitor-service\target\monitor-service-exec.jar" @("--server.port=8080")
$procs += Start-Svc "supervisor" "$root\supervisor-service\target\supervisor-service-exec.jar" @("--server.port=8090", "--supervisor.forks=$Philosophers", "--supervisor.critical-latency-ms=$SupervisorLatencyMs")
Wait-Http "http://localhost:8090/forks"
Wait-Http "http://localhost:8080/api/state"
for ($i = 0; $i -lt $Philosophers; $i++) {
    $procs += Start-Svc "philosopher-$i" "$root\philosopher-service\target\philosopher-service-exec.jar" `
        (@("--philo.id=$i", "--server.port=$(8100 + $i)", "--philo.mode=$Mode", "--philo.count=$Philosophers",
           "--philo.autostart=false") + $Extra)
}
for ($i = 0; $i -lt $Philosophers; $i++) { Wait-Http "http://localhost:$(8100 + $i)/philosopher" }
for ($i = 0; $i -lt $Philosophers; $i++) { Invoke-RestMethod -Method Post "http://localhost:$(8100 + $i)/philosopher/start" | Out-Null }
Write-Host "Mode $Mode : $Philosophers philosophes démarrés, observation pendant $Seconds s (logs : $logs)"
Start-Sleep $Seconds

$s = Invoke-RestMethod http://localhost:8080/api/state
$s.philosophers | Format-Table id, state, meals, avgWaitMs, maxWaitMs, lamport -AutoSize | Out-String | Write-Host
$s.stats | Format-List | Out-String | Write-Host
if ($Mode -in "NAIVE", "PAIR_NOLOCK", "PAIR_LOCK") {
    $f = Invoke-RestMethod http://localhost:8090/forks
    Write-Host ("Superviseur : attributions={0} refus={1} violations={2} libérations illégales={3}" -f $f.grants, $f.refusals, $f.violations, $f.illegalReleases)
}
$s | ConvertTo-Json -Depth 5 | Set-Content "$logs\bilan.json" -Encoding utf8

if (-not $Keep) {
    $procs | ForEach-Object { Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
    Write-Host "Services arrêtés."
} else {
    Write-Host "Services laissés en marche : http://localhost:8080 (PID : $($procs.Id -join ', '))"
}
