
param([int[]]$Sizes = @(100000, 1000000, 4000000), [int[]]$Work = @(0, 50, 200), [int]$Repeat = 3)
$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent
$java = "C:\Program Files\Java\jdk-21\bin\java.exe"
$logs = Join-Path $root "logs\bench"; New-Item -ItemType Directory -Force $logs | Out-Null
$out = Join-Path $root "docs\resultats"; New-Item -ItemType Directory -Force $out | Out-Null
$procs = @()
try {
    for ($i = 0; $i -lt 5; $i++) {
        $procs += Start-Process $java -PassThru -WindowStyle Hidden -RedirectStandardOutput "$logs\p$i.log" -RedirectStandardError "$logs\p$i.err" `
            -ArgumentList "-Xmx1g", "-jar", "$root\philosopher-service\target\philosopher-service-exec.jar", "--philo.id=$i",
                          "--server.port=$(8100 + $i)", "--philo.mode=GATE", "--philo.autostart=false", "--philo.events=none",
                          "--philo.task-timeout-ms=60000"
    }
    for ($i = 0; $i -lt 5; $i++) { for ($k = 0; $k -lt 90; $k++) { try { Invoke-RestMethod "http://localhost:$(8100 + $i)/philosopher" -TimeoutSec 2 | Out-Null; break } catch { Start-Sleep 1 } } }
    Invoke-RestMethod -Method Post "http://localhost:8100/master/benchmark?sizes=200000&maxWorkers=4&repeat=2" -TimeoutSec 600 | Out-Null

    $rows = @()
    foreach ($w in $Work) {
        $sz = if ($w -eq 0) { $Sizes -join "," } else { "1000000" }
        $rows += Invoke-RestMethod -Method Post "http://localhost:8100/master/benchmark?sizes=$sz&maxWorkers=4&repeat=$Repeat&work=$w" -TimeoutSec 3600
    }
    $reach = @()
    foreach ($n in 100000, 1000000) {
        foreach ($k in 1, 2, 4) {
            $reach += Invoke-RestMethod -Method Post "http://localhost:8100/master/reach?nodes=$n&edges=$(3 * $n)&source=0&target=$($n - 1)&workers=$k" -TimeoutSec 900
        }
    }
    @{ machine = (Get-CimInstance Win32_Processor | Select-Object -First 1).Name; degree = $rows; reach = $reach } |
        ConvertTo-Json -Depth 5 | Set-Content "$out\benchmark.json" -Encoding utf8
    $rows | Format-Table work, edges, workers, bestMillis, sequentialMillis, correct -AutoSize | Out-String | Write-Host
    $reach | Format-Table nodes, workers, millis, sequentialMillis, distance, supersteps, correct -AutoSize | Out-String | Write-Host
} finally {
    $procs | ForEach-Object { Stop-Process -Id $_.Id -Force -ErrorAction SilentlyContinue }
}
