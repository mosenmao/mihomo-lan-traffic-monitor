param(
    [switch]$NoBrowser
)

$ErrorActionPreference = 'Stop'
$workspace = [System.IO.Path]::GetFullPath($PSScriptRoot)
$serverScript = Join-Path $workspace 'server.py'
$port = 3012

if (-not (Test-Path -LiteralPath $serverScript -PathType Leaf)) {
    throw "Monitor server.py was not found: $serverScript"
}

# Only stop a process that is demonstrably this tool. Another program using
# 3012 is reported instead of being terminated.
$listeners = @(Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue)
foreach ($listener in $listeners) {
    $processId = $listener.OwningProcess
    $processInfo = Get-CimInstance Win32_Process -Filter "ProcessId = $processId" -ErrorAction SilentlyContinue
    $matchesHealth = $false
    try {
        $response = Invoke-WebRequest "http://127.0.0.1:$port/api/health" -TimeoutSec 1 -UseBasicParsing
        $matchesHealth = $response.Headers['Server'] -like 'MihomoLanMonitor/*'
    } catch { }
    # The server header is set only by server.py. It remains reliable even
    # where Windows blocks querying another process command line.
    $isThisMonitor = $matchesHealth

    if (-not $isThisMonitor) {
        throw "Port $port is used by PID $processId, which is not this monitor. It was not stopped."
    }

    Write-Output "Stopping previous monitor process (PID $processId)..."
    Stop-Process -Id $processId -Force
}

$deadline = (Get-Date).AddSeconds(5)
while (Get-NetTCPConnection -LocalPort $port -State Listen -ErrorAction SilentlyContinue) {
    if ((Get-Date) -ge $deadline) {
        throw "The previous process did not release port $port within 5 seconds."
    }
    Start-Sleep -Milliseconds 150
}

$pythonLauncher = (Get-Command py.exe -ErrorAction Stop).Source
Start-Process -FilePath $pythonLauncher -ArgumentList @('-3', $serverScript) -WorkingDirectory $workspace -WindowStyle Hidden

$deadline = (Get-Date).AddSeconds(8)
do {
    Start-Sleep -Milliseconds 200
    try {
        $health = Invoke-RestMethod "http://127.0.0.1:$port/api/health" -TimeoutSec 1
        if ($health.ok) { break }
    } catch { }
} while ((Get-Date) -lt $deadline)

if (-not $health.ok) {
    throw "Monitor startup failed: port $port did not pass its health check."
}

Write-Output "Traffic monitor started: http://127.0.0.1:$port"
if (-not $NoBrowser) {
    Start-Process "http://127.0.0.1:$port"
}
