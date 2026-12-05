param([string] $JavaHome, [switch] $SkipBuild)
. "$PSScriptRoot/common.ps1"
$root = Split-Path -Parent $PSScriptRoot
if (!$SkipBuild) { & "$PSScriptRoot/build.ps1" -JavaHome $JavaHome }
$stamp = [DateTime]::UtcNow.ToString('yyyyMMdd-HHmmss-fff')
$sandbox = Join-Path $root ("artifacts/windows-e2e-" + $stamp)
New-Item -ItemType Directory -Path $sandbox,(Join-Path $sandbox 'lib'),(Join-Path $sandbox 'config') -Force | Out-Null
foreach ($file in @('orchestrix-coordinator.jar','lib/orchestrix-worker.jar','config/application.yml')) {
    Copy-Item -LiteralPath (Join-Path $root "dist/$file") -Destination (Join-Path $sandbox $file)
}
function Get-TemporaryPort {
    $listener = [Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, 0)
    try { $listener.Start(); return $listener.LocalEndpoint.Port } finally { $listener.Stop() }
}
$httpPort=Get-TemporaryPort
do { $ipcPort=Get-TemporaryPort } while ($ipcPort -eq $httpPort)
$url = "http://127.0.0.1:$httpPort"
$ownedNodes = @()
try {
    & "$PSScriptRoot/start.ps1" -JavaHome $JavaHome -Directory $sandbox -HttpPort $httpPort -IpcPort $ipcPort
    & node (Join-Path $root 'orchestrix-frontend/scripts/e2e.mjs') $url $sandbox
    if ($LASTEXITCODE -ne 0) { throw "Browser and IPC E2E failed. See $sandbox" }
    $before = (Invoke-RestMethod "$url/api/v1/system/overview").data
    $ownedNodes = $before.nodes | ForEach-Object { Get-Process -Id $_.pid -ErrorAction SilentlyContinue }
    & "$PSScriptRoot/restart.ps1" -JavaHome $JavaHome -Directory $sandbox
    $after = (Invoke-RestMethod "$url/api/v1/system/overview").data
    if ($before.nodes[0].pid -eq $after.nodes[0].pid -or $after.runs.Count -ne $before.runs.Count -or
        $after.deadlocks.Count -ne $before.deadlocks.Count -or $after.cursor -le $before.cursor) {
        throw 'Restart did not preserve H2 runtime records'
    }
    foreach ($process in $ownedNodes) {
        if (!$process.WaitForExit(4000)) { throw "Old JVM PID $($process.Id) survived restart" }
    }
    $ownedNodes = $after.nodes | ForEach-Object { Get-Process -Id $_.pid -ErrorAction SilentlyContinue }
    "PASS distribution restart, H2 persistence and stale child cleanup" | Tee-Object -FilePath (Join-Path $sandbox 'restart-report.txt')
    & "$PSScriptRoot/status.ps1" -Directory $sandbox
} finally {
    & "$PSScriptRoot/stop.ps1" -Directory $sandbox
    foreach ($process in $ownedNodes) {
        if (!$process.WaitForExit(4000)) { throw "JVM PID $($process.Id) survived cleanup" }
    }
}
Write-Host "PASS final stop. Artifacts: $sandbox"

