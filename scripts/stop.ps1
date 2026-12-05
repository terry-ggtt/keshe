param([string] $Directory)
. "$PSScriptRoot/common.ps1"
$homePath = Resolve-Distribution $Directory
$record = Read-LaunchRecord $homePath
$process = Find-OwnedCoordinator $record
if ($process) {
    try {
        Invoke-RestMethod "http://127.0.0.1:$($record.port)/internal/shutdown" -Method Post -TimeoutSec 3 `
            -Headers @{'X-Orchestrix-Token'=$record.token} | Out-Null
    } catch { Write-Host 'Coordinator did not acknowledge graceful shutdown.' }
    if (!$process.WaitForExit(18000)) {
        $owned = Find-OwnedCoordinator $record
        if ($owned) { Stop-Process -InputObject $owned -Force }
        if (!$process.WaitForExit(3000)) { throw 'Coordinator could not be stopped' }
    }
}
$recordPath = Join-Path $homePath 'data/coordinator.pid.json'
if (Test-Path -LiteralPath $recordPath) { Remove-Item -LiteralPath $recordPath }
Write-Host 'Orchestrix stopped'

