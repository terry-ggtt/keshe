param([string] $Directory)
. "$PSScriptRoot/common.ps1"
$homePath = Resolve-Distribution $Directory
$record = Read-LaunchRecord $homePath
if (!(Find-OwnedCoordinator $record)) { Write-Host 'Orchestrix is stopped'; return }
(Invoke-RestMethod "http://127.0.0.1:$($record.port)/api/v1/processes").data |
    Select-Object id,pid,status,running,capacity | Format-Table -AutoSize

