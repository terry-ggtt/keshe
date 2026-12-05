param([string] $JavaHome, [string] $Directory, [int] $HttpPort, [int] $IpcPort)
. "$PSScriptRoot/common.ps1"
$homePath = Resolve-Distribution $Directory
$record = Read-LaunchRecord $homePath
if ($record) {
    if (!$HttpPort) { $HttpPort = $record.port }
    if (!$IpcPort) { $IpcPort = $record.ipcPort }
}
& "$PSScriptRoot/stop.ps1" -Directory $homePath
& "$PSScriptRoot/start.ps1" -JavaHome $JavaHome -Directory $homePath -HttpPort $HttpPort -IpcPort $IpcPort

