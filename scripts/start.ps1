param([string] $JavaHome, [string] $Directory, [int] $HttpPort, [int] $IpcPort)
. "$PSScriptRoot/common.ps1"
$homePath = Resolve-Distribution $Directory
$java = Resolve-Java21 $JavaHome
$coordinator = Join-Path $homePath 'orchestrix-coordinator.jar'
foreach ($file in @($coordinator, (Join-Path $homePath 'lib/orchestrix-worker.jar'), (Join-Path $homePath 'config/application.yml'))) {
    if (!(Test-Path -LiteralPath $file -PathType Leaf)) { throw "Distribution file missing: $file" }
}
if (Find-OwnedCoordinator (Read-LaunchRecord $homePath)) { throw 'Coordinator is already running' }
$configText = Get-Content -Raw -LiteralPath (Join-Path $homePath 'config/application.yml')
if (!$HttpPort) {
    $configured = [regex]::Match($configText, '(?m)^  port:\s*(\d+)\s*$')
    $HttpPort = if($configured.Success){[int]$configured.Groups[1].Value}else{8080}
}
if (!$IpcPort) {
    $configured = [regex]::Match($configText, '(?m)^  ipc-port:\s*(\d+)\s*$')
    $IpcPort = if($configured.Success){[int]$configured.Groups[1].Value}else{9091}
}
if ($HttpPort -eq $IpcPort) { throw 'HTTP and IPC ports must differ' }
Assert-FreePort $HttpPort
Assert-FreePort $IpcPort
$logPath = Join-Path $homePath 'logs'
New-Item -ItemType Directory -Force $logPath,(Join-Path $homePath 'data') | Out-Null
$token = [Guid]::NewGuid().ToString('N')+[Guid]::NewGuid().ToString('N')
$priorToken = $env:ORCHESTRIX_SHUTDOWN_TOKEN
$recordPath = Join-Path $homePath 'data/coordinator.pid.json'
try {
    $env:ORCHESTRIX_SHUTDOWN_TOKEN = $token
    $process = Start-Process -FilePath $java -WorkingDirectory $homePath -WindowStyle Hidden -PassThru `
        -ArgumentList @('-jar', ('"' + $coordinator + '"'), "--server.port=$HttpPort", "--orchestrix.ipc-port=$IpcPort") `
        -RedirectStandardOutput (Join-Path $logPath 'launcher.out.log') -RedirectStandardError (Join-Path $logPath 'launcher.err.log')
    @{pid=$process.Id;startTicks=$process.StartTime.ToUniversalTime().Ticks.ToString();port=$HttpPort;ipcPort=$IpcPort;token=$token} |
        ConvertTo-Json -Compress | Set-Content -LiteralPath $recordPath -Encoding utf8
} finally { $env:ORCHESTRIX_SHUTDOWN_TOKEN = $priorToken }

$url = "http://127.0.0.1:$HttpPort"
$deadline = [DateTime]::UtcNow.AddSeconds(35)
do {
    if ($process.HasExited) { throw "Coordinator exited. See $logPath" }
    try {
        $health = Invoke-RestMethod "$url/api/v1/system/health" -TimeoutSec 2
        $nodes = (Invoke-RestMethod "$url/api/v1/processes" -TimeoutSec 2).data
        if ($health.data.pid -eq $process.Id -and $nodes.Count -ge 6 -and @($nodes | Where-Object status -ne 'ONLINE').Count -eq 0) {
            Write-Host "Orchestrix ready at $url (Coordinator PID $($process.Id))"
            return
        }
    } catch {}
    Start-Sleep -Milliseconds 250
} while ([DateTime]::UtcNow -lt $deadline)
& "$PSScriptRoot/stop.ps1" -Directory $homePath
throw "Processes failed to register. See $logPath"

