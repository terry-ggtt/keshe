$ErrorActionPreference = 'Stop'

function Test-Java21Binary([string] $Candidate) {
    if (!$Candidate -or !(Test-Path -LiteralPath $Candidate -PathType Leaf)) { return $false }
    $prev = $ErrorActionPreference
    $ErrorActionPreference = 'Continue'
    try { $version = (& $Candidate -version 2>&1 | Out-String) } catch { return $false } finally { $ErrorActionPreference = $prev }
    return ($version -match 'version "21(?:\.|")')
}

function Resolve-Java21([string] $JavaHome) {
    $candidates = @()
    if ($JavaHome) { $candidates += (Join-Path $JavaHome 'bin/java.exe') }
    if ($env:JAVA_HOME) { $candidates += (Join-Path $env:JAVA_HOME 'bin/java.exe') }
    $pathJava = Get-Command java.exe -ErrorAction SilentlyContinue
    if ($pathJava) { $candidates += $pathJava.Source }
    foreach ($searchRoot in @(
        (Join-Path $HOME '.jdks'),
        'C:\Program Files\Java',
        'C:\Program Files\Eclipse Adoptium',
        'C:\Program Files\Microsoft',
        'C:\Program Files\BellSoft'
    )) {
        if (Test-Path -LiteralPath $searchRoot) {
            Get-ChildItem -LiteralPath $searchRoot -Directory -ErrorAction SilentlyContinue |
                Sort-Object Name -Descending |
                ForEach-Object { $candidates += (Join-Path $_.FullName 'bin/java.exe') }
        }
    }
    foreach ($candidate in $candidates) {
        if (Test-Java21Binary $candidate) { return (Resolve-Path -LiteralPath $candidate).Path }
    }
    throw 'JDK 21 was not found. Install JDK 21 or set JAVA_HOME to your JDK 21 folder.'
}

function Resolve-Distribution([string] $Directory) {
    if ($Directory) { return (Resolve-Path -LiteralPath $Directory).Path }
    $parent = Split-Path -Parent $PSScriptRoot
    if (Test-Path -LiteralPath (Join-Path $parent 'orchestrix-coordinator.jar')) { return $parent }
    return (Resolve-Path -LiteralPath (Join-Path $parent 'dist')).Path
}

function Read-LaunchRecord([string] $Directory) {
    $record = Join-Path $Directory 'data/coordinator.pid.json'
    if (Test-Path -LiteralPath $record) { return Get-Content -Raw -LiteralPath $record | ConvertFrom-Json }
}

function Find-OwnedCoordinator($Record) {
    if (!$Record) { return }
    $process = Get-Process -Id $Record.pid -ErrorAction SilentlyContinue
    if ($process -and $process.ProcessName -eq 'java' -and $process.StartTime.ToUniversalTime().Ticks -eq [long]$Record.startTicks) { return $process }
}

function Assert-FreePort([int] $Port) {
    $listener = [System.Net.Sockets.TcpListener]::new([Net.IPAddress]::Loopback, $Port)
    try { $listener.Start() } catch { throw "Port $Port is unavailable" } finally { $listener.Stop() }
}

