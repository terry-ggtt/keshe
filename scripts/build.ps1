param([string] $JavaHome, [switch] $SkipTests)
. "$PSScriptRoot/common.ps1"
$root = Split-Path -Parent $PSScriptRoot
$java = Resolve-Java21 $JavaHome
$env:JAVA_HOME = Split-Path -Parent (Split-Path -Parent $java)
$nodeMajor = [int]((& node --version).TrimStart('v').Split('.')[0])
if ($nodeMajor -lt 22) { throw 'Node.js 22 or newer is required.' }

Push-Location (Join-Path $root 'orchestrix-frontend')
try {
    & npm.cmd ci --no-audit --no-fund
    if ($LASTEXITCODE -ne 0) { throw 'npm ci failed' }
    if (!$SkipTests) {
        & npm.cmd test
        if ($LASTEXITCODE -ne 0) { throw 'Frontend tests failed' }
    }
    & npm.cmd run build
    if ($LASTEXITCODE -ne 0) { throw 'Frontend build failed' }
} finally { Pop-Location }

Push-Location $root
try {
    $options = @('-B', 'clean', 'verify')
    if ($SkipTests) { $options += '-DskipTests' }
    & "$root/mvnw.cmd" @options
    if ($LASTEXITCODE -ne 0) { throw 'Maven verification failed' }
    foreach ($sub in @('dist','dist/lib','dist/config','dist/data','dist/logs','dist/scripts')) {
        New-Item -ItemType Directory -Path $sub -Force | Out-Null
    }
    Copy-Item -LiteralPath 'orchestrix-coordinator/target/orchestrix-coordinator.jar' -Destination 'dist/orchestrix-coordinator.jar' -Force
    Copy-Item -LiteralPath 'orchestrix-worker/target/orchestrix-worker.jar' -Destination 'dist/lib/orchestrix-worker.jar' -Force
    if (!(Test-Path -LiteralPath 'dist/config/application.yml')) {
        Copy-Item -LiteralPath 'orchestrix-coordinator/src/main/resources/application.yml' -Destination 'dist/config/application.yml'
    }
    foreach ($name in @('common','start','stop','restart','status')) {
        Copy-Item -LiteralPath "scripts/$name.ps1" -Destination "dist/scripts/$name.ps1" -Force
    }
    Write-Host "Distribution ready: $root/dist"
} finally { Pop-Location }

