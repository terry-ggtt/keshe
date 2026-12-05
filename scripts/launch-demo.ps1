param(
    [string] $JavaHome,
    [int] $HttpPort,
    [int] $IpcPort,
    [switch] $Rebuild,
    [switch] $Stop,
    [switch] $NoBrowser,
    [switch] $NonInteractive
)
$ErrorActionPreference = 'Stop'
$root = Split-Path -Parent $PSScriptRoot
. "$PSScriptRoot/common.ps1"

Write-Host ''
Write-Host '============================================================' -ForegroundColor Cyan
Write-Host '   Orchestrix · 分布式任务编排与死锁检测系统 一键演示引导   ' -ForegroundColor Cyan
Write-Host '============================================================' -ForegroundColor Cyan

try {
    if ($Stop) {
        Write-Host '[1/1] 正在优雅停止 Orchestrix 多进程集群...' -ForegroundColor Yellow
        & "$PSScriptRoot/stop.ps1"
        Write-Host '[完成] 全部 6 个 JVM 节点已安全退出。' -ForegroundColor Green
        if (!$NonInteractive) { Write-Host ''; Read-Host '按回车键关闭窗口' }
        exit 0
    }

    $javaExe = Resolve-Java21 $JavaHome
    $resolvedJavaHome = Split-Path -Parent (Split-Path -Parent $javaExe)
    Write-Host "[1/3] 已定位 JDK 21: $resolvedJavaHome" -ForegroundColor Green

    $distJar = Join-Path $root 'dist/orchestrix-coordinator.jar'
    if ($Rebuild -or !(Test-Path -LiteralPath $distJar -PathType Leaf)) {
        Write-Host '[2/3] 正在构建前后端与多模块分发包 (首次运行或指定 -Rebuild)...' -ForegroundColor Yellow
        & "$PSScriptRoot/build.ps1" -JavaHome $resolvedJavaHome -SkipTests
    } else {
        Write-Host '[2/3] 已就绪可执行分发包: dist/orchestrix-coordinator.jar' -ForegroundColor Green
    }

    $distDir = Join-Path $root 'dist'
    $record = Read-LaunchRecord $distDir
    $runningProc = Find-OwnedCoordinator $record
    if ($runningProc) {
        $port = $record.port
        Write-Host "[3/3] 检测到集群已在运行中 (Coordinator PID $($runningProc.Id), 端口 $port)" -ForegroundColor Green
    } else {
        Write-Host '[3/3] 正在启动 1 个 Coordinator + 3 个 Worker + 2 个 ResourceNode 子进程...' -ForegroundColor Yellow
        $startArgs = @{ JavaHome = $resolvedJavaHome }
        if ($HttpPort) { $startArgs['HttpPort'] = $HttpPort }
        if ($IpcPort) { $startArgs['IpcPort'] = $IpcPort }
        & "$PSScriptRoot/start.ps1" @startArgs
        $record = Read-LaunchRecord $distDir
        $port = if ($record) { $record.port } elseif ($HttpPort) { $HttpPort } else { 8080 }
    }

    $baseUrl = "http://127.0.0.1:$port"
    Write-Host ''
    Write-Host '---------------- 当前在线独立 JVM 进程拓扑 ----------------' -ForegroundColor Cyan
    & "$PSScriptRoot/status.ps1"
    Write-Host '------------------------------------------------------------' -ForegroundColor Cyan
    Write-Host "  系统总览地址 : $baseUrl/#overview" -ForegroundColor White
    Write-Host "  答辩演示舞台 : $baseUrl/#demo" -ForegroundColor Green
    Write-Host '  演示快捷键   : [Space] 推进步骤  [->] 逐跳回放  [F] 全屏答辩  [P] 大字号投影' -ForegroundColor Gray
    Write-Host '  停止集群方法 : 双击根目录下的「一键停止服务.bat」' -ForegroundColor Gray
    Write-Host '============================================================' -ForegroundColor Cyan

    if (!$NoBrowser) {
        Start-Process "$baseUrl/#overview" | Out-Null
    }
} catch {
    Write-Host ''
    Write-Host "[错误] 启动失败: $($_.Exception.Message)" -ForegroundColor Red
    if (!$NonInteractive) { Write-Host ''; Read-Host '按回车键关闭窗口' }
    exit 1
}

if (!$NonInteractive) {
    Write-Host ''
    Read-Host '浏览器已打开，后台集群正在运行中。按回车键可关闭此提示窗口（不影响后台服务）'
}