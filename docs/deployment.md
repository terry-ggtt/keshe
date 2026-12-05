# Windows 11 部署

需要 JDK 21、Node.js 22 或更高版本以及 PowerShell。浏览器验收使用 Chrome 或 Edge，定制安装路径可通过 `ORCHESTRIX_BROWSER` 设置。

```powershell
$env:JAVA_HOME = 'C:\path\to\jdk-21'
.\scripts\build.ps1
.\scripts\start.ps1
.\scripts\status.ps1
.\scripts\restart.ps1
.\scripts\stop.ps1
.\scripts\test.ps1
```

构建先运行前端自动化测试和 Vite，再用 Maven Wrapper 执行六模块 `clean verify`。Coordinator JAR 内含前端静态资源，Worker JAR 自带运行依赖并包含两个入口角色。分发目录包含 `config/application.yml`、`lib`、`data`、`logs` 和 `scripts`。可以复制 `dist` 并直接运行其中的 `scripts/start.ps1`。

启动脚本检查端口与必要文件，等待至少六个进程上线才退出。停止脚本用本次启动的随机令牌访问本机关闭接口，超时后核对 PID 与进程启动时间再强制终止。子进程由 Coordinator 管理，并在拥有它的 Coordinator 退出时自行结束。

默认 HTTP 8080，IPC 9091。端口可在配置中修改，也可通过 `-HttpPort` 和 `-IpcPort` 覆写。前端开发可运行 `npm ci` 和 `npm run dev`，Vite 把 API 与 WebSocket 转发到本地 8080。后端开发可启用 `dev` 配置从 Worker 的 Maven target 目录读取 JAR。测试配置使用 H2 内存库，demo 配置开启模块调试日志。

Windows CI 使用 Java 21、Node.js 24 和 `scripts/test.ps1`，归档浏览器截图、端到端报告、Surefire 和 JaCoCo 结果。

