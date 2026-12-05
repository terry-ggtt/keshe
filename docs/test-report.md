# Windows 11 验收报告

本机验证使用 JDK 21.0.2、Maven Wrapper 3.9.11、Node.js 24.19.0 和 Chrome。验证入口为 `scripts/test.ps1`。该脚本使用单独的端口、日志和 H2 文件启动分发包，运行结束后停止这次验收创建的 JVM。

## 自动化测试

| 组件 | 通过数 | 覆盖范围 |
| --- | ---: | --- |
| Common | 4 | 协议编码、模型序列化与数据默认值 |
| Transport | 4 | 半包、粘包、CRC、超长帧、非法 JSON、关联响应和 NIO 重连 |
| Scheduler | 5 | Kahn 校验、并行合流、阻塞唤醒、超时重试、取消、旧 attempt 和 Worker 退出 |
| Resource | 6 | FIFO、2PL、租约、fencing、等待版本、两至七节点环路、去重和受害者选择 |
| Coordinator | 3 | Spring Boot、REST 错误、H2 回滚与 Spring WebSocket 实时推送 |
| React | 4 | 页面与 API 数据、DAG 编辑、消息去重和状态渲染 |

Java 测试 22 项、前端测试 4 项，失败与跳过均为 0。Worker 的任务执行、恢复和进程管理由独立 JVM 端到端测试覆盖。JaCoCo 报告位于各模块的 `target/site/jacoco/index.html`。模块级报告只统计对应 Maven 测试 JVM 中记录的执行。

| JaCoCo 模块 | 执行行 / 总行 |
| --- | ---: |
| Common | 37 / 99 |
| Transport | 196 / 247 |
| Scheduler | 226 / 270 |
| Resource | 115 / 167 |
| Coordinator | 123 / 589 |

## 二十项验收

| 编号 | 项目 | 结果 | 实测依据 |
| --- | --- | --- | --- |
| 1 | 六模块 Maven | PASS | Wrapper 的整个 reactor 构建成功 |
| 2 | Coordinator | PASS | 分发 JAR 启动，HTTP 健康检查成功 |
| 3 | Worker | PASS | 三个不同的在线 Worker PID |
| 4 | ResourceNode | PASS | 两个不同的在线资源进程 PID |
| 5 | NIO IPC | PASS | 注册、派发、锁和探测消息跨进程投递 |
| 6 | 二进制帧 | PASS | 增量喂入拆分帧并解出连续帧，异常帧得到拒绝 |
| 7 | 进程管理 | PASS | 心跳更新时间前移，正常停止确认，Worker 崩溃后新 PID 注册 |
| 8 | DAG | PASS | Kahn 排序、循环和非法依赖测试 |
| 9 | 调度 | PASS | B/C 执行区间重叠，D 在两者结束后启动，资源等待后被唤醒 |
| 10 | 超时重试 | PASS | 第一次记录 Task timeout，第二次 SUCCESS |
| 11 | 2PL | PASS | 获得 R1 后释放，跨分片申请 R2 得到 SHRINKING 拒绝 |
| 12 | 分布式锁 | PASS | R1 队列按 FIFO 授权，单 attempt 同时等待 R1/R2，分片重启后 token 增长 |
| 13 | Edge-Chasing | PASS | 两节点与三节点路径中包含不同 Worker，记录真实探测帧 |
| 14 | 死锁恢复 | PASS | 二节点在浏览器手动解除，三节点自动清理并成功重试 |
| 15 | H2 | PASS | 同一分发目录重启后仍能查询运行、死锁和事件记录 |
| 16 | React | PASS | TypeScript 和 Vite 生产构建，所有七个页面在 Chrome 加载 |
| 17 | WebSocket | PASS | 真实事件接收、浏览器显示，断开重连后重新获取快照 |
| 18 | 自动化测试 | PASS | 后端 22 项、前端 4 项，端到端脚本完成 |
| 19 | Windows 部署 | PASS | 验证 start、status、restart、stop 和旧进程退出 |
| 20 | 完整演示 | PASS | 六个预设场景均执行，其中 2PL 实验按设计拒绝非法申请 |

GitHub Actions 远程运行状态为 **NOT VERIFIED**，本机已运行其调用的相同 Windows 验证入口。性能基准为 **NOT VERIFIED**。


本次原始验收证据保存在 `artifacts/release-verification.log` 与 `artifacts/windows-e2e-20261201-140240-841/`。运行目录含 `e2e-report.json`、`restart-report.txt`、系统总览截图和二节点死锁截图。
