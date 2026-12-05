# Orchestrix 开发记录

## 2026-12-01 — 六模块编排与分布式死锁实验交付

- 请求：在当前空工作区实现完整 Orchestrix，包括 NIO IPC、真实子 JVM、DAG 调度、分片两阶段锁、Edge-Chasing、可视化、持久化、Windows 脚本和课程设计文档。
- 澄清：无。默认运行在 Windows 本地回环，Coordinator 启动三个 Worker 和两个 ResourceNode，Worker JAR 使用角色参数承载两种子进程入口。
- 范围：六模块 Maven、独立 React 工程、分发目录、Windows CI、六个可执行场景和测试报告。
- 调用链：React 操作 → REST → Scheduler → NIO 二进制 IPC → Worker → ResourceNode → Worker 报告或发送探测 → Coordinator 写入 H2 并通过 WebSocket 更新页面。
- 文件：
  - 根 `pom.xml`、各模块 `pom.xml`、`mvnw`、`mvnw.cmd`、`.mvn/wrapper/maven-wrapper.properties` 和 `.gitignore` 管理版本、模块依赖、打包、覆盖率和生成物。
  - common 的 `Models`、`Protocol`、`Json`、`ResourceRouting`、`StorageProvider` 和 `MemoryStorage` 提供模型、协议、资源归属与存储契约。
  - transport 的 `FrameEncoder`、`FrameDecoder`、`NioReactor` 和 `NodeLink` 负责帧解析、有界 IPC、关联响应和重连心跳。
  - scheduler 的 `Dag`、`Scheduler` 和 `TaskStateMachine` 负责校验、状态、依赖、并发槽位和 attempt 生命周期。
  - resource 的 `LockTable`、`ResourceNode`、`EdgeChaser` 和 `VictimPolicy` 实现锁授予、边版本、验证及受害者选择。
  - worker 的 `WorkerMain`、`WorkerRuntime` 和 `TaskHandlerRegistry` 提供两种进程入口、受控任务执行和本地探测逻辑。
  - coordinator 的 `CoordinatorApplication`、`ControlPlane`、`ProcessManager`、`ApiController`、`LocalShutdown`、`Scenarios`、`JdbcStorage`、`Settings`、`EventStream` 和 `WebSockets` 装配服务。资源目录包含 `application.yml`、`logback-spring.xml` 和 Flyway 的 `V1__orchestrix.sql`。
  - 前端的 `App.tsx`、`Graphs.tsx`、`model.ts`、`live.ts`、`main.tsx` 和 `styles.css` 实现七页界面。根级 `index.html`、`package.json`、`package-lock.json`、`tsconfig.json`、`vite.config.ts` 提供可复现构建。
  - `ModelsTest`、`TransportTest`、`SchedulerTest`、`LockTableTest`、`EdgeChaserTest`、`CoordinatorTest`、`App.test.tsx` 和前端 `scripts/e2e.mjs` 提供自动化验收。
  - `scripts/common.ps1`、`build.ps1`、`start.ps1`、`stop.ps1`、`restart.ps1`、`status.ps1`、`test.ps1` 与 `.github/workflows/windows.yml` 提供分发和 Windows 验证流程。
  - `README.md` 与 `docs/` 下的十二篇文档提供架构、协议、进程、调度、锁、探测、存储、API、部署、演示和验收证据。
- 决策：使用 attempt 防护晚到结果，使用 H2 序列为不同 ResourceNode 进程分配 fencing epoch。探测由 Worker 从局部等待边转发，复核由权威分片完成。Coordinator 重启将未完成运行归档为 INTERRUPTED。
- 验证：JDK 21 和 Maven Wrapper 构建成功。JUnit 22 项、Vitest 4 项通过。通过 Chrome、真实 WebSocket 和六个独立 JVM 完成 Windows E2E，验证重连、六个预设场景、AND 等待、故障恢复、H2 重启保留和最终进程清理。详见测试报告。
- 后续：启动配置面向本地演示。远程 Actions 和性能基准尚未实测。跨分片复核与取消之间保留状态变化窗口。


## 2026-12-01 — 增加可逐步推进的答辩演示台

- 请求：让运行过程在答辩时可观察、可讲解，尤其是快速消失的分布式死锁。
- 澄清：无。先聚焦二节点和三节点死锁，提供可重复运行的手动演示。
- 范围：新增答辩演示入口、真实持锁屏障控制、按运行触发探测、探测路径回放和恢复事件视图。
- 调用链：启动演示 → 场景 API → Scheduler 派发 guided attempt → Worker 获取第一把锁并请求屏障 → Coordinator 接收推进操作 → Worker 发起第二次锁申请 → 用户触发本次运行的 Probe → 复核环路 → 逐跳查看已记录事件 → 用户恢复 → 锁清理和重试。
- 文件：
  - `Models.java`、`Scheduler.java` 和 `WorkerRuntime.java` 传递运行级 guided 标志，并按 run ID 发起探测。
  - `ControlPlane.java`、`ApiController.java` 和 `Scenarios.java` 装配演示 API、屏障门控、手动恢复策略和 180 秒演示 attempt。
  - `App.tsx`、`DemoStage.tsx` 和 `demo.css` 提供演示入口、实时图、颜色和当前 IPC 跳的控制。
  - `orchestrix-frontend/scripts/e2e.mjs` 验证现有场景与完整三节点演示；`README.md` 和 `docs/demo-guide.md` 增加操作入口。
- 决策：真实后台探测以 IPC 实际速度发生，页面可用逐跳回放延长每个环节的讲解时间。运行级标记保留全局自动检测和恢复设置。
- 验证：Windows JDK 21 Maven 构建、22 项 JUnit、4 项 Vitest、14 项浏览器与多 JVM 检查通过。另实测二节点双向标注及取消释放。更新本地 8080 后验证六个节点、WebSocket 与演示入口，保留原有 8 条运行记录。
- 后续：可增加正常竞争与死锁的同屏对照、进程故障注入和答辩证据导出。

## 2026-12-02 — 亮色答辩视觉升级、算法决策透明面板与混沌故障注入台

- 请求：全面改进完善项目并升级展示效果，面向课程设计答辩与老师评审提供常态化亮色主题、动态集群拓扑、升级版路演舞台、混沌故障注入与算法决策透明面板。
- 范围：
  - 后端新增 `POST /api/v1/processes/kill` 混沌崩溃注入动作、`failover` 弹性容错实验场景、Edge-Chasing 两轮 `LOCK_VALIDATE` 微秒级耗时采集与 `VictimPolicy` 候选评分裁决审计 (`DEADLOCK_VERIFIED` 事件及 `overview.decisions`)。
  - 前端重构为高对比度亮色工程主题，支持全屏答辩视图 (`F`)、教室大字号投影模式 (`P`) 与真实运行证据 Markdown 报告一键导出。
  - 动态拓扑图叠加实时 NIO IPC 消息脉冲、Worker 槽位进度条、分片锁持有与排队连线，并解码 64 位 `Fencing Token = (Epoch << 32) | Seq`。
  - 答辩路演舞台集成同步讲解提词卡、评审追问应答卡、算法决策透明化面板、混沌故障注入工作台与一键四幕全自动路演。
