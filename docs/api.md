# REST API 与实时事件

REST 基准路径为 `/api/v1`。成功返回 `{"ok":true,"data":...,"error":null}`。非法参数和 DAG 错误返回 HTTP 400，找不到实体返回 404。时间使用 ISO-8601，前端按本机时区展示。

| 方法 | 路径 | 用途 |
| --- | --- | --- |
| GET | /system/health、/system/overview、/system/config | 健康、实时快照和配置 |
| GET | /processes | JVM 角色、PID、状态、槽位、心跳 |
| POST | /processes/start、/processes/stop、/processes/restart | 请求体为 `{"id":"Worker-1"}` |
| GET | /workflows、/workflows/{id} | 工作流定义 |
| POST | /workflows、/workflows/validate | 保存和校验工作流，请求体为 WorkflowDefinition |
| POST | /workflows/{id}/run、/workflows/{id}/cancel | 运行定义或取消指定执行，取消参数可以是 run ID |
| GET | /runs、/tasks、/tasks/{id}、/tasks/{id}/attempts | 查询运行、任务与 attempt 历史，任务列表支持 `runId` |
| POST | /tasks/{id}/cancel | 取消任务与依赖它的任务 |
| GET | /resources、/resources/locks、/resources/waiting | 实时资源快照、锁与等待边 |
| GET | /deadlocks | 查询死锁记录和恢复状态 |
| POST | /deadlocks/config、/deadlocks/detect、/deadlocks/{id}/resolve | 设置两个自动开关、触发探测或启动恢复 |
| GET | /scenarios | 六个预设实验 |
| POST | /scenarios/{id}/run、/scenarios/reset | 启动指定实验或请求取消所有运行中的工作流 |
| GET | /events | 最近 1000 事件或带 `after` 和 `limit` 的游标查询 |

`/ws/events` 推送 `eventId`、`eventType`、`timestamp`、`source`、`target`、`workflowId`、`taskId` 和 `payload`。浏览器重连时重新读取总览快照，用事件 ID 进行合并。控制台保留最新事件窗口，完整游标查询可从 API 翻页。

