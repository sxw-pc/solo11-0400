# 控制器期望代际重试与隔离恢复账本

离线 Python/SQLite 云原生决策模拟项目。三个独立命令写入版本化证据，并支持跨系统报告重算。

`python -m cloudlab demo --db demo.sqlite`

`python -m unittest discover -s tests -v`

期望代际、退避预算及隔离恢复的纵向演示：

`python -m cloudlab.reconcile_cli demo --db queue.sqlite --fixture examples/reconcile-workflow.json`

期望对象和观测各有版本；迟到观测不替新代际确认。暂态失败按独立尝试票据指数退避，永久失败及预算耗尽进入隔离。成功必须有已确认副作用 ID；隔离重放会拒绝复用旧副作用 ID。所有尝试、终态和恢复回执保存在 SQLite，报告可按代际核对。

## 反馈发布控制器

`cloudlab/reconcile.py` 在同一代际/尝试账本上实现反馈驱动的发布控制器，范围为旧、新两个版本与有限槽位，采用**独立候选组验证后切流**策略：

- 本地模拟器（`ClusterSimulator`）实际推进并持久化实例启动、间歇失败、恢复与流量投递；fixture 只能注入故障窗口与提交代际，不能直接宣布阶段通过。虚拟时钟持久化，场景可确定性重放。
- 已承诺的最低服务容量只统计实际 Ready 且承担流量的实例；已分配未启动的槽位不计入。失败反馈到达后先摘流，绝不在验证未通过时退旧副本。
- 完成证明要求新代际真实处理足够验证流量且错误不超预算；没有流量的 Ready、迟到旧代际成功都不计入（按代际过滤请求证据）。
- 验证失败超预算则回滚流量、重置验证窗口并走账本暂态退避；重试预算耗尽进入隔离，旧服务全程保留。
- 容量不足（如无富余槽位）体现为 `awaiting-free-slot` 等待，不把预定计划冒充执行成功。
- `cloudlab/reconcile_report.py` 的 `build_rollout_report` 从实例、请求、路由与验证窗口证据逐 tick 重算容量承诺、完成证据与等待轨迹。

`python -m unittest tests.test_feedback_rollout -v`


