# 控制器期望代际重试与隔离恢复账本

离线 Python/SQLite 云原生决策模拟项目。三个独立命令写入版本化证据，并支持跨系统报告重算。

`python -m cloudlab demo --db demo.sqlite`

`python -m unittest discover -s tests -v`

期望代际、退避预算及隔离恢复的纵向演示：

`python -m cloudlab.reconcile_cli demo --db queue.sqlite --fixture examples/reconcile-workflow.json`

期望对象和观测各有版本；迟到观测不替新代际确认。暂态失败按独立尝试票据指数退避，永久失败及预算耗尽进入隔离。成功必须有已确认副作用 ID；隔离重放会拒绝复用旧副作用 ID。所有尝试、终态和恢复回执保存在 SQLite，报告可按代际核对。


