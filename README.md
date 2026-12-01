# 控制器期望代际重试、隔离恢复与写权接管账本

离线 Python/SQLite 云原生决策模拟项目。三个独立命令写入版本化证据，并支持跨系统报告重算。

`python -m cloudlab demo --db demo.sqlite`

`python -m unittest discover -s tests -v`

期望代际、退避预算及隔离恢复的纵向演示：

`python -m cloudlab.reconcile_cli demo --db queue.sqlite --fixture examples/reconcile-workflow.json`

期望对象和观测各有版本；迟到观测不替新代际确认。暂态失败按独立尝试票据指数退避，永久失败及预算耗尽进入隔离。成功必须有已确认副作用 ID；隔离重放会拒绝复用旧副作用 ID。所有尝试、终态和恢复回执保存在 SQLite，报告可按代际核对。

## 写权接管（write-authority handoff）

`python -m cloudlab.reconcile_cli handoff --db handoff.sqlite --fixture examples/handoff-workflow.json`

一个对象、两个控制器、两个目标。每个目标拥有**独立的 SQLite 库**（持久内容 + 提交记录 + 本地代际/租约栅栏），控制库与任何目标库都不共用事务。

**信任边界**：写效果只能由目标本地栅栏在提交点判定。许可携带 `object / generation / spec_digest / lease_epoch`；`Target.commit` 在**同一个 SQLite 事务**里重读本地栅栏并落盘，签发许可时或控制库中的任何校验结果都不会被复用。

**协议步骤**（均可分别调用，均由 `cloudlab.reconcile.WriteController` 暴露）：

1. `acquire` —— 控制器取得对象的租约纪元；
2. `advance` / `refresh_handoff` —— 通过目标的**管理通道**安装新栅栏并收集确认；只有全部目标确认后才进入 `ready`，否则为 `waiting`；
3. `issue` —— 仅在 `ready` 且租约有效时签发许可；
4. `deliver` —— 目标**写通道**接收许可（幂等，按 permit 持久化）；
5. `commit` —— 目标栅栏校验后提交；同一意图最多产生一个效果，换 `receipt_id`/`effect_id`/`permit_id` 都只会映射到原效果；
6. 控制器收到回执后记录 `effect_receipts` / `effect_dispositions`；
7. 接管推进把目标确认与当前租约纪元写入 `effect_handoffs`。

**通道可控**：`set_management_reachable` 让管理通道不可达（栅栏无法推进，新写被停）；`set_write_reachable` 让写通道不可达；`pause_commits` 让目标先接收、稍后提交；`set_authority_available` 让控制权威表不可达（立即停写并报告 `waiting`，不把等待记成恢复）。

**中断安全**：旧请求只被目标接收时，写权转移后其提交被栅栏拒绝；旧效果已提交但回执丢失时，新控制器通过 `adopt` 从目标提交证据恢复归责（不依赖调用者再填 `confirmed=true`），不同代际或不同意图的晚到效果不会完成当前票据，也不会被删除。被阻断的旧请求与未决效果都保留在 `effect_dispositions` 与报告里。`reconcile_report.build_report` 会重新打开目标库核对实际写入数、当前栅栏、拒绝原因与各代际终态。
