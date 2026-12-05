# 紧急撤回与批次版本钉扎契约（M8 · `operator_rollback`）

>  incident：晚高峰加价算子 `mk-v2.0.0-peak-bad` 的 `evening_peak_eta_bias_sec=210`
> 把晚高峰接驾 ETA 系统性算偏。运营发出紧急撤回，回执必须说明**撤回从哪一批开始生效**；
> 未出派请求尽快停用旧算子；同一批司机请求只能按一个版本算完；已出派批次保留原版结果供复核；
> 撤回重试不得重复改写台账、不得让区域运力扣两次；历史批次与缓存的保留期由系统裁定。

实现位置：`src/ride_eta_features/operator_rollback/`（第 8 个物理隔离子包，仅依赖
`core` 与 `transform_ver_router`，不反向依赖血缘编排）。测试：`tests/test_operator_rollback.py`
（14 个用例）。演练样例：`sample_data/rollback_incident.json`，入口
`python -m ride_eta_features.cli rollback-demo` 与 `POST /api/rollback/demo`。

## 1. 核心概念与状态机

| 对象 | 表 | 关键约束 |
| --- | --- | --- |
| 调度批次 `DispatchBatchRecord` | `dispatch_batches` | `(family, batch_seq)` 有序；`batch_id` 主键；`state ∈ PENDING/COMPUTING/DISPATCHED/COMPLETED/CANCELLED` |
| 版本钉扎 | `dispatch_batches.pinned_version_id / pinned_fingerprint` | **一次写入、永不变更**；重复钉同一版本返回原钉，钉不同版本抛 `BatchPinConflictError` |
| 冻结结果快照 `BatchSnapshotRecord` | `batch_result_snapshots` | `batch_id` 主键，insert-once；绑定 `(version_id, config_fingerprint, batch_checksum)`；撤回只改复核标记，不改 `result_json` |
| 撤回单 `RollbackOrder` | `rollback_orders` | `rollback_id` 即客户端幂等令牌，`idempotency_key` 唯一；状态 `REQUESTED → APPLIED / FAILED`，FAILED 可同 id 重试 |
| 撤回台账 | `rollback_ledger_entries` | 每个 saga 步骤一个确定性幂等键 `rb:{rollback_id}:{step}`（唯一），只追加 |
| 运力流水 | `zone_capacity_reservations` / `zone_capacity_balances` | 每条扣减一个唯一 `idempotency_key`；余额只在 insert 获胜（`changes()==1`）时 UPSERT |

批次生命周期与版本钉扎的时序：

```
register_batch(PENDING)
   └─ pin_batch_version  ── 解析当前 ACTIVE 版本（或显式 version_id），写不可变 pin，PENDING→COMPUTING
        └─ MarkupEtaOperator.compute_batch（整批同一 spec，校验全行 version/fingerprint 唯一）
             └─ commit_batch_dispatch：校验结果 provenance == pin → 冻结快照 + 幂等扣运力 → DISPATCHED
```

钉扎发生在**整批计算之前**，因此同一批 3~6 个司机请求不可能一半走旧版、一半走新版；
批次一旦钉到被撤回版本（含撤回瞬间正在计算的 COMPUTING 批），按钉住的版本算完并冻结，
不中途换版。

## 2. 撤回 Saga 与回执边界

`OperatorRollbackService.issue_rollback(RollbackRequest)` 执行六步 saga，每步先查台账：
已 journal 的步骤在重试时直接回放其载荷、不重复执行副作用。

1. `ROLLBACK_REQUESTED`：撤回请求入台账（含 rollback_id、坏版本、替代版本、生效时刻）。
2. `REVOKE_BAD_VERSION`：`transform_versions.status → REVOKED`。**只改路由状态**，
   原始半开生效窗与指纹保留为证据；`resolve_active` 只选 `ACTIVE`，新认领批次立即路由不到坏版本。
3. `ACTIVATE_REPLACEMENT`：二选一——
   * `replacement_version_id`：使用已存在的 ACTIVE 替代世代（族必须一致）；
   * `restore_from_version_id`：把已知好版本的 `params/upstream` 克隆为
     `{source}-rb-restore-{rollback 后缀}`，生效窗 `[effective_ts, effective_ts + restore_ttl_sec)`，
     在坏版本已 REVOKED 后注册，不会触发重叠拦截。
4. `EVICT_OLD_CACHE`：`DELETE FROM feature_cache_meta WHERE version_id = <坏版本>`，
   返回驱逐行数。按版本整代驱逐，杜绝旧指纹缓存被新批次误用。
5. `MARK_BOUNDARY`：按 `(family, batch_seq)` 分类全部批次：
   * 钉在坏版本且已 DISPATCHED/COMPLETED（或已钉的 PENDING）→ `dispatched_frozen_batch_ids`；
   * 钉在坏版本且 COMPUTING → `in_flight_honored_old_batch_ids`（尊重钉扎，算完保留）；
   * 未钉版本的 PENDING → `rerouted_pending_batch_ids`；
   * **`effective_from_batch_id` = 排序后第一个未钉 PENDING 批**；没有则为
     `None` + `boundary_rule=NEXT_BATCH_CLAIM_AFTER_SWITCH`（回执给出下一个 seq）。
6. `PRESERVE_REVIEW_HOLDS`：逐批校验冻结快照存在、`version_id == 坏版本`、checksum 非空
   （缺失或 provenance 不符直接失败，绝不伪造证据），然后自动置 `review_hold=1 / UNDER_REVIEW`，
   汇总每批 checksum 与分区域运力扣减。

回执 `RollbackReceipt` 含：`rollback_id/status/attempt_count/idempotent_replay`、
坏/好版本 id 与指纹、**`effective_from_batch_id` / `effective_from_batch_seq` / `boundary_rule`**、
中文 `boundary_statement`（直接回答“从哪一批生效、哪些旧批保留”）、冻结/改道批次清单、
`preserved_artifacts`（checksum + 运力）、`cache_evicted_rows`、六步台账回放标记、
`receipt_digest = SHA256(规范回执字段)`。

失败与重试语义：

* 任一步骤抛错（含 `inject_fault(step, times)` 演练注入）→ 订单持久化为 `FAILED` 与失败回执
  （`last_error`、已完成步骤、失败陈述），已提交的台账步骤与副作用保留；
  已出派快照与运力余额在失败前后逐字节/逐数值不变。
* `retry_rollback(rollback_id)` 从订单 `request_json` 恢复原请求续跑；journal 命中的步骤跳过，
  未完成步骤（含失败点）重放。典型演练：首试在 `MARK_BOUNDARY` 失败（台账 4 条），
  重试后台账恰为 6 条、`attempt_count=2`、回执 APPLIED、边界为 `rb_batch_1812`（第 3 批）。
* APPLIED 后再以同一 `rollback_id` 调用 → 返回原回执副本且 `idempotent_replay=True`，
  零新副作用；台账恒为 6 行、订单恒为 1 行、回执 digest 不变。

## 3. 运力恰好一次

出派提交 `commit_batch_dispatch` 在单个 SQLite 事务内：insert-once 快照 → 批次置 DISPATCHED →
按 `{idempotency_key or dispatch-commit:{batch_id}}:cap:{batch_id}:{zone_id}` 插入运力流水
（`INSERT OR IGNORE`，确定性 `reservation_id`），仅当 `changes()==1` 时对
`zone_capacity_balances` 做 UPSERT 累加。批次级快照已存在时直接回放，不进入扣减路径。
因此：提交重试、撤回重试、重复 HTTP 调用都不会让同一区域运力扣两次
（测试 `TestCapacityExactlyOnce` 与场景 `duplicate_commit_replayed` 验证）。

## 4. 缓存与“旧结果不得冒充新批次”

* 算子缓存 `feature_cache_meta` 本就按 `(version_id, config_fingerprint)` 绑定，编码器命中前
  校验指纹/版本，不符即删除重算（M3/M4 既有不变量）。
* 撤回在 saga 第 4 步按坏版本整代驱逐缓存；保留其他版本缓存。
* 批次冻结快照自带完整结果与版本指纹，独立于缓存表；`commit_batch_dispatch` 强制
  `result.version_id/fingerprint == batch pin`，不匹配抛 `BatchProvenanceError` 且不写快照。
  即“缓存里的旧结果”无法作为新批次结果落账。

## 5. 保留裁定（系统策略，可配置）

`RetentionPolicy`（`configs/ride_feature_policy.json → operator_rollback.retention`）：

| 数据类别 | 保留裁定 | 默认 |
| --- | --- | --- |
| 被撤回版本的已出派批次快照 | 撤回时自动加复核冻结（`UNDER_REVIEW`），**只读保留至复核结案**；未进入复核流程的按兜底期 | 365 天 |
| 普通已出派批次快照 | 出派时刻起保留 | 90 天 |
| 复核结论 `REVIEWED_KEEP` | 永久保留 | — |
| 复核结论 `REVIEWED_RELEASED` | 冻结解除，下一次 GC 即删 | — |
| `feature_cache_meta` | 撤回时立即驱逐坏版本缓存；其余可重算缓存按更新时间过期 | 7 天 |
| 撤回单 + 撤回台账 | 审计台账长期保留，仅清理超过 horizons 的 APPLIED 单及其台账 | 730 天 |
| 区域运力流水/余额 | 财务审计记录，**不参与 GC** | 永久 |

`OperatorRollbackService.enforce_retention(now_ts, dry_run=...)` 返回 `RetentionReport`
（每类 deleted/kept/protected 计数与逐条决策明细）；`GET /api/rollback/retention-policy`
返回裁定文本，`POST /api/rollback/retention/enforce` 支持 `dry_run` 与模拟 `now_ts`；
CLI：`python -m ride_eta_features.cli rollback-retention [--enforce|--dry-run] [--now-ts ...]`。

## 6. 公开接口

* 服务：`OperatorRollbackService(store, router_service=None, policy=None)`
  （别名 `RollbackService`；`ride_eta_features.transform_ver_router.rollback` 为兼容再导出）。
* 主要方法：`register_pending_batch / pin_batch / run_markup_batch / commit_batch /
  issue_rollback / retry_rollback / get_receipt / list_rollbacks / inject_fault /
  hold_batch_for_review / close_batch_review / capacity_balances / retention_ruling /
  enforce_retention`。
* HTTP：`POST /api/rollback/issue`、`POST /api/rollback/retry`、
  `GET /api/rollback/receipt`、`GET /api/rollback/orders`、`GET /api/rollback/batches`、
  `GET /api/rollback/batch`、`POST /api/rollback/review/hold`、
  `POST /api/rollback/review/close`、`GET /api/rollback/retention-policy`、
  `POST /api/rollback/retention/enforce`、`POST /api/rollback/demo`。
* 已挂载到编排服务：`RideFeatureLineageService.rollback`（与 `version_router` 共享同一实例），
  因而 `ApiContext.service.rollback` 与既有 M1–M7 流水线共用一个 SQLite WAL 库。

## 7. 与业务诉求的逐条对应

| 运营诉求 | 机制与验证 |
| --- | --- |
| 回执说明撤回从哪一批生效 | `RollbackReceipt.effective_from_batch_id/seq` + `boundary_statement`；场景断言为 `rb_batch_1812`（第 3 批） |
| 未出派请求尽快停用旧算子 | saga 第 2 步即时 `REVOKED`，`resolve_active` 不再选中；边界批之后全部路由替代版本 |
| 同一批只按一个版本算完 | 批次级不可变 pin + `MarkupEtaOperator` 全行版本/指纹唯一性校验 + 冲突拒绝 |
| 已出派批次撤回失败也保留原版 | 快照 insert-once 只读冻结；失败路径不触碰结果；PRESERVE 步校验 provenance/checksum；场景首试 FAILED 后 `rb_batch_1801/1806` 校验和与 +210s ETA 不变 |
| 不拿缓存旧结果冒充新批次 | 版本整代缓存驱逐 + commit provenance 强校验 + 编码器指纹自愈 |
| 重试不重复改写台账 | 步骤级幂等键 + journal 回放；重试后台账恒 6 行、订单 1 行、digest 不变 |
| 区域运力不扣两次 | 运力流水唯一幂等键 + `changes()==1` 才更新余额 + 提交快照回放 |
| 历史批次与缓存保留到哪一步 | 显式 `RetentionPolicy` 裁定 + 复核冻结/结案生命周期 + dry-run/enforce GC 报告 |
