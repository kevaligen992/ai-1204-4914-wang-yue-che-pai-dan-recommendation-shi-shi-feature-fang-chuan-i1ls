# 系统设计文档 · 网约车派单推荐实时特征防穿越与超时兜底（`ride_eta_features`）

## 1. 系统定位与架构概览

- 领域：AI/ML - 搜索与推荐
- 核心机制：基于 SQLite WAL 持久化水位线与算子世代版本，串联半开时间窗防未来穿越、迟到埋点隔离与空正样本安全评估、Welford 单趟稳定归一化、三级历史先验与温度校准 OOD 拒识、批不变动态 Padding 装配及事件守恒血缘台账。
- 使用者与场景：搜推特征平台与派单算法工程师验证线上实时特征在乱序迟到、未来完单泄密、版本切换、超时缺流与极端异常路况下的数值一致性与可回溯性。
- **业务对象与输出**：对象：网约车顺路推荐行程行为流与实时特征算子世代；结果：防未来事件穿越且带区域历史均值兜底的派单特征批
- **运行与存储基线**：零第三方运行时依赖；持久化采用本地 SQLite WAL 事务与原子 JSON 快照写入，支持只读目录挂载下自动回退临时运行目录。

## 2. 子系统职责与模块边界

各功能子系统采用物理子包隔离，仅通过公开契约（`contracts.py` / `service.py` / `__init__.py`）交互，模块依赖保持严格有向无环图（DAG）。

| 子系统 | 核心职责 | 调用入口 | 关键源码 | 对应测试 |
| --- | --- | --- | --- | --- |
| 行程水位线与防穿越闸门 | 推进区域单调水位线，按半开时间窗 `[start, end)` 拦截未来完单泄密与迟到轨迹 | `POST /api/watermark/gate` | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py` `src/ride_eta_features/trip_watermark_gate/contracts.py` `src/ride_eta_features/trip_watermark_gate/service.py` | `tests/test_trip_watermark_gate.py` |
| 迟到埋点隔离与安全统计 | 幂等登记迟到/穿越埋点原因码到 SQLite WAL，并执行空正样本安全指标评估 | `GET /api/quarantine` | `src/ride_eta_features/delayed_ping_isolator/isolator_engine.py` `src/ride_eta_features/delayed_ping_isolator/contracts.py` `src/ride_eta_features/delayed_ping_isolator/service.py` | `tests/test_delayed_ping_isolator.py` |
| 特征算子世代路由与失效 | 发布/路由算子版本，拦截生效时间窗重叠并校验 DAG 无环与配置指纹失效 | `POST /api/versions/register` | `src/ride_eta_features/transform_ver_router/version_engine.py` `src/ride_eta_features/transform_ver_router/contracts.py` `src/ride_eta_features/transform_ver_router/service.py` | `tests/test_transform_ver_router.py` |
| 滚动供需 Welford 编码器 | 对有效历史轨迹做 Welford 单趟均值方差归一化，按版本指纹失效陈旧缓存 | `POST /api/features/encode` | `src/ride_eta_features/rolling_supply_encoder/welford_encoder.py` `src/ride_eta_features/rolling_supply_encoder/contracts.py` `src/ride_eta_features/rolling_supply_encoder/service.py` | `tests/test_rolling_supply_encoder.py` |
| 区域先验兜底与 OOD 校准 | 对超时/稀疏区域执行三级历史先验回退，温度缩放校准置信度并拒识极端路况 OOD | `POST /api/features/backfill` | `src/ride_eta_features/zone_prior_backfill/prior_calibrator.py` `src/ride_eta_features/zone_prior_backfill/contracts.py` `src/ride_eta_features/zone_prior_backfill/service.py` | `tests/test_zone_prior_backfill.py` |
| 派单特征批不变装配器 | 将变长轨迹动态 Padding 拼批并保证 `batch=1` 与混长短拼批输出严格一致 | `POST /api/dispatch/pack` | `src/ride_eta_features/dispatch_batch_packer/batch_packer.py` `src/ride_eta_features/dispatch_batch_packer/contracts.py` `src/ride_eta_features/dispatch_batch_packer/service.py` | `tests/test_dispatch_batch_packer.py` |
| 跨模块特征血缘台账 | 校验全链路事件守恒，落盘 SQLite WAL 运行清单并原子导出 JSON 证据 | `POST /api/pipeline/run` | `src/ride_eta_features/ride_feature_lineage/lineage_ledger.py` `src/ride_eta_features/ride_feature_lineage/contracts.py` `src/ride_eta_features/ride_feature_lineage/service.py` | `tests/test_ride_feature_lineage.py` |
| 算子紧急撤回与批次版本钉扎 | 晚高峰加价算子 ETA 算偏时执行六步幂等撤回 Saga，回执声明生效批次边界；批次级不可变版本钉扎保证同批单版本；已出派结果快照冻结供复核；运力幂等扣减；分级保留裁定与 GC | `POST /api/rollback/issue` `/api/rollback/retry` `/api/rollback/receipt` `/api/rollback/demo` `/api/rollback/retention/enforce` | `src/ride_eta_features/operator_rollback/rollback_engine.py` `src/ride_eta_features/operator_rollback/contracts.py` `src/ride_eta_features/operator_rollback/service.py` `src/ride_eta_features/operator_rollback/markup_operator.py` `src/ride_eta_features/operator_rollback/scenario.py` | `tests/test_operator_rollback.py` |

## 3. 边界条件与可靠性设计

下表汇总系统在数值计算、时间窗口、并发版本、数据隔离及状态同步等关键边界上的工程保护策略：

| 边界场景 | 异常风险与背景 | 工程实现方案 | 代码位置 | 验证测试 |
| --- | --- | --- | --- | --- |
| 半开时间与数值区间边界 (行程时间戳恰好落在相邻时间窗边界 `t_end`) | 闭区间两端都计入，导致跨窗重复聚合 | 全链路采用半开区间 `[window_start, window_end)` 校验与切分 | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py:176` | `tests/test_trip_watermark_gate.py::TestTripWatermarkGate::test_half_open_window_boundary` |
| 版本生效时间窗重叠控制 | 新旧特征算子世代生效时间窗存在重叠；直觉处理易导致：两版同时生效，路由结果依赖查询顺序 | 半开区间重叠检测 `a.from < b.to and b.from < a.to`，冲突返回 `CONFLICT_BLOCKED` | `src/ride_eta_features/transform_ver_router/version_engine.py:119` | `tests/test_transform_ver_router.py::TestTransformVersionRouter::test_overlapping_effective_windows_blocked` |
| 单趟方差归约与零方差保护 | 动态加价特征存在 `1e5+eps` 大常数偏移或全常量零方差列；直觉处理易导致：`E[x^2]-E[x]^2` 抵消得负方差 `NaN`，或零方差除零崩溃 | Welford 单趟在线归约 `M2`，`eps` 置于 `sqrt(var + eps)` 内部并保有限敏感度 | `src/ride_eta_features/rolling_supply_encoder/welford_encoder.py:38` | `tests/test_rolling_supply_encoder.py::TestRollingSupplyEncoder::test_welford_huge_offset_prevents_catastrophic_cancellation` |
| 时序防穿越与折外隔离 (历史埋点混入未来 `event_ts` 或未来完单时间 `completion_ts`) | 未来完单信息泄漏进当前派单特征并拉前水位线 | 在进入聚合前严格校验 `event_ts <= cutoff` 且 `completion_ts <= cutoff`，拦截入隔离区 | `src/ride_eta_features/trip_watermark_gate/watermark_engine.py:156` | `tests/test_trip_watermark_gate.py::TestTripWatermarkGate::test_future_event_and_completion_leak_blocked` |
| 空集与零正样本安全评测 | 某区域评估桶全负样本或零预测命中；直觉处理易导致：算 Recall/F1/PR-AUC 触发 0/0 异常或用 100% 准确率掩盖风险 | 显式输出 `EMPTY_POSITIVE_BUCKET` / `NO_RELEVANT_HITS` 状态码与空桶计数 | `src/ride_eta_features/delayed_ping_isolator/isolator_engine.py:164` | `tests/test_delayed_ping_isolator.py::TestDelayedPingIsolator::test_empty_positive_bucket_safe_metrics` |
| 置信度校准与分布外拒识 | 未校准过自信分数叠加隧道 GPS 飘移等极端 OOD 路况；直觉处理易导致：高置信放行 265 km/h 与 5400s ETA 异常值污染排序 | 网格+三分搜索拟合温度缩放降低 ECE，结合 Mahalanobis 与物理边界触发 `ood_rejected` 回退 | `src/ride_eta_features/zone_prior_backfill/prior_calibrator.py:96` | `tests/test_zone_prior_backfill.py::TestZonePriorBackfill::test_ood_extreme_road_condition_triggers_explicit_rejection` |
| 单条与拼批推理结果一致性 | 短轨迹与长轨迹混批动态 Padding 装配；直觉处理易导致：跨样本统计或未掩码 Padding 污染池化向量导致单条与拼批不一致 | 仅用锁定区域先验归一化并对 `valid_mask==1` 做掩码注意力池化，误差 `<1e-6` | `src/ride_eta_features/dispatch_batch_packer/batch_packer.py:54` | `tests/test_dispatch_batch_packer.py::TestDispatchBatchPacker::test_batch1_vs_mixed_length_padded_batch6_invariance` |
| 版本与参数变更缓存自动失效 | 修改算子参数或上游 DAG 拓扑后静默复用旧聚合缓存或出现依赖环；直觉处理易导致：训练推理特征错位或拓扑解析死循环 | 3 色 DFS 检环并计算 `code_version + params + upstream` 指纹，变更自动驱逐旧缓存 | `src/ride_eta_features/transform_ver_router/version_engine.py:30` | `tests/test_transform_ver_router.py::TestTransformVersionRouter::test_param_update_changes_fingerprint_and_evicts_stale_cache` |
| 紧急撤回的生效批次边界与同批单版本 | 坏加价算子晚高峰 ETA 算偏后运营紧急撤回；直觉处理易导致：回执说不清从哪批生效、同一批请求随路由切换一半新一半旧、撤回瞬间在算的批被中途换版 | 批次计算前获取不可变版本钉扎（异版重钉抛错）；撤回 Saga 第 5 步按批次序号分类，`effective_from_batch_id` 取首个未钉 PENDING 批并写入回执与中文声明；已钉坏版的在算/已出派批尊重钉扎按旧版算完冻结 | `src/ride_eta_features/operator_rollback/rollback_engine.py:165` `:977` | `tests/test_operator_rollback.py::TestRollbackSagaAndReceipt::test_failed_then_retried_rollback_is_idempotent_and_names_boundary` |
| 撤回失败与重试的台账/运力幂等 | 撤回 Saga 中途失败后运营重试；直觉处理易导致：台账重复改写、回执重复落盘、区域运力在重试中扣两次 | 撤回单以 `rollback_id` 为幂等令牌；六步各有确定性键 `rb:{id}:{step}` 并以 `rollback_ledger_entries` journal 回放；运力扣减以唯一 `idempotency_key` + `changes()==1` 才更新余额，批次快照 insert-once 回放 | `src/ride_eta_features/operator_rollback/rollback_engine.py:733` `:366` | `tests/test_operator_rollback.py::TestCapacityExactlyOnce`、`TestRollbackSagaAndReceipt` |
| 已出派证据冻结与缓存冒充新批次 | 撤回失败或重试时已出派批次的原版结果可能被覆盖；旧指纹缓存可能被当成新批次结果 | 快照按 `batch_id` 一次冻结 `(version, fingerprint, checksum, result_json)`，撤回只加复核 hold；提交强制 provenance 匹配 pin 否则 `BatchProvenanceError`；撤回按坏版本整代驱逐 `feature_cache_meta` | `src/ride_eta_features/operator_rollback/rollback_engine.py:366` `:1026` | `tests/test_operator_rollback.py::TestCacheProvenance`、`test_result_provenance_mismatch_rejected` |
| 历史批次与缓存保留裁定 | 事故证据需长期复核，缓存/历史批次又不能无限增长；直觉处理易导致：GC 误删复核证据或缓存长期占用 | 分级策略：坏版本批次自动复核冻结至结案（兜底 365 天）、普通批次 90 天、`REVIEWED_KEEP` 永久、`REVIEWED_RELEASED` 可清、缓存 7 天且坏版缓存撤回即清、撤回台账 730 天、运力流水永久；GC 支持 dry-run 与逐条决策报告 | `src/ride_eta_features/operator_rollback/rollback_engine.py:1260` | `tests/test_operator_rollback.py::TestRetentionPolicy::test_retention_tiers_holds_cache_and_audit` |

## 4. 核心不变式与一致性约束

- 事件守恒不变量：每次流水线执行严格校验 `ingested_total == valid_encoded + quarantined_late + future_blocked + out_of_window`，偏差 `discrepancy == 0`。
- 防穿越不变量：修改或追加 `event_ts > cutoff` 或 `completion_ts > cutoff` 的事件不改变任意区域的特征输出与单调水位线。
- 批不变不变量：`batch=1` 逐条装配与 `batch=6` 混长短动态 Padding 装配在融合向量与派单打分上的最大绝对误差 `<= 1e-6`。
- 原子落盘不变量：血缘清单通过临时文件 `fsync` + `os.replace` 原子写入，保证并发读取无半截 JSON。
- 批次单版本不变量（M8）：一个 `batch_id` 的版本钉扎只写一次；该批所有请求的算子输出来自同一 `(version_id, config_fingerprint)`，重复提交回放同一 checksum。
- 撤回幂等不变量（M8）：同一 `rollback_id` 的 APPLIED 回执重复获取返回 `idempotent_replay` 原回执；FAILED 后重试不新增台账步骤（每步唯一幂等键）、不重复扣减区域运力（每区每批唯一扣减键）。
- 证据冻结不变量（M8）：已 DISPATCHED 批次的结果快照不可变，撤回流程只允许写复核 hold/结论列；任何新批次结果的 `(version, fingerprint)` 必须等于其批次钉扎，否则拒绝落账。
- 保留裁定不变量（M8）：GC 只删除超过策略保留期且无复核冻结/ KEEP 结论的记录；`dry_run` 不产生删除；运力流水与余额作为审计记录永久保留。

## 5. 运行边界与非目标范围

- 不包含分布式流处理引擎（如 Flink/Kafka）外部集群部署，所有状态持久化与并发读取均以本地单机 SQLite WAL 模式实现。
