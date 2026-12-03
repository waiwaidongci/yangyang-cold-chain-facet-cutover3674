# 同车分段配载与装车签证（Segmented Stowage）

冷链招标在温区字典切换之外新增一条配载链路：**按货单的原温区搜货**，在
**同一辆车的有序路段**上求“能一起装下的最多货单”，并以不可变的推荐凭证
（装车证）支持晚到减容、并发入账、重试幂等与原证回读。

实现位于 [`service/domain/stowage.py`](../service/domain/stowage.py)，通过与既有
温区切换相同的动作分发、SQLite 事务、CLI 与 HTTP 暴露。纯规划核心
`plan_stowage(candidates, segments, occupied=None)` 不依赖数据库，可直接单测。

## 业务规则到实现的映射

| 业务要求 | 实现 |
| --- | --- |
| 按原温区搜货 | `search-cargo` 按货单登记的 `zone`（原始温区标签）过滤；搜索结果按入库顺序赋予 `rank` 并持久化为搜索快照。也可用 `source:"tenders"` + `original_bands` 从既有招标源记录按原始宽温区间召回。 |
| 同车分段配载 | `register-truck` 登记有序路段（容量/托位）；货单以 `origin/destination` 停靠点区间或 `segments` 段引用声明占用的路段，区间内每一段都计入货量。 |
| 推荐能一起装下的最多货单 | `plan_stowage` 用带分支限界的精确 DFS 求最大基数可行子集；每段约束为 `已确认占用 + 本组货量 ≤ 当前容量`。 |
| 同数按原搜索名次取舍 | 目标键为 `(选中数, 名次包含掩码)` 最大化：候选列表即原搜索名次顺序，最早名次优先包含。 |
| 晚到减容只改对应路段 | `record-capacity-reduction` 只更新被命名段的 `segment_capacity`，并只把“所选组覆盖该段”的活动凭证置为 `invalidated`；其他路段与不相关凭证不受影响。 |
| 已装货照运并占位 | `confirm-loading` 写入不可变的 `segment_occupancy`；之后推荐/规划始终扣减该占用并排除已装货单。减容不会驱逐已确认装载（容量可低于已占量，新组该段余量按 0 处理）。 |
| 未装货重新成组推荐 | 再次 `recommend-stowage`（或 `regroup-stowage` 带旧证）基于当前容量与占用重新求解，搜索名次快照不变。 |
| 确认与减容并发按入账先后 | 所有状态变更先向统一追加账本 `stowage_posting` 插入 `AUTOINCREMENT seq`；动作在 `BEGIN IMMEDIATE` 写事务内执行，SQLite 串行化写者，`seq` 顺序即入账/提交先后。响应回带 `posted_seq`。 |
| 推荐失效拒绝旧证装车 | 确认时若凭证 `status='invalidated'`（或冻结方案在当前容量/占用下不再可行），返回 `409 recommendation_invalid`，不写占用。 |
| 重试签证不重复占位 | 同一证书重复确认直接返回原 `confirmation_id`（域内幂等）；带 `Idempotency-Key`/`--request-id` 的重试由 `service_receipt` 回放首次响应；确认动作登记在 `REPLAY_ACTIONS`。占用表对 `(confirmation, segment, cargo)` 唯一。 |
| 回读原证可查配载依据 | `loading-certificate` 返回不可变 `basis`：原搜索 query 与带名次的完整候选、路段及发证时容量、占用水位、算法与取舍规则、逐段装载计算、依据摘要 `basis_digest`；状态流转不修改 `basis`。 |

## 动作一览（规范名；括号内为兼容别名）

| 动作 | 输入要点 | 输出要点 |
| --- | --- | --- |
| `register-truck` (`register-route`, `configure-route`, `register-vehicle`, `upsert-truck`) | `truck_id`、`segments: [cap]` 或 `[{id,capacity}]` | `truck_id, segment_count, segments[]` |
| `register-cargo` (`ingest-cargo`, `index-cargo`, `add-cargo`, `submit-cargo`) | `cargo: [{cargo_id, zone, pallets, origin, destination}]` | `registered, total, cargo[]` |
| `search-cargo` (`cargo-search`, `search-freight`, `search-orders`, `query-cargo`) | `zone`（可加 `aliases`、`market`、`day`） | `search_id, total, ranking, results[].rank` |
| `recommend-stowage` (`plan-stowage`, `recommend-loading`, `issue-loading-certificate`, `recommend`) | `truck_id` + `search_id`，或内联 `cargo`/`candidates` + `segments`（未登记车辆时自动登记） | `certificate, rec_id, status, selected, selected_ranks, segments[], basis, basis_digest` |
| `record-capacity-reduction` (`reduce-capacity`, `capacity-cut`, `record-capacity-cut`) | `truck_id, segment`（序号或段 id）, `reduce` 或 `capacity` | `posted_seq, segment{before,after,delta}, invalidated_certificates[]` |
| `confirm-loading` (`sign-loading`, `sign-loading-certificate`, `confirm-load`, `load-cargo`) | `certificate`（或 `cert/token/receipt`） | `confirmation_id, posted_seq, selected, loaded[], occupancy[]`；重复调用 `replayed:true` |
| `loading-certificate` (`loading-certificate-status`, `get-loading-certificate`, `certificate-basis`) | `certificate` | `status, basis（冻结依据）, confirmation` |
| `regroup-stowage` (`re-recommend`, `recommend-remaining`, `replan-stowage`) | `certificate`（复用原搜索名次）或新查询 | 新推荐 + `regrouped_from` |
| `loading-certificate-history` (`certificate-history`, `stowage-history`) | 可选 `truck_id, limit` | `certificates[]` |
| `stowage-ledger` (`capacity-history`) | 可选 `truck_id, limit` | 按 `seq` 升序的入账条目 |
| `truck-status` (`truck-capacity`, `segment-capacity`, `stowage-status`) | `truck_id` | 各段当前容量/已占/余量、已装货单、活动凭证数 |

错误码：`404 truck_unknown` / `segment_unknown` / `certificate_unknown` /
`search_unknown`；`409 truck_immutable` / `cargo_immutable` /
`recommendation_invalid`（旧证或方案失配）；`422 invalid_action_input`
（参数非法，由应用层统一映射 `ValueError`）。

## 端到端演示

```sh
python3 -m service --db state/stowage-demo.sqlite3 demo \
  --scenario fixtures/stowage-demo.json
```

场景依次演示：登记三段车路 → 登记 5 张 chilled 货单 → 原温区搜索名次 →
最大基数+名次取舍推荐（`D01,D02,D04,D05`，同数 4 组中优先含名次 1）→
A 段减容 2（旧推荐凭证被失效）→ 车辆状态/账本/凭证历史 → 重复登记冲突 409。

完整的“减容→旧证拒绝→重新成组→签证→重试不重复占位→原证回读”链路及并发
顺序不变量由 `tests/test_stowage.py` 覆盖（23 个用例，含 HTTP 与 CLI 契约）。

## 并发与一致性说明

* 每个业务动作在单个 SQLite 写事务内提交；应用对写事务使用
  `BEGIN IMMEDIATE`，并发的确认与减容严格按取得写锁/提交的顺序串行化。
* 账本序号在事务内分配，因此“先入账者先生效”：确认先提交则装载与占用保留，
  随后的减容只改容量并跳过已确认凭证；减容先提交则活动旧证在同一事务内被
  标记失效，随后的确认得到 `recommendation_invalid`。
* 业务拒绝（含旧证拒绝）整体回滚，不会留下半条占用或账本记录。
