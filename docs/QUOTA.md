# 同层桶位配额整批调额（Quota Reallocation）

同一互斥层内的几项实验需要一次性对齐新桶数时，使用 `adjust_quotas`
（别名 `reallocate_quotas`、`reallocate_buckets`、`adjust_bucket_quotas`、
`batch_allocate_quotas` 等）。实现位于 `service/domain/quota.py`，随
`workflow.configure` 建表，并通过 `workflow.ACTIONS` 暴露给 CLI 与 HTTP：

```sh
python3 -m service --db state/quota-demo.sqlite3 demo --scenario fixtures/quota-demo.json
python3 -m service --db state/quota-demo.sqlite3 quota_status \
  --json '{"journey":"north-pass","layer":"web-checkout"}'
```

## 输入契约

```json
{
  "journey": "north-pass",
  "layer": "web-checkout",
  "batch_id": "quota-change-20261204-01",
  "quotas": [
    {"experiment": "alpha-checkout", "quota": 6000},
    {"experiment": "beta-checkout", "quota": 3000}
  ]
}
```

`quotas` 也接受 `{"alpha-checkout": 6000}` 映射，或字段名
`bucket_count` / `count` / `target_quota`。需要精确指定桶集合时，可传
`buckets`（0–9999 的唯一整数列表）或 `ranges`（左闭右开区间），此时
`quota` 必须等于桶数。

可选字段：

- `batch_id`：同一调额批次的幂等号；同号同输入原样返回，同号不同输入拒绝。
- `plan_id`：调用方指定的不可变方案 ID；缺省由服务生成。
- `dry_run` / `preview`：只计算候选方案，不写版本和状态。
- `strict`：排不出来时抛出业务错误；默认返回 `applied:false` 的保留结果。
- `include_buckets`：状态/响应是否返回完整桶列表；默认返回，同时始终返回压缩 `ranges`。

## 分配规则

1. **一个实验覆盖的市场共用一套桶位。** 方案以 `(journey, layer)` 为版本作用域，
   实验的桶集合对其当前修订版覆盖的所有市场生效。
2. **同市场实验互斥。** 两个实验的市场集合有交集时，其桶集合不得相交；市场不相交的
   实验仍可复用同一坐标，与 registry 中“不同市场可占用同层相同配额”的规则一致。
3. **已出分流回执的桶沿用原归属。** 规划器读取 `rail_decisions.snapshot` 中的
   `layer_bucket` 与 `experiment`：实验回执形成 `(experiment, bucket)` 粘性约束；
   回执为 `experiment=null` 的留白桶按市场冻结，不能再分给覆盖该市场的实验。
4. **未回执空桶可拆分。** 除粘性桶和显式指定桶外，其余 0–9999 桶进入候选池，
   由确定性装箱算法在满足互斥图和精确配额的前提下分配；结果会再次校验计数、留白约束
   和同市场交集。
5. **各实验桶数全部命中后整批生效。** 成功时在一个写事务内写入
   `rail_quota_plans`、`rail_quota_assignments` 和 `rail_quota_state`，版本号在
   同层单调递增；历史方案与明细保留，可按 `plan_id` 回读。
6. **排不出来就整批沿用原方案。** 例如粘性桶数超过新配额、同市场配额总量超过
   10000 减去冻结留白、强制桶位冲突或无满足约束的排列。默认响应：

   ```json
   {"applied": false, "status": "retained", "retained": true,
    "current_version": 1, "current_plan_id": "quota-..."}
   ```

   失败不修改当前活动版本；带 `batch_id` 的失败结果也按批次号幂等。

未提交过配额方案时，路由仍使用实验修订版的连续 `[slot_start, slot_end)` 区间；
首次成功调额后，新路由改用当前配额方案。决策快照新增：

- `quota_plan_id` / `quota_version`
- `quota_plan`: `{plan_id, version, bucket, quota_buckets, ownership:"quota_plan"}`

即使桶落在方案留白中，只要该层已有配额方案，决策也会记录方案版本并按 `holdout`
处理；历史决策永不被新方案改写。

## 并发与按原号回读

CLI/HTTP 的每个业务动作经 `Application.dispatch` 在单个
`BEGIN IMMEDIATE` 写事务中完成规划、写入和审计；SQLite 写锁把调额与分流按提交
顺序线性化。`route_set` 是一个完整事务，因此一组事件看到同一个当前方案；也可以在
批请求顶层传 `quota_plan_id`（或每个事件单独传）固定到指定方案版本。

`route_event` 继续以 `event` + 请求指纹查 `rail_decisions`：同一事件重试直接返回
原回执和原序列号，不重新规划、不新增决策。`route_trace` / `quota_trace` 按原事件号
返回固化决策，并附带当时 `quota_plan_id` 对应的不可变方案。重启后可从 SQLite 重新
读取活动配额版本并继续路由。

## 只读动作

- `quota_status` / `quota_overview` / `read_quota_plan`：按 `journey`+`layer`
  返回当前方案；缺省 `layer` 时返回该旅程各层当前方案或旧区间视图。
- `quota_trace` / `quota_readback`：按原事件号回读决策与配额方案。
- `routing_summary` 在配额方案生效后返回按市场过滤的配额计数、压缩区间和
  `quota_plan_id` / `quota_version`。

端到端脚本见 `fixtures/quota-demo.json`，覆盖两次调额、三个桶位路由、同事件重试、
摘要、哈希链校验、不可行批次保留旧版本和按原号回读。
