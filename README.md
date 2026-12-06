# 印染试验间 · 色浆管路调度后端

纯 Python 标准库实现（`http.server` + `sqlite3`），全程本地数据，不接真实设备。
同一套管路给不同色浆的收料罐送料：切换供料后管里残留的色浆会先出来，本系统
负责在开单时推算「能直接收进正品罐，还是要先冲到废液口」，并对现场执行结果
记账。

## 运行

```bash
python3 server.py --port 8070 --data-dir data   # 启动服务
python3 demo.py                                  # 管路调度自包含演示（自带起停/重启服务，含断言）
python3 qc_demo.py                               # 装桶质检放行与召回演示（独立 oracle 核对上下界，含断言）
python3 sched_demo.py                            # 一班试样排程演示（排班/混样延期/停用重排/超期/并发/重启）
python3 batchweigh_demo.py                       # 小批色浆称量与补配演示（分次实投补配/复验受阻改批/幂等/并发/重启）
```

## 模型

- **管段**：有向、始终装满、体积为整数单位；每段登记「从出口到入口」的色浆
  顺序，相邻单位不混合。每注入一单位，沿途各段出口最前一单位依次进入下一段
  或最终出口，段内未出去的色浆留在原段（即使下次改走其他路线）。汇合口无
  额外存量，未经过的管段不动。供料量充足，废液口不限容量。
- **两端各自持久化，不共享可写状态**：
  - 开单端 `orders.db`：已核实台账（管段内容、罐已收/余量）、订单、拒单记录；
  - 现场端 `field.db`（模拟现场）：真实管段内容、罐实收、执行指令及结果。
  开单端只按**当前已核实状态**审单；现场结果须经**核清**（reconcile）才按
  实送量落账。开单端可能在现场结束后丢失回包——核清就是恢复入口，且幂等：
  同一结果来回传送只改变一次管内存量和到罐数量。
- **开单规则**：值班员指定供料批号、一条从供料点连续通到收料罐或废液口且
  不重复经过节点的路线、最多送入的单位数 N。只有按已核实状态推算，在该单
  允许的**每种**实际送入量（0..N）下，进入正品罐的全是该罐接受的颜色且装得
  下，才允许对正品罐开单（废液口单无此限制）。罐容量按实际入罐量扣减，不排空。
- **冲突**：结果未核清前，不给涉及该单任何管段或同一正品罐的新单发放执行
  指令（直接拒单并记录原因）；互不相交的管路和不同正品罐可继续办理，共用
  废液口不算冲突。
- **现场**：凭执行指令操作，可完整执行、只执行到任意整单位停止、或未执行时
  取消（相当于 0）。一次指令只决定一个最终送入量：同一指令重送、并发提交
  不同结果都不能改变已经确定的实送量（全局锁 + 首达为准）。
- **单号**：按单号重送同一内容取回原单及当前进度；改内容重用单号须拒绝。
  重启后两端台账都在，可查回未决结果并按实际送入量落账。

## API 一览

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/register/nodes` `{id, kind: supply/junction/tank/waste}` | 登记节点 |
| POST | `/register/segments` `{id, from, to, units:[色,...]}` | 登记有向管段及出口→入口色序（长度即体积） |
| POST | `/register/batches` `{id, color}` | 登记供料批号及颜色 |
| POST | `/register/tanks` `{node_id, accept:[色], capacity}` | 登记正品罐接受颜色与容量 |
| POST | `/reset` | 清空两端台账（演示用） |
| GET  | `/state?side=verified\|actual` | 查看开单端/现场端当前状态 |
| POST | `/orders` `{order_id, batch_id, route_nodes:[...], max_units}` | 开单；同单号同内容=取回原单及进度，改内容=409 |
| GET  | `/orders`、`/orders/{id}` | 每张单的办理和实送结果（含现场进度） |
| POST | `/orders/{id}/reconcile` | 核清该单：按实送量落账，幂等 |
| POST | `/reconcile-all` | 查回全部未决结果并落账（重启恢复入口） |
| GET  | `/rejections` | 新单被拒的原因 |
| POST | `/field/instructions/{id}/execute` `{units}` | 现场执行 0..max 单位；已确定则返回原结果 |
| POST | `/field/instructions/{id}/cancel` | 未执行时取消（相当于 0） |
| GET  | `/field/instructions[/{id}]` | 现场指令及已确定结果 |
| GET  | `/audit/tanks` | 各正品罐实收的批号与数量（verified/actual 双视图） |
| GET  | `/audit/receipts` | 现场入罐流水 |
| POST | `/warehouse/bottlings` `{label_id,unit_qty,source_order}` | 装桶登记：未使用桶签＋正整数单位量＋一张已核清正品罐入罐单；同单分次累计不得超过核清实送量 |
| POST | `/warehouse/qc` `{source_order,conclusion,note?}`（也可 `POST /warehouse/qc/{source_order}`） | 按来源单登记质检 `PENDING`(默认)/`PASSED`/`QUARANTINED`，复验可改，留历史 |
| GET  | `/warehouse/qc[/{source_order}]`、`/warehouse/sources` | 质检结论/复验历史；可装桶来源单的实送、已装、余量与质检 |
| POST | `/warehouse/relabels` `{event_id?,old_labels,new_labels,candidates}` | 补签：一组在库旧签、等量全新签、每张新签的候选旧签；登记前校验全部历史仍存在可行对应 |
| POST | `/warehouse/clues` `{clue_type:PAIR|GROUP_COUNT,...}` | 补线索：签对 `MATCH`/`MISMATCH`；或某补签选定新签中恰有 `count` 桶来自 `source_order` |
| GET  | `/warehouse/labels`、`/relabels`、`/clues`、`/state` | 桶签状态（ACTIVE/RETIRED/DELIVERED）、补签事件（含线索）、线索、仓库全量台账 |
| POST | `/warehouse/outbound` `{outbound_id,labels}` | 按出库单号一次提交一组在库签；所有可行对应中每桶来源均须 `PASSED` 才整单出库；锁定签与数量 |
| GET  | `/warehouse/outbound[/{id}]` | 出库单与锁定的 `lines:[{label,unit_qty}]`；同单号同批（序无关）取回原结果，换批 409 |
| GET  | `/warehouse/recall[/{outbound_id}]`（复数 `/recalls` 同义） | 召回分析：可能受隔离影响的签、受影响单位量 min/max 及各自可达世界见证 |
| GET  | `/warehouse/rejections` | 仓库环节被拒原因台账 |

仓库环节拒因：`LABEL_EXISTS`、`BAD_UNIT_QTY`、`BOTTLING_CAP_EXCEEDED`、
`SOURCE_ORDER_NOT_FOUND`、`SOURCE_NOT_VERIFIED_TANK`、`LABEL_COUNT_MISMATCH`、
`GROUP_FILL_MISMATCH`、`NEW_LABEL_NOT_FRESH`、`BAD_CANDIDATES`、
`CORRESPONDENCE_INCONSISTENT`（补签/线索会让全部历史不再存在任一可行实物对应，
本次登记拒收且不落库）、`QC_NOT_RELEASED`（某可行对应下有拟出库桶来源未通过质检）、
`OUTBOUND_ID_REUSED`、`BUCKET_ALREADY_DELIVERED`、`LABEL_NOT_IN_STOCK`。

拒单原因：`COLOR_NOT_ACCEPTED`（推算有不可接受颜色进罐）、`CAPACITY_EXCEEDED`
（装不下）、`UNVERIFIED_ORDER_CONFLICT`（未核清单据占用管段/同罐）、
`ORDER_ID_REUSED`（改内容重用单号）、`INVALID_ROUTE` / `UNKNOWN_BATCH` /
`BAD_MAX_UNITS` 等。

## 小例（`demo.py` 逐步演示）

拓扑与初始状态（色序均为出口→入口）：

```
  S1 ──P1──▶ J ──P2──▶ T1(只收蓝, 容量8)    P1=[红,红,红]  P2=[蓝,蓝]
             │                              P3=[红,红]
             └──P3──▶ W(废液口)              P4=[绿]        P5=[绿]
  S2 ──P4──▶ T2(只收绿, 容量5)
  S2 ──P5──▶ W          批号: B1=红 B2=蓝 B3=绿
```

1. **不冲洗直接送正品被拒**：`ORD-0` 沿 `S1→J→T1` 开 4 单位蓝单。推算逐单位
   进罐颜色为 `蓝,蓝,红,红`（先出 P2 残留的蓝，再出 P1 残留的红），第 3 单位
   起是红 → `COLOR_NOT_ACCEPTED`。（若只开 2 单位其实能过——每种允许实送量
   都要合法。）
2. **先向废液口冲洗**：`ORD-1` 沿 `S1→J→W` 送 3 单位蓝并核清。P1 被冲成
   `[蓝,蓝,蓝]`；P1 顶出的红进入 P3 后排往废液口，P3 内仍是 `[红,红]`。
3. **复用共享管段送正品**：`ORD-2` 沿 `S1→J→T1` 开 4 单位蓝单，推算进罐
   `蓝,蓝,蓝,蓝`，容量 8≥4 → 开单成功。
4. **回包丢失、只送了一部分**：现场对 `ORD-2` 只执行到 2 单位就停了，回包
   丢失——开单端不核清，`ORD-2` 保持 `PENDING`（可查到现场已确定实送 2）。
5. **冲突拦截与放行**：涉及 P1 的 `ORD-3` 被拒（`UNVERIFIED_ORDER_CONFLICT`）；
   互不相交管路+不同罐的 `ORD-4`（S2→T2）照常办理。
6. **重送不改实送量**：现场把 `ORD-2` 重送成 4 单位，返回仍是已确定的 2。
7. **重启恢复**：重启服务后 `reconcile-all` 查回未决结果，`ORD-2` 按实送 2
   落账（T1 实收 B2×2、余 6）；重复核清不重复落账。
8. **取消**：重试 `ORD-3` 开单成功，现场未执行即取消，按 0 落账。
9. **共用废液口不算冲突**：`ORD-5`（S2→W）未核清时 `ORD-6`（S1→J→W）仍可开。
10. **单号语义**：重送 `ORD-2` 同内容取回原单（已落账 2）；改 `max_units`
    重用 `ORD-2` → 409。
11. **并发防护**：两个线程对 `ORD-7` 分别提交 1/2 单位，最终实送量唯一。
12. **查账**：`/audit/tanks` 得 T1 实收 `{B2:2}` 余 6、T2 实收 `{B3:1}` 余 4；
    `/rejections` 三条原因齐全；`/orders` 每单实送结果可追溯。

## 装桶后的质检放行与召回（`qc_demo.py` 逐步演示）

装桶是收料核清之后的**仓库台账**：桶签、单位量、来源入罐单、补签对应、质检结论、
出库与召回全部落在 `orders.db` 的 `wh_*` 表中（与开单台账同库、同一把全局锁，
事务提交即持久；原管路与入罐历史接口原样可用）。

### 实物对应模型（精确求解，不是概率估计）

- 每张装桶原签（`kind=ORIG`）固定指向一只物理桶，登记 `unit_qty`（正整数）与一张
  已核清正品罐入罐单；一桶只挂一张来源单；同一来源单所有装桶登记的单位量之和
  ≤ 该单 `actual_units`（核清实送量）。
- 一次补签事件给出旧签组 `O`（当时 `ACTIVE` 在库）、等量全新签 `N`（从未登记）、
  以及每张新签的候选旧签。真实对应是双射 `m: N→O`，且 `m(n)` 必须在候选内。
  同组桶规格装量相同：登记时校验旧签单位量一致，新签继承该组单位量。
  旧签随即 `RETIRED` 退出在库；新签 `ACTIVE`，可作为后续补签的旧签（形成血缘链）。
- 线索是对同一组双射的追加硬约束：
  - `PAIR`：`{new_label,old_label,relation:"MATCH"|"MISMATCH"}`，强制/禁止一条边；
  - `GROUP_COUNT`：`{selected_new_labels:[...],source_order,count:k}`，
    约束选定新签在全部可行对应下，恰有 k 只桶的根源是该来源单
    （根源沿补签链回溯到 ORIG 签；跨事件耦合由回溯求解处理）。
- **任何补签或线索登记前**，系统把“全部既有记录 + 本次记录”建成约束模型并求
  至少一个完整对应；不可满足即 `422 CORRESPONDENCE_INCONSISTENT`，本次不写库。
  求解按补签血缘连通分量分解、事件内回溯枚举双射并即时应用计数线索，
  因此召回的 min/max 是**全部可行对应上的精确极值**，响应里的 `min_witness` /
  `max_witness` 给出取得该界的一种完整对应（`label_sources` + 各事件 `matchings`），
  可用它重算受影响量核对“每个上下界都能由一种对应取得”。`qc_demo.py` 内置一个
  独立的朴素暴力 oracle，在结尾对每张出库单逐单核对服务器上下界。

### 放行与出库语义

- 质检结论**按来源单**登记，默认 `PENDING`；`PASSED` / `QUARANTINED` 均可经复验改写，
  每次变更留 `wh_qc_history`。
- `POST /warehouse/outbound` 按单号一次提交一组在库签。放行条件是**全称**的：
  在当前记录的每一种可行对应中，每个拟出库签回溯到的来源单质检都必须是 `PASSED`
  （待检或隔离都拦），否则 `422 QC_NOT_RELEASED` 并给出首个反例对应。
- 出库成功即锁定 `{labels, lines:[{label,unit_qty}], total_units, ts}`，
  桶签置 `DELIVERED`；同一签/同一物理桶不能再进任何出库单（`409 BUCKET_ALREADY_DELIVERED`）。
  同单号重送**同批桶**（按签集合比较，顺序无关）返回原结果；同单号换批 `409 OUTBOUND_ID_REUSED`。
  并发由全局 `RLock` + SQLite 事务串行化：`qc_demo.py` 中两个线程抢同一只桶、
  三个线程同单号并发重送，结果唯一且可重放；重启服务后台账与判定继续有效。

### 召回

`GET /warehouse/recall/{outbound_id}`（或 `/warehouse/recall` 一次看全部）按
**当前**线索与质检结论计算：

- `affected_labels`：在至少一种可行对应下可能回溯到 `QUARANTINED` 来源的锁定桶签；
- `affected_units_min/max`：所有可行对应中，受隔离影响桶的锁定单位量之和的精确上下界；
- `per_label`：每张锁定签在各可行对应下的全部可能来源及当前质检结论；
- `min_witness/max_witness`：取得上下界的完整对应方式。

后补线索或质检复验只会改变召回分析；出库单锁定的签、数量与时间戳永不改写
（“历史交付事实保持原样”）。

### 接口示例（完整可跑剧情见 `python3 qc_demo.py`）

```bash
python3 server.py --port 8070 --data-dir data &

# 前提：来源单 IN-B 已是 /orders 中 SETTLED 且 dest=tank 的核清入罐单（见 demo.py 流程）

# 1) 装桶：B1 签、2 单位、来自 IN-B（IN-B 累计装桶量不得超过其 actual_units）
curl -s -X POST localhost:8070/warehouse/bottlings -H 'Content-Type: application/json' \
  -d '{"label_id":"B1","unit_qty":2,"source_order":"IN-B"}'

# 2) 质检放行（默认待检；复验可改）。补签组混合两张来源单时，两张都要先通过
curl -s -X POST localhost:8070/warehouse/qc -H 'Content-Type: application/json' \
  -d '{"source_order":"IN-B","conclusion":"PASSED"}'
curl -s -X POST localhost:8070/warehouse/qc -H 'Content-Type: application/json' \
  -d '{"source_order":"IN-G","conclusion":"PASSED"}'

# 3) 补签：旧签 B1(来自 IN-B)/G1(来自 IN-G) 组 -> 新签 N1/N2；候选只给“可能对应”，真实对应是双射
curl -s -X POST localhost:8070/warehouse/relabels -H 'Content-Type: application/json' \
  -d '{"event_id":"RL-1","old_labels":["B1","G1"],"new_labels":["N1","N2"],
       "candidates":{"N1":["B1","G1"],"N2":["B1","G1"]}}'

# 4) 出库放行：所有可行对应下 N1/N2 的来源都必须已通过质检
curl -s -X POST localhost:8070/warehouse/outbound -H 'Content-Type: application/json' \
  -d '{"outbound_id":"OUT-1","labels":["N1","N2"]}'

# 5) 出库后追查召回（质检员把来源单置为隔离后）
curl -s -X POST localhost:8070/warehouse/qc -H 'Content-Type: application/json' \
  -d '{"source_order":"IN-G","conclusion":"QUARANTINED"}'
curl -s localhost:8070/warehouse/recall/OUT-1

# 6) 事后补证（已出库/已换签的历史也可补），召回上下界随之收紧；矛盾登记被拒
curl -s -X POST localhost:8070/warehouse/clues -H 'Content-Type: application/json' \
  -d '{"clue_type":"PAIR","event_id":"RL-1","new_label":"N1","old_label":"B1","relation":"MATCH"}'
curl -s -X POST localhost:8070/warehouse/clues -H 'Content-Type: application/json' \
  -d '{"clue_type":"GROUP_COUNT","event_id":"RL-1",
       "selected_new_labels":["N1","N2"],"source_order":"IN-G","count":1}'
curl -s localhost:8070/warehouse/recall/OUT-1
```

`qc_demo.py` 的剧情把上述步骤串成一个带断言的完整故事：两张混合来源补签组产生
`[0,4]` 的召回区间，出库后一条 PAIR 线索 + 一条 GROUP_COUNT 线索把区间收敛到
`[2,2]`，并验证矛盾线索/不可满足补签被拒、重启续办、并发不重复交付、
以及 oracle 逐单核对。

## 一班试样作业排程（`scheduling.py` + `sched_demo.py`）

### 模型与规则

- **班次**：从 0 起算的整数分钟，最长 180；一班最多 6 张试样单。试样单登记已注册的
  供料批号（颜色取自批号）、各可用搅拌机上的混样时长、检测时长、混样结束到检测开始的
  最大间隔 `max_gap`、检测最晚完成时刻 `latest_finish`。
- **资源**：多台搅拌机各带“当前颜色”；清洗组 `CREW`、检测台 `BENCH` 各一个。
  三者都可登记左闭右开的停用区间。作业不可拆分。
- **换色**：同机连续同色直接混；换色须在该机下次混样前做一次有向清洗
  （当前色→目标色，时长按登记值），清洗同时独占该机与清洗组。实际洗完机器即变为
  洗成的颜色，即使原定试样后来没做。混样一结束即释放搅拌机。
- **检测窗口**：检测起点须满足 `混样结束 ≤ 检测开始 ≤ 混样结束 + max_gap`，
  且 `检测结束 ≤ latest_finish`，并不越过班次结束。
- **排班目标**（`POST /sched/publish`，按班次当前时刻发布一版作业表）：
  1. 先让最多的“已开始/已完成混样、尚未开始检测”的在制试样拿到合规检测时段；
  2. 再让最多的未开工试样在班内完成清洗→混样→检测两道工序。
  同样好任选；排不进去的试样连同原因列入 `unscheduled`
  （`WASH_NOT_REGISTERED` / `NO_USABLE_MIXER` / `CANNOT_FIT_DEADLINE` /
  `RESOURCE_CONTENTION` / `TEST_WINDOW_EXPIRED` / `MIX_NOT_REPORTED_DONE`）。
  求解器为两阶段回溯（规模上限 6 单）：阶段一枚举在制检测的全部可行起点求最大数，
  阶段二对每个最优检测布局枚举新单的清洗/混样/检测全部整数起点求最大新单数，
  带上界剪枝与全排即停；已用朴素全整数枚举在 300 个随机极小案例上核对最优性，
  满规模（6 单/180 分钟）实测单版求解通常 1 秒内。
- **进度与失效**：开工必须引用仍为 ACTIVE 的作业表中的工序，按所排时刻、实际设备和
  前序工序状态校验；完工以实际报告为准，旧版作业表中的在做工序也可完工。
  停用区间变更或完工时刻偏离安排会把现行作业表置 `INVALID`：未开工指令失效、可重新
  排班，实际历史照常保留。重排沿用已发生的清洗/混样/检测；在做工序继续占用设备，暂按
  原计划完工时刻排后续；到该时刻仍未报完工时，相关资源按本班剩余时间封锁
  （作业表里 `carried=true`、`blocked_until=班次结束`），等实际完工再排。
- **时钟与并发**：班次业务时钟只进不退（`/sched/tick` 或任何带 `now` 的报告都会推进）。
  开工/完工/排班/停用变更共用主后端同一把全局锁与 SQLite 事务，并发首达为准、结果确定；
  台账全部落 `orders.db` 的 `sc_*` 表，重启可续办。检测实际完工晚于单据期限时保留实际
  记录并标 `overdue=true`。

### 接口一览（前缀 `/sched`）

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/sched/shift` `{horizon?}` | 开班（默认/上限 180 分钟） |
| POST | `/sched/tick` `{now}` | 推进班次业务时钟（只进不退，倒退 409） |
| POST | `/sched/mixers` `{id,color}` 或 `{mixers:[...]}` | 登记搅拌机及初始颜色（有工序后不可改色） |
| POST | `/sched/washes` `{from_color,to_color,minutes}` | 登记有向清洗时长 |
| POST | `/sched/samples` `{sample_id,batch_id,mix_times,test_minutes,max_gap,latest_finish}` | 登记试样单（颜色取批号，最多 6 张） |
| POST | `/sched/downtimes` `{id,resource,start_min,end_min}` | 登记/更新停用区间（变更即令 ACTIVE 表失效） |
| DELETE | `/sched/downtimes/{id}` | 删除停用区间 |
| POST | `/sched/publish` `{now?}` | 发布一版作业表（含 operations 与 unscheduled） |
| POST | `/sched/operations/{id}/start` `{now}` | 开工（所排时刻/设备/前序校验，重复请求幂等） |
| POST | `/sched/operations/{id}/complete` `{now}` | 完工（偏离即失效；检测超期标 overdue） |
| GET | `/sched/state` | 班次时钟、机器/试样/清洗/停用台账、全部工序与现行版本 |
| GET | `/sched/versions[/{v}]` | 各版作业表（ACTIVE/SUPERSEDED/INVALID） |
| GET | `/sched/operations[/{id}]` | 工序台账（计划与实际起止、状态、超期标记） |

拒因：`CLOCK_MOVED_BACK`、`BAD_START_TIME`、`VERSION_INVALID`、
`OP_NOT_IN_ACTIVE_VERSION`、`PREDECESSOR_NOT_DONE`、`WASH_NOT_REGISTERED`、
`TOO_MANY_SAMPLES`、`UNKNOWN_BATCH`、`BAD_DOWNTIME`、`SHIFT_NOT_OPENED` 等。

### 接口示例（完整剧情见 `python3 sched_demo.py`）

```bash
python3 server.py --port 8070 --data-dir data &
curl -s -X POST localhost:8070/sched/shift -H 'Content-Type: application/json' -d '{"horizon":180}'
curl -s -X POST localhost:8070/register/batches -H 'Content-Type: application/json' -d '{"id":"B-R","color":"红"}'
curl -s -X POST localhost:8070/sched/mixers -H 'Content-Type: application/json' \
  -d '{"mixers":[{"id":"M1","color":"红"},{"id":"M2","color":"蓝"}]}'
curl -s -X POST localhost:8070/sched/washes -H 'Content-Type: application/json' \
  -d '{"from_color":"红","to_color":"蓝","minutes":8}'
curl -s -X POST localhost:8070/sched/samples -H 'Content-Type: application/json' -d '{
  "sample_id":"S1","batch_id":"B-R",
  "mix_times":{"M1":10,"M2":20},"test_minutes":8,"max_gap":15,"latest_finish":35}'
curl -s -X POST localhost:8070/sched/publish -H 'Content-Type: application/json' -d '{"now":0}'
# 按所排时刻报开工/完工；混样延期完工后作业表 INVALID，重新 /sched/publish 即得重排版
```

## 小批色浆称量与补配（`batchweigh.py` + `batchweigh_demo.py`）

试验间做小批色浆时先把原料称到各工单工位、再分次倒进调配杯：少倒一点、批料复验
变动或别的工单先领走余量，都可能让原配方无法继续。本子系统让配料员按**实际已投的料**
算还要补多少，并凭实投记录验收成品。表落在 `orders.db` 的 `bw_*` 表，自带一把
可重入锁与主后端串行化，事务提交即持久，重启可续办。

### 模型与规则

- **批料（公共库存）**：沿用供料批号，每批**登记一次**初始配料库存（整克，重复登记
  409）。化验给出批料是否可用与两项成分含量（整数毫克/克）；未出化验前不可领用。
  复验可更新**可用批**的含量；一旦复验为不可用即**永久隔离**：禁止再称量/投料，
  工位余料仍可退库，但这批库存不可再领用（再化验成可用也拒绝）。
- **配料工单**：目标重量 1..200 克、两项成品浓度各自的闭区间（毫克/克）、允许领用的
  批号 1..8 个。同单号同内容重送取回原单，改内容重用 409。
- **称量/退料/投料均为整克**。称量把料从公共库存移到该工单工位；可分次投掉或退回
  任意批号的一部分，**只有退回才重新计入公共库存**。公共库存按
  `初始库存 − 全员工位占用 − 全员已投量` 实时推算，因此别的工单先领走余量后本单
  可称额度同步下降，并发下不会超领。
- **投料按实记账**：每次实投把当时的化验含量快照写入流水（已进杯的料无法取回，
  复验改含量不影响历史快照）。只要批料**当时可用**且工位足量即入账，**即使结果超重
  或已无达标补配方案**；超重后补配查询显式标 `OVERWEIGHT`。
- **补配查询（只读指导，不落账）**：按杯中实际重量与两项成分总量、本工单工位未投
  余量和当时可领用库存，求让**总重正好达标且两项浓度都合格**的整数投料量，按批号
  列出 `invest_g / from_station_g / from_public_g`，优先使**补称总克数最少**，同样好
  任选。其他工单工位上的料不参与。浓度判定只走整数乘法闭区间比较，展示值截断三位
  小数、**不四舍五入**改变判定。
  - 已投批号当前不可用 → `blocked=true`、原因 `BLOCKED_BY_QUARANTINED_CHARGE`，
    不给方案（工单受阻）；
  - 没有任何整数方案 → `feasible=false`、原因 `NO_REPLENISH_PLAN`。
  - 两种情况下实投明细与余料仍可正常查看。补配结果只用于指导，称投时仍按当时状态
    重新校验。
- **完工验收**：仅当实投达到目标重量与两项浓度、实投涉及批号**当前均可用**且工位
  没有余料时才可完工；完工冻结验收配料凭据，之后不能再称投。
- **幂等**：写操作可带 `request_id`；同号同内容（路径+请求体规范化比对）重放返回
  首次原始结果，同号改内容 → 409 `BW_REQUEST_ID_REUSED`。并发由锁 + SQLite 事务
  串行化，不超领、不重复入账、不按旧化验放行新操作。

### 接口一览（前缀 `/batchweigh`）

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/batchweigh/batches` `{batch_id,initial_g,request_id?}` | 批料登记一次初始库存 |
| POST | `/batchweigh/batches/{id}/assays` `{usable,content_a_mg_per_g,content_b_mg_per_g,note?,request_id?}` | 登记/复验化验（不可用即永久隔离） |
| GET | `/batchweigh/batches[/{id}]` | 批料库存、化验状态/历史、公共可领量 |
| POST | `/batchweigh/orders` `{order_id,target_g,conc_a_lo/hi,conc_b_lo/hi,allowed_batches,request_id?}` | 开配料工单（同号同内容取回，改内容 409） |
| POST | `/batchweigh/orders/{id}/weigh` `{batch_id,grams,request_id?}` | 公共库存→工位 |
| POST | `/batchweigh/orders/{id}/returns` `{batch_id,grams,request_id?}` | 工位余料→公共库存（隔离批也可退） |
| POST | `/batchweigh/orders/{id}/charges` `{batch_id,grams,request_id?}` | 工位→调配杯（记当时化验快照） |
| GET | `/batchweigh/orders[/{id}]` | 实投明细、工位余料、杯中实况、办理状态 |
| GET | `/batchweigh/orders/{id}/replenish` | 补配方案（补称最少；受阻/无方案显式标注，只读） |
| POST | `/batchweigh/orders/{id}/complete` `{request_id?}` | 凭实投记录验收完工（冻结凭据） |
| GET | `/batchweigh/events[?order_id=...]` | 称量/退料/投料/完工全流水 |

拒因：`BW_BATCH_EXISTS`、`BW_BATCH_NOT_FOUND`、`BW_BATCH_NOT_ASSAYED`、
`BW_BATCH_QUARANTINED`（隔离不可撤销）、`BW_BATCH_NOT_USABLE`、
`BW_BATCH_NOT_ALLOWED`、`BW_INSUFFICIENT_PUBLIC_STOCK`、
`BW_INSUFFICIENT_STATION_STOCK`、`BW_ORDER_ID_REUSED`、`BW_ORDER_CLOSED`、
`BW_REQUEST_ID_REUSED`、`BW_TARGET_WEIGHT_NOT_MET`、
`BW_CONCENTRATION_OUT_OF_RANGE`、`BW_STATION_NOT_EMPTY`、
`BW_COMPLETION_BATCH_UNUSABLE`，以及 `BAD_*` 入参错误。

### 接口示例（完整可跑剧情见 `python3 batchweigh_demo.py`）

```bash
python3 server.py --port 8070 --data-dir data &

# 1) 登记批料初始库存并化验（含量整数毫克/克）
curl -s -X POST localhost:8070/batchweigh/batches -H 'Content-Type: application/json' \
  -d '{"batch_id":"P1","initial_g":200}'
curl -s -X POST localhost:8070/batchweigh/batches/P1/assays -H 'Content-Type: application/json' \
  -d '{"usable":true,"content_a_mg_per_g":20,"content_b_mg_per_g":80}'

# 2) 开单：目标 100g，甲[30,50]、乙[50,70] 毫克/克，允许 P1/P2
curl -s -X POST localhost:8070/batchweigh/orders -H 'Content-Type: application/json' -d '{
  "order_id":"W1","target_g":100,
  "conc_a_lo":30,"conc_a_hi":50,"conc_b_lo":50,"conc_b_hi":70,
  "allowed_batches":["P1","P2"]}'

# 3) 称到工位 → 分次实投（每次按当时化验快照记账）
curl -s -X POST localhost:8070/batchweigh/orders/W1/weigh -H 'Content-Type: application/json' \
  -d '{"batch_id":"P1","grams":60,"request_id":"w-p1"}'
curl -s -X POST localhost:8070/batchweigh/orders/W1/charges -H 'Content-Type: application/json' \
  -d '{"batch_id":"P1","grams":30}'

# 4) 按实际已投查补配：返回各批号 invest/from_station/from_public，补称总克数最少
curl -s localhost:8070/batchweigh/orders/W1/replenish

# 5) 某批复验为不可用 → 已投该批的单 blocked=true；只允许该批的单 feasible=false
curl -s -X POST localhost:8070/batchweigh/batches/P2/assays -H 'Content-Type: application/json' \
  -d '{"usable":false,"content_a_mg_per_g":0,"content_b_mg_per_g":0,"note":"复验不合格"}'
curl -s localhost:8070/batchweigh/orders/W2/replenish   # reason=BLOCKED_BY_QUARANTINED_CHARGE

# 6) 达标且工位清空后完工，冻结验收凭据；同 request_id 重放返回原结果
curl -s -X POST localhost:8070/batchweigh/orders/W1/complete -H 'Content-Type: application/json' \
  -d '{"request_id":"done-w1"}'
```

## 文件

- `server.py` — 后端（开单端 + 模拟现场端 + 查账入口 + 装桶质检/补签/出库/召回 +
  一班试样排程路由；管路两库 `orders.db`/`field.db`，仓库与排程 `wh_*`/`sc_*` 表在 orders.db）
- `scheduling.py` — 一班试样排程子系统：纯标准库排程引擎（回溯求解两阶段优先目标）+
  SQLite 存储/作业表版本/开工完工校验/停用与重排语义
- `batchweigh.py` — 小批色浆称量与补配子系统：批料库存与化验（隔离不可逆）、称/退/投
  整克台账与投料当时化验快照、补配整数求解（补称总克数最少的回溯+剪枝，已用朴素暴力
  oracle 核对）、完工验收凭据、request_id 幂等（`bw_*` 表在 orders.db）
- `demo.py` — 管路调度小例的可执行演示（自带断言，退出码非 0 即失败）
- `qc_demo.py` — 装桶后质检放行与召回的可执行接口示例（自带起停/重启、并发与
  独立暴力 oracle 核对，含断言）
- `sched_demo.py` — 试样排程的可执行接口示例：首次排班、混样延期失效、在制优先重排、
  设备停用变更、检测超期标记、并发首达为准、重启续办（含断言）
- `batchweigh_demo.py` — 称量与补配的可执行接口示例：分次实投后补配、复验受阻后改用
  别的批料/判定无法补配、化验快照留痕、隔离批可退不可领、幂等、并发不超领、重启续办（含断言）
- `demo_data/`、`qc_demo_data/` — 演示运行产生的本地数据（删除即重置）
