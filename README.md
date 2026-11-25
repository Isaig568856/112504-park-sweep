# 峡谷景区封闭后的清场与分段恢复入园

本地演练资料和对端协议桩使用合成编号。paths 每一对从左至右为一个可通行方向。闸机协议负责反映物理模式，不判断当前是否允许重开。

`fixtures/registers.json` 保存模拟业务台账。巡查证据和行人现场观测来自各端，未出现出口记录的游客不能自动退出在园名单。

`fixtures/partner-exchanges.json` 给出合成对端调用的请求和回报示例。每个条目独立，文件顺序没有业务含义。请求正文按匹配的 `operation` 和 `request` 选择示例。对端只模拟设备或合作方的应答，不处理业务服务的规则。

使用 Python 3.11.2 和标准库，无需安装依赖。运行以下命令核验台账与对端联调协议。

```sh
python3 -m unittest -v
python3 partner_stub.py --port 8765
```

对端只监听本机。向 `POST /operations` 提交 JSON 对象，含字符串 `id`、字符串 `operation` 和对象 `request`。首次接单记入对端日志，正常返回 200，格式为 `{"id": "...", "reply": {...}}`。条目配置为 `commit_disconnect` 时，接单会写入对端日志，但首次 HTTP 连接没有响应。按该 ID 调用 `GET /operations/<id>` 查询回报，未接单返回 404。同一个 ID 和内容的重试返回原回报，复用 ID 提交其他内容返回 409。无对应条目的请求返回 422。可通过 `--exchanges` 传入同格式的其他联调资料。

重启业务服务进行联调时可保持对端进程运行。若也需要重启桩，可通过 `--journal` 指定临时 SQLite 文件保留对端接单记录。

---

# 协同服务端：封闭执行 → 清场 → 分段解除

`canyon_core.py` 是不依赖 HTTP/框架的领域核心，`server.py` 是标准库 `http.server` 的 JSON 接口；`service.py` / `app.py` / `main.py` 都是同一服务的入口别名。仅需 Python 3.11 标准库。

## 一键核验

```sh
python3 -m unittest -v     # 34 个用例：领域规则 + 真实 partner_stub 断连/幂等/乱序回报
python3 drill.py            # 自动拉起对端桩与服务，HTTP 走完整段演练（30 项断言）
```

## 启动联调

```sh
# 终端 A：对端桩（默认 8765）
python3 partner_stub.py --port 8765 --journal /tmp/partner.sqlite3

# 终端 B：协同服务（默认 0.0.0.0:8000，启动时按 fixtures/registers.json 播种演练台账）
python3 server.py --port 8000 \
  --partner-url http://127.0.0.1:8765 \
  --state /tmp/canyon-state.json      # 可选：写透状态，业务重启后指令幂等号/版本仍在
```

- `GET /` 返回完整中文接口目录；`GET /health` 健康检查。
- 可用环境变量：`CANYON_PORT`/`PORT`、`CANYON_HOST`、`CANYON_PARTNER_URL`/`PARTNER_URL`、`CANYON_STATE`。
- `--no-partner` 只批准、不外发；`--no-seed` 空白台账；`--fresh --state <file>` 丢弃旧状态重新播种。
- 所有响应为 JSON；错误为 `{"error","message","details"}`，语义化 4xx/409。多数集合同时提供英文别名（`closures/orders`、`sweeps/clearances`、`manual-exits/exits-manual`、`overview/supervisor/status` 等），并统一支持 `/api` 前缀。

## 角色与接口

### 值班台（按路段封闭、批准模式、三态指令、分段解除）

| 方法/路径 | 说明 |
| --- | --- |
| `POST /closures` | 按路段下达封闭令 `{segments:["gorge","lower"]}`，可带 `id`；加 `"execute":true` 下达后直接执行 |
| `GET /closures` · `/closures/active` · `/closures/{id}` | 列表/当前/详情（含每次 lift 的安全报告） |
| `GET /closures/{id}/gate-plan` | 按当前封闭范围推导各闸口应处模式（出口边界/入园可达封闭段 ⇒ `exit-only`） |
| `POST /closures/{id}/execute` | 执行封闭：按计划幂等下发各闸 `exit-only` 指令（确定性指令号，重复调用回放同一批） |
| `POST /closures/{id}/lift` | 分段解除；先做四项安全检查，不过返回 `409 details.blockers`；通过才记录解除并可连带下发闸机指令 |
| `POST /reopenings` | 同上，body 内带 `closure_id` |
| `POST /commands` | 批准并下发闸机模式 `{gate, mode:"exit-only|entry|both|closed", dispatch?}` |
| `GET /commands` · `/commands/{id}` | 指令与 `desk_state` |
| `POST /commands/{id}/reconcile` | 按 partner operation id `GET /operations/<id>` 查询回报 |
| `POST /commands/{id}/retry` | 复用同一幂等号与同一期望模式重发，**不会**改回闸口旧模式 |
| `POST /commands/reconcile-all` · `POST /reconcile` | 轮询所有 `unconfirmed` 指令 |
| `GET /desk` | 值班台看板：`approved_only / usable / unconfirmed / rejected / superseded` |

指令三态（同一对象里同时给布尔位与主状态）：

- `approved:true` + `desk_state:"approved"`：值班台已批准，尚未确认下发；
- `desk_state:"unconfirmed"` + `gate_usable:false`：已发出但闸口没回报（如对端 `commit_disconnect`），**暂不能确认**；
- `desk_state:"usable"` + `gate_usable:true`：闸机已回报且 `mode/gate_version` 与最新指令一致，**闸口实际可用**。

对端请求体严格只有样例约定的两个键：`set-gate {"gate","mode"}`。重试复用同一个 `id`（对端据此回放原回报）；旧指令迟到的低版本回报受 `gate_version` 单调保护，只归档为 `superseded/stale_reply_blocked_rollback`，绝不回滚当前模式。

### 闸口（此刻允许的方向与通行区）

| 方法/路径 | 说明 |
| --- | --- |
| `GET /gates` · `/gates/{id}` · `GET /gates/{id}/traffic` | 闸口、当前模式/版本、三流向摘要 |
| `POST /gates` | 登记闸口 `{id, edge:[u,v], mode}`，方向可由 `entry_dir` 指定，否则按邻接 `visitor/exit` 推导 |
| `POST /gates/{id}/authorize` · `POST /authorize` | 只判断不放行，返回 `flow` 与理由/路线 |
| `POST /gates/{id}/scans` · `POST /scans` | 扫描：先授权，放行才落事件；入园扫描驱动“实到人数”去重 |
| `POST /gates/{id}/report` | 闸机主动回报 `{mode, gate_version, healthy?}`，旧版本回报不回滚 |
| `GET/POST /tickets` | 票；`state:"sold"` 即“买过票没进园” |
| `GET/POST /passes` · `GET /passes/{id}` | 团队凭证与逐人状态；团长/领票人一人离园不代表全团 |
| `POST /passes/{id}/exit-batch` | 团体分批出园 `{members:[...]}`，只记本批，越权团员报 422 |
| `GET/POST /people` · `GET /people/{id}` | 人员与单人对账 |
| `GET/POST /observations` | 闸机/现场通行记录，可带 `at`、`source` |
| `POST /manual-exits` | 有凭证的临时人工出口离园事实，必须带非空 `credential` |
| `GET /reconciliation`（别名 `/counts`、`/exits/reconciliation`） | 对账与两本关键人数 |

`flow` 取值：`new_entry`（新入园）、`downstream_evacuation`（下游疏散，段内向下）、`leave_park`（离园，抵达 `exit` 或经出园方向回到 `visitor`）、`trail_passage`、`denied`。疏散/离园在业务上始终授权：封闭路段不会从疏散图中删除，因此不会因一段关闭困住沿法定路线离开的人；若闸机物理模式暂不允许该方向，会额外给 `enforcement:"manual_release_required"`。

**实到人数去重**：`actual_arrivals`/`arrived_distinct` 按游客编号去重，同一人多次入园扫描只在第一次 `arrival_counted:true`，之后 `duplicate_scan:true`、总数不变；同一 `id/scan_id` 的重放返回 `duplicate_request` 且不新增事件。也可直接用幂等口 `POST /arrivals`（别名 `/check-ins`）提交 `{person}`。`POST /exits` 带 `credential` 时等同人工出口上报。若已有按对端信封调用的联调脚本，本服务也兼容 `POST /operations`（`{id,operation:"set-gate",request:{gate,mode}}`）并在已确认时回 `{id,reply}`，`GET /operations/{id}` 会按需向对端补查询。

**对账口径**（`GET /reconciliation`，含 `labels_zh`）：

- `confirmed_inside`：仍明确在园内（最新有序现场记录给出所在段），`inside_by_segment` 分段；
- `segment_unconfirmed`：凭证人工离园与之后的闸机/现场记录冲突等，**尚不能确认在哪一段**，并给 `possible_segments`；
- `exited_via_gate` / `exited_via_manual_credentialed`：两类离园事实；
- `on_park_roster`：没有无争议出口记录者（明确在园 + 段不明 + 无观测），遵循“未出现出口记录不能自动退出在园名单”。

### 巡查（复核清单与清场确认）

| 方法/路径 | 说明 |
| --- | --- |
| `GET/POST /sweeps`（别名 `/clearances`） | 清场确认 `{id, segments, at, evidence?}`；范围=检查到的路段 + 当时可达范围 `reachable_scope_at_report` |
| `GET /sweeps/{id}` | 确认记录**永远可回查**，并带当前 `validity` 与失效原因 |
| `POST /sweeps/{id}/supplement` | 补来通行记录并重算效力 |
| `GET /patrol/worklist`（别名 `/worklist`、`/review`、`/patrol`） | 需复核路段、游客清单、`next_rounds` 下一轮分组 |
| `GET /patrol/rounds` | 仅下一轮分组 |

失效/不可直接作为开放依据的原因码：

- `upstream_alternate_opened`：上游旁路在巡查后临时打开（或 `observed_before_alternate:true`），巡查覆盖被改变/推翻；
- `reachability_changed`：当前可达范围超出确认时的可达范围；
- `late_passage_record`：补来的、晚于清场时刻且落在检查段/可达范围内的通行或现场记录；
- `sole_evacuation_channel`（在 lift 检查里）：仍有明确在园游客的所有疏散路线都必须经过申请解除段，该段是其唯一撤离通道，入口不能重新放人。

### 主管 / 票务

- `GET /overview`（别名 `/supervisor`、`/dashboard`、`/status`）：
  - `sweeping_segments` 哪里在清查/值守；
  - `exit_only_gates` / `exit_only` 哪里只允许出园；
  - `entry_restored_gates` 与 `reopened_entrances` 哪些入口**真正恢复**——必须闸机回报确认模式/版本一致，且此刻入园安全检查仍通过（`admitting_now`），仅有批准不算；
  - 关键计数与票务摘要。
- `GET /ticketing`：`admitting_gates` 真正可接待的入口、`can_receive_next_batch`、`ticket_holders_not_entered` 与待入园票。

### 解除前的四项硬检查（`reopening_check` / lift 报告）

1. 每个申请解除段都要有**当前仍有效**且亲自检查到该段的 sweep；
2. 申请段内不能还有明确在园游客，位置冲突者的 `possible_segments` 不能落入该段；
3. 不能有游客把申请段作为**唯一**疏散通道（割点分析：临时移除该段后是否还能到 `exit/visitor`，另支持自定义拓扑验证第二条通道打通后解除阻塞）；
4. 从新入园起点（通常 `visitor`，或申请闸机的入园侧）做 BFS，经“开放连接段”（拓扑开放 + 无 `barriers` 管控 + 闸机模式允许该方向，支持本次拟下发模式的 overlay）不能到达任何**解除后仍封闭**的路段；违例返回 `entry_reaches_unlifted_area` 与路径。可用 `POST /barriers {"edge":[u,v]}` 布设连接管控、`POST /barriers/{id}/remove` 解除。

## 与 `fixtures/registers.json` 对应的演练现状

播种后：封闭令 `closure-current=[gorge,lower]`；`west-2` 在 `visitor→gorge` 边（初始 `both`），`lower-out` 在 `lower→exit` 边（`exit-only`）；`group-8=[guest-a,b,c]`；a 闸机离园、b 凭证人工离园、c 明确在 `lower`；`sweep-2` 只查了 `gorge`（10:48，早于 10:51 打开的 `visitor→lower` 旁路），记录可回查但已被 `upstream_alternate_opened` 推翻。`drill.py` 在此台账上演示：断连三态 → v6/v21/v7 三个协议样例回报 → 冲突对账 → 清单 → 布设 `visitor→lower` 与 `gorge→lower` 管控 + `sweep-3` 后才安全解除 `gorge` 并把 `west-2` 恢复为 `entry`，而 `lower` 仍在清查、`lower-out` 仍只出园。

