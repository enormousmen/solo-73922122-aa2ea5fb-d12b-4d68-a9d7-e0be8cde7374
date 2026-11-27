# NUMA 整核 + 本地内存预留 API

低延迟容器启动前，值班员在 NUMA 主机上一次性预留**整物理核（其全部逻辑线程
一并独占）**和**同一 NUMA 节点上的内存**。基于 **FastAPI + SQLite**，支持每批
最多 8 个容器的**原子整批预留**、并发争抢下按生效余量裁决、以及**按预留单释放**。

---

## 1. 需求落实对照

| 需求 | 实现 |
| --- | --- |
| FastAPI + SQLite | `app/main.py`（FastAPI）、`app/service.py`（sqlite3，WAL） |
| 启动载入最多 4 个 NUMA 节点的内存容量与每物理核逻辑 CPU 列表 | `app/topology.py`；默认读 `topology/topology.json`，也支持 `TOPOLOGY_SOURCE=sysfs` 直读 `/sys`；加载时强校验，节点 >4 直接启动失败 |
| 每批最多 8 个容器，逐个填核数和内存 | `BatchReservationRequest`：`containers` 长度 1..8，每项 `cores>=1`、`memory_mb>=1`；超限返回 422 |
| 整核与内存来自同一节点 | 分配器 `app/allocator.py` 以节点为单位同时核算空闲整核数与空闲内存；可传 `node_id` 硬钉节点，不传则调度 |
| 整核所有线程一并独占 | 分配以物理核为粒度，响应返回该核全部兄弟线程；`occupied_cores.core_pk PRIMARY KEY` 在 DB 层保证一个物理核不可能被两单占用 |
| 已有预留不搬动 | 只从当前“未占用核 + 剩余内存”快照中分配，绝不迁移/合并既有预留 |
| 并发申请/释放按生效时余量判断 | 进程内 `threading.Lock` 串行化 + 事务内 `BEGIN IMMEDIATE` **重新读取有效余量**后再规划落库 |
| 放得下就一次预留整批 | ≤8 容器 × ≤4 节点用回溯搜索求解放置（最多 4^8 叶），存在可行解必找到；一个事务提交全部行 |
| 放不下整批拒绝、占用照旧 | 规划失败抛 `AllocationError -> 409`，事务 `ROLLBACK`，不写 batch/reservation；测试断言容量视图逐字节不变 |
| 返回各容器 CPU 列表和内存节点 | 每容器返回 `node_id`、`logical_cpus`（排序扁平列表）、`cpuset`（如 `0-1,16-17`）、`physical_cores` 明细 |
| 支持按单释放 | `POST /reservations/{id}/release`（或 `DELETE /reservations/{id}`）；幂等；另送 `POST /batches/{id}/release` |
| 容器争用时换掉预留单上的一颗整核 | `POST /reservations/{id}/core-swaps`：同 NUMA 节点空闲整核替换；待确认期间新旧双核都从容量扣除、预留查询仍显示原绑核；运行器 `.../report` 按最终生效 cpuset 结算（确认/回退/继续待确认） |
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`（`api` 服务 + `demo` profile 服务 + 命名卷） |
| API 请求演示整批预留、并发争抢与换核确认/恢复 | `demo/demo.py`（零三方依赖，40 项自检断言）、`demo/curl_examples.sh` |

---

## 2. 目录结构

```
.
├── app/
│   ├── main.py          # FastAPI 工厂、路由、错误码映射
│   ├── schemas.py       # pydantic 模型与字段别名/灵活请求体归一化
│   ├── service.py       # SQLite schema、事务、并发控制、查询
│   ├── allocator.py     # 纯函数：整批放置的回溯求解
│   ├── topology.py      # 拓扑模型/校验/JSON 与 sysfs 加载
│   └── config.py        # 环境变量配置
├── topology/topology.json   # 随包演示拓扑：2 节点 × 8 物理核 × 2 线程 / 32GiB
├── demo/
│   ├── demo.py              # 端到端演示 + 并发争抢 + 整核换绑 + 不变量自检
│   ├── curl_examples.sh     # curl 手工请求演示（含换核确认/恢复原绑核）
│   └── sample_run.txt        # 一次真实运行的完整输出存档
├── tests/                   # 56 个 pytest 用例（含真实 uvicorn HTTP 并发与换核竞争）
├── Dockerfile
├── docker-compose.yml
└── requirements*.txt
```

---

## 3. 数据模型与并发正确性

SQLite 表（启动自动建表，数据落在 `/data/numa.db` 命名卷）：

- `nodes(node_id PK, memory_total_mb)`
- `cores(core_pk PK AUTOINCREMENT, node_id FK, physical_core_id, logical_cpus JSON)`，
  `UNIQUE(node_id, physical_core_id)`
- `batches(batch_id PK, created_at)`
- `reservations(reservation_id PK, batch_id FK, node_id, cores, memory_mb, status[active|released], ...)`
- `reservation_cores(...)`：成交时物理核/逻辑 CPU 的**不可变快照**
- `occupied_cores(core_pk PK, reservation_id FK)`：**当前占用权威表**，主键即整核互斥的最后防线
- `core_swap_operations(operation_id PK, reservation_id FK, old/new_core_pk,
  original/target_cpuset, status[pending|confirmed|reverted], last_reported_cpuset, ...)`：
  换核操作台账；部分唯一索引保证“同一单至多一笔待确认”和“待确认新核不被他人选中”

一次预留的临界区（`app/service.py` `create_batch`）：

```
with self._write_lock:
    conn.execute("BEGIN IMMEDIATE")      # 取 SQLite 写锁
    snapshot = self._free_snapshot(conn) # 在写事务内重读有效余量
    assignments = plan_batch(req, snapshot)  # 整批回溯求解，失败 -> 409 + ROLLBACK
    INSERT batches / reservations / reservation_cores / occupied_cores
    conn.execute("COMMIT")
```

因此：

1. 同进程内“读余量→规划→提交”被锁串行化，裁决依据都是各操作生效瞬间的已提交状态；
2. `BEGIN IMMEDIATE` + `busy_timeout=15s` 让多进程/多 worker 部署也会在写事务上排队，
   排队后同样基于最新余量重新规划；
3. 即便出现跨进程竞争，`occupied_cores.core_pk PRIMARY KEY` 会拒绝重复占核，
   捕获 `IntegrityError` 后整批回滚并返回 409；
4. 释放只做 `reservations.status='released'` + 删除对应 `occupied_cores` 行，
   内存余量由 `SUM(active.memory_mb)` 实时得出，不存在失同步计数器。

> Compose 固定 `--workers 1`，与进程锁模型匹配；DB 约束仍保证误开多 worker 时不超卖核。

---

## 4. 用 Docker Compose 启动

```bash
docker compose up -d --build api
curl http://127.0.0.1:8000/health
# {"status":"ok"}

# 一键端到端演示（整批预留 + 栅栏并发批次争抢 + 按单释放 + 整核换绑，带 40 项断言）
docker compose --profile demo run --rm demo

# 或在宿主机直接跑（仅需 python3 标准库）
python3 demo/demo.py --base-url http://127.0.0.1:8000

# curl 版本
bash demo/curl_examples.sh http://127.0.0.1:8000

# 交互式 OpenAPI 文档
open http://127.0.0.1:8000/docs
```

数据持久化在命名卷 `numa-data`。重置：`docker compose down -v`。

### 使用真实主机拓扑（可选）

默认使用随包的确定性拓扑文件。要在真实 NUMA 主机上直读 sysfs：

```yaml
# docker-compose.yml 的 api.environment / volumes 中：
TOPOLOGY_SOURCE: sysfs
volumes:
  - /sys:/sys:ro
```

（`TOPOLOGY_SOURCE=auto` 表示有 `TOPOLOGY_FILE` 用文件，否则探测 sysfs。）

---

## 5. API 与请求示例

| 方法/路径 | 说明 |
| --- | --- |
| `GET /health` | 健康检查（含 DB `SELECT 1`） |
| `GET /topology` | 启动载入的节点/物理核/逻辑 CPU 拓扑 |
| `GET /capacity`（别名 `/nodes`） | 每节点总/余内存、总/闲整核与逻辑 CPU、空闲核 ID 与 CPU 列表、有效预留数 |
| `POST /reservations/batch` | **主接口**：整批预留，body `{"containers":[...]}`，201/409/422 |
| `POST /reservations` | 兼容别名：同样收 `{"containers":[...]}`，也收裸数组或单个容器对象 |
| `GET /reservations?status=active\|released\|all` | 预留单列表 |
| `GET /reservations/{id}` | 单预留详情（含 cpuset、物理核明细） |
| `POST /reservations/{id}/release` | **按单释放**（重复释放 200 且 `changed=false`） |
| `DELETE /reservations/{id}` | 同上的 REST 别名 |
| `GET /batches/{id}` / `POST /batches/{id}/release` | 整批查询 / 整批释放（附加能力） |
| `POST /reservations/{id}/core-swaps` | **整核换绑开单**：body 含 `operation_id`、`old_physical_core_id`、`new_physical_core_id`；201/409/422 |
| `POST /reservations/{id}/core-swaps/{op_id}/report` | **运行器回报最终生效 cpuset**，据此确认/回退/继续待确认 |
| `GET /reservations/{id}/core-swaps/{op_id}` / `GET /core-swaps` | 单笔换核操作查询 / 换核操作列表（可按 `reservation_id`、`status` 过滤） |

字段兼容：核数接受 `cores`（另兼容 `core_count/num_cores/cpu_cores`）；
内存接受 `memory_mb`（另兼容 `mem_mb/memory`，或 `memory_gb` 按 1024 换算）；
节点接受 `node_id`（另兼容 `node/numa_node`）。

### 整批预留示例

```bash
curl -sS -X POST http://127.0.0.1:8000/reservations/batch \
  -H 'Content-Type: application/json' \
  -d '{
    "containers": [
      {"name": "low-latency-web", "cores": 2, "memory_mb": 4096,  "node_id": 0},
      {"name": "in-memory-db",    "cores": 4, "memory_mb": 16384, "node_id": 1},
      {"name": "cache-sidecar",   "cores": 1, "memory_mb": 2048,  "node_id": 0}
    ]
  }'
```

返回（节选）：

```json
{
  "batch_id": "batch_904698841a02",
  "status": "reserved",
  "container_count": 3,
  "containers": [
    {"container_name": "low-latency-web", "node_id": 0, "cores": 2,
     "memory_mb": 4096, "logical_cpus": [0, 1, 16, 17], "cpuset": "0-1,16-17"},
    {"container_name": "in-memory-db", "node_id": 1, "cores": 4,
     "memory_mb": 16384, "logical_cpus": [8,9,10,11,24,25,26,27],
     "cpuset": "8-11,24-27"}
  ]
}
```

放不下时（整批无任何写入）：

```json
HTTP/1.1 409 Conflict
{"detail": {"error": "insufficient_capacity",
            "message": "insufficient NUMA-local capacity for the whole batch; ...",
            "node_margin_at_attempt": [ ... 各节点当时余量 ... ]}}
```

### 并发争抢（演示脚本的真实模型）

开场批次后 node0 剩 5 整核。用 `threading.Barrier` 让 5 个客户端**同时**各提交
一个“2 容器 × 每容器 1 核”的批次（每批需 2 整核）：算术上恰好 2 批成功、3 批 409：

```
目标 node=0: 空闲整核=5, 空闲内存=26624MB
每个并发批次需要 2 整核 + 4096MB；预计恰好 2 个批次成功、3 个失败
并发结果: 201 x 2, 409 x 3, 其他 x 0
  WIN  batch_c1acd9a08333 cpusets=['5,21', '6,22']
  WIN  batch_b04b4bfacb91 cpusets=['3,19', '4,20']
  LOSE HTTP 409 insufficient_capacity ×3
```

---

## 5.1 整核换绑（容器与宿主机任务争用 CPU 时）

值班员可对**有效（active）预留单**发起换核：把单上一颗整核替换为**同一 NUMA
节点上的空闲整核**，内存照旧。换核是两阶段的异步操作：

1. **开单（pending）**——`POST /reservations/{id}/core-swaps`，由值班员提供
   `operation_id`（幂等键）、`old_physical_core_id`（必须在单上）、
   `new_physical_core_id`（必须同节点且空闲）。接口立即返回换核后的**完整目标
   cpuset** 与原 cpuset。同一单只允许一笔待确认操作。
2. **等待改绑**——预留查询（`GET /reservations/{id}`、列表）**仍显示原绑核**，
   同时附带 `pending_core_swap`；旧核仍在占用表、新核被换核单锁定，**两颗核都从
   `/capacity` 与新批次的可用资源中扣除**（`free_*` 不含新核，另给
   `pending_core_swaps` 计数）。待确认期间单笔或整批释放涉及该单时，**整次请求
   拒绝（409 `pending_swap_blocks_release`）**。
3. **运行器回报结算**——`POST .../core-swaps/{op_id}/report`，body 为
   `{"effective_cpuset": "..."}`（接受内核 cpulist 语法或逗号分隔 CPU 号）：
   - 与**新清单（target）完全一致** → `confirmed`：更新绑核（旧核归还、新核占用）；
   - 与**原清单（original）完全一致** → `reverted`：绑核不动，只归还锁定的新核；
   - 其他任何结果 → **继续 pending**，记录 `last_reported_cpuset`，稍后可再报。
4. **持久化与续报**——操作全部落 SQLite，沿用同一拓扑重启后待确认单仍在，
   运行器可继续凭 `operation_id` 回报。
5. **幂等与防串单**——同 `operation_id` 同参数重试返回原操作（`replayed=true`）；
   同号异参拒绝（422 `operation_id_parameter_mismatch`）；已结算操作上的旧回报
   只回放原结果，**不能结算后续换核**（每笔换核操作号独立，按号匹配）。

### 换核请求示例

```bash
# 1) 开单：把 rsv_xxx 上 node0 的物理核 0 换成空闲物理核 2
curl -sS -X POST http://127.0.0.1:8000/reservations/rsv_xxx/core-swaps \
  -H 'Content-Type: application/json' \
  -d '{"operation_id":"swap-20261127-01",
       "old_physical_core_id":0,
       "new_physical_core_id":2}'
```

```json
{
  "operation_id": "swap-20261127-01",
  "reservation_id": "rsv_xxx",
  "node_id": 0,
  "status": "pending",
  "old_physical_core_id": 0,
  "new_physical_core_id": 2,
  "original_cpuset": "0-1,16-17",
  "target_cpuset": "1-2,17-18",
  "original_logical_cpus": [0, 1, 16, 17],
  "target_logical_cpus": [1, 2, 17, 18],
  "replayed": false
}
```

```bash
# 2) 等待期：容量里新旧双核都扣除；预留查询仍是原 cpuset
curl -sS http://127.0.0.1:8000/capacity
# node0: physical_cores_free 比开单前少 1，free_physical_core_ids 不含核 2，
#         pending_core_swaps=1

# 3) 运行器改绑完成后回报最终生效的完整 cpuset
curl -sS -X POST \
  http://127.0.0.1:8000/reservations/rsv_xxx/core-swaps/swap-20261127-01/report \
  -H 'Content-Type: application/json' \
  -d '{"effective_cpuset":"1-2,17-18"}'
# -> status="confirmed"，预留 cpuset 更新为目标清单，旧核 0 归还空闲池

# 若运行器最终仍跑在原绑核上，回报原清单即回退（只归还新核）：
curl -sS -X POST \
  http://127.0.0.1:8000/reservations/rsv_xxx/core-swaps/swap-20261127-01/report \
  -H 'Content-Type: application/json' \
  -d '{"effective_cpuset":"0-1,16-17"}'
# -> status="reverted"
```

错误码：`old_core_not_on_reservation`（旧核不在单上，422）、
`new_core_unknown_or_wrong_node`（新核不在同节点，422）、
`new_core_not_free`（新核已占用或被别的待确认单锁定，422）、
`pending_swap_exists`（同一单已有待确认操作，409）、
`operation_id_parameter_mismatch`（同号异参，422）、
`pending_swap_blocks_release`（待确认期间释放，409）、
`invalid_cpuset`（回报 cpuset 无法解析，422）。

---

## 6. 本地开发与自测

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

pytest -q                 # 56 passed
uvicorn app.main:app --reload
python3 demo/demo.py
```

测试覆盖：

- 拓扑：>4 节点拒绝、逻辑 CPU 重复归属拒绝、sysfs 伪目录树解析、发行 JSON 合法；
- 分配器：低节点填满/溢出、跨节点回溯反例（贪心会失败而 DFS 成功）、超 8 拒绝；
- API：成功返回 CPU/cpuset、整核兄弟齐全、两单 CPU 不相交、8 容器上限、422 校验、
  核不足/内存合计不足/同节点约束的整批 409 且容量不变、按单释放与幂等、404、
  batch 查询/释放、**重启进程后 SQLite 状态仍在**、灵活请求体与字段别名；
- 换核（`tests/test_core_swap.py`，23 例）：开单返回完整目标 cpuset、等待期双核
  扣除且查询保持原绑核、新批次拿不到锁定核、target/original/其他三种回报结算、
  同号幂等与异参拒绝、同一单单笔待确认限制、旧回报不能结算后续换核、旧核不在单上/
  新核跨节点或非空闲/被其他待确认单锁定的 422、待确认期单笔与整批释放 409、
  已释放/不存在预留单的处理、回报格式校验、**重启后续报确认**、连续两次换绑的核
  台账正确性；
- 并发：16 线程抢 4 核恰好 4 胜 12 败；10 线程抢 2 核批次恰好 2 胜 8 败且败者无
  batch/reservation 落库；8 线程 2 秒“申请+随机释放”压力后 DB 不变量成立
  （`occupied_cores` 数 = active 单核数总和、活动单逻辑 CPU 全局不重叠、节点内存不超卖、
  待确认换核新核不被占用且不被重复锁定）；对**真实 uvicorn 临时端口**发起 8 个 HTTP
  并发请求，恰好 4×201 / 4×409；以及换核竞争三例（同单并发只成一笔、两单抢同一空闲
  新核只成一笔、换核锁定核不被并发预留抢走）。

---

## 7. 实际验证结果（交付时执行）

环境：Linux sandbox，Python 3.11.2；沙箱无系统 pip，用 `get-pip.py` 在仓库内
`.venv` 引导后安装依赖（fastapi 0.165.0、uvicorn 0.54.0、pydantic 2.14.4、
pytest 9.2.0、httpx 0.29.0）。

1. `pytest tests/ -q` → **56 passed**；并发+换核用例连跑 3 轮均为 `30 passed`，无偶发失败。
2. 用发行拓扑在 `127.0.0.1` 实起 uvicorn，`python3 demo/demo.py` →
   **40 项断言全部 PASS，退出码 0**；完整输出存于 `docs/sample_run.txt`。
   换核段实测覆盖：开单返回目标 cpuset、等待期 `/capacity` 空闲整核 −1 且
   `pending_core_swaps=1`、预留查询保持原绑核、新批次 409、单笔/整批释放 409、
   同号重试 `replayed=true`、异参 422、其他结果保持 pending、target 回报
   `confirmed` 且旧核归还、original 回报 `reverted` 且只还新核、旧回报回放不串单。
3. `bash demo/curl_examples.sh` 在全新库实例上实跑：整批 201、10 路 curl 并发争抢、
   换核开单/等待期查余量/确认/反向开单回退（`confirmed` + `reverted` 各一笔）。
4. **重启续报实测**：全新库开 pending 换核单后杀掉 uvicorn 并以同一 DB、同一拓扑
   重启；`GET /reservations/{id}` 仍显示原绑核与 `pending_core_swap`、新核仍从
   `/capacity` 扣除；运行器随后回报 target → `confirmed`、绑核更新、旧核归还。
5. `docker-compose.yml` 通过 YAML 解析，服务为 `api` + `demo(profile)` + 命名卷；
   Dockerfile 无需改动（应用代码与 demo 均已在镜像 COPY 范围内）。

## 8. 余项与已知限制（如实说明）

- **本沙箱没有 docker / compose 可执行文件与守护进程，因此 `docker compose up`
  未在此环境实际跑过**；已做的替代验证：Compose YAML 解析通过、按 Dockerfile 的
  pip 依赖在干净 venv 安装成功、并以等价启动命令 `uvicorn app.main:app --workers 1`
  完成全部接口、演示与重启续报自测。首次在装有 Docker 的机器上构建时需联网拉取
  `python:3.11-slim` 与 PyPI 包。
- 默认 `topology/topology.json` 是**演示拓扑**（2×8 核），上线前应替换为真实
  `lscpu -e` / `numactl -H` 对应的数据，或改用 `TOPOLOGY_SOURCE=sysfs`。
- 换核续报依赖“同一拓扑”：`cores` 表在初始化时按拓扑 upsert，`core_pk` 由
  SQLite AUTOINCREMENT 稳定分配；更换拓扑仍建议 `docker compose down -v` 用新卷，
  运行中热改拓扑未做迁移（与既有约束一致）。
- 待确认换核单没有超时自动取消机制：结算完全由运行器回报驱动，长期不回报时
  新核会一直锁定。需要时可加运维侧“强制回退”接口（当前未做，避免值班 API 越权
  篡改运行器视角的状态）。
- 未实现鉴权/多租户/审计与 TLS；定位为受信内网值班 API。需要时应放在本地
  unix socket / mTLS 网关之后。
- 内存只做 MiB 整数记账，不校验大页（hugepages）、内核保留或 `MemFree` 瞬时值；
  它是“调度容量台账”，不是实际内存分配动作。换核**不动内存**（同节点替换）。
  CPU 也只返回/结算 cpuset，不直接调用 cgroup/cpuset 写入——与容器编排对接
  （device plugin / cpuset cgroup）属于下一步。
- 分配策略目前是“低节点优先 + 回溯找可行解”，不做 NUMA 距离/功耗/碎片化优化；
  对 ≤8×4 的规模穷举成本可忽略。
