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
| Docker Compose 启动 | `Dockerfile` + `docker-compose.yml`（`api` 服务 + `demo` profile 服务 + 命名卷） |
| API 请求演示整批预留与并发争抢 | `demo/demo.py`（零三方依赖，20 项自检断言）、`demo/curl_examples.sh` |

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
│   ├── demo.py              # 端到端演示 + 并发争抢 + 不变量自检
│   ├── curl_examples.sh     # curl 手工请求演示
│   └── sample_run.txt        # 一次真实运行的完整输出存档
├── tests/                   # 30 个 pytest 用例（含真实 uvicorn HTTP 并发）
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

# 一键端到端演示（整批预留 + 5 个栅栏并发批次争抢 + 按单释放，带 20 项断言）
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

## 6. 本地开发与自测

```bash
python3 -m venv .venv && . .venv/bin/activate
pip install -r requirements-dev.txt

pytest -q                 # 30 passed
uvicorn app.main:app --reload
python3 demo/demo.py
```

测试覆盖：

- 拓扑：>4 节点拒绝、逻辑 CPU 重复归属拒绝、sysfs 伪目录树解析、发行 JSON 合法；
- 分配器：低节点填满/溢出、跨节点回溯反例（贪心会失败而 DFS 成功）、超 8 拒绝；
- API：成功返回 CPU/cpuset、整核兄弟齐全、两单 CPU 不相交、8 容器上限、422 校验、
  核不足/内存合计不足/同节点约束的整批 409 且容量不变、按单释放与幂等、404、
  batch 查询/释放、**重启进程后 SQLite 状态仍在**、灵活请求体与字段别名；
- 并发：16 线程抢 4 核恰好 4 胜 12 败；10 线程抢 2 核批次恰好 2 胜 8 败且败者无
  batch/reservation 落库；8 线程 2 秒“申请+随机释放”压力后 DB 不变量成立
  （`occupied_cores` 数 = active 单核数总和、活动单逻辑 CPU 全局不重叠、节点内存不超卖）；
  以及对**真实 uvicorn 临时端口**发起 8 个 HTTP 并发请求，恰好 4×201 / 4×409。

---

## 7. 实际验证结果（交付时执行）

环境：Linux sandbox，Python 3.11.2；依赖安装在独立 target 目录
（fastapi 0.165.0、uvicorn 0.54.0、pydantic 2.14.4、pytest 9.2.0、httpx 0.29.0）。

1. `pytest tests/ -q` → **30 passed**；并发用例连跑 5 轮均为 `4 passed`，无偶发失败。
2. 用发行拓扑在 `127.0.0.1:8000` 实起 uvicorn，`python3 demo/demo.py` →
   **20 项断言全部 PASS，退出码 0**；完整输出存于 `demo/sample_run.txt`。
   同一 SQLite 库**重复运行演示**：先识别并释放上轮 7 个 `demo-*` 单，随后再次全过。
3. `bash demo/curl_examples.sh` 在全新库实例上实跑：整批 201、10 路 curl 并发争抢、
   按单释放后 `/capacity` 数字与手工核算一致。
4. `TOPOLOGY_SOURCE=sysfs` 在本机真实 `/sys`（1 节点 / 12 核 / 23513MiB）冒烟：
   `/health` 200、2 核预留 201 返回 `cpuset=0-1`。
5. 用 `requirements.txt` 在全新 target 目录干净安装并导入 `app.main:create_app` 成功；
   `docker-compose.yml` 通过 YAML 解析，服务为 `api` + `demo(profile)` + 命名卷。

## 8. 余项与已知限制（如实说明）

- **本沙箱没有 docker / compose 可执行文件与守护进程，因此 `docker compose up`
  未在此环境实际跑过**；已做的替代验证：Compose YAML 解析通过、按 Dockerfile 的
  pip 依赖在干净目录安装成功、并以等价启动命令 `uvicorn app.main:app --workers 1`
  完成全部接口与演示自测。首次在装有 Docker 的机器上构建时需联网拉取
  `python:3.11-slim` 与 PyPI 包。
- 默认 `topology/topology.json` 是**演示拓扑**（2×8 核），上线前应替换为真实
  `lscpu -e` / `numactl -H` 对应的数据，或改用 `TOPOLOGY_SOURCE=sysfs`。
- 拓扑设计为部署期静态：SQLite 中已按拓扑初始化核表；更换拓扑建议
  `docker compose down -v` 用新卷（或自行做迁移）。运行中热改拓扑未做迁移。
- 未实现鉴权/多租户/审计与 TLS；定位为受信内网值班 API。需要时应放在本地
  unix socket / mTLS 网关之后。
- 内存只做 MiB 整数记账，不校验大页（hugepages）、内核保留或 `MemFree` 瞬时值；
  它是“调度容量台账”，不是实际内存分配动作。CPU 也只返回 cpuset，不直接调用
  cgroup/cpuset 写入——与容器编排对接（device plugin / cpuset cgroup）属于下一步。
- 分配策略目前是“低节点优先 + 回溯找可行解”，不做 NUMA 距离/功耗/碎片化优化；
  对 ≤8×4 的规模穷举成本可忽略。
