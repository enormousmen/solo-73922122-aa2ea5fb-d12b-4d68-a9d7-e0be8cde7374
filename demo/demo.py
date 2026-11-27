#!/usr/bin/env python3
"""端到端 API 演示：整批预留、并发争抢、整批拒绝、按单释放。

仅使用 Python 标准库，可直接在宿主机运行：

    python3 demo/demo.py --base-url http://127.0.0.1:8000

也可通过 docker compose 运行：

    docker compose --profile demo run --rm demo

脚本会：
  1. 清理上一轮遗留的 demo-* 预留（顺便演示按单释放）；
  2. 一次提交 3 个容器的整批预留，打印各自 CPU 列表与内存节点；
  3. 演示超上限(9 个 -> 422)与容量不足(-> 409 整批拒绝、占用不变)；
  4. 用栅栏同时发起 N 个互相竞争的批次，核对恰有算术确定数量的批次成功；
  5. 全局核对 CPU 不重叠、整核线程齐全、节点内存不超卖；
  6. 释放单个预留单，演示余量精确归还、之前失败的申请随后成功；
  7. 整核换绑全流程：开单、等待期双核扣除查询、回报确认、恢复原绑核、
     幂等重试与释放拦截、重启后续报。

任何关键断言失败都会以退出码 1 结束。
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import threading
import time
import urllib.error
import urllib.request
from concurrent.futures import ThreadPoolExecutor

PASS = "PASS"
FAIL = "FAIL"


class Client:
    def __init__(self, base_url: str):
        self.base = base_url.rstrip("/")

    def call(self, method: str, path: str, body: dict | None = None,
             timeout: float = 30.0) -> tuple[int, dict | None]:
        data = None
        headers = {"Accept": "application/json"}
        if body is not None:
            data = json.dumps(body).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(
            self.base + path, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout) as resp:
                raw = resp.read().decode("utf-8")
                return resp.status, json.loads(raw) if raw else None
        except urllib.error.HTTPError as exc:
            raw = exc.read().decode("utf-8")
            try:
                return exc.code, json.loads(raw)
            except json.JSONDecodeError:
                return exc.code, {"raw": raw}

    def wait_healthy(self, timeout_s: float = 40.0) -> None:
        deadline = time.time() + timeout_s
        last = None
        while time.time() < deadline:
            try:
                status, body = self.call("GET", "/health", timeout=3)
                if status == 200:
                    print(f"health: {body}")
                    return
            except (urllib.error.URLError, OSError) as exc:
                last = exc
            time.sleep(0.5)
        raise SystemExit(f"API 在 {timeout_s}s 内未就绪: {last}")


results: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: str = "") -> bool:
    results.append((name, ok, detail))
    print(f"  [{PASS if ok else FAIL}] {name}" + (f" -- {detail}" if detail else ""))
    return ok


def banner(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def dump(obj) -> None:
    print(json.dumps(obj, ensure_ascii=False, indent=2))


def cpu_to_node_index(topology: dict) -> dict[int, int]:
    m: dict[int, int] = {}
    for n in topology["nodes"]:
        for c in n["cores"]:
            for cpu in c["logical_cpus"]:
                m[cpu] = n["node_id"]
    return m


def sibling_sets(topology: dict) -> dict[int, frozenset[int]]:
    """logical cpu -> full sibling set of its physical core."""
    m: dict[int, frozenset[int]] = {}
    for n in topology["nodes"]:
        for c in n["cores"]:
            s = frozenset(c["logical_cpus"])
            for cpu in c["logical_cpus"]:
                m[cpu] = s
    return m


def verify_global_invariants(cli: Client, topology: dict, tag: str) -> bool:
    """CPU 全局唯一、整核完整、同节点、内存不超卖。"""
    _, active = cli.call("GET", "/reservations?status=active")
    items = active["reservations"]
    owner: dict[int, str] = {}
    overlap: list[str] = []
    cpu_node = cpu_to_node_index(topology)
    sib = sibling_sets(topology)
    problems: list[str] = []

    node_mem_used: dict[int, int] = {}
    for r in items:
        rid = r["reservation_id"]
        cpus = r["logical_cpus"]
        # 同节点约束：返回的所有 CPU 必须属于其内存节点。
        if any(cpu_node.get(c) != r["node_id"] for c in cpus):
            problems.append(f"{rid}: CPU 与 node {r['node_id']} 不同节点")
        # 整核约束：占用某个逻辑 CPU 就必须占用其全部线程兄弟。
        for c in cpus:
            if not sib[c] <= set(cpus):
                problems.append(f"{rid}: CPU {c} 的线程兄弟未整核独占")
        for c in cpus:
            if c in owner and owner[c] != rid:
                overlap.append(f"cpu {c}: {owner[c]} vs {rid}")
            else:
                owner[c] = rid
        node_mem_used[r["node_id"]] = node_mem_used.get(r["node_id"], 0) + r["memory_mb"]

    mem_over = []
    for n in topology["nodes"]:
        used = node_mem_used.get(n["node_id"], 0)
        if used > n["memory_total_mb"]:
            mem_over.append(f"node {n['node_id']} {used}>{n['memory_total_mb']}")

    ok = not overlap and not problems and not mem_over
    check(f"[{tag}] 全局不变量：{len(items)} 个有效预留", ok,
          "无 CPU 重叠 / 整核线程齐全 / 核内+内存同节点 / 内存不超卖"
          if ok else f"overlap={overlap[:3]} problems={problems[:3]} mem={mem_over}")
    return ok


def cleanup_demo(cli: Client) -> None:
    banner("步骤 0：清理上一轮 demo-* 预留（逐个按单释放）")
    _, body = cli.call("GET", "/reservations?status=active")
    old = [r["reservation_id"] for r in body["reservations"]
           if (r.get("container_name") or "").startswith("demo-")]
    if not old:
        print("  没有遗留 demo 预留")
        return
    for rid in old:
        code, resp = cli.call("POST", f"/reservations/{rid}/release")
        print(f"  release {rid}: HTTP {code}, changed={resp.get('changed')}")
    print(f"  共清理 {len(old)} 单")


def opening_batch(cli: Client, cap: dict, topology: dict) -> list[dict]:
    banner("步骤 1：整批预留 3 个容器（一次请求，全成或全败）")
    node_ids = [n["node_id"] for n in cap["nodes"]]
    # 随发行拓扑固定演示；节点不足或余量不足时退化为自适应小批次。
    fixed = len(node_ids) >= 2
    if fixed:
        payload = {"containers": [
            {"name": "demo-web", "cores": 2, "memory_mb": 4096, "node_id": node_ids[0]},
            {"name": "demo-db", "cores": 4, "memory_mb": 16384, "node_id": node_ids[1]},
            {"name": "demo-cache", "cores": 1, "memory_mb": 2048, "node_id": node_ids[0]},
        ]}
    else:
        payload = {"containers": [
            {"name": f"demo-open-{i}", "cores": 1, "memory_mb": 1024}
            for i in range(3)
        ]}
    code, body = cli.call("POST", "/reservations/batch", payload)
    if code != 201 and fixed:
        print(f"  固定演示批次未放下(HTTP {code})，改用自适应 3x(1核/1024MB) 批次")
        payload = {"containers": [
            {"name": f"demo-open-{i}", "cores": 1, "memory_mb": 1024}
            for i in range(3)
        ]}
        code, body = cli.call("POST", "/reservations/batch", payload)

    check("整批预留返回 201", code == 201, f"HTTP {code}")
    if code != 201:
        dump(body)
        raise SystemExit("开场批次都无法放置，演示环境容量不足")

    print(f"  batch_id={body['batch_id']}")
    for c in body["containers"]:
        print(f"  - {c['container_name']:<12} node={c['node_id']} "
              f"cores={c['cores']} mem={c['memory_mb']}MB "
              f"cpuset={c['cpuset']} cpus={c['logical_cpus']}")
    dump(body["containers"][0])
    check("返回了每个容器的 CPU 列表与内存节点",
          all(c["logical_cpus"] and c["node_id"] is not None for c in body["containers"]))
    verify_global_invariants(cli, topology, "开场批次后")
    return body["containers"]


def rejection_demo(cli: Client, cap_before: dict) -> None:
    banner("步骤 2：超限与放不下 -> 422 / 409，整批拒绝且占用照旧")

    code, body = cli.call("POST", "/reservations/batch", {
        "containers": [
            {"name": f"demo-toomany-{i}", "cores": 1, "memory_mb": 1024}
            for i in range(9)
        ]
    })
    check("每批 9 个容器被校验拒绝 (422)", code == 422, f"HTTP {code}")

    # 构造一个必定放不下、且带唯一名字的批次。
    nodes = cap_before["nodes"]
    target = max(nodes, key=lambda n: n["physical_cores_free"])
    huge = target["physical_cores_free"] + 100
    tag = f"demo-reject-{int(time.time())}"
    bad_payload = {"containers": [
        {"name": tag + "-a", "cores": 1, "memory_mb": 1024,
         "node_id": target["node_id"]},
        {"name": tag + "-huge", "cores": huge, "memory_mb": 1024,
         "node_id": target["node_id"]},
    ]}
    code, body = cli.call("POST", "/reservations/batch", bad_payload)
    check("容量不足整批返回 409", code == 409,
          body.get("detail", {}).get("error") if isinstance(body, dict) else str(body))
    print("  409 响应明细:")
    dump(body)

    _, cap_after = cli.call("GET", "/capacity")
    check("拒绝后容量视图与之前完全一致", cap_before == cap_after)

    _, listed = cli.call("GET", "/reservations?status=all")
    leaked = [r for r in listed["reservations"]
              if (r.get("container_name") or "").startswith(tag)]
    check("被拒批次没有任何半截预留落库", not leaked, f"leaked={len(leaked)}")


def contention_demo(cli: Client, topology: dict) -> tuple[str, int, int, int, str]:
    """返回 (target node id, C_free, leftover cores, mem_q, chosen rid)."""
    banner("步骤 3：栅栏并发争抢（每个请求都是 2 容器整批，全部钉到同一节点）")
    _, cap = cli.call("GET", "/capacity")
    target = max(cap["nodes"], key=lambda n: n["physical_cores_free"])
    tid = target["node_id"]
    c_free = target["physical_cores_free"]
    m_free = target["memory_free_mb"]

    wins_batches = c_free // 2
    if wins_batches < 1:
        raise SystemExit(f"node {tid} 剩余核 {c_free} 不足以演示 2 容器争抢")
    leftover = c_free - 2 * wins_batches
    # 让内存不会成为额外约束，同时留下 >=2*mem_q 的内存余量。
    mem_q = min(2048, max(256, m_free // (2 * wins_batches + 2)))
    n_clients = wins_batches + 3
    print(f"  目标 node={tid}: 空闲整核={c_free}, 空闲内存={m_free}MB")
    print(f"  每个并发批次需要 2 整核 + {2 * mem_q}MB；"
          f"预计恰好 {wins_batches} 个批次成功、{n_clients - wins_batches} 个失败")

    barrier = threading.Barrier(n_clients)
    tag = f"demo-race-{int(time.time()*1000)}"

    def one(i: int) -> tuple[int, dict | None]:
        barrier.wait()
        return cli.call("POST", "/reservations/batch", {
            "containers": [
                {"name": f"{tag}-{i}-a", "cores": 1, "memory_mb": mem_q,
                 "node_id": tid},
                {"name": f"{tag}-{i}-b", "cores": 1, "memory_mb": mem_q,
                 "node_id": tid},
            ]
        })

    with ThreadPoolExecutor(max_workers=n_clients) as pool:
        outcomes = list(pool.map(one, range(n_clients)))

    codes = [c for c, _ in outcomes]
    n_201 = codes.count(201)
    n_409 = codes.count(409)
    others = [(c, b) for c, b in outcomes if c not in (201, 409)]
    print(f"  并发结果: 201 x {n_201}, 409 x {n_409}, 其他 x {len(others)}")
    for c, b in outcomes:
        if c == 201:
            ids = [x["reservation_id"] for x in b["containers"]]
            cpus = [x["cpuset"] for x in b["containers"]]
            print(f"    WIN  {b['batch_id']} orders={ids} cpusets={cpus}")
        else:
            msg = b.get("detail", {}).get("error") if isinstance(b, dict) else b
            print(f"    LOSE HTTP {c} {msg}")
    if others:
        dump(others[:2])

    check(f"恰好 {wins_batches} 个整批成功", n_201 == wins_batches, f"actual {n_201}")
    check(f"恰好 {n_clients - wins_batches} 个整批被拒(409)",
          n_409 == n_clients - wins_batches, f"actual {n_409}")
    check("没有 5xx / 其他状态码", not others)

    verify_global_invariants(cli, topology, "并发争抢后")

    _, cap2 = cli.call("GET", "/capacity")
    t2 = next(n for n in cap2["nodes"] if n["node_id"] == tid)
    check("目标节点剩余整核数与算术一致",
          t2["physical_cores_free"] == leftover,
          f"expect {leftover}, actual {t2['physical_cores_free']}")

    # 从成功批次里挑一个 1 核预留单，供步骤 4 释放。
    rid = None
    for c, b in outcomes:
        if c == 201:
            rid = b["containers"][0]["reservation_id"]
            break
    return tid, leftover, mem_q, rid  # type: ignore[return-value]


def release_demo(cli: Client, tid: int, leftover: int, mem_q: int,
                 rid: str) -> None:
    banner("步骤 4：按单释放 -> 余量精确归还 -> 之前放不下的申请成功")
    probe_cores = leftover + 1  # 0 余量时探 1 核；剩 1 核时探 2 核
    probe_body = {
        "containers": [{
            "name": "demo-probe", "cores": probe_cores,
            "memory_mb": probe_cores * mem_q, "node_id": tid,
        }]
    }
    code, _ = cli.call("POST", "/reservations/batch", probe_body)
    check(f"释放前：{probe_cores} 核探测申请被拒(409)", code == 409, f"HTTP {code}")

    code, cap_pre = cli.call("GET", "/capacity")
    free_pre = next(n for n in cap_pre["nodes"]
                    if n["node_id"] == tid)["physical_cores_free"]

    code, body = cli.call("POST", f"/reservations/{rid}/release")
    check("按单释放返回 200 且 changed=true",
          code == 200 and body.get("changed") is True, f"HTTP {code}")
    print(f"  released order: {rid} cpus={body.get('logical_cpus')} "
          f"node={body.get('node_id')}")

    code, cap = cli.call("GET", "/capacity")
    t = next(n for n in cap["nodes"] if n["node_id"] == tid)
    check("释放后该节点空闲整核恰好 +1",
          t["physical_cores_free"] == free_pre + 1,
          f"before={free_pre}, after={t['physical_cores_free']}")

    code, body = cli.call("POST", "/reservations/batch", probe_body)
    check(f"释放后：同样的 {probe_cores} 核探测申请成功(201)",
          code == 201, f"HTTP {code}")
    if code == 201:
        c = body["containers"][0]
        print(f"  probe reservation={c['reservation_id']} node={c['node_id']} "
              f"cpuset={c['cpuset']}")

    code, body = cli.call("POST", f"/reservations/{rid}/release")
    check("重复释放同一单幂等 (200, changed=false)",
          code == 200 and body.get("changed") is False, f"HTTP {code}")

    code, _ = cli.call("POST", "/reservations/rsv_does_not_exist/release")
    check("释放不存在的预留单 -> 404", code == 404, f"HTTP {code}")


def core_swap_demo(cli: Client, topology: dict) -> None:
    """整核换绑：待确认双核扣除、确认、恢复原绑核、幂等与拦截规则。"""
    banner("步骤 5：整核换绑（开单 -> 等待期查余量 -> 回报确认 / 恢复原绑核）")

    # 找一个空闲整核 >=3 的节点：预留 2 整核后还至少剩 1 个空闲新核。
    _, cap = cli.call("GET", "/capacity")
    target = next((n for n in cap["nodes"]
                   if n["physical_cores_free"] >= 3), None)
    if target is None:
        print("  没有节点同时具备 >=3 空闲整核，跳过换核演示")
        return
    tid = target["node_id"]
    code, body = cli.call("POST", "/reservations/batch", {"containers": [
        {"name": "demo-swap", "cores": 2, "memory_mb": 1024,
         "node_id": tid}]})
    check("换核演示预留 2 整核成功 (201)", code == 201, f"HTTP {code}")
    if code != 201:
        return
    rsv = body["containers"][0]
    rid = rsv["reservation_id"]
    bound_ids = [c["physical_core_id"] for c in rsv["physical_cores"]]
    old_core = bound_ids[0]

    # 基线在演示预留创建之后抓取：此时节点剩余空闲整核数才是对比基准。
    _, cap = cli.call("GET", "/capacity")
    target = next(n for n in cap["nodes"] if n["node_id"] == tid)
    baseline_free = target["physical_cores_free"]
    new_core = target["free_physical_core_ids"][0]
    op_id = f"demo-swap-op-{int(time.time())}"
    print(f"  reservation={rid} node={tid} 原绑核={bound_ids} "
          f"原 cpuset={rsv['cpuset']}；换 {old_core} -> {new_core}")

    # 1) 开换核单。
    code, op = cli.call("POST", f"/reservations/{rid}/core-swaps", {
        "operation_id": op_id,
        "old_physical_core_id": old_core,
        "new_physical_core_id": new_core,
    })
    check("换核单创建成功 (201, pending)",
          code == 201 and op.get("status") == "pending", f"HTTP {code}")
    print(f"  换核后完整 cpuset(目标): {op.get('target_cpuset')} "
          f"target_cpus={op.get('target_logical_cpus')}")
    print(f"  原绑核 cpuset(等待期查询仍显示): {op.get('original_cpuset')}")

    # 2) 等待期：预留查询仍是原绑核，两颗核都从容量扣除。
    _, got = cli.call("GET", f"/reservations/{rid}")
    check("等待改绑时预留查询仍显示原绑核",
          got["cpuset"] == rsv["cpuset"]
          and (got.get("pending_core_swap") or {}).get("operation_id") == op_id)

    _, cap_pending = cli.call("GET", "/capacity")
    node_pending = next(n for n in cap_pending["nodes"] if n["node_id"] == tid)
    check("等待期新旧两颗核都从 /capacity 扣除（空闲 -1）",
          node_pending["physical_cores_free"] == baseline_free - 1
          and new_core not in node_pending["free_physical_core_ids"]
          and node_pending["pending_core_swaps"] == 1,
          f"free={node_pending['physical_cores_free']} "
          f"locked_new_core={new_core}")

    # 新批次同样拿不到被锁定的新核。
    code, _ = cli.call("POST", "/reservations/batch", {"containers": [
        {"name": "demo-swap-blocked", "cores": node_pending["physical_cores_free"] + 1,
         "memory_mb": 256, "node_id": tid}]})
    check("等待期新批次无法使用被锁定的新核 (409)", code == 409, f"HTTP {code}")

    # 3) 待确认期间单笔/整批释放都被拒绝。
    code, rel = cli.call("POST", f"/reservations/{rid}/release")
    check("待确认单的单笔释放被整次拒绝 (409)",
          code == 409 and rel["detail"]["error"] == "pending_swap_blocks_release",
          f"HTTP {code}")
    code, brel = cli.call("POST", f"/batches/{rsv['batch_id']}/release")
    check("涉及待确认单的整批释放被整次拒绝 (409)",
          code == 409 and brel["detail"]["error"] == "pending_swap_blocks_release",
          f"HTTP {code}")

    # 4) 同一单只允许一笔待确认操作；同号重试幂等、异参拒绝。
    code, dup = cli.call("POST", f"/reservations/{rid}/core-swaps", {
        "operation_id": "demo-swap-second",
        "old_physical_core_id": bound_ids[1],
        "new_physical_core_id": new_core,
    })
    check("同一单第二笔待确认操作被拒 (409 pending_swap_exists)",
          code == 409 and dup["detail"]["error"] == "pending_swap_exists",
          f"HTTP {code}")
    code, replay = cli.call("POST", f"/reservations/{rid}/core-swaps", {
        "operation_id": op_id,
        "old_physical_core_id": old_core,
        "new_physical_core_id": new_core,
    })
    check("同号同参数重试返回原操作 (replayed=true)",
          code == 201 and replay.get("replayed") is True
          and replay["operation_id"] == op_id, f"HTTP {code}")
    code, mismatch = cli.call("POST", f"/reservations/{rid}/core-swaps", {
        "operation_id": op_id,
        "old_physical_core_id": bound_ids[1],
        "new_physical_core_id": new_core,
    })
    check("同号不同参数重试被拒 (422)",
          code == 422
          and mismatch["detail"]["error"] == "operation_id_parameter_mismatch",
          f"HTTP {code}")

    # 5) 运行器先回报一个“其他结果”，操作继续待确认。
    code, rep0 = cli.call(
        "POST", f"/reservations/{rid}/core-swaps/{op_id}/report",
        {"effective_cpuset": rsv["cpuset"] + "," + op["target_cpuset"]})
    check("其他结果回报后操作继续待确认",
          code == 200 and rep0.get("status") == "pending", f"HTTP {code}")

    # 6) 回报与新清单完全一致 -> 确认换绑，旧核归还。
    code, rep1 = cli.call(
        "POST", f"/reservations/{rid}/core-swaps/{op_id}/report",
        {"effective_cpuset": op["target_cpuset"]})
    check("回报与新清单一致 -> confirmed，同时归还旧核",
          code == 200 and rep1.get("status") == "confirmed"
          and rep1.get("settled_this_report") is True, f"HTTP {code}")
    _, got = cli.call("GET", f"/reservations/{rid}")
    check("确认后预留 cpuset 更新为目标清单",
          got["cpuset"] == op["target_cpuset"]
          and got["logical_cpus"] == op["target_logical_cpus"]
          and got.get("pending_core_swap") is None)
    _, cap2 = cli.call("GET", "/capacity")
    node2 = next(n for n in cap2["nodes"] if n["node_id"] == tid)
    check("确认后空闲整核恢复（旧核归还、新核占用）",
          node2["physical_cores_free"] == baseline_free
          and old_core in node2["free_physical_core_ids"]
          and new_core not in node2["free_physical_core_ids"]
          and node2["pending_core_swaps"] == 0)

    # 7) 再来一笔换绑，回报与原清单完全一致 -> 只归还新核（恢复原绑核）。
    op2_id = op_id + "-back"
    code, op2 = cli.call("POST", f"/reservations/{rid}/core-swaps", {
        "operation_id": op2_id,
        "old_physical_core_id": new_core,       # 当前绑核之一
        "new_physical_core_id": old_core,       # 换回归还出来的旧核
    })
    check("第二笔换绑（恢复方向）创建成功", code == 201
          and op2.get("status") == "pending", f"HTTP {code}")
    code, rep2 = cli.call(
        "POST", f"/reservations/{rid}/core-swaps/{op2_id}/report",
        {"effective_cpuset": op2["original_cpuset"]})
    check("回报与原清单一致 -> reverted，只归还新核、绑核不变",
          code == 200 and rep2.get("status") == "reverted", f"HTTP {code}")
    _, got = cli.call("GET", f"/reservations/{rid}")
    check("回退后预留 cpuset 仍是确认后的绑核",
          got["cpuset"] == op["target_cpuset"])
    _, cap3 = cli.call("GET", "/capacity")
    node3 = next(n for n in cap3["nodes"] if n["node_id"] == tid)
    check("回退后新核归还，空闲整核回到确认后水平",
          node3["physical_cores_free"] == node2["physical_cores_free"]
          and old_core in node3["free_physical_core_ids"])

    # 8) 旧回报不能结算后续换核：对已结算操作重复回报只回放原结果。
    code, rep_old = cli.call(
        "POST", f"/reservations/{rid}/core-swaps/{op_id}/report",
        {"effective_cpuset": op["original_cpuset"]})
    check("对已结算操作的旧回报只回放原结果 (replayed=true, 仍 confirmed)",
          code == 200 and rep_old.get("replayed") is True
          and rep_old.get("status") == "confirmed")

    verify_global_invariants(cli, topology, "换核演示后")
    # 清理演示单。
    cli.call("POST", f"/reservations/{rid}/release")


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--base-url",
        default=os.getenv("DEMO_BASE_URL", "http://127.0.0.1:8000"))
    args = parser.parse_args()
    cli = Client(args.base_url)

    print(f"NUMA 预留 API 演示 -> {args.base_url}")
    cli.wait_healthy()

    code, topology = cli.call("GET", "/topology")
    check("载入拓扑成功", code == 200 and topology["node_count"] >= 1,
          f"source={topology.get('source')} nodes={topology.get('node_count')}")
    for n in topology["nodes"]:
        print(f"  node{n['node_id']}: {n['physical_cores']} physical cores / "
              f"{n['logical_cpus']} logical CPUs / {n['memory_total_mb']}MB")

    cleanup_demo(cli)

    _, cap0 = cli.call("GET", "/capacity")
    opening_batch(cli, cap0, topology)

    _, cap_before_reject = cli.call("GET", "/capacity")
    rejection_demo(cli, cap_before_reject)

    tid, leftover, mem_q, rid = contention_demo(cli, topology)
    release_demo(cli, tid, leftover, mem_q, rid)

    core_swap_demo(cli, topology)

    verify_global_invariants(cli, topology, "演示结束")

    banner("核对结果汇总")
    failed = [name for name, ok, _ in results if not ok]
    for name, ok, detail in results:
        print(f"  [{PASS if ok else FAIL}] {name}")
    print(f"\n共 {len(results)} 项检查，失败 {len(failed)} 项")
    if failed:
        print("FAILED:", "; ".join(failed))
        return 1
    print("全部通过 ✅")
    return 0


if __name__ == "__main__":
    sys.exit(main())
