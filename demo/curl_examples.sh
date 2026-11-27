#!/usr/bin/env bash
# 手工 API 请求演示：整批预留 + 查询 + 按单释放。
# 用法:  bash demo/curl_examples.sh [BASE_URL]
# 依赖:  curl, python3 (仅用于美化 JSON，没有也能看原始输出)
set -u

BASE="${1:-${DEMO_BASE_URL:-http://127.0.0.1:8000}}"
JQ="python3 -m json.tool"

pp() { if command -v python3 >/dev/null 2>&1; then $JQ; else cat; fi; }

echo ">> 健康检查"
curl -sS "$BASE/health" | pp

echo; echo ">> 启动时载入的 NUMA 拓扑（最多 4 节点）"
curl -sS "$BASE/topology" | pp

echo; echo ">> 当前容量/占用"
curl -sS "$BASE/capacity" | pp

echo; echo ">> 整批预留：3 个容器，核+内存同节点"
BATCH_JSON=$(cat <<'JSON'
{
  "containers": [
    {"name": "curl-web",   "cores": 2, "memory_mb": 4096,  "node_id": 0},
    {"name": "curl-db",    "cores": 4, "memory_mb": 16384, "node_id": 1},
    {"name": "curl-cache", "cores": 1, "memory_mb": 2048,  "node_id": 0}
  ]
}
JSON
)
echo "$ $BATCH_JSON"
RESP="$(curl -sS -w '\n%{http_code}' -X POST "$BASE/reservations/batch" \
  -H 'Content-Type: application/json' -d "$BATCH_JSON")"
HTTP_CODE="$(printf '%s' "$RESP" | tail -n1)"
BODY="$(printf '%s' "$RESP" | sed '$d')"
echo "$BODY" | pp
echo "HTTP $HTTP_CODE"

RID="$(printf '%s' "$BODY" | python3 -c 'import sys,json; print(json.load(sys.stdin)["containers"][0]["reservation_id"])' 2>/dev/null || true)"

echo; echo ">> 并发争抢示例：10 个客户端同时抢 node 0 上 2 核/8192MB 的批次"
echo "   (完整带断言的并发演示请运行: python3 demo/demo.py)"
SEQ=$(seq 1 10)
for i in $SEQ; do
  ( curl -sS -o /tmp/numa_race_$i.json -w "client-$i HTTP %{http_code}\n" \
      -X POST "$BASE/reservations/batch" -H 'Content-Type: application/json' \
      -d '{"containers":[{"name":"curl-race-'$i'-a","cores":1,"memory_mb":4096,"node_id":0},
                         {"name":"curl-race-'$i'-b","cores":1,"memory_mb":4096,"node_id":0}]}' ) &
done
wait
echo "   响应已写入 /tmp/numa_race_*.json"

echo; echo ">> 当前有效预留"
curl -sS "$BASE/reservations?status=active" | pp

if [ -n "${RID:-}" ]; then
  echo; echo ">> 按单释放 $RID"
  curl -sS -X POST "$BASE/reservations/$RID/release" | pp
fi

echo; echo ">> 再次查看容量"
curl -sS "$BASE/capacity" | pp

# ---------------------------------------------------------------------------
# 整核换绑演示：开换核单 -> 等待期查余量 -> 运行器回报确认 -> 恢复原绑核
# ---------------------------------------------------------------------------
echo; echo ">> 换核演示：预留 1 个整核作为换核对象"
SWAP_RESP="$(curl -sS -X POST "$BASE/reservations/batch" \
  -H 'Content-Type: application/json' \
  -d '{"containers":[{"name":"curl-swap","cores":1,"memory_mb":1024,"node_id":0}]}')"
echo "$SWAP_RESP" | pp
SWAP_RID="$(printf '%s' "$SWAP_RESP" | python3 -c 'import sys,json; print(json.load(sys.stdin)["containers"][0]["reservation_id"])' 2>/dev/null || true)"
OLD_CORE="$(printf '%s' "$SWAP_RESP" | python3 -c 'import sys,json; print(json.load(sys.stdin)["containers"][0]["physical_cores"][0]["physical_core_id"])' 2>/dev/null || true)"

if [ -n "${SWAP_RID:-}" ] && [ -n "${OLD_CORE:-}" ]; then
  # 从 /capacity 挑一个 node0 上空闲且不在本单上的整核作为新核。
  NEW_CORE="$(curl -sS "$BASE/capacity" | python3 -c '
import sys, json
cap = json.load(sys.stdin)
node0 = next(n for n in cap["nodes"] if n["node_id"] == 0)
print(node0["free_physical_core_ids"][0])' 2>/dev/null || true)"

  if [ -n "${NEW_CORE:-}" ]; then
    OP_ID="curl-op-$(date +%s)"
    echo; echo ">> 开换核单：预留单 $SWAP_RID，核 $OLD_CORE -> 核 $NEW_CORE（同一 NUMA 节点）"
    SWAP_OP="$(curl -sS -w '\n%{http_code}' -X POST \
      "$BASE/reservations/$SWAP_RID/core-swaps" \
      -H 'Content-Type: application/json' \
      -d "{\"operation_id\":\"$OP_ID\",\"old_physical_core_id\":$OLD_CORE,\"new_physical_core_id\":$NEW_CORE}")"
    echo "$SWAP_OP" | sed '$d' | pp
    echo "HTTP $(printf '%s' "$SWAP_OP" | tail -n1)"
    TARGET_CPUSET="$(printf '%s' "$SWAP_OP" | sed '$d' | python3 -c 'import sys,json; print(json.load(sys.stdin)["target_cpuset"])' 2>/dev/null || true)"
    ORIGINAL_CPUSET="$(printf '%s' "$SWAP_OP" | sed '$d' | python3 -c 'import sys,json; print(json.load(sys.stdin)["original_cpuset"])' 2>/dev/null || true)"

    echo; echo ">> 等待改绑期间查余量：新旧两颗核都被扣除（注意 free_physical_core_ids 与 pending_core_swaps）"
    curl -sS "$BASE/capacity" | pp
    echo; echo ">> 等待改绑期间查预留：仍显示原绑核，附带 pending_core_swap"
    curl -sS "$BASE/reservations/$SWAP_RID" | pp

    echo; echo ">> 同号同参数重试：返回原操作（replayed=true）"
    curl -sS -X POST "$BASE/reservations/$SWAP_RID/core-swaps" \
      -H 'Content-Type: application/json' \
      -d "{\"operation_id\":\"$OP_ID\",\"old_physical_core_id\":$OLD_CORE,\"new_physical_core_id\":$NEW_CORE}" | pp

    echo; echo ">> 待确认期间释放被拒绝 (409)"
    curl -sS -X POST "$BASE/reservations/$SWAP_RID/release" | pp

    echo; echo ">> 运行器回报最终生效 cpuset 与新清单一致 -> 确认换绑"
    curl -sS -X POST "$BASE/reservations/$SWAP_RID/core-swaps/$OP_ID/report" \
      -H 'Content-Type: application/json' \
      -d "{\"effective_cpuset\":\"$TARGET_CPUSET\"}" | pp
    echo; echo ">> 确认后预留 cpuset 已更新，旧核归还到空闲池"
    curl -sS "$BASE/reservations/$SWAP_RID" | pp

    echo; echo ">> 恢复原绑核：再开一笔反向换核（当前核 $NEW_CORE -> 旧核 $OLD_CORE）"
    OP_BACK="$OP_ID-back"
    BACK_OP="$(curl -sS -X POST "$BASE/reservations/$SWAP_RID/core-swaps" \
      -H 'Content-Type: application/json' \
      -d "{\"operation_id\":\"$OP_BACK\",\"old_physical_core_id\":$NEW_CORE,\"new_physical_core_id\":$OLD_CORE}")"
    echo "$BACK_OP" | pp
    BACK_ORIGINAL="$(printf '%s' "$BACK_OP" | python3 -c 'import sys,json; print(json.load(sys.stdin)["original_cpuset"])' 2>/dev/null || true)"
    echo; echo ">> 运行器最终仍跑在原清单($BACK_ORIGINAL)上：与该操作的原清单一致 -> reverted，只归还新核"
    curl -sS -X POST "$BASE/reservations/$SWAP_RID/core-swaps/$OP_BACK/report" \
      -H 'Content-Type: application/json' \
      -d "{\"effective_cpuset\":\"$BACK_ORIGINAL\"}" | pp
    echo; echo ">> 回退后预留详情（绑核维持 $BACK_ORIGINAL 不变，新核已归还）"
    curl -sS "$BASE/reservations/$SWAP_RID" | pp
    echo; echo ">> 换核操作列表"
    curl -sS "$BASE/core-swaps" | pp
  fi
fi
