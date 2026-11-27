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
