#!/usr/bin/env bash
# 可运行的 API 示例：docker compose 启动后直接执行 ./scripts/demo.sh
# 演示：初始缺片 -> 一包 XOR 补两端 -> 丢包占额度 -> 续补发齐
set -euo pipefail

SENDER="${SENDER:-http://127.0.0.1:8000}"
R1="${R1:-http://127.0.0.1:8001}"

echo "== 0. 健康检查与内置包信息 =="
curl -s "$SENDER/health" | jq .
curl -s "$SENDER/package" | jq '{frag_size, frag_count, package_digest}'

echo
echo "== 1. 设置初始缺片：r1 缺 3 号、r2 缺 3 号、r3 无缺 =="
curl -s -X POST "$SENDER/init" \
  -H 'Content-Type: application/json' \
  -d '{"missing":{"r1":[3],"r2":[3],"r3":[]}}' | jq .

echo
echo "== 2. 第一轮，预算 2 包，无丢包：期望 1 个 XOR 同时补 r1/r2 =="
curl -s -X POST "$SENDER/round" \
  -H 'Content-Type: application/json' \
  -d '{"round":1,"budget":2,"drops":{}}' | jq .

echo
echo "== 3. 重新初始化：r1 缺 5 号 =="
curl -s -X POST "$SENDER/init" \
  -H 'Content-Type: application/json' \
  -d '{"missing":{"r1":[5],"r2":[],"r3":[]}}' | jq .

echo
echo "== 4. 第二轮预算 1 包，r1 丢掉序号 0（丢掉的包也占额度）=="
curl -s -X POST "$SENDER/round" \
  -H 'Content-Type: application/json' \
  -d '{"round":2,"budget":1,"drops":{"r1":[0]}}' | jq .

echo
echo "== 5. 第三轮预算 1 包，无丢包：续补发齐 =="
curl -s -X POST "$SENDER/round" \
  -H 'Content-Type: application/json' \
  -d '{"round":3,"budget":1,"drops":{}}' | jq .

echo
echo "== 6. 查看 r1 收端状态与事件 =="
curl -s "$R1/status" | jq .

echo
echo "== 7. 查看发端保存的全部回执与历史 =="
curl -s "$SENDER/state" | jq '{initialized, last_missing, complete, history}'
