#!/usr/bin/env bash
# 演示：按量计费链路上，额度不足导致停发（待补额），按传输 ID 补额后续传完成。
#
# 计费规则（与实现一致）：
#   - 上传时用 quota_bytes 申报本次传输可用字节；缺省为不限额；
#   - 每个发出的 UDP 数据包按“载荷全长”扣减，含 32 字节图块协议头；
#   - 重发和被中继丢弃的包都占额度；余额不够发下一包就停发（state=pending_topup）；
#   - 等额度期间不增加回执超时次数，有效的迟到 ACK 照常推进进度；
#   - 按传输 ID 补额（POST /tiles/{id}/topup），同一补额编号 serial 只入账一次；
#   - 补够后从当前进度继续，沿用原有档位（1200/600）与重传规则。
#
# 用法：先启动服务（docker compose up 或本地起三个进程），再运行本脚本。
set -euo pipefail

API=${API_URL:-http://localhost:8000}
WORK=$(mktemp -d)
trap 'rm -rf "$WORK"' EXIT

echo "== 1. 生成 4000 字节测试图块 =="
head -c 4000 /dev/urandom > "$WORK/tile.bin"
sha256sum "$WORK/tile.bin"

echo "== 2. 上传并申报额度 quota_bytes=3600（只够 3 个 1200 满包） =="
# 4000B 按 1168 数据片分 4 段：前 3 段各 1200 全长，尾包 32+496=528。
# 3600 恰好发完前 3 段，尾包发不出 -> 进入待补额。
TILE_ID=$(curl -sf -X POST --data-binary @"$WORK/tile.bin" \
  "$API/tiles?quota_bytes=3600" | jq -r .tile_id)
echo "tile_id=$TILE_ID"

echo "== 3. 轮询状态：观察停发于待补额，已用字节/余额/超时 =="
while :; do
  S=$(curl -sf "$API/tiles/$TILE_ID/status")
  echo "$S" | jq -c '{state, send_limit, used_bytes, balance, pending_topup, timeouts,
                     uniq: .receiver.unique_bytes}'
  STATE=$(echo "$S" | jq -r .state)
  case "$STATE" in
    pending_topup) break ;;
    failed) echo "传输失败: $(echo "$S" | jq -r .error)"; exit 1 ;;
    done) echo "意外提前完成"; exit 1 ;;
  esac
  sleep 0.3
done
# 此时应有：used_bytes=3600、balance=0、timeouts=0（等额度不计时）
echo "$S" | jq -e '.used_bytes==3600 and .balance==0 and .timeouts==0 and .pending_topup==true' >/dev/null

echo "== 4. 按传输 ID 补额：同一编号只入账一次 =="
# 第一次：正常入账
curl -sf -X POST -H 'Content-Type: application/json' \
  -d '{"serial":"topup-0001","amount":528}' \
  "$API/tiles/$TILE_ID/topup" | jq .
# 第二次：相同 serial 被拒（HTTP 409），余额不变
echo -n "重复编号 topup-0001 -> HTTP "
curl -s -o /dev/null -w '%{http_code}\n' -X POST -H 'Content-Type: application/json' \
  -d '{"serial":"topup-0001","amount":99999}' "$API/tiles/$TILE_ID/topup" | grep -q 409 \
  && echo "  已正确拒绝重复补额（409）"

echo "== 5. 补够后从当前进度续传，轮询到 done =="
while :; do
  S=$(curl -sf "$API/tiles/$TILE_ID/status")
  echo "$S" | jq -c '{state, send_limit, used_bytes, balance, uniq: .receiver.unique_bytes}'
  STATE=$(echo "$S" | jq -r .state)
  case "$STATE" in
    done) break ;;
    failed) echo "传输失败: $(echo "$S" | jq -r .error)"; exit 1 ;;
  esac
  sleep 0.3
done
# 已用 = 3 个满包 3600 + 尾包 528（含 32B 协议头）；补额后余额归零
echo "$S" | jq -e '.used_bytes==4128 and .balance==0 and .receiver.unique_bytes==4000' >/dev/null

echo "== 6. 下载原件并校验一致性 =="
curl -sf "$API/tiles/$TILE_ID/download" -o "$WORK/out.bin"
sha256sum "$WORK/tile.bin" "$WORK/out.bin"
cmp "$WORK/tile.bin" "$WORK/out.bin"
echo "OK: 余额不足停发 -> 补额续传 -> 取回的图块与原件一致"
