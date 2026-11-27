# 图块传输 API（UDP 中继 + 隧道降档自适应 + 按量计费补额）

隧道上限调小后超限 UDP 包会被静默丢弃。本系统让测绘终端把正在传的图块送完：
发送端按确认情况自动把 UDP 载荷上限从 1200 字节降到 600 字节，只重传尚未确认的部分；
接收端按原字节位置重组，重叠只计一次；传输成功后才开放原图块下载。

测绘终端走**按量计费**链路：上传图块时可申报本次传输能用多少字节。发出的每个 UDP
数据包按载荷全长扣减（含图块协议头），重发和被中继丢弃的包都占额度；余额不够发下一包
就停发并进入“待补额”，按传输 ID 补额后从当前进度续传，沿用原有档位与重传规则。

## 拓扑

```
客户端 --HTTP--> api(8000) --UDP--> relay(9999) --UDP--> receiver(UDP 9000)
                     ^                              |
                     |________ ACK _________________|
                 receiver HTTP 9001（状态/下载）   relay HTTP 9100（/stats）
```

- **api**（`app/api_main.py`）：FastAPI。接收上传（≤32 KiB），后台线程按停等协议经中继分段发送（`app/sender.py`）。
- **relay**（`app/relay.py`）：UDP 中继。静默丢弃超限数据包；转发指定数量后降档；可丢弃指定 seq 的一份确认。
- **receiver**（`app/receiver_main.py`）：UDP 重组（`app/intervals.py` 区间合并去重）+ FastAPI 查询/下载。

## 协议

- 数据包：`magic(4) | tile_id(16) | offset(4) | total(4) | seq(4) | payload`，头部 32 字节；UDP 载荷上限（1200/600）含头部，故每档数据片分别为 1168 / 568 字节。
- 确认包：`magic(4) | tile_id(16) | offset(4) | length(4) | seq(4)`，32 字节，回执刚写入的字节区间。
- 发送端规则：同一段连续 2 次超时（默认 0.5 s）→ 降到 600 字节档，**只对未确认区间重新分段**（seq 继续递增）；600 档下同一段再连续 2 次超时 → 传输失败。
- 接收端规则：按 offset 写入缓冲区，区间合并统计不重复字节；重复/重叠段照收照 ACK，但只计一次。

## 按量计费（额度与补额）

- **额度申报**：上传时用 `POST /tiles?quota_bytes=N`（或请求头 `X-Quota-Bytes: N`）申报本次传输可用字节；缺省（不传）表示不限额。`N=0` 表示第一个包也要先补额才能发。
- **扣费口径**：每发出一个 UDP 数据包，按其**载荷全长**扣减，包含 32 字节图块协议头。即 1200 档满包扣 1200、600 档满包扣 600、尾包按 `32 + 实际数据片` 扣。**重发的包、被中继静默丢弃的包都照样扣费**（发出去即计费，与是否到达无关）。
- **余额不足停发**：发送前若余额不够下一个包的全长，该包不发出也不扣费，传输进入 `state=pending_topup`（`pending_topup=true`），轮询状态可见待补额标记、`used_bytes`（已用字节）和 `balance`（余额）。
- **等待期间不计时**：待补额期间不增加回执超时次数（`timeouts` 不增长），因此不会触发降档或失败；期间到达的有效迟到 ACK 照常并入并推进进度。
- **按传输 ID 补额**：`POST /tiles/{tile_id}/topup`，请求体 `{"serial":"补额编号","amount":字节数}`。`amount` 必须为正整数。**同一 `serial` 只入账一次**，重复提交返回 409 且余额不变。补额后发送线程被唤醒，从当前进度继续，沿用当前档位（1200/600）与原重传规则。
- **状态收口**：传输 `done`/`failed` 后不再接受补额（409）；未知 tile 补额返回 404；`amount<=0` 或缺少 `serial` 返回 422。

## 运行

### Docker Compose（推荐）

```bash
docker compose up --build
```

compose 默认把 relay 配成：转发 3 个数据包后上限 1200→600（模拟隧道降档），并丢弃 seq=9 的一份确认（演示重传去重）。

### 本地（无 Docker）

```bash
pip install -r requirements.txt
UDP_PORT=9000 uvicorn app.receiver_main:app --port 9001 &
RELAY_TARGET_HOST=127.0.0.1 RELAY_DOWNGRADE_AFTER=3 RELAY_DROP_ACK_SEQ=9 python -m app.relay &
RELAY_HOST=127.0.0.1 RECEIVER_URL=http://127.0.0.1:9001 uvicorn app.api_main:app --port 8000 &
```

## API

| 方法 | 路径 | 说明 |
|---|---|---|
| POST | `/tiles?quota_bytes=N` | 上传图块（body 为原始字节，≤32 KiB，超出 413，空 400），返回 `tile_id`；可选申报额度 `quota_bytes`（缺省不限额），响应含初始 `balance`/`used_bytes` |
| POST | `/tiles/{id}/topup` | 按传输 ID 补额，body `{"serial","amount"}`；同一 serial 只入账一次（重复 409），done/failed 后 409，未知 tile 404，非法 amount 422 |
| GET | `/tiles/{id}/status` | 传输状态、发包上限 `send_limit`、超时/降档计数，及计费字段 `quota_bytes`/`used_bytes`/`balance`/`pending_topup`/`topups`，并附接收端 `unique_bytes` 等 |
| GET | `/tiles/{id}/download` | 传输成功（`state=done`）才开放，否则 409 |
| GET | `/health` | 健康检查 |

接收端（9001）：`GET /tiles/{id}/status`、`GET /tiles/{id}/download`（不完整 409）。
中继（9100）：`GET /stats`（转发/丢弃计数、当前生效上限）。

## 示例：降档后取回原件

```bash
./examples/retrieve_after_downgrade.sh
```

脚本流程：生成 8 KiB 图块 → 上传 → 轮询状态（可见 `send_limit` 由 1200 降为 600）→ 查看中继统计 → 下载并 `sha256sum`/`cmp` 校验。

## 示例：余额不足后补额续传

```bash
./examples/topup_resume.sh
```

脚本流程：生成 4000 B 图块并申报 `quota_bytes=3600`（只够 3 个 1200 满包）→ 轮询到
`pending_topup`（`used_bytes=3600`、`balance=0`、`timeouts=0`）→ 用编号 `topup-0001`
补 528（尾包全长），重复编号被 409 拒绝 → 续传到 `done`（`used_bytes=4128`、
`balance=0`）→ 下载校验一致。等价手工命令：

```bash
# 上传并申报额度（也可用 -H 'X-Quota-Bytes: 3600'）
TILE_ID=$(curl -sf -X POST --data-binary @tile.bin \
  "http://localhost:8000/tiles?quota_bytes=3600" | jq -r .tile_id)
curl -s http://localhost:8000/tiles/$TILE_ID/status | jq .   # 等到 state=pending_topup
# 按传输 ID 补额；同一 serial 重复提交只入账一次
curl -s -X POST -H 'Content-Type: application/json' \
  -d '{"serial":"topup-0001","amount":528}' \
  http://localhost:8000/tiles/$TILE_ID/topup
curl -s http://localhost:8000/tiles/$TILE_ID/status | jq .   # 等到 state=done
curl -sf http://localhost:8000/tiles/$TILE_ID/download -o out.bin && cmp tile.bin out.bin
```

## 配置（环境变量）

**api**：`RELAY_HOST`/`RELAY_PORT`（中继地址）、`RECEIVER_URL`、`SEND_TIMEOUT_SEC`（确认超时，默认 0.5）。
**relay**：`RELAY_MAX_PAYLOAD`（初始上限 1200）、`RELAY_DOWNGRADE_AFTER`（转发 N 个数据包后降档，<0 关闭）、`RELAY_MAX_PAYLOAD_AFTER`（降档后上限 600）、`RELAY_DROP_ACK_SEQ`（丢弃指定 seq 的一份确认，仅一次，<0 关闭）、`RELAY_STATS_PORT`。
**receiver**：`UDP_PORT`（默认 9000）。

## 实测结果（本机 Python 3.11，三进程与 compose 同配置）

单元测试：`tests/test_intervals.py`、`tests/test_protocol.py`、`tests/test_billing.py` 全部通过（计费套件连续 15 轮无竞态失败）。

`tests/test_billing.py` 覆盖的关键场景：

```
PASS test_charge_includes_header_and_resent          # 按载荷全长扣费（含 32B 头），重发同样扣
PASS test_topup_serial_applied_once                  # 同一补额编号只入账一次，重复被拒
PASS test_unlimited_quota_never_blocks               # 缺省不限额时不阻断
PASS test_wait_budget_no_timeout_and_late_ack_advances  # 等额度不计时，迟到 ACK 照常推进
PASS test_zero_quota_blocks_first_packet             # 零额度：第一个包也发不出
PASS test_insufficient_balance_then_topup_completes  # 真实 UDP：余额不足停发→补额→续传完成
PASS test_dropped_and_resent_packets_consume_quota   # 被中继丢弃/重发的包都占额度，账目精确
PASS test_resume_keeps_tier_and_retransmit_rules     # 补额后续传沿用 600 档与原重传规则
```

端到端 HTTP 实测（真实 receiver/relay/api 三进程，`examples/topup_resume.sh`）：

```
上传 quota_bytes=3600（4000B 图块，前 3 段各 1200 满包，尾包 528）
待补额: {"state":"pending_topup","used_bytes":3600,"balance":0,
         "pending_topup":true,"timeouts":0,"receiver.unique_bytes":3504}
补额 topup-0001 amount=528 -> 200；重复 serial -> 409 且余额不变
完成:   {"state":"done","used_bytes":4128,"balance":0,
         "receiver.unique_bytes":4000}
下载 sha256 与原件一致
异常: amount=0 -> 422；done 后补额 -> 409；未知 tile 补额 -> 404
```

降档 + 补额续传组合实测（relay 上限直接设 600，大档包全丢）：

```
欠费点: state=pending_topup send_limit=600 downgrades=1 timeouts=2 used=2400 balance=528
补额 10000 后续传完成: state=done send_limit=600 downgrades=1 unique_bytes=2000，下载校验一致
# 即：降档发生后才欠费，补额唤醒后沿用 600 档与原重传规则把剩余部分传完
```

降档演示（8 KiB，relay 转发 3 个后 1200→600，丢 seq=9 的 ACK，回归无计费额度限制）：

```
{"state":"transferring","send_limit":1200,"uniq":3504,"dup":0}     # 3 段 1168B 已确认
{"state":"transferring","send_limit":600, "uniq":4640,"dup":0}     # 2 次超时后降档重分段
{"state":"done",        "send_limit":600, "uniq":8192,"dup":568}   # 丢 ACK 触发重传，重叠 568B 只计一次
relay /stats: data_forwarded=12, dropped_oversize=2, dropped_acks=1, current_limit=600
下载 sha256 与原件一致
```

失败路径（relay 降档后上限设为 300，600 档也过不去）：

```
{"state":"failed","send_limit":600,"timeouts":4,"downgrades":1,
 "error":"segment at offset 3504 timed out 2x at 600-byte tier"}   # 小档两次超时判失败
下载（传输中/失败后）均 409
```

边界与异常：33 KiB → 413；空 body → 400；未知 tile → 404；32 KiB 满额传输成功且校验一致（60 个数据包，含降档后重分段）。

## 限制与未完成项

- 本环境无 Docker 守护进程，`docker-compose.yml`/`Dockerfile` 经 YAML 解析与人工核对但未实际构建；三服务已用同一配置在本机进程级实测（含全部计费与降档场景）。
- 状态全部在内存：api/receiver/relay 重启即丢失，未做持久化；补额记录、余额也仅在 api 内存中。
- relay 只记录最近一个发送端地址，多客户端并发经同一中继会互相抢回包地址（演示为单传输场景设计）。
- 停等协议（一次一段），未做滑动窗口/拥塞控制；32 KiB 量级下足够。
- 无鉴权、无 TLS，仅限可信内网；上传内容类型不校验（按字节流处理）；补额接口同样无鉴权，serial 由调用方保证唯一性。
- relay 的丢 ACK 配置是全局一次性（`RELAY_DROP_ACK_SEQ` 命中一次后即失效），不按 tile 区分。
- 额度仅约束发送端“发包前的余额判断”，不做接收端或中继侧的二次计费对账。
