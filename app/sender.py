"""发送端：把图块经本地 UDP 中继分段发给接收端（按量计费）。

行为规则：
  - 初始按 1200 字节的 UDP 载荷上限发包（含 32 字节协议头）；
  - 同一段连续两次等不到确认 -> 降到 600 字节，只把尚未确认的部分重新分段；
  - 600 字节档下同一段连续两次超时 -> 传输失败；
  - 停等式：一次只发一段，收到覆盖该段的确认才推进。

按量计费规则：
  - 上传图块时可为本次传输申报可用字节额度（quota_bytes），每个发出的 UDP
    数据包按载荷全长扣减（含 32 字节协议头），重发和被中继丢弃的包同样计费；
  - 余额不够发下一包时暂停发送（state=pending_topup），期间不计入回执超时；
  - 按传输 ID 补额（topup），同一补额编号（serial）只入账一次；补够后从当前
    进度继续，沿用原有档位与重传规则；等待期间到达的有效迟到 ACK 照常推进。
"""
import socket
import threading
import uuid

from .intervals import IntervalSet
from .protocol import HDR_DATA, MAX_DATAGRAM, pack_data, unpack_ack

LARGE_LIMIT = 1200  # 初始 UDP 载荷上限（字节）
SMALL_LIMIT = 600   # 降档后的 UDP 载荷上限（字节）
MAX_TIMEOUTS = 2    # 同一段连续超时次数阈值
WAIT_TICK_SEC = 0.2  # 等额度期间 socket 读取 tick（及时消费迟到 ACK）


class TransferState:
    """一次传输的共享状态，供 API 查询线程读取。"""

    def __init__(self, tile_id: str, total: int, quota_bytes: int | None = None):
        self.tile_id = tile_id
        self.total = total
        self.status = "transferring"  # transferring | pending_topup | done | failed
        self.send_limit = LARGE_LIMIT  # 当前发包上限（UDP 载荷字节数）
        self.timeouts = 0              # 累计超时次数（等额度期间不增加）
        self.downgrades = 0            # 降档次数
        self.datagrams_sent = 0        # 累计发出的数据包数（含重发）
        self.error = None
        # ---- 按量计费 ----
        self.quota_bytes = quota_bytes   # 申报额度，None 表示不限额
        self.used_bytes = 0              # 已用字节（按发出包的载荷全长累计）
        self.balance = quota_bytes       # 当前余额（None 表示不限额）
        self.topups = []                 # 已入账补额记录 [{serial, amount}]
        self.used_serials: set[str] = set()
        self._topup_event = threading.Event()  # 补额到达时唤醒等待中的发送线程
        self._lock = threading.Lock()

    def mark(self, **kwargs):
        with self._lock:
            for key, val in kwargs.items():
                setattr(self, key, val)

    def incr(self, field: str, delta: int = 1):
        with self._lock:
            setattr(self, field, getattr(self, field) + delta)

    def charge(self, cost: int) -> int:
        """按载荷全长扣减一个已发出数据包的费用，返回扣减后的余额。"""
        with self._lock:
            self.used_bytes += cost
            if self.balance is not None:
                self.balance -= cost
            return self.balance if self.balance is not None else -1

    def can_afford(self, cost: int) -> bool:
        with self._lock:
            return self.balance is None or self.balance >= cost

    def apply_topup(self, serial: str, amount: int):
        """按补额编号入账。

        返回 (ok, reason, balance)：
          - 编号重复 -> (False, "duplicate", 当前余额)，只入账一次；
          - 正常入账 -> (True, None, 入账后余额)。
        """
        with self._lock:
            if serial in self.used_serials:
                return False, "duplicate", self.balance
            self.used_serials.add(serial)
            self.topups.append({"serial": serial, "amount": amount})
            if self.balance is not None:
                self.balance += amount
            else:
                # 不限额传输也登记补额，但不改变“无限余额”语义
                self.balance = None
            self._topup_event.set()
            return True, None, self.balance

    def clear_topup_event(self):
        self._topup_event.clear()

    def wait_topup(self, timeout: float) -> bool:
        """等待补额事件，返回事件是否在 timeout 内被置位。"""
        return self._topup_event.wait(timeout)

    def snapshot(self) -> dict:
        with self._lock:
            return {
                "tile_id": self.tile_id,
                "state": self.status,
                "send_limit": self.send_limit,
                "total": self.total,
                "timeouts": self.timeouts,
                "downgrades": self.downgrades,
                "datagrams_sent": self.datagrams_sent,
                "error": self.error,
                "quota_bytes": self.quota_bytes,
                "used_bytes": self.used_bytes,
                "balance": self.balance,
                "pending_topup": self.status == "pending_topup",
                "topups": list(self.topups),
            }


def _plan_segments(unacked_ranges, chunk_size: int, next_seq: int):
    """把未确认的字节区间切成不超过 chunk_size 的段，返回 [(offset, len, seq)], next_seq。"""
    segments = []
    seq = next_seq
    for start, end in unacked_ranges:
        off = start
        while off < end:
            ln = min(chunk_size, end - off)
            segments.append((off, ln, seq))
            seq += 1
            off += ln
    return segments, seq


def _drain_acks(sock, tile_uuid, acked: IntervalSet, state: TransferState):
    """非阻塞读取并并入所有已到达的 ACK（含等额度期间的迟到/重复 ACK）。"""
    sock.setblocking(False)
    try:
        while True:
            try:
                datagram = sock.recv(MAX_DATAGRAM)
            except BlockingIOError:
                return
            parsed = unpack_ack(datagram)
            if parsed is None:
                continue
            ack_tid, ack_off, ack_len, _ack_seq = parsed
            if ack_tid != tile_uuid:
                continue
            with state._lock:
                acked.add(ack_off, ack_off + ack_len)
    finally:
        sock.settimeout(WAIT_TICK_SEC)


def _wait_for_budget(sock, state: TransferState, tile_uuid, acked: IntervalSet, cost: int):
    """余额不足时等待补额。

    等待期间不产生回执超时（不增加 timeouts）；每个 tick 非阻塞消费一次到达
    的 ACK，使有效的迟到确认照常推进进度；补额事件置位后立即返回。
    """
    state.mark(status="pending_topup")
    state.clear_topup_event()
    sock.settimeout(WAIT_TICK_SEC)
    while not state.can_afford(cost):
        _drain_acks(sock, tile_uuid, acked, state)
        if state.wait_topup(WAIT_TICK_SEC):
            state.clear_topup_event()
            _drain_acks(sock, tile_uuid, acked, state)
    state.mark(status="transferring")
    sock.settimeout(None)  # 由调用方恢复正常超时


def run_transfer(state: TransferState, data: bytes, relay_addr, timeout_s: float):
    """阻塞式传输循环，在后台线程中运行；结果写回 state。"""
    total = len(data)
    tile_uuid = uuid.UUID(state.tile_id)
    acked = IntervalSet()
    limit = LARGE_LIMIT
    seq_counter = 0
    segments, seq_counter = _plan_segments(
        acked.complement(total), limit - HDR_DATA.size, seq_counter)
    idx = 0
    consecutive_timeouts = 0

    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    try:
        sock.settimeout(timeout_s)
        sock.connect(relay_addr)  # 只接受来自中继的回包
        while idx < len(segments):
            off, ln, seq = segments[idx]
            if acked.covers(off, off + ln):
                # 迟到的 ACK 已覆盖该段，无需再发
                idx += 1
                consecutive_timeouts = 0
                continue
            cost = HDR_DATA.size + ln  # 按 UDP 载荷全长计费（含协议头）
            if not state.can_afford(cost):
                # 余额不足：暂停等补额，期间不增加超时计数，迟到 ACK 照常推进
                _wait_for_budget(sock, state, tile_uuid, acked, cost)
                sock.settimeout(timeout_s)
                continue  # 回到循环顶部，按当前进度/分段重新判断
            sock.send(pack_data(tile_uuid, off, total, seq, data[off:off + ln]))
            state.charge(cost)
            state.incr("datagrams_sent")
            while True:
                try:
                    datagram = sock.recv(MAX_DATAGRAM)
                except socket.timeout:
                    state.incr("timeouts")
                    consecutive_timeouts += 1
                    if consecutive_timeouts >= MAX_TIMEOUTS:
                        if limit > SMALL_LIMIT:
                            # 降档：只把尚未确认的部分按小档重新分段
                            limit = SMALL_LIMIT
                            state.mark(send_limit=limit)
                            state.incr("downgrades")
                            segments, seq_counter = _plan_segments(
                                acked.complement(total), limit - HDR_DATA.size, seq_counter)
                            idx = 0
                            consecutive_timeouts = 0
                        else:
                            state.mark(
                                status="failed",
                                error=(f"segment at offset {off} timed out {MAX_TIMEOUTS}x "
                                       f"at {limit}-byte tier"),
                            )
                            return
                    break  # 重发当前段，或按新分段表从头发送
                parsed = unpack_ack(datagram)
                if parsed is None:
                    continue
                ack_tid, ack_off, ack_len, _ack_seq = parsed
                if ack_tid != tile_uuid:
                    continue
                acked.add(ack_off, ack_off + ack_len)
                if acked.covers(off, off + ln):
                    idx += 1
                    consecutive_timeouts = 0
                    break
                # 否则是迟到/重复的 ACK，继续等当前段的确认
        state.mark(status="done")
    except Exception as exc:  # 网络等异常：落为 failed，避免后台线程静默退出
        state.mark(status="failed", error=f"sender error: {exc!r}")
    finally:
        sock.close()
