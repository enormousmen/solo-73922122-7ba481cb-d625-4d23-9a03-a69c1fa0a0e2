"""按量计费（额度/补额/等待）单元与集成测试（无第三方依赖，直接 python 运行）。

覆盖关键场景：
  1. 额度充足：按包全长计费（含 32B 协议头），重发同样扣减；
  2. 余额不足：进入 pending_topup 暂停，补额后从当前进度继续并传完；
  3. 同一补额编号只入账一次（重复 serial 被拒）；
  4. 等额度期间不增加回执超时次数，迟到 ACK 照常推进；
  5. 真实 UDP 回环 + 丢包中继：被丢弃/重发的包都占额度，最终可补额续传完成。
"""
import socket
import sys
import threading
import time
import uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from app.intervals import IntervalSet  # noqa: E402
from app.protocol import HDR_DATA, pack_ack, pack_data, unpack_data  # noqa: E402
from app.sender import (  # noqa: E402
    LARGE_LIMIT,
    SMALL_LIMIT,
    TransferState,
    _wait_for_budget,
    run_transfer,
)


def _make_state(total: int, quota_bytes):
    return TransferState(uuid.uuid4().hex, total, quota_bytes)


def test_charge_includes_header_and_resent():
    state = _make_state(1000, quota_bytes=500)
    assert state.balance == 500 and state.used_bytes == 0
    state.charge(1200)  # 一个 1200B 满包（1168 载荷 + 32 头）
    assert state.used_bytes == 1200 and state.balance == -700
    state.charge(600)  # 重发的小档包同样扣减
    assert state.used_bytes == 1800 and state.balance == -1300
    assert state.can_afford(1) is False
    state.apply_topup("t-1", 2000)
    assert state.balance == 700 and state.can_afford(700)


def test_topup_serial_applied_once():
    state = _make_state(1000, quota_bytes=100)
    ok, reason, balance = state.apply_topup("s1", 500)
    assert ok and reason is None and balance == 600
    ok2, reason2, balance2 = state.apply_topup("s1", 500)
    assert ok2 is False and reason2 == "duplicate" and balance2 == 600
    # 换编号可再次入账
    ok3, _, balance3 = state.apply_topup("s2", 10)
    assert ok3 and balance3 == 610
    assert [t["serial"] for t in state.snapshot()["topups"]] == ["s1", "s2"]


def test_unlimited_quota_never_blocks():
    state = _make_state(1000, quota_bytes=None)
    assert state.can_afford(10 ** 9)
    state.charge(1200)
    assert state.balance is None and state.used_bytes == 1200
    ok, _, balance = state.apply_topup("x", 100)
    assert ok and balance is None  # 登记但不改变无限余额语义


# ---- 等待额度：不计时、迟到 ACK 照常推进 ----

class _FakeSocket:
    """最小 socket 替身：支持 connect/settimeout/close 与待收 ACK 队列。"""

    def __init__(self, pending_acks):
        self._acks = list(pending_acks)
        self.timeout = None
        self._blocking = True
        self.sent = []

    def connect(self, _addr):
        pass

    def settimeout(self, t):
        self.timeout = t
        self._blocking = (t is None or t > 0)

    def setblocking(self, b):
        self._blocking = b

    def send(self, dg):
        self.sent.append(dg)
        return len(dg)

    def recv(self, _bufsize):
        if self._acks:
            return self._acks.pop(0)
        if not self._blocking:
            raise BlockingIOError()
        raise socket.timeout()

    def close(self):
        pass


def test_wait_budget_no_timeout_and_late_ack_advances():
    tile = uuid.uuid4()
    state = _make_state(2000, quota_bytes=0)  # 零额度：立刻进入等待
    acked = IntervalSet()
    late_ack = pack_ack(tile, 0, 100, 0)      # 等待期间到达的迟到 ACK
    sock = _FakeSocket([late_ack])

    def topup_later():
        time.sleep(0.3)
        state.apply_topup("late", 10 ** 6)

    threading.Thread(target=topup_later, daemon=True).start()
    cost = HDR_DATA.size + 100
    _wait_for_budget(sock, state, tile, acked, cost)

    assert state.snapshot()["state"] == "transferring"
    assert acked.covers(0, 100)               # 迟到 ACK 已并入
    assert state.timeouts == 0                # 等待期间未产生任何超时计数
    assert state.balance == 10 ** 6


# ---- 真实 UDP 回环集成：丢包中继 + 补额续传 ----

class _LoopbackRelay:
    """测试用中继：转发数据/ACK，按概率或按 seq 丢数据包（模拟中继静默丢弃）。"""

    def __init__(self, drop_predicate=None):
        self.drop_predicate = drop_predicate or (lambda *_: False)
        self.dropped = 0
        self.forwarded = 0
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.settimeout(0.5)
        self._stop = threading.Event()
        self._sender = None
        self._receiver = None
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    @property
    def addr(self):
        return self._sock.getsockname()

    def set_peers(self, sender, receiver):
        self._sender, self._receiver = sender, receiver

    def _loop(self):
        while not self._stop.is_set():
            try:
                dg, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            if addr == self._receiver:  # ACK 方向：回给最近的发送端地址
                if self._sender:
                    self._sock.sendto(dg, self._sender)
                continue
            parsed = unpack_data(dg)
            if parsed is None:
                continue
            self._sender = addr  # 从数据包学习发送端地址（模拟真实中继）
            _tid, off, total, seq, payload = parsed
            if self.drop_predicate(off, seq, len(dg)):
                self.dropped += 1
                continue  # 静默丢弃，发送端将超时重发
            self._sock.sendto(dg, self._receiver)
            self.forwarded += 1

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self._sock.close()


class _LoopbackReceiver:
    """测试用接收端：重组并对每个收到的数据包回 ACK。"""

    def __init__(self):
        self.buffers = {}
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.settimeout(0.5)
        self._stop = threading.Event()
        self._relay = None
        self._thread = threading.Thread(target=self._loop, daemon=True)
        self._thread.start()

    @property
    def addr(self):
        return self._sock.getsockname()

    def set_relay(self, relay):
        self._relay = relay

    def _loop(self):
        while not self._stop.is_set():
            try:
                dg, addr = self._sock.recvfrom(65535)
            except socket.timeout:
                continue
            parsed = unpack_data(dg)
            if parsed is None:
                continue
            tile, off, total, seq, payload = parsed
            buf = self.buffers.setdefault(tile.hex, bytearray(total))
            buf[off:off + len(payload)] = payload
            self._sock.sendto(pack_ack(tile, off, len(payload), seq), self._relay)

    def stop(self):
        self._stop.set()
        self._thread.join(timeout=2)
        self._sock.close()


def _run_transfer_thread(state, data, relay_addr, timeout_s=0.2):
    t = threading.Thread(
        target=run_transfer, args=(state, data, relay_addr, timeout_s), daemon=True)
    t.start()
    return t


def test_insufficient_balance_then_topup_completes():
    receiver = _LoopbackReceiver()
    relay = _LoopbackRelay()
    receiver.set_relay(relay.addr)
    relay.set_peers(sender=None, receiver=receiver.addr)

    data = bytes((i * 7) & 0xFF for i in range(4000))
    # 只给发 3 个满包的额度：3 * 1200 = 3600；4000B 分 4 段（1168*3+496），
    # 尾包全长 32+496=528，余额 0 发不出，必须补额。
    state = _make_state(len(data), quota_bytes=3600)
    t = _run_transfer_thread(state, data, relay.addr)

    deadline = time.time() + 5
    while time.time() < deadline and state.status != "pending_topup":
        time.sleep(0.05)
    assert state.status == "pending_topup"
    snap = state.snapshot()
    assert snap["used_bytes"] == 3600 and snap["balance"] == 0
    assert snap["pending_topup"] is True
    assert snap["timeouts"] == 0  # 暂停等待，没有超时

    # 重复补额编号被拒，余额不变
    ok, reason, _ = state.apply_topup("dup-1", 99999)
    assert ok
    ok, reason, _ = state.apply_topup("dup-1", 99999)
    assert not ok and reason == "duplicate"
    # 入账的 99999 已足够，发送线程应自动恢复
    t.join(timeout=5)
    assert state.status == "done"
    assert bytes(receiver.buffers[state.tile_id]) == data
    # 已用 = 3 个 1200 + 1 个尾包 528（32 头 + 496 载荷）
    assert state.used_bytes == 3600 + 528
    assert state.balance == 99999 - 528
    snap = state.snapshot()
    assert snap["topups"] == [{"serial": "dup-1", "amount": 99999}]

    relay.stop()
    receiver.stop()


def _wait_status(state, wanted, timeout=5.0):
    deadline = time.time() + timeout
    while time.time() < deadline:
        if state.status == wanted:
            return True
        if state.status == "failed":
            raise AssertionError(f"transfer failed: {state.error}")
        time.sleep(0.01)
    raise AssertionError(f"timed out waiting for status {wanted!r}, got {state.status!r}")


def _watch_states(state, history, stop_event):
    """高频记录状态跃迁，避免漏掉两次补额之间快速闪过的 pending_topup。"""
    last = None
    while not stop_event.is_set():
        cur = state.status
        if cur != last:
            history.append((cur, state.used_bytes, state.datagrams_sent))
            last = cur
        time.sleep(0.002)


def test_dropped_and_resent_packets_consume_quota():
    receiver = _LoopbackReceiver()
    # 丢弃 seq=1 与 seq=2 各一次：触发停等超时重发，重发包照样计费
    dropped_seen = set()

    def drop_once(off, seq, _plen):
        if seq in (1, 2) and seq not in dropped_seen:
            dropped_seen.add(seq)
            return True
        return False

    relay = _LoopbackRelay(drop_once)
    receiver.set_relay(relay.addr)
    relay.set_peers(sender=None, receiver=receiver.addr)

    data = bytes((i * 13 + 3) & 0xFF for i in range(3000))
    # 分段：seq0/seq1/seq2 各 1200 全长，尾包 seq3 为 696（32 头 + 664 载荷）。
    # 从零额度起步，发送线程会立刻停在待补额。测试不假设具体丢包时序，而是
    # 自适应地“见到待补额就补一个 1200”，直到传输完成；最终账目按不变量核对。
    state = _make_state(len(data), quota_bytes=0)
    history: list = []
    stop = threading.Event()
    threading.Thread(target=_watch_states, args=(state, history, stop), daemon=True).start()
    worker = _run_transfer_thread(state, data, relay.addr)

    _wait_status(state, "pending_topup")
    assert state.datagrams_sent == 0 and state.used_bytes == 0

    # 自适应补额：每次只在待补额时补 1200，并记录每次补额编号。
    serials = []
    n = 0
    loop_deadline = time.time() + 10
    while state.status != "done":
        if time.time() > loop_deadline:
            raise AssertionError(f"自适应补额超时: state={state.status} used={state.used_bytes}")
        if state.status == "failed":
            raise AssertionError(state.error)
        if state.status == "pending_topup":
            n += 1
            serial = f"auto-{n}"
            serials.append(serial)
            state.apply_topup(serial, 1200)
        time.sleep(0.01)
    worker.join(timeout=5)
    stop.set()
    assert bytes(receiver.buffers[state.tile_id]) == data

    # 中继侧丢包计数为异步更新，在收尾处等待并核对（seq1、seq2 首包各丢一次）
    deadline = time.time() + 2
    while time.time() < deadline and relay.dropped != 2:
        time.sleep(0.01)
    assert relay.dropped == 2

    # 待补额应被多次观测到（起步至少 1 次 + 补额花光后的暂停；
    # watcher 采样可能漏掉快速跃迁，故这里只做下界校验，不做精确次数假设）
    pending_count = sum(1 for s, _u, _d in history if s == "pending_topup")
    assert pending_count >= 2

    # 重复补额编号只入账一次：传输已完成后，任意已用编号再补都被拒（409 语义）
    ok, reason, balance_after = state.apply_topup(serials[0], 1234)
    assert not ok and reason == "duplicate"
    assert balance_after == state.balance  # 余额不变

    # 账目不变量（与调度时序无关，可精确核对）。
    # 3000B 在 1168 数据片下分 3 段：
    #   seg0 全长 1200（一次成功）
    #   seg1 全长 1200（首包被中继丢弃 -> 重发成功，共 2 份）
    #   seg2 即尾包，全长 696 = 32 头 + 664 载荷（首包被丢 -> 重发成功，共 2 份）
    # 被中继静默丢弃的两个首包与所有重发包均按 UDP 载荷全长扣费：
    #   1200 + 2*1200 + 2*696 = 4992；共 5 个数据包（丢包不产生 ACK，重发确定发生）。
    assert state.datagrams_sent == 5
    assert state.used_bytes == 1200 + 2 * 1200 + 2 * 696
    # 余额恒等式：有效补额总额 - 已用字节（所有 auto 编号唯一入账）
    assert state.balance == 1200 * len(serials) - state.used_bytes
    assert state.timeouts >= 2               # 重发超时正常计数（与等额度区分）

    relay.stop()
    receiver.stop()


def test_resume_keeps_tier_and_retransmit_rules():
    receiver = _LoopbackReceiver()
    # 中继对超过 600B 的包一律丢弃：发送端两次超时后降到 600 档
    relay = _LoopbackRelay(lambda off, seq, plen: plen > 600)
    receiver.set_relay(relay.addr)
    relay.set_peers(sender=None, receiver=receiver.addr)

    data = bytes((i * 5 + 1) & 0xFF for i in range(2000))
    # 额度只够大档两次超时尝试（2*1200），降档前即告罄
    state = _make_state(len(data), quota_bytes=2400)
    t = _run_transfer_thread(state, data, relay.addr, timeout_s=0.15)

    deadline = time.time() + 5
    while time.time() < deadline:
        if state.status in ("pending_topup", "done", "failed"):
            break
        time.sleep(0.05)
    assert state.status == "pending_topup"
    assert state.downgrades == 1 and state.send_limit == SMALL_LIMIT

    # 补额后沿用 600 档与原重传规则继续并完成
    state.apply_topup("more", 10000)
    t.join(timeout=8)
    assert state.status == "done", state.error
    assert state.send_limit == SMALL_LIMIT
    assert bytes(receiver.buffers[state.tile_id]) == data
    # 小档包每个全长 600（尾包可能更小），全部从余额扣减
    assert state.used_bytes == 2400 + sum(
        HDR_DATA.size + ln for ln in _small_chunks(2000, SMALL_LIMIT - HDR_DATA.size))

    relay.stop()
    receiver.stop()


def _small_chunks(total: int, chunk: int):
    out = []
    off = 0
    while off < total:
        ln = min(chunk, total - off)
        out.append(ln)
        off += ln
    return out


def test_zero_quota_blocks_first_packet():
    receiver = _LoopbackReceiver()
    relay = _LoopbackRelay()
    receiver.set_relay(relay.addr)
    relay.set_peers(sender=None, receiver=receiver.addr)

    data = b"abcdefgh" * 100  # 800B
    state = _make_state(len(data), quota_bytes=0)
    t = _run_transfer_thread(state, data, relay.addr)
    time.sleep(0.4)
    assert state.status == "pending_topup"
    assert state.used_bytes == 0 and state.datagrams_sent == 0
    state.apply_topup("go", 5000)
    t.join(timeout=5)
    assert state.status == "done"
    assert bytes(receiver.buffers[state.tile_id]) == data

    relay.stop()
    receiver.stop()


if __name__ == "__main__":
    for name, fn in sorted(list(globals().items())):
        if name.startswith("test_"):
            fn()
            print(f"PASS {name}")
    print("all billing tests passed")
