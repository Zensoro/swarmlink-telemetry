# tests/test_gateway.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, "vendor/swarmlink")

from telemetry.gateway import GatewayStats


def test_stats_tracks_completeness():
    st = GatewayStats()
    st.record_sent(device_id=1, priority=2, seq=1)
    st.record_sent(device_id=1, priority=2, seq=2)
    st.record_sent(device_id=1, priority=2, seq=3)
    st.record_received(device_id=1, priority=2, seq=2)
    st.record_received(device_id=1, priority=2, seq=3)
    r = st.summary()
    assert r["total_complete_rate"] == 2 / 3


def test_stats_per_priority():
    st = GatewayStats()
    st.record_sent(device_id=1, priority=2, seq=1)
    st.record_received(device_id=1, priority=2, seq=1)
    st.record_sent(device_id=1, priority=0, seq=1)
    st.record_sent(device_id=1, priority=0, seq=2)
    st.record_received(device_id=1, priority=0, seq=2)
    st.record_received(device_id=1, priority=0, seq=1)
    r = st.summary()
    assert r["by_priority"][2]["complete_rate"] == 1.0
    assert r["by_priority"][0]["complete_rate"] == 1.0
    assert r["by_priority"][1]["complete_rate"] == 0.0
    assert r["disorder_count"] == 1


def test_stats_latency_percentiles():
    st = GatewayStats()
    assert st.summary()["latency_ms_p50"] == 0.0
    assert st.summary()["latency_ms_p95"] == 0.0
    for seq in range(1, 5):
        st.record_sent(device_id=1, priority=2, seq=seq)
        st.record_received(device_id=1, priority=2, seq=seq)
    r = st.summary()
    assert "latency_ms_p50" in r and "latency_ms_p95" in r
    assert r["latency_ms_p50"] >= 0.0
    assert r["latency_ms_p95"] >= 0.0
    assert r["latency_ms_p95"] >= r["latency_ms_p50"]


# ============================================================
# 端到端集成测试: GE 30% 突发丢包下告警必达且有序
# ============================================================
import time
from telemetry.source import TelemetrySource
from telemetry.weaklink import WeakLink
from telemetry.protocol import decode_message, MsgType
from protocol.multiplex import ReliableChannel


def test_alarm_delivered_under_ge_loss():
    """GE 30% 突发丢包下, 告警必达且有序 (高优先通道)。"""
    SESSION = 0x7777
    down = WeakLink(loss_rate=0.3, seed=11)
    up = WeakLink(loss_rate=0.0, seed=12)  # 上行不丢

    received = []
    recv_chan = ReliableChannel(SESSION, stream_id=2,
                                on_message=received.append,
                                send_arq_func=up.send)
    send_chan = ReliableChannel(SESSION, stream_id=2)
    send_chan.set_retransmit_func(down.send)

    # 生成遥测流 (6s 模拟时间), 一次性发送
    src = TelemetrySource(device_id=1, seed=7, alarm_rate=0.5)
    raw_msgs = [m["raw"] for _ in range(300) for m in src.tick(0.02)]
    for raw in raw_msgs:
        send_chan.send_message(raw)

    # 泵送: 转发下行/上行 + ARQ tick, 直到全部到达 (同 vendor 测试模式)
    deadline = time.monotonic() + 5.0
    while len(received) < len(raw_msgs) and time.monotonic() < deadline:
        for pkt in down.drain():
            recv_chan.feed(pkt)
        for pkt in up.drain():
            send_chan.handle_arq_request(pkt, client_id=0)
        send_chan.tick_arq()
        recv_chan.tick_loss_check()
        time.sleep(0.001)

    # 全部消息应到达 (ReliableChannel 保证 0 丢)
    sent = send_chan.stats()["sent"]
    assert len(received) == sent, f"完整率: {len(received)}/{sent}"

    # 告警在接收端都存在且有序
    alarms = [decode_message(r) for r in received
              if r and decode_message(r)["type"] == MsgType.ALARM]
    seqs = [a["seq"] for a in alarms]
    assert seqs == sorted(seqs), "告警应有序"
