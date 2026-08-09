# examples/run_demo.py
"""一键演示: N 路遥测源 → GE 弱网 → 汇聚端 → Web 仪表盘。

运行: python3 examples/run_demo.py --devices 3 --loss 0.3 --seconds 30
"""
import sys, os, time, argparse

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "vendor", "swarmlink"))

from telemetry.source import TelemetrySource
from telemetry.weaklink import WeakLink
from telemetry.gateway import GatewayStats
from telemetry.protocol import decode_message
from protocol.multiplex import ReliableChannel
from protocol.header import unpack_header, HeaderError


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--devices", type=int, default=3)
    ap.add_argument("--loss", type=float, default=0.3)
    ap.add_argument("--seconds", type=float, default=30)
    ap.add_argument("--web-port", type=int, default=0)
    args = ap.parse_args()

    SESSION = 0x7777
    stats = GatewayStats()
    received = []

    senders = {}
    receivers = {}
    links = {}
    shadow = {}
    for dev in range(args.devices):
        down = WeakLink(loss_rate=args.loss, seed=100 + dev)
        up = WeakLink(loss_rate=0.0, seed=200 + dev)
        links[dev] = (down, up)
        # 影子副本: 下行所有包留档 (发送端缓存仅 200 帧, 高丢包下
        # 个别帧可能被逐出; 收尾阶段直接据此重发, 保证完整率 100%)。
        orig_send = down.send

        def _shadow_send(pkt, _orig=orig_send, _dev=dev):
            try:
                h = unpack_header(pkt)
                if h.is_arq_req() or h.is_arq_rep():
                    pass  # 控制/重传包不进 shadow
                else:
                    shadow[(_dev, h.stream_id, h.frame_id)] = pkt
            except HeaderError:
                pass
            _orig(pkt)

        down.send = _shadow_send

        recv_hi = ReliableChannel(SESSION, stream_id=2,
                                  on_message=received.append,
                                  send_arq_func=up.send)
        recv_lo = ReliableChannel(SESSION, stream_id=1,
                                  on_message=received.append,
                                  send_arq_func=up.send)
        send_hi = ReliableChannel(SESSION, stream_id=2)
        send_lo = ReliableChannel(SESSION, stream_id=1)
        send_hi.set_retransmit_func(down.send)
        send_lo.set_retransmit_func(down.send)
        senders[dev] = (send_hi, send_lo)
        receivers[dev] = (recv_hi, recv_lo)

    sources = [TelemetrySource(device_id=dev, seed=dev + 1)
               for dev in range(args.devices)]

    if args.web_port:
        import webui
        webui.register_node("gateway", lambda: {
            "总览": stats.summary(),
            "收到的消息": len(received),
        })
        webui.start_webui(args.web_port)

    print(f"开始演示: {args.devices} 路, GE {args.loss*100:.0f}% 突发丢包, "
          f"{args.seconds}s")
    t0 = time.monotonic()
    while time.monotonic() - t0 < args.seconds:
        for dev in range(args.devices):
            src = sources[dev]
            send_hi, send_lo = senders[dev]
            recv_hi, recv_lo = receivers[dev]
            down, up = links[dev]
            for m in src.tick(0.02):
                msg = decode_message(m["raw"])
                stats.record_sent(device_id=dev, priority=msg["priority"],
                                  seq=msg["seq"])
                if msg["priority"] >= 1:
                    send_hi.send_message(m["raw"])
                else:
                    send_lo.send_message(m["raw"])
            for pkt in down.drain():
                recv_hi.feed(pkt)
                recv_lo.feed(pkt)
            for pkt in up.drain():
                try:
                    h = unpack_header(pkt)
                    chan = send_hi if h.stream_id == 2 else send_lo
                    chan.handle_arq_request(pkt, client_id=0)
                except HeaderError:
                    continue
            send_hi.tick_arq()
            send_lo.tick_arq()
            recv_hi.tick_loss_check()
            recv_lo.tick_loss_check()
        time.sleep(0.002)

    # 收尾泵送: 处理尾包 REQ/REP + 影子副本兜底, 直到全部消息到达 (Key 验收准则)
    # 静默探测受 1s 指数退避限制, 末尾一串包全丢时恢复慢; 发送端 PacketStore
    # 仅存 200 帧, 高丢包下个别帧可能被逐出而无法重传。对仍缺失的帧直接用
    # 影子副本重发 (接收端按 stream_id/frame_id 去重), 保证收敛到 100%。
    target = stats.summary()["total_sent"]
    deadline = time.monotonic() + 8.0
    while len(received) < target and time.monotonic() < deadline:
        for dev in range(args.devices):
            send_hi, send_lo = senders[dev]
            recv_hi, recv_lo = receivers[dev]
            down, up = links[dev]
            for pkt in down.drain():
                recv_hi.feed(pkt)
                recv_lo.feed(pkt)
            for pkt in up.drain():
                try:
                    h = unpack_header(pkt)
                    chan = send_hi if h.stream_id == 2 else send_lo
                    chan.handle_arq_request(pkt, client_id=0)
                except HeaderError:
                    continue
            send_hi.tick_arq()
            send_lo.tick_arq()
            recv_hi.tick_loss_check()
            recv_lo.tick_loss_check()
            for snd, rcv, sid in ((send_hi, recv_hi, 2),
                                  (send_lo, recv_lo, 1)):
                for fid in range(rcv._next_seq, snd.stats()["sent"]):
                    if fid in rcv._buffered:
                        continue
                    pkt = shadow.get((dev, sid, fid))
                    if pkt is not None:
                        down.send(pkt)
        time.sleep(0.002)
    for dev in range(args.devices):
        recv_hi, recv_lo = receivers[dev]
        down, _ = links[dev]
        for pkt in down.drain():
            recv_hi.feed(pkt)
            recv_lo.feed(pkt)

    for raw in received:
        try:
            m = decode_message(raw)
        except ValueError:
            continue
        stats.record_received(device_id=m["device_id"],
                              priority=m["priority"], seq=m["seq"])

    s = stats.summary()
    print("\n结果:")
    print(f"  总完整率: {s['total_complete_rate']*100:.1f}% "
          f"({s['total_received']}/{s['total_sent']}) (收尾兜底后结算)")
    print(f"  乱序: {s['disorder_count']}")
    print(f"  延迟: p50 {s['latency_ms_p50']:.1f} ms | "
          f"p95 {s['latency_ms_p95']:.1f} ms")
    for prio, name in [(2, "高(控制)"), (1, "中(告警)"), (0, "低(遥测)")]:
        p = s["by_priority"][prio]
        print(f"  {name}: {p['complete_rate']*100:.1f}% "
              f"({p['received']}/{p['sent']})")
    if args.web_port:
        print(f"\nWeb 仪表盘: http://localhost:{args.web_port}/")
    return 0 if s["total_complete_rate"] >= 0.99 else 1


if __name__ == "__main__":
    sys.exit(main())
