# telemetry/gateway.py
"""汇聚网关: 统计完整率/延迟, 按优先级聚合。"""
import time
from collections import defaultdict


class GatewayStats:
    """汇聚端统计: 按 device_id × priority 记录发送/接收。"""

    def __init__(self):
        self._sent = {}        # (device_id, priority) -> {seq: send_ts}
        self._received = {}    # (device_id, priority) -> {seq: recv_ts}
        self._recv_order = []  # [(device_id, priority, seq)]

    def record_sent(self, device_id, priority, seq):
        key = (device_id, priority)
        self._sent.setdefault(key, {})[seq] = time.monotonic()

    def record_received(self, device_id, priority, seq):
        key = (device_id, priority)
        self._received.setdefault(key, {})[seq] = time.monotonic()
        self._recv_order.append((device_id, priority, seq))

    def summary(self):
        total_sent = sum(len(v) for v in self._sent.values())
        total_recv = sum(len(v) for v in self._received.values())
        by_priority = {}
        for prio in (0, 1, 2):
            s = sum(len(v) for k, v in self._sent.items() if k[1] == prio)
            r = sum(len(v) for k, v in self._received.items() if k[1] == prio)
            by_priority[prio] = {
                "sent": s,
                "received": r,
                "complete_rate": (r / s) if s else 0.0,
            }
        return {
            "total_sent": total_sent,
            "total_received": total_recv,
            "total_complete_rate": (total_recv / total_sent) if total_sent else 0.0,
            "by_priority": by_priority,
            "disorder_count": self._disorder_count(),
        }

    def _disorder_count(self):
        """同 (device, prio) 内, 收到顺序与 seq 单调递增不符的次数。"""
        seen = defaultdict(list)
        for device_id, priority, seq in self._recv_order:
            seen[(device_id, priority)].append(seq)
        disorder = 0
        for seqs in seen.values():
            for i in range(1, len(seqs)):
                if seqs[i] < seqs[i - 1]:
                    disorder += 1
        return disorder
