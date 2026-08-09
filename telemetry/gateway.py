# telemetry/gateway.py
"""汇聚网关: 统计完整率/乱序/延迟, 按优先级聚合。"""
import time
from collections import defaultdict


class GatewayStats:
    """汇聚端统计: 按 device_id × priority 记录发送/接收。"""

    def __init__(self):
        self._sent = defaultdict(set)      # (device_id, priority) -> {seq}
        self._received = defaultdict(set)  # (device_id, priority) -> {seq}
        self._recv_order = []              # [(device_id, priority, seq)]
        self._sent_ts = {}                 # (device_id, priority, seq) -> mono ts
        self._latencies = []               # 每跳端到端延迟 (秒)

    def record_sent(self, device_id, priority, seq):
        key = (device_id, priority)
        self._sent[key].add(seq)
        self._sent_ts[(device_id, priority, seq)] = time.monotonic()

    def record_received(self, device_id, priority, seq):
        key = (device_id, priority)
        self._received[key].add(seq)
        self._recv_order.append((device_id, priority, seq))
        sent_ts = self._sent_ts.pop((device_id, priority, seq), None)
        if sent_ts is not None:
            self._latencies.append(time.monotonic() - sent_ts)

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
            "latency_ms_p50": self._percentile(50),
            "latency_ms_p95": self._percentile(95),
        }

    def _percentile(self, p):
        """端到端延迟百分位 (最近秩法, 单位 ms)。无数据返回 0.0。"""
        n = len(self._latencies)
        if n == 0:
            return 0.0
        rank = (p * n + 99) // 100
        return float(sorted(self._latencies)[rank - 1] * 1000.0)

    def _disorder_count(self):
        """同 (device, prio) 内, 收到顺序与 seq 单调递增不符的次数。"""
        seen = defaultdict(list)
        for device_id, priority, seq in self._recv_order:
            seen[(device_id, priority)].append(seq)
        disorder = 0
        for seqs in seen.values():
            for i in range(1, len(seqs)):
                # 统计相邻逆序: 当前 seq 小于组内前一个已收到的 seq
                if seqs[i] < seqs[i - 1]:
                    disorder += 1
        return disorder
