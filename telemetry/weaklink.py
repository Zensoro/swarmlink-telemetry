# telemetry/weaklink.py
"""有损链路: 数据包走 GE 突发丢包, ARQ_REQ 控制包不丢 (上行可靠)。"""
import sys, os
from collections import deque

sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "vendor", "swarmlink"))

from protocol.ge_model import GilbertElliott
from protocol.header import unpack_header, HeaderError


class WeakLink:
    """单向有损链路。send 入队, drain 取走。"""

    def __init__(self, loss_rate: float = 0.3, seed: int = 42):
        # 有效丢包率 = loss_rate, 保留突发特征 (平均突发 ~7 包)
        p_bg = 1.0 / 7.0
        p_gb = loss_rate * p_bg / (1 - loss_rate) if loss_rate < 1 else 1.0
        self.ge = GilbertElliott(p_gb=p_gb, p_bg=p_bg, p_g=0.0, p_b=1.0, seed=seed)
        self.queue = deque()
        self.sent = 0
        self.dropped = 0

    def send(self, pkt: bytes):
        self.sent += 1
        try:
            hdr = unpack_header(pkt)
            if hdr.is_arq_req():
                self.queue.append(pkt)
                return
        except HeaderError:
            pass
        if self.ge.is_lost():
            self.dropped += 1
            return
        self.queue.append(pkt)

    def drain(self) -> list:
        out = []
        while self.queue:
            out.append(self.queue.popleft())
        return out
