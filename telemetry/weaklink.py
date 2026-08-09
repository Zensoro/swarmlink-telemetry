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
        self.ge = GilbertElliott(
            p_gb=0.02, p_bg=0.3, p_g=0.0,
            p_b=loss_rate,  # 坏态丢包率对齐 loss_rate
            seed=seed,
        )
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
