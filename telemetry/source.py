# telemetry/source.py
"""模拟无人机遥测源: 周期遥测 + 随机告警 + 控制指令。"""
import random
import time
from typing import List

from telemetry.protocol import MsgType, priority_for, encode_message


class TelemetrySource:
    """一台无人机的遥测源。tick(dt) 返回该时段要发送的消息列表。"""

    def __init__(self, device_id: int, seed: int = 42,
                 telemetry_rate: float = 10.0,
                 alarm_rate: float = 0.01,
                 control_rate: float = 0.02):
        self.device_id = device_id
        self.rng = random.Random(seed)
        self.telemetry_rate = telemetry_rate
        self.alarm_rate = alarm_rate
        self.control_rate = control_rate
        self.seq = 0
        self._acc = 0.0

    def tick(self, dt: float) -> List[dict]:
        """推进 dt 秒, 返回 [(msg_type, payload_bytes, encoded_bytes)]"""
        out = []
        self._acc += dt
        while self._acc >= 1.0 / self.telemetry_rate:
            self._acc -= 1.0 / self.telemetry_rate
            out.append(self._make(MsgType.TELEMETRY, b"lat=%.2f lon=%.2f alt=%.1f" % (
                self.rng.uniform(-180, 180),
                self.rng.uniform(-180, 180),
                self.rng.uniform(0, 500))))
        if self.rng.random() < self.alarm_rate * dt:
            out.append(self._make(MsgType.ALARM,
                                  b"battery-critical|signal-loss"))
        if self.rng.random() < self.control_rate * dt:
            out.append(self._make(MsgType.CONTROL, b"RTL|HOVER"))
        return out

    def _make(self, msg_type: int, payload: bytes) -> dict:
        self.seq += 1
        raw = encode_message(
            msg_type=msg_type, priority=priority_for(msg_type),
            device_id=self.device_id, seq=self.seq,
            timestamp=int(time.time()), payload=payload,
        )
        return {"msg_type": msg_type, "seq": self.seq, "raw": raw}
