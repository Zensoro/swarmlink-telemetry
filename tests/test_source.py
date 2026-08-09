# tests/test_source.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from telemetry.source import TelemetrySource
from telemetry.protocol import MsgType, priority_for


def test_source_generates_messages():
    src = TelemetrySource(device_id=1, seed=7)
    msgs = src.tick(1.0)
    assert len(msgs) >= 1
    types = {m["msg_type"] for m in msgs}
    assert MsgType.TELEMETRY in types


def test_source_sequence_increases():
    src = TelemetrySource(device_id=2, seed=3)
    seqs = []
    for _ in range(3):
        for m in src.tick(1.0):
            seqs.append(m["seq"])
    assert seqs == sorted(seqs), "seq 应单调递增"


def test_alarm_generated_sometimes():
    src = TelemetrySource(device_id=3, seed=42, alarm_rate=0.05)
    alarms = 0
    for _ in range(2000):
        for m in src.tick(0.05):
            if m["msg_type"] == MsgType.ALARM:
                alarms += 1
    assert alarms > 0
