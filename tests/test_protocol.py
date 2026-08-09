# tests/test_protocol.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, "vendor/swarmlink")

from telemetry.protocol import (
    Priority, MsgType, encode_message, decode_message,
)


def test_encode_decode_roundtrip():
    raw = encode_message(
        msg_type=MsgType.ALARM, priority=Priority.HIGH,
        device_id=0x0001, seq=42, timestamp=1700000000,
        payload=b"fire-detected",
    )
    m = decode_message(raw)
    assert m["type"] == MsgType.ALARM
    assert m["priority"] == Priority.HIGH
    assert m["device_id"] == 0x0001
    assert m["seq"] == 42
    assert m["timestamp"] == 1700000000
    assert m["payload"] == b"fire-detected"


def test_bad_message_raises():
    import pytest
    with pytest.raises(ValueError):
        decode_message(b"\x99" * 20)  # 非法 type


def test_priority_order():
    assert Priority.HIGH > Priority.MED > Priority.LOW
