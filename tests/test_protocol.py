# tests/test_protocol.py
import os
import sys

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from telemetry.protocol import (
    Priority, MsgType, encode_message, decode_message, priority_for,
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
    with pytest.raises(ValueError):
        decode_message(b"\x99" * 20)  # 非法 type


def test_short_message_raises():
    with pytest.raises(ValueError):
        decode_message(b"\x01" * 9)  # 短于 HEADER_SIZE (10B)


def test_priority_for():
    assert priority_for(MsgType.ALARM) == Priority.MED
    assert priority_for(MsgType.CONTROL) == Priority.HIGH
    assert priority_for(MsgType.TELEMETRY) == Priority.LOW


def test_encode_validates_fields():
    kwargs = dict(
        msg_type=MsgType.TELEMETRY, priority=Priority.LOW,
        device_id=1, seq=1, timestamp=1, payload=b"x",
    )
    with pytest.raises(ValueError):
        encode_message(**{**kwargs, "msg_type": 0xFF})          # 超范围
    with pytest.raises(ValueError):
        encode_message(**{**kwargs, "msg_type": 0x04})          # 非合法成员
    with pytest.raises(ValueError):
        encode_message(**{**kwargs, "timestamp": -1})           # 低于下界
    with pytest.raises(ValueError):
        encode_message(**{**kwargs, "timestamp": 0x1_0000_0000})  # 超上界


def test_encode_timestamp_boundaries():
    kwargs = dict(
        msg_type=MsgType.TELEMETRY, priority=Priority.LOW,
        device_id=1, seq=1, payload=b"x",
    )
    m = decode_message(encode_message(**{**kwargs, "timestamp": 0}))
    assert m["timestamp"] == 0
    m = decode_message(encode_message(**{**kwargs, "timestamp": 0xFFFFFFFF}))
    assert m["timestamp"] == 0xFFFFFFFF


def test_priority_order():
    assert Priority.HIGH > Priority.MED > Priority.LOW
