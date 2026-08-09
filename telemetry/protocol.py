# telemetry/protocol.py
"""遥测消息编解码 + 优先级定义。"""
import struct
from enum import IntEnum


class MsgType(IntEnum):
    TELEMETRY = 0x01   # 普通遥测
    ALARM     = 0x02   # 告警
    CONTROL   = 0x03   # 控制指令


class Priority(IntEnum):
    LOW  = 0  # 普通遥测
    MED  = 1  # 告警
    HIGH = 2  # 控制指令


HEADER_FORMAT = "!BBHHI"   # type, prio, dev_id, seq, ts
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)


def priority_for(msg_type: int) -> int:
    """消息类型 → 优先级。告警/控制走高优先通道。"""
    if msg_type == MsgType.ALARM:
        return Priority.MED
    if msg_type == MsgType.CONTROL:
        return Priority.HIGH
    return Priority.LOW


def encode_message(msg_type: int, priority: int, device_id: int,
                   seq: int, timestamp: int, payload: bytes) -> bytes:
    """封装消息: [type][prio][dev_id][seq][ts][payload]"""
    if msg_type not in (int(t) for t in MsgType):
        raise ValueError(f"非法消息类型: {msg_type:#x}")
    if not 0 <= priority <= 0xFF:
        raise ValueError(f"priority 越界: {priority}")
    if not 0 <= device_id <= 0xFFFF:
        raise ValueError(f"device_id 越界: {device_id}")
    if not 0 <= seq <= 0xFFFF:
        raise ValueError(f"seq 越界: {seq}")
    if not 0 <= timestamp <= 0xFFFFFFFF:
        raise ValueError(f"timestamp 越界: {timestamp}")
    hdr = struct.pack(HEADER_FORMAT, msg_type, priority, device_id,
                      seq, timestamp)
    return hdr + payload


def decode_message(raw: bytes) -> dict:
    """解析消息。非法 type 抛 ValueError。"""
    if len(raw) < HEADER_SIZE:
        raise ValueError(f"消息过短: {len(raw)} < {HEADER_SIZE}")
    msg_type, priority, device_id, seq, timestamp = \
        struct.unpack(HEADER_FORMAT, raw[:HEADER_SIZE])
    if msg_type not in (int(t) for t in MsgType):
        raise ValueError(f"非法消息类型: {msg_type:#x}")
    return {
        "type": msg_type,
        "priority": priority,
        "device_id": device_id,
        "seq": seq,
        "timestamp": timestamp,
        "payload": raw[HEADER_SIZE:],
    }
