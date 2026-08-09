# tests/test_weaklink.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, "vendor/swarmlink")

from telemetry.weaklink import WeakLink


def test_weaklink_ge_burst():
    link = WeakLink(loss_rate=0.3, seed=7)
    for _ in range(5000):
        link.send(b"x")
    assert link.dropped > 0
    assert 0.25 < link.dropped / 5000 < 0.35, "有效丢包应≈loss_rate(30%)"
    assert link.ge.stats()["max_burst"] >= 3, "GE 应产生突发"


def test_weaklink_routes_arq():
    from protocol.header import pack_header, FLAG_ARQ_REQ
    link = WeakLink(loss_rate=0.5, seed=1)
    req = pack_header(0x1234, 0, 0, 1, FLAG_ARQ_REQ, 0) + b"\x00\x00\x00\x00"
    link.send(req)
    got = link.drain()
    assert len(got) == 1, "REQ 应不参与丢包"
