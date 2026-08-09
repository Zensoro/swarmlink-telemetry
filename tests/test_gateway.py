# tests/test_gateway.py
import sys, os
sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
sys.path.insert(0, "vendor/swarmlink")

from telemetry.gateway import GatewayStats


def test_stats_tracks_completeness():
    st = GatewayStats()
    st.record_sent(device_id=1, priority=2, seq=1)
    st.record_sent(device_id=1, priority=2, seq=2)
    st.record_sent(device_id=1, priority=2, seq=3)
    st.record_received(device_id=1, priority=2, seq=2)
    st.record_received(device_id=1, priority=2, seq=3)
    r = st.summary()
    assert r["total_complete_rate"] == 2 / 3


def test_stats_per_priority():
    st = GatewayStats()
    st.record_sent(device_id=1, priority=2, seq=1)
    st.record_received(device_id=1, priority=2, seq=1)
    st.record_sent(device_id=1, priority=0, seq=1)
    st.record_sent(device_id=1, priority=0, seq=2)
    st.record_received(device_id=1, priority=0, seq=2)
    st.record_received(device_id=1, priority=0, seq=1)
    r = st.summary()
    assert r["by_priority"][2]["complete_rate"] == 1.0
    assert r["by_priority"][0]["complete_rate"] == 1.0
    assert r["by_priority"][1]["complete_rate"] == 0.0
    assert r["disorder_count"] == 1
