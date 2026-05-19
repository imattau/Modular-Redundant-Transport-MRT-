import os
import tempfile

from sim.metrics import MetricCollector
from sim.report import render_report
from sim.runner import SimConfig


def _make_collector() -> tuple[MetricCollector, list[SimConfig]]:
    cfg = SimConfig(n=5, k=3, data_size=1024, block_size=256)
    mc = MetricCollector()
    tags = {"n": 5, "k": 3}
    mc.record("encode_throughput_mbps", 100.0, unit="MB/s", tags=tags)
    mc.record("decode_throughput_mbps", 120.0, unit="MB/s", tags=tags)
    mc.record("overhead_ratio", 2.5, unit="ratio", tags=tags)
    mc.record("min_peers_to_decode", 3.0, unit="peers", tags=tags)
    mc.record("redundancy_confirmed", 1.0, unit="bool", tags=tags)
    mc.record("stale_share_drops", 4.0, unit="shares", tags=tags)
    mc.record("duplicate_share_drops", 2.0, unit="shares", tags=tags)
    mc.record("future_share_drops", 1.0, unit="shares", tags=tags)
    mc.record("window_evictions", 6.0, unit="blocks", tags=tags)
    mc.record("peak_window_occupancy", 3.0, unit="blocks", tags=tags)
    mc.record("secrecy_holds", 1.0, unit="bool", tags=tags)
    mc.record("network_success", 1.0, unit="bool", tags=tags)
    mc.record("network_loss_drops", 2.0, unit="shares", tags=tags)
    mc.record("network_churn_drops", 1.0, unit="shares", tags=tags)
    mc.record("network_retransmit_attempts", 3.0, unit="attempts", tags=tags)
    mc.record("network_rescued_shares", 2.0, unit="shares", tags=tags)
    mc.record("network_reordered_deliveries", 4.0, unit="shares", tags=tags)
    mc.record("network_delivery_span_ms", 9.0, unit="ms", tags=tags)
    mc.record("network_recovery_completion_ms", 5.0, unit="ms", tags=tags)
    return mc, [cfg]


def test_render_report_creates_file():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        assert os.path.exists(path)
        content = open(path).read()
        assert len(content) > 100
    finally:
        os.unlink(path)


def test_render_report_contains_summary_table():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Summary" in content
        assert "100" in content
        assert "120" in content
    finally:
        os.unlink(path)


def test_render_report_contains_redundancy_table():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Redundancy" in content
        assert "Yes" in content
    finally:
        os.unlink(path)


def test_render_report_contains_decoder_stats_section():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Decoder Stats" in content
        assert "Stale Drops" in content
    finally:
        os.unlink(path)


def test_render_report_contains_secrecy_section():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Secrecy" in content
        assert "Yes" in content
    finally:
        os.unlink(path)


def test_render_report_contains_run_metadata():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Python" in content
        assert "Platform" in content
    finally:
        os.unlink(path)


def test_render_report_contains_network_section():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path)
        content = open(path).read()
        assert "Network Simulation" in content
        assert "Reordered Deliveries" in content
        assert "Retransmits" in content
    finally:
        os.unlink(path)


def test_render_report_can_show_network_preset():
    mc, configs = _make_collector()
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        path = f.name
    try:
        render_report(mc, configs, path, network_preset="moderate")
        content = open(path).read()
        assert "Network preset" in content
        assert "moderate" in content
    finally:
        os.unlink(path)
