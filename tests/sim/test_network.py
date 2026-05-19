from sim.metrics import MetricCollector
from sim.network import NETWORK_PRESETS, NetworkProfile, build_profile
from sim.runner import SimConfig
from sim.scenarios import network_sweep


def _small_cfg() -> SimConfig:
    return SimConfig(n=5, k=3, data_size=2048, block_size=256)


def test_network_sweep_records_network_metrics():
    cfg = _small_cfg()
    mc = MetricCollector()
    profile = NetworkProfile(
        loss_rate=0.0,
        reorder_jitter_ms=5.0,
        base_latency_ms=1.0,
        block_spacing_ms=0.25,
        share_spacing_ms=0.01,
        churn_events_per_peer=0,
        churn_duration_ms=0.0,
        seed=7,
    )
    network_sweep(cfg, mc, profile)
    names = {entry["name"] for entry in mc.all()}
    assert "network_success" in names
    assert "network_loss_drops" in names
    assert "network_churn_drops" in names
    assert "network_reordered_deliveries" in names
    assert "network_delivery_span_ms" in names
    assert "network_recovery_completion_ms" in names
    assert "network_retransmit_attempts" in names
    assert "network_rescued_shares" in names


def test_network_presets_resolve_expected_defaults():
    moderate = build_profile("moderate")
    harsh = build_profile("harsh")
    light = build_profile("light")
    assert moderate.loss_rate == NETWORK_PRESETS["moderate"].loss_rate
    assert moderate.peer_replacement is True
    assert harsh.loss_rate > moderate.loss_rate
    assert light.retransmit_attempts == 0


def test_network_sweep_succeeds_with_reordering():
    cfg = _small_cfg()
    mc = MetricCollector()
    profile = NetworkProfile(
        loss_rate=0.0,
        reorder_jitter_ms=5.0,
        base_latency_ms=1.0,
        block_spacing_ms=0.25,
        share_spacing_ms=0.01,
        churn_events_per_peer=0,
        churn_duration_ms=0.0,
        seed=7,
    )
    network_sweep(cfg, mc, profile)
    [success] = [entry["value"] for entry in mc.all() if entry["name"] == "network_success"]
    [reordered] = [entry["value"] for entry in mc.all() if entry["name"] == "network_reordered_deliveries"]
    [completion] = [entry["value"] for entry in mc.all() if entry["name"] == "network_recovery_completion_ms"]
    assert success == 1.0
    assert reordered > 0
    assert completion > 0.0


def test_network_sweep_reports_churn_and_loss_drops():
    cfg = _small_cfg()
    mc = MetricCollector()
    profile = NetworkProfile(
        loss_rate=0.0,
        reorder_jitter_ms=0.0,
        base_latency_ms=0.0,
        block_spacing_ms=0.25,
        share_spacing_ms=0.01,
        churn_events_per_peer=1,
        churn_duration_ms=10_000.0,
        seed=1,
    )
    network_sweep(cfg, mc, profile)
    [loss_drops] = [entry["value"] for entry in mc.all() if entry["name"] == "network_loss_drops"]
    [churn_drops] = [entry["value"] for entry in mc.all() if entry["name"] == "network_churn_drops"]
    [success] = [entry["value"] for entry in mc.all() if entry["name"] == "network_success"]
    assert loss_drops == 0.0
    assert churn_drops > 0
    assert success == 0.0


def test_network_sweep_recovers_with_retries():
    cfg = _small_cfg()
    mc = MetricCollector()
    profile = NetworkProfile(
        loss_rate=0.05,
        reorder_jitter_ms=12.0,
        base_latency_ms=2.0,
        block_spacing_ms=0.25,
        share_spacing_ms=0.01,
        churn_events_per_peer=1,
        churn_duration_ms=20.0,
        retransmit_attempts=4,
        retransmit_backoff_ms=25.0,
        peer_replacement=True,
        seed=7,
    )
    network_sweep(cfg, mc, profile)
    [success] = [entry["value"] for entry in mc.all() if entry["name"] == "network_success"]
    [rescued] = [entry["value"] for entry in mc.all() if entry["name"] == "network_rescued_shares"]
    [retries] = [entry["value"] for entry in mc.all() if entry["name"] == "network_retransmit_attempts"]
    assert success == 1.0
    assert rescued > 0
    assert retries > 0
