from sim.metrics import MetricCollector
from sim.runner import SimConfig
from sim.scenarios import redundancy_sweep, secrecy_check, throughput_sweep


def _small_cfg() -> SimConfig:
    return SimConfig(n=5, k=3, data_size=1024, block_size=256)


def test_throughput_sweep_records_metrics():
    cfg = _small_cfg()
    mc = MetricCollector()
    throughput_sweep(cfg, mc)
    entries = mc.all()
    names = {e["name"] for e in entries}
    assert "encode_throughput_mbps" in names
    assert "decode_throughput_mbps" in names
    assert "overhead_ratio" in names


def test_throughput_sweep_overhead_ratio_gte_1():
    cfg = _small_cfg()
    mc = MetricCollector()
    throughput_sweep(cfg, mc)
    [ratio] = [e["value"] for e in mc.all() if e["name"] == "overhead_ratio"]
    assert ratio >= 1.0


def test_batched_throughput_overhead_ratio_beats_legacy_overflow():
    cfg = SimConfig(n=5, k=3, data_size=4096, block_size=1024)
    mc = MetricCollector()
    throughput_sweep(cfg, mc)
    [ratio] = [e["value"] for e in mc.all() if e["name"] == "overhead_ratio"]
    assert ratio < 5.0


def test_throughput_sweep_tags_contain_n_and_k():
    cfg = _small_cfg()
    mc = MetricCollector()
    throughput_sweep(cfg, mc)
    for entry in mc.all():
        assert entry["tags"]["n"] == cfg.n
        assert entry["tags"]["k"] == cfg.k


def test_redundancy_sweep_records_min_peers():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    names = {e["name"] for e in mc.all()}
    assert "min_peers_to_decode" in names
    assert "redundancy_confirmed" in names
    assert "stale_share_drops" in names
    assert "peak_window_occupancy" in names


def test_redundancy_confirmed_is_true():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    [confirmed] = [e["value"] for e in mc.all() if e["name"] == "redundancy_confirmed"]
    assert confirmed == 1.0


def test_redundancy_sweep_records_share_drops():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    [stale] = [e["value"] for e in mc.all() if e["name"] == "stale_share_drops"]
    assert stale > 0


def test_min_peers_equals_k():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    [min_peers] = [e["value"] for e in mc.all() if e["name"] == "min_peers_to_decode"]
    assert min_peers == cfg.k


def test_secrecy_check_records_secrecy_holds():
    cfg = _small_cfg()
    mc = MetricCollector()
    secrecy_check(cfg, mc)
    names = {e["name"] for e in mc.all()}
    assert "secrecy_holds" in names


def test_secrecy_holds_is_true():
    cfg = _small_cfg()
    mc = MetricCollector()
    secrecy_check(cfg, mc)
    [holds] = [e["value"] for e in mc.all() if e["name"] == "secrecy_holds"]
    assert holds == 1.0
