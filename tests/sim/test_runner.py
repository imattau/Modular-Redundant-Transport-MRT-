from sim.runner import SimConfig, sweep_configs


def test_simconfig_fields():
    cfg = SimConfig(n=5, k=3, data_size=1024, block_size=512)
    assert cfg.n == 5
    assert cfg.k == 3
    assert cfg.data_size == 1024
    assert cfg.block_size == 512


def test_sweep_configs_yields_cross_product():
    cfgs = list(sweep_configs([5, 10], [0.4, 0.6], data_size=1024, block_size=512))
    assert len(cfgs) == 4


def test_sweep_configs_skips_k_ge_n():
    cfgs = list(sweep_configs([5], [1.0], data_size=1024, block_size=512))
    assert cfgs == []


def test_sweep_configs_skips_k_lt_2():
    cfgs = list(sweep_configs([2], [0.4], data_size=1024, block_size=512))
    assert cfgs == []


def test_sweep_configs_k_values():
    cfgs = list(sweep_configs([10], [0.4], data_size=1024, block_size=512))
    assert len(cfgs) == 1
    assert cfgs[0].n == 10
    assert cfgs[0].k == 4

