import time

from sim.metrics import MetricCollector, timed


def test_record_and_all():
    mc = MetricCollector()
    mc.record("encode_throughput_mbps", 42.5, unit="MB/s", tags={"n": 5, "k": 3})
    entries = mc.all()
    assert len(entries) == 1
    e = entries[0]
    assert e["name"] == "encode_throughput_mbps"
    assert e["value"] == 42.5
    assert e["unit"] == "MB/s"
    assert e["tags"] == {"n": 5, "k": 3}
    assert "timestamp" in e


def test_record_defaults():
    mc = MetricCollector()
    mc.record("foo", 1.0)
    e = mc.all()[0]
    assert e["unit"] == ""
    assert e["tags"] == {}


def test_filter_by_tag():
    mc = MetricCollector()
    mc.record("x", 1.0, tags={"n": 5, "k": 3})
    mc.record("y", 2.0, tags={"n": 10, "k": 4})
    mc.record("z", 3.0, tags={"n": 5, "k": 3})
    results = mc.filter(n=5, k=3)
    assert len(results) == 2
    assert all(r["tags"]["n"] == 5 for r in results)


def test_timed_elapsed_ms():
    t = timed()
    with t:
        time.sleep(0.05)
    assert t.elapsed_ms >= 40
    assert t.elapsed_ms < 500


def test_timed_can_be_reused():
    t = timed()
    with t:
        time.sleep(0.01)
    first = t.elapsed_ms
    with t:
        time.sleep(0.01)
    second = t.elapsed_ms
    assert second < first * 10

