# MRT Simulation Suite Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Build a standalone `sim/` package that sweeps MRT encode/decode configurations, collects performance and correctness metrics, and renders a Markdown report.

**Architecture:** Six modules with single responsibilities — `runner.py` owns config/sweep logic, `scenarios.py` owns test scenarios, `metrics.py` owns data collection, `report.py` owns rendering, `__main__.py` owns the CLI. No real networking; all transport is via `InMemoryChannel` when needed; stream encoding/decoding is done directly via the codec layer.

**Tech Stack:** Python 3.11+, stdlib only (`io`, `math`, `time`, `argparse`, `contextlib`, `dataclasses`, `platform`). MRT library from the same repo: `mrt.codec.stream`, `mrt.codec.encoder`, `mrt.codec.primes`, `mrt.codec.errors`, `mrt.session.params`.

---

## File Structure

| Path | Responsibility |
|------|---------------|
| `sim/__init__.py` | Empty package marker |
| `sim/runner.py` | `SimConfig` dataclass + `sweep_configs()` generator |
| `sim/metrics.py` | `MetricCollector` class + `timed()` context manager |
| `sim/scenarios.py` | `throughput_sweep()`, `redundancy_sweep()`, `secrecy_check()` |
| `sim/report.py` | `render_report()` Markdown renderer |
| `sim/__main__.py` | CLI entry point (`python -m sim`) |
| `tests/sim/__init__.py` | Empty test package marker |
| `tests/sim/test_runner.py` | Tests for `SimConfig` and `sweep_configs` |
| `tests/sim/test_metrics.py` | Tests for `MetricCollector` and `timed()` |
| `tests/sim/test_scenarios.py` | Tests for all three scenarios |
| `tests/sim/test_report.py` | Tests for `render_report()` |
| `tests/sim/test_cli.py` | Integration test: CLI end-to-end |

---

### Task 1: Package skeleton and `SimConfig`

**Files:**
- Create: `sim/__init__.py`
- Create: `sim/runner.py`
- Create: `tests/sim/__init__.py`
- Create: `tests/sim/test_runner.py`

- [ ] **Step 1: Create the empty package markers**

```bash
mkdir -p /path/to/repo/sim /path/to/repo/tests/sim
touch sim/__init__.py tests/sim/__init__.py
```

- [ ] **Step 2: Write the failing test for `SimConfig`**

`tests/sim/test_runner.py`:
```python
import math
import pytest
from sim.runner import SimConfig, sweep_configs


def test_simconfig_fields():
    cfg = SimConfig(n=5, k=3, data_size=1024, block_size=512)
    assert cfg.n == 5
    assert cfg.k == 3
    assert cfg.data_size == 1024
    assert cfg.block_size == 512
```

- [ ] **Step 3: Run the test to confirm it fails**

```bash
pytest tests/sim/test_runner.py::test_simconfig_fields -v
```
Expected: `ModuleNotFoundError: No module named 'sim'`

- [ ] **Step 4: Write `SimConfig` and `sweep_configs` in `sim/runner.py`**

```python
from __future__ import annotations

import math
from dataclasses import dataclass
from collections.abc import Iterator


@dataclass
class SimConfig:
    n: int
    k: int
    data_size: int   # bytes
    block_size: int  # bytes


def sweep_configs(
    n_values: list[int],
    k_ratios: list[float],
    data_size: int,
    block_size: int,
) -> Iterator[SimConfig]:
    """Yield the cross-product of (n, k_ratio) pairs, skipping invalid configs."""
    for n in n_values:
        for k_ratio in k_ratios:
            k = math.ceil(n * k_ratio)
            if k >= n or k < 2:
                continue
            yield SimConfig(n=n, k=k, data_size=data_size, block_size=block_size)
```

- [ ] **Step 5: Write tests for `sweep_configs`**

Append to `tests/sim/test_runner.py`:
```python
def test_sweep_configs_yields_cross_product():
    cfgs = list(sweep_configs([5, 10], [0.4, 0.6], data_size=1024, block_size=512))
    # 5*0.4=ceil(2)=2 ✓, 5*0.6=ceil(3)=3 ✓, 10*0.4=ceil(4)=4 ✓, 10*0.6=ceil(6)=6 ✓
    assert len(cfgs) == 4


def test_sweep_configs_skips_k_ge_n():
    # k_ratio=1.0 → k=n → skip
    cfgs = list(sweep_configs([5], [1.0], data_size=1024, block_size=512))
    assert cfgs == []


def test_sweep_configs_skips_k_lt_2():
    # n=2, k_ratio=0.4 → k=ceil(0.8)=1 → skip
    cfgs = list(sweep_configs([2], [0.4], data_size=1024, block_size=512))
    assert cfgs == []


def test_sweep_configs_k_values():
    cfgs = list(sweep_configs([10], [0.4], data_size=1024, block_size=512))
    assert len(cfgs) == 1
    assert cfgs[0].n == 10
    assert cfgs[0].k == 4  # ceil(10 * 0.4)
```

- [ ] **Step 6: Run all runner tests**

```bash
pytest tests/sim/test_runner.py -v
```
Expected: 5 tests PASS

- [ ] **Step 7: Commit**

```bash
git add sim/__init__.py sim/runner.py tests/sim/__init__.py tests/sim/test_runner.py
git commit -m "feat(sim): add SimConfig dataclass and sweep_configs generator"
```

---

### Task 2: `MetricCollector` and `timed()` context manager

**Files:**
- Create: `sim/metrics.py`
- Create: `tests/sim/test_metrics.py`

- [ ] **Step 1: Write the failing tests**

`tests/sim/test_metrics.py`:
```python
import time
import pytest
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
    assert t.elapsed_ms >= 40  # allow some slack
    assert t.elapsed_ms < 500


def test_timed_can_be_reused():
    t = timed()
    with t:
        time.sleep(0.01)
    first = t.elapsed_ms
    with t:
        time.sleep(0.01)
    second = t.elapsed_ms
    # Each use resets elapsed_ms
    assert second < first * 10  # sanity — not accumulating
```

- [ ] **Step 2: Run tests to confirm they fail**

```bash
pytest tests/sim/test_metrics.py -v
```
Expected: `ModuleNotFoundError: No module named 'sim.metrics'`

- [ ] **Step 3: Implement `sim/metrics.py`**

```python
from __future__ import annotations

import time
from contextlib import contextmanager
from collections.abc import Iterator


class _Timer:
    """Reusable context manager that records elapsed milliseconds."""

    def __init__(self) -> None:
        self.elapsed_ms: float = 0.0

    def __enter__(self) -> "_Timer":
        self._start = time.perf_counter()
        return self

    def __exit__(self, *_: object) -> None:
        self.elapsed_ms = (time.perf_counter() - self._start) * 1000


def timed() -> _Timer:
    """Return a reusable timing context manager.

    Usage::

        t = timed()
        with t:
            do_work()
        ms = t.elapsed_ms
    """
    return _Timer()


class MetricCollector:
    def __init__(self) -> None:
        self._entries: list[dict] = []

    def record(
        self,
        name: str,
        value: float,
        unit: str = "",
        tags: dict | None = None,
    ) -> None:
        self._entries.append(
            {
                "name": name,
                "value": value,
                "unit": unit,
                "tags": dict(tags) if tags else {},
                "timestamp": time.time(),
            }
        )

    def all(self) -> list[dict]:
        return list(self._entries)

    def filter(self, **tags: object) -> list[dict]:
        return [
            e for e in self._entries
            if all(e["tags"].get(k) == v for k, v in tags.items())
        ]
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/sim/test_metrics.py -v
```
Expected: 5 tests PASS

- [ ] **Step 5: Commit**

```bash
git add sim/metrics.py tests/sim/test_metrics.py
git commit -m "feat(sim): add MetricCollector and timed() context manager"
```

---

### Task 3: `throughput_sweep` scenario

**Files:**
- Create: `sim/scenarios.py` (partial — this task adds `throughput_sweep` only)
- Create: `tests/sim/test_scenarios.py` (partial)

**Background — how the MRT codec works (no networking needed):**

`encode_stream(io.BytesIO(payload), moduli, block_size)` returns an `Iterator[Share]`.
`decode_stream(shares_iter, moduli, k)` returns an `Iterator[bytes]`.
`moduli` is generated via `generate_primes_from_seed(seed, n)` where `seed` is any `bytes`.
`Share` has fields: `mod_idx: int`, `residue: int`, `block_index: int`, `block_length: int`, `nonce: bytes | None`.

- [ ] **Step 1: Write the failing test**

`tests/sim/test_scenarios.py`:
```python
import io
import pytest
from sim.runner import SimConfig
from sim.metrics import MetricCollector
from sim.scenarios import throughput_sweep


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


def test_throughput_sweep_tags_contain_n_and_k():
    cfg = _small_cfg()
    mc = MetricCollector()
    throughput_sweep(cfg, mc)
    for e in mc.all():
        assert e["tags"]["n"] == cfg.n
        assert e["tags"]["k"] == cfg.k
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/sim/test_scenarios.py -v
```
Expected: `ModuleNotFoundError: No module named 'sim.scenarios'`

- [ ] **Step 3: Implement `throughput_sweep` in `sim/scenarios.py`**

```python
from __future__ import annotations

import io
import os

from mrt.codec.stream import encode_stream, decode_stream
from mrt.codec.primes import generate_primes_from_seed

from .runner import SimConfig
from .metrics import MetricCollector, timed

_SEED = b"mrt-sim-seed-v1"


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(_SEED, n)


def throughput_sweep(cfg: SimConfig, collector: MetricCollector) -> None:
    """Measure encode and decode throughput for a single SimConfig."""
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)

    # Encode
    encode_timer = timed()
    with encode_timer:
        shares = list(encode_stream(io.BytesIO(payload), moduli, cfg.block_size))
    encode_ms = encode_timer.elapsed_ms

    # Collect exactly k shares per block (first k mod_idx values)
    # Group shares by block_index, take first k per block
    from collections import defaultdict
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        if len(blocks[share.block_index]) < cfg.k:
            blocks[share.block_index].append(share)
    k_shares = [s for block_shares in blocks.values() for s in block_shares]

    # Decode
    decode_timer = timed()
    with decode_timer:
        recovered = b"".join(decode_stream(iter(k_shares), moduli, cfg.k))
    decode_ms = decode_timer.elapsed_ms

    assert recovered == payload, "decode produced wrong output"

    data_mb = cfg.data_size / (1024 * 1024)
    share_bytes = sum(len(s.residue.to_bytes((s.residue.bit_length() + 7) // 8 or 1, "big")) for s in shares)
    overhead_ratio = (share_bytes) / cfg.data_size if cfg.data_size > 0 else 1.0

    collector.record("encode_throughput_mbps", data_mb / (encode_ms / 1000), unit="MB/s", tags=tags)
    collector.record("decode_throughput_mbps", data_mb / (decode_ms / 1000), unit="MB/s", tags=tags)
    collector.record("overhead_ratio", overhead_ratio, unit="ratio", tags=tags)
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/sim/test_scenarios.py -v
```
Expected: 3 tests PASS

- [ ] **Step 5: Commit**

```bash
git add sim/scenarios.py tests/sim/test_scenarios.py
git commit -m "feat(sim): add throughput_sweep scenario"
```

---

### Task 4: `redundancy_sweep` scenario

**Files:**
- Modify: `sim/scenarios.py`
- Modify: `tests/sim/test_scenarios.py`

- [ ] **Step 1: Write the failing tests**

Append to `tests/sim/test_scenarios.py`:
```python
from sim.scenarios import redundancy_sweep


def test_redundancy_sweep_records_min_peers():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    names = {e["name"] for e in mc.all()}
    assert "min_peers_to_decode" in names
    assert "redundancy_confirmed" in names


def test_redundancy_confirmed_is_true():
    cfg = _small_cfg()
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    [confirmed] = [e["value"] for e in mc.all() if e["name"] == "redundancy_confirmed"]
    assert confirmed == 1.0  # True recorded as 1.0


def test_min_peers_equals_k():
    cfg = _small_cfg()  # k=3
    mc = MetricCollector()
    redundancy_sweep(cfg, mc)
    [min_peers] = [e["value"] for e in mc.all() if e["name"] == "min_peers_to_decode"]
    assert min_peers == cfg.k
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/sim/test_scenarios.py::test_redundancy_sweep_records_min_peers -v
```
Expected: `ImportError` or `AttributeError`

- [ ] **Step 3: Add `redundancy_sweep` to `sim/scenarios.py`**

Add after `throughput_sweep`:
```python
from mrt.codec.errors import InsufficientShares


def redundancy_sweep(cfg: SimConfig, collector: MetricCollector) -> None:
    """Check that decode succeeds at exactly k shares and fails below k."""
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)

    shares = list(encode_stream(io.BytesIO(payload), moduli, cfg.block_size))

    # Group by block_index
    from collections import defaultdict
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        blocks[share.block_index].append(share)

    def attempt_decode(peer_count: int) -> bool:
        subset = [s for block_shares in blocks.values() for s in block_shares[:peer_count]]
        try:
            recovered = b"".join(decode_stream(iter(subset), moduli, peer_count))
            return recovered == payload
        except Exception:
            return False

    min_peers = None
    redundancy_confirmed = True

    for peer_count in range(cfg.n, 0, -1):
        success = attempt_decode(peer_count)
        if success and min_peers is None:
            min_peers = peer_count
        if peer_count < cfg.k and success:
            # Decode should have failed — invariant violated
            redundancy_confirmed = False
        if peer_count >= cfg.k and not success:
            # Decode should have succeeded — invariant violated
            redundancy_confirmed = False

    collector.record("min_peers_to_decode", float(min_peers or cfg.k), unit="peers", tags=tags)
    collector.record("redundancy_confirmed", 1.0 if redundancy_confirmed else 0.0, unit="bool", tags=tags)
```

Also add `from mrt.codec.errors import InsufficientShares` to the top of `sim/scenarios.py` (it's already imported inside the function above, but move it to top-level imports for cleanliness):

Final top-of-file imports block for `sim/scenarios.py`:
```python
from __future__ import annotations

import io
import os
from collections import defaultdict

from mrt.codec.stream import encode_stream, decode_stream
from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.errors import InsufficientShares

from .runner import SimConfig
from .metrics import MetricCollector, timed

_SEED = b"mrt-sim-seed-v1"


def _moduli(n: int) -> list[int]:
    return generate_primes_from_seed(_SEED, n)
```

Then update `throughput_sweep` to remove the inline `from collections import defaultdict` (since it's now at the top).

- [ ] **Step 4: Run tests**

```bash
pytest tests/sim/test_scenarios.py -v
```
Expected: all 6 tests PASS

- [ ] **Step 5: Commit**

```bash
git add sim/scenarios.py tests/sim/test_scenarios.py
git commit -m "feat(sim): add redundancy_sweep scenario"
```

---

### Task 5: `secrecy_check` scenario

**Files:**
- Modify: `sim/scenarios.py`
- Modify: `tests/sim/test_scenarios.py`

- [ ] **Step 1: Write the failing tests**

Append to `tests/sim/test_scenarios.py`:
```python
from sim.scenarios import secrecy_check


def test_secrecy_check_records_secrecy_holds():
    cfg = _small_cfg()
    mc = MetricCollector()
    secrecy_check(cfg, mc)
    names = {e["name"] for e in mc.all()}
    assert "secrecy_holds" in names


def test_secrecy_holds_is_true():
    cfg = _small_cfg()  # k=3, so k-1=2 shares should fail
    mc = MetricCollector()
    secrecy_check(cfg, mc)
    [holds] = [e["value"] for e in mc.all() if e["name"] == "secrecy_holds"]
    assert holds == 1.0
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/sim/test_scenarios.py::test_secrecy_check_records_secrecy_holds -v
```
Expected: `ImportError`

- [ ] **Step 3: Add `secrecy_check` to `sim/scenarios.py`**

```python
def secrecy_check(cfg: SimConfig, collector: MetricCollector) -> None:
    """Verify that k-1 shares cannot reconstruct the original payload."""
    tags = {"n": cfg.n, "k": cfg.k}
    payload = os.urandom(cfg.data_size)
    moduli = _moduli(cfg.n)

    shares = list(encode_stream(io.BytesIO(payload), moduli, cfg.block_size))

    # Take k-1 shares per block
    blocks: dict[int, list] = defaultdict(list)
    for share in shares:
        blocks[share.block_index].append(share)

    insufficient = [s for block_shares in blocks.values() for s in block_shares[: cfg.k - 1]]
    insufficient_k = cfg.k - 1

    secrecy_holds = False
    try:
        recovered = b"".join(decode_stream(iter(insufficient), moduli, insufficient_k))
        # If decode completes without exception, data must differ
        secrecy_holds = recovered != payload
    except Exception:
        secrecy_holds = True

    collector.record("secrecy_holds", 1.0 if secrecy_holds else 0.0, unit="bool", tags=tags)
```

- [ ] **Step 4: Run all scenario tests**

```bash
pytest tests/sim/test_scenarios.py -v
```
Expected: all 8 tests PASS

- [ ] **Step 5: Commit**

```bash
git add sim/scenarios.py tests/sim/test_scenarios.py
git commit -m "feat(sim): add secrecy_check scenario"
```

---

### Task 6: `render_report` in `report.py`

**Files:**
- Create: `sim/report.py`
- Create: `tests/sim/test_report.py`

- [ ] **Step 1: Write the failing tests**

`tests/sim/test_report.py`:
```python
import os
import tempfile
from sim.runner import SimConfig
from sim.metrics import MetricCollector
from sim.report import render_report


def _make_collector() -> tuple[MetricCollector, list[SimConfig]]:
    cfg = SimConfig(n=5, k=3, data_size=1024, block_size=256)
    mc = MetricCollector()
    tags = {"n": 5, "k": 3}
    mc.record("encode_throughput_mbps", 100.0, unit="MB/s", tags=tags)
    mc.record("decode_throughput_mbps", 120.0, unit="MB/s", tags=tags)
    mc.record("overhead_ratio", 2.5, unit="ratio", tags=tags)
    mc.record("min_peers_to_decode", 3.0, unit="peers", tags=tags)
    mc.record("redundancy_confirmed", 1.0, unit="bool", tags=tags)
    mc.record("secrecy_holds", 1.0, unit="bool", tags=tags)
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
        assert "100" in content  # encode throughput
        assert "120" in content  # decode throughput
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
        assert "Yes" in content  # redundancy_confirmed=1.0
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
        assert "Yes" in content  # secrecy_holds=1.0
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
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/sim/test_report.py -v
```
Expected: `ModuleNotFoundError: No module named 'sim.report'`

- [ ] **Step 3: Implement `sim/report.py`**

```python
from __future__ import annotations

import datetime
import platform
import sys
import time

from .metrics import MetricCollector
from .runner import SimConfig


def render_report(
    collector: MetricCollector,
    configs: list[SimConfig],
    output_path: str,
) -> None:
    """Write a Markdown simulation report to output_path."""
    lines: list[str] = []
    now = datetime.date.today().isoformat()

    # ── Header ──────────────────────────────────────────────────────────────
    lines.append(f"# MRT Simulation Report")
    lines.append(f"")
    lines.append(f"**Run date:** {now}  ")
    try:
        import mrt
        version = getattr(mrt, "__version__", "unknown")
    except Exception:
        version = "unknown"
    lines.append(f"**MRT library version:** {version}  ")
    lines.append(f"")

    # ── Summary Table ────────────────────────────────────────────────────────
    lines.append(f"## Summary")
    lines.append(f"")
    lines.append(f"| N | K | Encode MB/s | Decode MB/s | Overhead Ratio |")
    lines.append(f"|---|---|-------------|-------------|----------------|")
    for cfg in configs:
        enc = _first(collector, "encode_throughput_mbps", n=cfg.n, k=cfg.k)
        dec = _first(collector, "decode_throughput_mbps", n=cfg.n, k=cfg.k)
        ovh = _first(collector, "overhead_ratio", n=cfg.n, k=cfg.k)
        lines.append(
            f"| {cfg.n} | {cfg.k} | {enc:.2f} | {dec:.2f} | {ovh:.2f} |"
        )
    lines.append(f"")

    # ── Redundancy Table ─────────────────────────────────────────────────────
    lines.append(f"## Redundancy")
    lines.append(f"")
    lines.append(f"| N | K | Min Peers for Decode | Redundancy Confirmed |")
    lines.append(f"|---|---|----------------------|----------------------|")
    for cfg in configs:
        min_peers = _first(collector, "min_peers_to_decode", n=cfg.n, k=cfg.k)
        confirmed = _first(collector, "redundancy_confirmed", n=cfg.n, k=cfg.k)
        lines.append(
            f"| {cfg.n} | {cfg.k} | {int(min_peers)} | {'Yes' if confirmed else 'No'} |"
        )
    lines.append(f"")

    # ── Secrecy Results ──────────────────────────────────────────────────────
    lines.append(f"## Secrecy Results")
    lines.append(f"")
    lines.append(f"| N | K | Secrecy Holds |")
    lines.append(f"|---|---|---------------|")
    for cfg in configs:
        holds = _first(collector, "secrecy_holds", n=cfg.n, k=cfg.k)
        lines.append(f"| {cfg.n} | {cfg.k} | {'Yes' if holds else 'No'} |")
    lines.append(f"")

    # ── Run Metadata ─────────────────────────────────────────────────────────
    lines.append(f"## Run Metadata")
    lines.append(f"")
    lines.append(f"- **Python:** {sys.version}")
    lines.append(f"- **Platform:** {platform.platform()}")
    lines.append(f"")

    with open(output_path, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def _first(collector: MetricCollector, name: str, **tags: object) -> float:
    """Return the value of the first matching metric, or 0.0 if not found."""
    for entry in collector.filter(**tags):
        if entry["name"] == name:
            return entry["value"]
    return 0.0
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/sim/test_report.py -v
```
Expected: 5 tests PASS

- [ ] **Step 5: Commit**

```bash
git add sim/report.py tests/sim/test_report.py
git commit -m "feat(sim): add render_report Markdown renderer"
```

---

### Task 7: CLI entry point (`__main__.py`)

**Files:**
- Create: `sim/__main__.py`
- Create: `tests/sim/test_cli.py`

- [ ] **Step 1: Write the failing integration test**

`tests/sim/test_cli.py`:
```python
import os
import subprocess
import sys
import tempfile


def test_cli_runs_and_produces_report():
    with tempfile.NamedTemporaryFile(suffix=".md", delete=False) as f:
        out_path = f.name
    try:
        result = subprocess.run(
            [
                sys.executable, "-m", "sim",
                "--data-size", "4KB",
                "--n", "5",
                "--k-ratio", "0.6",
                "--block-size", "1KB",
                "--output", out_path,
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        assert os.path.exists(out_path)
        content = open(out_path).read()
        assert "MRT Simulation Report" in content
        assert "Summary" in content
    finally:
        if os.path.exists(out_path):
            os.unlink(out_path)


def test_cli_default_output_filename():
    import datetime
    today = datetime.date.today().isoformat()
    expected_name = f"sim-report-{today}.md"
    # Clean up if it already exists
    if os.path.exists(expected_name):
        os.unlink(expected_name)
    try:
        result = subprocess.run(
            [
                sys.executable, "-m", "sim",
                "--data-size", "1KB",
                "--n", "5",
                "--k-ratio", "0.6",
                "--block-size", "512",
            ],
            capture_output=True,
            text=True,
            timeout=60,
        )
        assert result.returncode == 0, f"stderr: {result.stderr}"
        assert os.path.exists(expected_name)
    finally:
        if os.path.exists(expected_name):
            os.unlink(expected_name)
```

- [ ] **Step 2: Run to confirm failure**

```bash
pytest tests/sim/test_cli.py::test_cli_runs_and_produces_report -v
```
Expected: non-zero return code (no `__main__.py` yet)

- [ ] **Step 3: Implement `sim/__main__.py`**

```python
from __future__ import annotations

import argparse
import datetime
import math
import sys
import time

from .metrics import MetricCollector
from .report import render_report
from .runner import SimConfig, sweep_configs
from .scenarios import throughput_sweep, redundancy_sweep, secrecy_check


def _parse_size(s: str) -> int:
    """Parse human-readable size like '10MB', '64KB', '512' into bytes."""
    s = s.strip()
    suffixes = {"KB": 1024, "MB": 1024 ** 2, "GB": 1024 ** 3}
    for suffix, multiplier in suffixes.items():
        if s.upper().endswith(suffix):
            return int(float(s[: -len(suffix)]) * multiplier)
    return int(s)


def _parse_int_list(s: str) -> list[int]:
    return [int(x.strip()) for x in s.split(",")]


def _parse_float_list(s: str) -> list[float]:
    return [float(x.strip()) for x in s.split(",")]


def main(argv: list[str] | None = None) -> None:
    today = datetime.date.today().isoformat()
    parser = argparse.ArgumentParser(description="MRT simulation suite")
    parser.add_argument("--data-size", default="10MB")
    parser.add_argument("--n", default="5,10,15")
    parser.add_argument("--k-ratio", default="0.4,0.6,0.8")
    parser.add_argument("--block-size", default="64KB")
    parser.add_argument("--output", default=f"sim-report-{today}.md")
    args = parser.parse_args(argv)

    data_size = _parse_size(args.data_size)
    n_values = _parse_int_list(args.n)
    k_ratios = _parse_float_list(args.k_ratio)
    block_size = _parse_size(args.block_size)

    configs = list(sweep_configs(n_values, k_ratios, data_size, block_size))
    if not configs:
        print("No valid configs after filtering — check --n and --k-ratio.", file=sys.stderr)
        sys.exit(1)

    collector = MetricCollector()
    wall_start = time.perf_counter()

    for i, cfg in enumerate(configs, 1):
        print(f"[{i}/{len(configs)}] n={cfg.n} k={cfg.k} ...", flush=True)
        throughput_sweep(cfg, collector)
        redundancy_sweep(cfg, collector)
        secrecy_check(cfg, collector)

    wall_ms = (time.perf_counter() - wall_start) * 1000
    collector.record("total_wall_ms", wall_ms, unit="ms", tags={})

    render_report(collector, configs, args.output)
    print(f"Report written to {args.output}")


if __name__ == "__main__":
    main()
```

- [ ] **Step 4: Run tests**

```bash
pytest tests/sim/test_cli.py -v
```
Expected: 2 tests PASS

- [ ] **Step 5: Run the full test suite to confirm nothing regressed**

```bash
pytest tests/sim/ -v
```
Expected: all tests PASS

- [ ] **Step 6: Commit**

```bash
git add sim/__main__.py tests/sim/test_cli.py
git commit -m "feat(sim): add CLI entry point and integration tests"
```

---

### Task 8: Smoke test the full CLI manually

- [ ] **Step 1: Run the CLI with small data**

```bash
python -m sim \
  --data-size 100KB \
  --n 5,10 \
  --k-ratio 0.4,0.6 \
  --block-size 4KB \
  --output /tmp/test-sim-report.md
```

Expected output (4 configs, sequential):
```
[1/4] n=5 k=2 ...
[2/4] n=5 k=3 ...
[3/4] n=10 k=4 ...
[4/4] n=10 k=6 ...
Report written to /tmp/test-sim-report.md
```

- [ ] **Step 2: Inspect the report**

```bash
cat /tmp/test-sim-report.md
```

Expected: Markdown file with header, Summary table (4 rows), Redundancy table, Secrecy Results, Run Metadata. All `Redundancy Confirmed` and `Secrecy Holds` cells should read `Yes`.

- [ ] **Step 3: Commit if anything was fixed during smoke test**

```bash
git add -p
git commit -m "fix(sim): smoke test corrections"
```

---

## Spec Coverage Check

| Spec requirement | Task |
|-----------------|------|
| `sim/` module layout with all 6 files | Tasks 1–7 |
| `SimConfig` dataclass | Task 1 |
| `sweep_configs` cross-product, skip invalid | Task 1 |
| CLI with all 5 flags and defaults | Task 7 |
| `throughput_sweep` — encode time, decode time, overhead ratio | Task 3 |
| `redundancy_sweep` — min_peers_to_decode, redundancy_confirmed | Task 4 |
| `secrecy_check` — secrecy_holds | Task 5 |
| `MetricCollector.record / all / filter` + timestamps | Task 2 |
| `timed()` context manager with `elapsed_ms` | Task 2 |
| `render_report` — header, summary, redundancy, secrecy, metadata | Task 6 |
| Decode with K shares byte-identical | Tasks 3, 4 (assert recovered == payload) |
| Decode with <K shares fails | Tasks 4, 5 |
| Overhead ratio >= 1.0 | Task 3 test |
| No real networking (InMemoryChannel not used — codec layer only) | All scenarios |
