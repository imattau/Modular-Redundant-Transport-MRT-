# MRT: Modular Redundant Transport

MRT is a threshold-based confidential redundancy scheme for streaming data. It is designed for cases where you want `k-of-n` recovery without giving any single peer the whole payload, and where membership can be unstable or partially trusted.

## Use Cases

- Peer-to-peer backup across semi-trusted nodes
- Censorship-resistant distribution of sensitive files
- Edge and sensor networks with intermittent connectivity
- Disaster recovery across multiple operators or regions
- Low-trust collaboration systems where no single peer should hold the full payload
- Archival of moderate-sized artifacts where availability matters more than raw throughput
- Mobile or ad hoc workflows where any `k` helpers should be enough to reconstruct data

## Best Fit

MRT fits best when:

- You need `k-of-n` recovery
- You want confidentiality from the sharing scheme itself, not a separate key-management layer
- Peers may disappear, rejoin, or vary in reliability
- You prefer operational flexibility over minimal bandwidth overhead

## Poor Fit

MRT is usually not the right choice when:

- You need maximum throughput
- You want the simplest possible storage or transport pipeline
- A standard encrypted file plus Reed-Solomon coding is sufficient
- You are moving very large files and only care about bandwidth efficiency

## Mental Model

- Replication optimizes simplicity
- Reed-Solomon optimizes bandwidth efficiency
- MRT optimizes threshold recovery plus confidentiality in a decentralized setting

## Current State

This repository includes:

- A batched CRT codec with streaming support
- A libp2p transport wrapper
- A network-aware simulation suite with loss, reordering, churn, and retransmission models

## Installation

MRT targets Python 3.11+.

```bash
git clone <repo-url>
cd Modular-Redundant-Transport-MRT-
python3.11 -m venv .venv
. .venv/bin/activate
pip install -e .[dev]
```

Optional acceleration:

```bash
pip install gmpy2
```

## Quickstart

Run the simulation suite:

```bash
python -m sim --network-preset moderate --output sim-report.md
```

Use the codec directly:

```python
from io import BytesIO

from mrt.codec.primes import generate_primes_from_seed
from mrt.codec.stream import decode_stream, encode_stream

payload = b"hello mrt"
moduli = generate_primes_from_seed(b"demo", 5)
shares = list(encode_stream(BytesIO(payload), moduli, block_size=1024))
recovered = b"".join(decode_stream(iter(shares[:3]), moduli, k=3))
```

Run the transport smoke test:

```bash
pytest tests/transport/test_libp2p.py -q
```

## Flow

```mermaid
flowchart LR
    A[Input bytes] --> B[Streaming codec]
    B --> C[Batched CRT shares]
    C --> D[Transport or simulation]
    D --> E[k-of-n recovery]
    E --> F[Recovered bytes]
    C --> G[Network-aware benchmark]
```
