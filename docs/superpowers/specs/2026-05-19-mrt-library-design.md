# MRT Library Design Spec
**Date:** 2026-05-19  
**Status:** Approved  

---

## Overview

`mrt` is a Python library for Modular Redundant Transport — a CRT-based secret sharing scheme for peer-to-peer streaming data distribution. It is structured as three independent layers: codec (pure math), session (transfer lifecycle), and transport (libp2p networking).

The library is designed to be used as a dependency. Callers interact primarily with `mrt.transport` and `mrt.session`; `mrt.codec` is also usable standalone for callers who bring their own networking.

---

## Architecture

```
┌─────────────────────────────────┐
│         Caller / Application    │
└────────────┬────────────────────┘
             │
┌────────────▼────────────────────┐
│   mrt.transport                 │
│   host · protocols · channel    │
│   discovery · wire              │
└────────────┬────────────────────┘
             │  PeerChannel (abstract)
┌────────────▼────────────────────┐
│   mrt.session                   │
│   negotiation · transfer        │
│   membership · events           │
└────────────┬────────────────────┘
             │  encode_block / decode_block
┌────────────▼────────────────────┐
│   mrt.codec                     │
│   primes · encoder · decoder    │
│   stream                        │
└─────────────────────────────────┘
```

Each layer depends only on the layer below it. `mrt.codec` has zero I/O dependencies.

---

## Layer 1: `mrt.codec`

### Purpose
Pure mathematical encode/decode. No I/O, no async. Fully testable in isolation.

### `mrt.codec.primes`
- Generates pairwise-coprime prime moduli from a seed using `SHA-256(seed || counter)` to produce candidates, then Miller-Rabin primality test.
- The same seed always yields the same moduli list — peers agree on moduli by exchanging only the seed.
- Default bit-width: 64-bit. Configurable.

### `mrt.codec.encoder`

```python
@dataclass
class Share:
    mod_idx: int
    residue: int
    block_index: int
    block_length: int          # original byte length of the block
    nonce: bytes | None        # 16 bytes if confidential=True, else None

def encode_block(
    block: bytes,
    moduli: list[int],
    block_index: int,
    confidential: bool = True,
) -> list[Share]: ...
```

- Converts `block` to an integer `M`.
- If `confidential=True`: generates a 16-byte random nonce, XORs it into `M` (bytewise, nonce zero-padded to `len(block)`), encodes `M'` instead of `M`. Nonce is stored in each `Share`.
- Computes `residue = M' % moduli[i]` for each modulus.
- Returns one `Share` per modulus.

### `mrt.codec.decoder`

```python
def decode_block(shares: list[Share], moduli: list[int]) -> bytes: ...
```

- Requires ≥ k distinct `mod_idx` values (caller enforces k).
- Runs Garner's CRT on the selected shares.
- If `share.nonce` is present: XORs the reconstructed bytes with the nonce to recover original `M`.
- Raises `InsufficientShares` if fewer than 2 shares provided.
- Raises `ReconstructionError` if reconstructed integer exceeds `8 * block_length` bits (detects corrupted shares).

### `mrt.codec.stream`

```python
def encode_stream(
    input_stream: IO[bytes],
    moduli: list[int],
    block_size: int = 65536,
    confidential: bool = True,
) -> Iterator[Share]: ...

def decode_stream(
    shares_iter: AsyncIterator[Share],
    moduli: list[int],
    k: int,
    max_buffer: int = 128,
) -> AsyncIterator[bytes]: ...
```

- `encode_stream`: reads `input_stream` in `block_size` chunks, yields `Share` objects.
- `decode_stream`: buffers out-of-order shares per `block_index`, yields reconstructed byte blocks in order once k shares per block are available. Raises `BufferOverflow` if more than `max_buffer` blocks are buffered simultaneously (backpressure signal).

---

## Layer 2: `mrt.session`

### Purpose
Manages the lifecycle of a single transfer. Transport-agnostic — communicates through `PeerChannel` interfaces provided by the transport layer.

### `PeerChannel` (abstract interface)

```python
class PeerChannel(Protocol):
    peer_id: PeerId
    async def send(self, message: bytes) -> None: ...
    async def recv(self) -> bytes: ...
    def on_disconnect(self, callback: Callable[[], None]) -> None: ...
```

`on_disconnect` fires when the underlying transport stream closes or a heartbeat times out.

### `mrt.session.negotiation`

Handshake sequence (initiator → N remote peers):

```
Initiator                          Remote Peer
    │                                   │
    │── Proposal ──────────────────────►│
    │   (N, k, block_size,              │
    │    moduli_seed, confidential)      │
    │                                   │
    │◄─ Accept ─────────────────────────│
    │   (or CounterProposal / Reject)   │
    │                                   │
    │── Commit ────────────────────────►│
    │   (peer_index_map)                │
    │                                   │
    │◄─ Ready ──────────────────────────│
```

- Initiator sends `Proposal` to all candidate peers simultaneously.
- Peers may `Accept`, `CounterProposal` (different k or block_size), or `Reject`.
- On timeout or insufficient acceptors: emits `NegotiationFailed` event, session aborts.
- Initiator sends `Commit` with the final `peer_index_map` (`PeerId → modulus_index`, 0-indexed, unique).
- All peers reply `Ready` before data flows.

### `SessionParams`

```python
@dataclass
class SessionParams:
    transfer_id: bytes          # 16-byte random ID
    N: int
    k: int
    block_size: int
    moduli_seed: bytes
    confidential: bool
    peer_index_map: dict[PeerId, int]

    @cached_property
    def moduli(self) -> list[int]:
        return generate_primes_from_seed(self.moduli_seed, self.N)
```

### `mrt.session.transfer`

```python
class TransferSession:
    async def send(self, input_stream: AsyncIterator[bytes]) -> None: ...
    async def receive(self, output_stream: AsyncWriteStream) -> None: ...
    def subscribe(self, event_type: type[Event], callback: Callable) -> None: ...
```

**Sender side:**
- Reads blocks from `input_stream`, calls `encode_block`, routes each `Share` to the `PeerChannel` of the peer assigned to that `mod_idx`.
- Maintains a sliding window of unacknowledged blocks (configurable size, default 256). Blocks outside the window are eligible for release from memory.
- On `RetransmitRequest(block_index, mod_idx)` from a peer: re-encodes the block from the retained window and resends the share. Retransmission is sender-only in v1.

**Receiver side:**
- Collects shares from all peer channels concurrently.
- Feeds shares to `decode_stream`, writes reconstructed bytes to `output_stream`.
- Sends `RetransmitRequest` when a block is missing after a configurable stall timeout (default 2s).

### `mrt.session.membership`

Tracks live peers. Fires `PeerLeftEvent` when a `PeerChannel.on_disconnect` callback fires.

**v1 policy: `DEGRADE` only.**
- If live peers ≥ k: continue, emit `PeerLeft` warning event.
- If live peers < k: emit `TransferFailed(reason=InsufficientPeers)`, abort session.
- Recommendation: choose k significantly smaller than N (e.g., k=3, N=7) to tolerate multiple drops.

*(REBALANCE policy — pausing and recruiting replacement peers — deferred to v2.)*

### `mrt.session.events`

```python
@dataclass class PeerJoined: peer_id: PeerId
@dataclass class PeerLeft:   peer_id: PeerId; live_count: int
@dataclass class BlockDecoded: block_index: int
@dataclass class TransferComplete: bytes_transferred: int
@dataclass class TransferFailed: reason: Exception
@dataclass class NegotiationFailed: reason: str
```

Event bus is `asyncio.Queue`-based. Subscribe via `session.subscribe(EventType, async_callback)`.

### Error types

| Error | Raised by | Meaning |
|---|---|---|
| `InsufficientShares` | codec | Fewer than 2 shares passed to `decode_block` |
| `ReconstructionError` | codec | CRT result exceeds expected bit length |
| `BufferOverflow` | codec.stream | Out-of-order buffer exceeded `max_buffer` |
| `NegotiationTimeout` | session | Peers did not respond to Proposal within timeout |
| `InsufficientPeers` | session | Live peers dropped below k |
| `RetransmitTimeout` | session | Retransmit request unanswered |

---

## Layer 3: `mrt.transport`

### Purpose
Concrete libp2p implementation of `PeerChannel` and peer discovery. All async (asyncio). Built on `py-libp2p`.

### `mrt.transport.host`

```python
class MRTHost:
    async def start(self, listen_addrs: list[Multiaddr]) -> None: ...
    async def connect(self, peer_id: PeerId, addrs: list[Multiaddr]) -> None: ...
    async def disconnect(self, peer_id: PeerId) -> None: ...
    async def open_channel(self, peer_id: PeerId, protocol: str) -> PeerChannel: ...
    async def stop(self) -> None: ...
```

- Manages libp2p host identity (Ed25519 keypair, persisted to disk).
- Supports TCP and QUIC transports.
- Security: Noise protocol handshake.
- Stream muxer: yamux.

### `mrt.transport.protocols`

Three libp2p protocol IDs, each with a dedicated stream per peer per transfer:

| Protocol ID | Purpose |
|---|---|
| `/mrt/negotiate/1.0.0` | Session negotiation (Proposal, Accept, Commit, Ready) |
| `/mrt/share/1.0.0` | Share delivery (framed `Share` messages) |
| `/mrt/control/1.0.0` | Heartbeat, `RetransmitRequest`, `PeerLeftNotice` |

### `mrt.transport.channel`

Implements `PeerChannel` over a libp2p stream. Uses length-prefixed framing (4-byte big-endian length header). Heartbeat interval: 5s (configurable). Fires `on_disconnect` callbacks on stream close or heartbeat timeout.

### `mrt.transport.wire`

Wire format for a serialized `Share` (little-endian):

```
 0       1       2       3       4       5       6       7
┌───────────────────────────────┬───────────────────────────────┐
│          block_index (4B)     │   version (1B) │  flags (1B)  │
├───────────────────────────────┴───────────────────────────────┤
│   mod_index (2B)  │  block_length (2B)                        │
├───────────────────────────────────────────────────────────────┤
│   nonce (16B, present if flags & 0x01)                        │
├───────────────────────────────────────────────────────────────┤
│   residue_length (4B)  │  residue (variable)                  │
└───────────────────────────────────────────────────────────────┘
```

**Flags byte:**
- `0x01` — confidential (nonce field present)
- `0x02` — retransmit (this share is a retransmission)

**Version byte:** `0x01` for this spec. Future versions may alter the format.

### `mrt.transport.discovery`

```python
class Discovery(Protocol):
    async def find_peers(self, transfer_id: bytes, min_count: int) -> list[PeerInfo]: ...
    async def advertise(self, transfer_id: bytes) -> None: ...
```

Two built-in backends:

**`StaticDiscovery`** — caller provides `list[PeerInfo]` at construction. `find_peers` returns the list as-is. For tests and fixed deployments.

**`KademliaDiscovery`** — advertises under topic `/mrt/transfer/<transfer_id_hex>`. `find_peers` queries the DHT for peers advertising that topic.

---

## Package Layout

```
mrt/
  codec/
    primes.py
    encoder.py
    decoder.py
    stream.py
    errors.py
  session/
    negotiation.py
    transfer.py
    membership.py
    events.py
    params.py
  transport/
    host.py
    protocols.py
    channel.py
    wire.py
    discovery.py
  py.typed
```

---

## Non-Goals (v1)

- REBALANCE membership policy (deferred to v2)
- Peer-assisted retransmission (sender-only in v1)
- WebRTC or non-libp2p transports
- Homomorphic operations over shares
- Persistent transfer resume across process restart
