# Subduction Protocol Design

This directory contains protocol design documents for Subduction.

## Documents

| Document                          | Purpose                                      |
|-----------------------------------|----------------------------------------------|
| [`assumptions`](./assumptions.md) | Protocol assumptions and invariants          |
| [`dialers`](./dialers.md)          | Managed outbound connections, retries, and bounded startup and recovery windows |
| [`ephemeral`](./ephemeral.md)     | Best-effort pub/sub for transient signals (cursors, presence, etc.) |
| [`handshake`](./handshake.md)     | Mutual authentication via Ed25519 signatures |
| [`minimized_tree_store`](./minimized_tree_store.md) | Caching built trees, and sharing that cache between nodes |
| [`protocol`](./protocol.md)       | Binary format, serialization, cryptographic choices |
| [`security/`](./security/)        | Threat model and security rationale          |
| [`sedimentree`](./sedimentree.md) | Depth-based data partitioning scheme         |
| [`sync/`](./sync/)                | Sync protocol overview and comparison        |

## Protocol Layers

```mermaid
block-beta
    columns 1
    Application
    Sync["Sync<br/>(Batch + Incremental)"]
    Connection["Connection<br/>(Typed Messages)"]
    Transport["Transport<br/>(Byte-oriented: Handshake · Policy)"]
    Backend["Backend<br/>(WebSocket · HTTP Long-Poll · Iroh/QUIC)"]
```

### Transport Stack

```
Backend (one impl per transport)
  └── Transport             send_bytes / recv_bytes / disconnect
       └── MessageTransport<T>    Connection<K, M>  (typed encode/decode)
```

Request-response multiplexing (correlating `BatchSyncRequest` →
`BatchSyncResponse`) is handled by [`ManagedConnection`] in the
`Subduction` listen loop, _not_ the transport layer. Transports only
need to implement `send_bytes`/`recv_bytes`/`disconnect`.

[`ManagedConnection`]: ../subduction_core/src/connection/managed.rs

## Typical Flow

```mermaid
sequenceDiagram
    participant A as Peer A
    participant B as Peer B

    Note over A,B: 1. Handshake (over Transport)
    A->>B: Signed<Challenge>
    B->>A: Signed<Response>
    Note over A,B: Identities established

    Note over A,B: 2. Initial Sync + Subscribe (Batch)
    A->>B: BatchSyncRequest { fingerprint_summary, subscribe: true }
    B->>A: BatchSyncResponse { diff }
    Note over A,B: States reconciled via fingerprint diffing, A subscribed

    Note over A,B: 3. Ongoing Sync (Incremental)
    A->>B: LooseCommit { commit, blob }
    Note over B: Forward to subscribed peers
    Note over A,B: Real-time updates
```

## Design Principles

- **no_std compatible** — Core protocol logic works without std
- **Transport agnostic** — All messages use canonical binary format, transport is pluggable
- **Policy separation** — Authentication (handshake) is separate from authorization (policy)
- **Subscription-based** — Updates forwarded only to subscribed and authorized peers
- **Content addressed** — All data identified by BLAKE3 hash
- **Idempotent** — Receiving the same data twice is safe
