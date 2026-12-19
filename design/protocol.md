# Protocol Design

This document describes the binary format and cryptographic choices for Subduction.

## Binary Format

All Subduction messages use a custom canonical binary codec:

| Category            | Examples                                                |
|---------------------|---------------------------------------------------------|
| **Signed payloads** | `LooseCommit`, `Fragment`, `Challenge`, `Response`      |
| **Sync messages**   | `BatchSyncRequest`, `BatchSyncResponse`, `HeadsUpdate`  |

The codec is designed for:
- **Determinism** — Required for signature verification
- **Compactness** — No field names, minimal overhead
- **Simplicity** — No CBOR/MessagePack edge cases or implementation variance
- **Predictability** — Fixed field order, big-endian integers

### Signed Payload Format

All signed payloads use a canonical binary format:

```
┌───────────────────────── Payload ─────────────────────────┬── Seal ──┐
╔════════╦══════════╦═══════════════════════════════════════╦══════════╗
║ Schema ║ IssuerVK ║         Type-Specific Fields          ║   Sig    ║
║   4B   ║   32B    ║             (variable)                ║   64B    ║
╚════════╩══════════╩═══════════════════════════════════════╩══════════╝
```

| Field         | Size     | Purpose                                    |
|---------------|----------|--------------------------------------------|
| **Schema**    | 4 bytes  | Type and version identifier (see below)    |
| **IssuerVK**  | 32 bytes | Ed25519 verifying key of the signer        |
| **Fields**    | variable | Type-specific data (see [Serialization])   |
| **Signature** | 64 bytes | Ed25519 signature over bytes `[0..len-64]` |

The signature covers _everything before it_ — schema, issuer, and all fields.

### Schema Header

The 4-byte schema header identifies the payload type and version:

```
╔═════════════════╦═══════════╦═════════╗
║     Prefix      ║   Type    ║ Version ║
║     2 bytes     ║   1 byte  ║ 1 byte  ║
╚═════════════════╩═══════════╩═════════╝
```

| Prefix           | Namespace                                     |
|------------------|-----------------------------------------------|
| `ST` (0x53 0x54) | Sedimentree types (`LooseCommit`, `Fragment`) |
| `SU` (0x53 0x55) | Subduction types (`Challenge`, `Response`)    |

The type byte identifies the specific type within the namespace.
The version byte enables forward-compatible evolution per type.

**Validation:** Decoders reject messages with unknown prefixes or unsupported versions.

[Serialization]: #serialization

## Cryptographic Choices

### Ed25519 Signatures

All signatures in Subduction use [Ed25519 (RFC 8032)](https://www.rfc-editor.org/rfc/rfc8032.html), a fixed choice rather than algorithm negotiation.

**Why Ed25519?**

| Property              | Benefit                                         |
|-----------------------|-------------------------------------------------|
| **Fast verification** | 71,000 signatures/sec on modern hardware        |
| **Small signatures**  | 64 bytes                                        |
| **Small keys**        | 32 bytes (public), 32 bytes (private)           |
| **Deterministic**     | Same message always produces same signature     |
| **Secure**            | No known practical attacks; conservative design |
| **Wide support**      | Available in all major languages and HSMs       |

**Why fixed algorithm (no negotiation)?**

- **Simplicity** — No downgrade attacks, no algorithm confusion
- **Security** — Eliminates entire class of negotiation vulnerabilities
- **Predictability** — All implementations behave identically
- **Future-proofing via versioning** — If Ed25519 is broken, bump protocol version

This follows the ["Cryptographic Doom Principle"](https://moxie.org/2011/12/13/the-cryptographic-doom-principle.html), which states that cryptographic data must be authenticated and verified before it is decrypted or otherwise processed—in short, verify _before_ processing. With a fixed algorithm, verification is unambiguous.

### Key Derivation

Peer identity (`PeerId`) is derived from the Ed25519 verifying key:

```
PeerId = verifying_key_bytes  // 32 bytes, no hashing
```

Direct use of the key bytes (rather than hashing) means:

- **Reversible** — Given a `PeerId`, you can verify signatures directly
- **Compact** — No additional storage for derived IDs
- **Simple** — No hash function dependencies for identity

### SipHash-2-4 Fingerprints

Batch sync uses [SipHash-2-4](https://www.aumasson.jp/siphash/siphash.pdf) for compact set reconciliation. Instead of exchanging full 32-byte BLAKE3 digests to determine what each peer has, peers exchange 8-byte keyed hashes (fingerprints) with a random per-request seed.

| Property    | Value                                         |
|-------------|-----------------------------------------------|
| Output size | 8 bytes (u64)                                 |
| Key size    | 16 bytes (two u64s)                           |
| Security    | PRF (pseudorandom function) under 128-bit key |
| Speed       | ~50-100ns per item on Wasm (no SIMD required) |

**Why SipHash over BLAKE3 for reconciliation?**

|                    | SipHash-2-4         | BLAKE3 keyed             |
|--------------------|---------------------|--------------------------|
| **Purpose**        | Keyed short hashing | Cryptographic MAC        |
| **Output**         | Native u64          | 32 bytes (must truncate) |
| **Speed (Wasm)**   | Baseline            | 5-10x slower             |
| **Speed (native)** | Baseline            | 3-5x slower              |

At 1200 items per sync request, the server must hash every local item per incoming request. SipHash keeps this fast even on constrained runtimes.

**Why SipHash-2-4 over SipHash-1-3?**

SipHash-2-4 is the conservative original parameterization with proven PRF security. SipHash-1-3 has weaker security margins, designed primarily for hash table DoS resistance. Since the seed travels over the wire (attacker sees it), the stronger guarantees of 2-4 matter. The ~40% speed difference is negligible compared to the 3-10x win over BLAKE3.

See [batch sync](./sync/batch.md) for how fingerprints are used in the protocol.

### Content Addressing

All content is addressed by [BLAKE3](https://github.com/BLAKE3-team/BLAKE3) hash:

| Property       | Value                        |
|----------------|------------------------------|
| Output size    | 32 bytes                     |
| Speed          | ~3 GB/s on modern CPUs       |
| Security       | 128-bit collision resistance |
| Parallelizable | Yes (tree structure)         |

BLAKE3 was chosen over SHA-256 for performance and over BLAKE2 for simplicity (single function, no variants).

## Message Types

### Handshake Messages

```rust
enum HandshakeMessage {
    SignedChallenge(Signed<Challenge>),
    SignedResponse(Signed<Response>),
    Rejection(Rejection),  // Unsigned
}
```

See [`handshake.md`](./handshake.md) for details.

### Sync Messages

```rust
enum Message {
    LooseCommit { id, commit, blob },
    Fragment { id, fragment, blob },
    BatchSyncRequest(BatchSyncRequest),
    BatchSyncResponse(BatchSyncResponse),
    RemoveSubscriptions(RemoveSubscriptions),
}
```

See [`sync/`](./sync/) for details. Batch sync uses [fingerprint-based reconciliation](./sync/batch.md#fingerprint-based-reconciliation) for compact set diffing.

## Serialization

Signed payloads (`LooseCommit`, `Fragment`, `Challenge`, `Response`) use a custom canonical binary codec defined in `sedimentree_core::codec`. This section documents the encoding rules.

### Design Goals

| Goal              | Rationale                                                            |
|-------------------|----------------------------------------------------------------------|
| **Deterministic** | Identical payloads produce identical bytes — required for signatures |
| **Compact**       | No field names, no type tags for primitives                          |
| **Verifiable**    | Schema header enables type checking before parsing                   |
| **Versionable**   | Per-type version byte allows independent evolution                   |
| **`no_std`**      | Compatible with `no_std` + `alloc` environments                      |

### Codec Traits

```rust
/// Type identity for schema validation.
trait Schema {
    /// 4-byte header: [prefix0, prefix1, type_byte, version].
    const SCHEMA: [u8; 4];
}

/// Encode to canonical bytes (any serializable type).
trait Encode {
    fn encode(&self) -> Vec<u8>;
    fn encoded_size(&self) -> usize;
}

/// Encode fields for schema-prefixed signed messages.
trait EncodeFields: Schema {
    fn encode_fields(&self, buf: &mut Vec<u8>);
    fn fields_size(&self) -> usize;
}

// Blanket impl: Schema + EncodeFields → Encode
impl<T: Schema + EncodeFields> Encode for T { /* schema + fields */ }

/// Decode from canonical bytes.
trait Decode: Schema + Sized {
    const MIN_SIZE: usize;
    fn try_decode_fields(buf: &[u8]) -> Result<Self, DecodeError>;
}
```

**Trait design:**
- `Encode` is the simple trait for any serializable type (e.g., `Blob`)
- `EncodeFields` is for signed messages that need a schema prefix
- The blanket impl gives `Encode` to all `Schema + EncodeFields` types automatically
- `Signed<T>` requires `T: Schema + EncodeFields + Decode`

### Scope Binding

`LooseCommit` and `Fragment` embed their `SedimentreeId` directly as a field. This ID is included in the signed bytes, preventing data from being uploaded to the wrong document — the signature verification would fail if the `SedimentreeId` in the payload doesn't match the intended destination.

| Type          | Binding                                      |
|---------------|----------------------------------------------|
| `LooseCommit` | Contains `sedimentree_id` field              |
| `Fragment`    | Contains `sedimentree_id` field              |
| `Challenge`   | Self-contained (includes audience and nonce) |
| `Response`    | Self-contained (includes challenge digest)   |

### Primitive Encoding

All multi-byte integers are **big-endian** (network byte order):

| Type      | Encoding                                                          |
|-----------|-------------------------------------------------------------------|
| `u8`      | 1 byte                                                            |
| `u16`     | 2 bytes, big-endian                                               |
| `u32`     | 4 bytes, big-endian                                               |
| `u64`     | 8 bytes, big-endian                                               |
| `bijou64` | 1–9 bytes, bijective variable-length ([spec](https://github.com/inkandswitch/bijou/blob/main/specs/bijou64.md)) |
| `[u8; N]` | N bytes, raw                                                      |

### Array Encoding

Variable-length arrays are encoded as:

```
╔═══════════╦═══════════╦═══════════╦═════╗
║  Count    ║  Item 0   ║  Item 1   ║ ... ║
║  2 bytes  ║  N bytes  ║  N bytes  ║     ║
╚═══════════╩═══════════╩═══════════╩═════╝
```

**Invariants:**
- Count is u16 big-endian (max 65,535 items)
- Items must be **sorted ascending** by their byte representation
- No duplicate items allowed
- Decoders reject unsorted or duplicate arrays

Sorted arrays enable:
- O(log n) lookups without additional indexing
- Deterministic encoding (no ordering ambiguity)
- Efficient set operations during sync

### Error Handling

Decoding returns structured errors with context:

| Error              | Meaning                                                       |
|--------------------|---------------------------------------------------------------|
| `BufferTooShort`   | Not enough bytes to read a primitive                          |
| `InvalidSchema`    | Schema header doesn't match expected type                     |
| `UnsortedArray`    | Array elements not in ascending order                         |
| `InvalidEnumTag`   | Unknown discriminant value                                    |
| `SizeMismatch`     | Declared size doesn't match actual data                       |
| `Bijou64`          | `bijou64` decode failed (buffer too short or tier 8 overflow) |
| `BlobTooLarge`     | Blob exceeds maximum allowed size                             |
| `ArrayTooLarge`    | Too many elements in array                                    |
| `DuplicateElement` | Array contains duplicates                                     |

All error types implement `#[from]` for ergonomic `?` propagation.

### Sync Message Envelope

Sync messages use a framing envelope:

```
╔════════╦══════════╦═════╦═════════════════════╗
║ Schema ║   Size   ║ Tag ║      Payload        ║
║   4B   ║    4B    ║ 1B  ║     (variable)      ║
╚════════╩══════════╩═════╩═════════════════════╝
```

| Field   | Purpose                                                |
|---------|--------------------------------------------------------|
| Schema  | `SUM\x00` — Subduction Message envelope identity       |
| Size    | Total message size in bytes (big-endian u32)           |
| Tag     | Message type discriminant                              |
| Payload | Type-specific fields using the same primitive encoding |

Unlike signed payloads, sync messages are not signed — they're authenticated by the connection layer (handshake establishes peer identity).

## Message Size Limits

Each transport enforces a maximum size (default **50 MiB**) on the messages it receives. A message over the limit is rejected at the transport layer before deserialization. The limit is configurable per transport, and the CLI's `--max-message-size` sets all three:

| Transport      | Default                                                              | Over the limit                                |
|----------------|----------------------------------------------------------------------|-----------------------------------------------|
| WebSocket      | `DEFAULT_MAX_MESSAGE_SIZE` (50 MiB)                                  | Connection closed with code 1009              |
| HTTP long-poll | `DEFAULT_MAX_BODY_SIZE` (50 MiB)                                     | Request answered with `413 Payload Too Large` |
| Iroh/QUIC      | `DEFAULT_MAX_FRAME_SIZE` (50 MiB, checked against the length prefix) | Connection closed with code 1009              |

Peers do not negotiate the limit, and no transport checks outbound messages against it (iroh only checks that a frame fits its 4-byte length prefix). A message larger than the receiver's limit is rejected by the receiver, so every peer on a path needs a limit at least as large as the largest message it will be sent.

Handshake messages arrive before the peer is authenticated, so iroh and long-poll read them under the fixed `handshake::MAX_MESSAGE_SIZE` (64 KiB) instead of the configured limit. WebSocket fixes its limit when the socket is upgraded, so an accepting server instead caps the bytes read before the handshake completes at `HANDSHAKE_READ_BUDGET` (twice `handshake::MAX_MESSAGE_SIZE`, to cover the upgrade request), lifting the cap once the peer is authenticated. A dialing client does not, since the server may start sending as soon as it has answered. An oversized handshake message fails the handshake rather than closing with 1009: iroh and WebSocket drop the connection, and long-poll answers `413 Payload Too Large`.

> [!WARNING]
> The long-poll _client_ does not limit response bodies yet. It trusts the server it connects to: a hostile server can answer `POST /lp/recv` with a body large enough to exhaust the client's memory.

## Signed Payload Formats

### LooseCommit

Schema: `STC\x00` (Sedimentree Commit, version 0)

```
╔════════╦══════════╦═══════════════╦════════════╦═══════════╦══════════╦═════════════╦═══════════╗
║ Schema ║ IssuerVK ║ SedimentreeId ║ BlobDigest ║ ParentCnt ║ BlobSize ║  Parents... ║ Signature ║
║   4B   ║   32B    ║      32B      ║    32B     ║    1B     ║  1-9B    ║   N × 32B   ║    64B    ║
╚════════╩══════════╩═══════════════╩════════════╩═══════════╩══════════╩═════════════╩═══════════╝
```

| Field         | Size         | Description                                                                                           |
|---------------|--------------|-------------------------------------------------------------------------------------------------------|
| Schema        | 4 bytes      | `STC\x00`                                                                                             |
| IssuerVK      | 32 bytes     | Ed25519 verifying key of the signer                                                                   |
| SedimentreeId | 32 bytes     | Document identifier (binds commit to document)                                                        |
| BlobDigest    | 32 bytes     | BLAKE3 hash of the blob content                                                                       |
| ParentCnt     | 1 byte       | Number of parent commits (max 255, sufficient for realistic workloads)                                |
| BlobSize      | 1–9 bytes    | Size of blob in bytes ([`bijou64`](https://github.com/inkandswitch/bijou/blob/HEAD/specs/bijou64.md)) |
| Parents       | N × 32 bytes | Parent commit digests, **sorted ascending**                                                           |
| Signature     | 64 bytes     | Ed25519 signature over bytes `[0..len-64]`                                                            |

**Minimum size:** 166 bytes (0 parents)

### Fragment

Schema: `STF\x00` (Sedimentree Fragment, version 0)

```
╔════════╦══════════╦═══════════════╦══════╦════════════╦══════════╦═════════╦══════════╦═══════════╦═════════════╦═══════════╗
║ Schema ║ IssuerVK ║ SedimentreeId ║ Head ║ BlobDigest ║ BndryCnt ║ CkptCnt ║ BlobSize ║ Boundary  ║ Checkpoints ║ Signature ║
║   4B   ║   32B    ║      32B      ║ 32B  ║    32B     ║    1B    ║   2B    ║  1-9B    ║  N × 32B  ║   M × 12B   ║    64B    ║
╚════════╩══════════╩═══════════════╩══════╩════════════╩══════════╩═════════╩══════════╩═══════════╩═════════════╩═══════════╝
```

| Field         | Size         | Description                                                                                           |
|---------------|--------------|-------------------------------------------------------------------------------------------------------|
| Schema        | 4 bytes      | `STF\x00`                                                                                             |
| IssuerVK      | 32 bytes     | Ed25519 verifying key of the signer                                                                   |
| SedimentreeId | 32 bytes     | Document identifier (binds fragment to document)                                                      |
| Head          | 32 bytes     | Digest of the head commit                                                                             |
| BlobDigest    | 32 bytes     | BLAKE3 hash of the fragment blob                                                                      |
| BndryCnt      | 1 byte       | Number of boundary commits (0-255)                                                                    |
| CkptCnt       | 2 bytes      | Number of checkpoints (big-endian u16, 0-65535)                                                       |
| BlobSize      | 1–9 bytes    | Size of blob in bytes ([`bijou64`](https://github.com/inkandswitch/bijou/blob/HEAD/specs/bijou64.md)) |
| Boundary      | N × 32 bytes | Boundary commit digests, **sorted ascending**                                                         |
| Checkpoints   | M × 12 bytes | Truncated CommitId bytes (96-bit), **sorted ascending**                                               |
| Signature     | 64 bytes     | Ed25519 signature over bytes `[0..len-64]`                                                            |

**Minimum size:** 200 bytes (0 boundary, 0 checkpoints)

### Handshake Envelope

All handshake messages use a shared `SUH\x00` envelope, followed by a
1-byte variant tag and the variant payload:

```
╔════════╦═════╦═══════════════╗
║ Schema ║ Tag ║    Payload    ║
║  SUH\0 ║ 1B  ║   (variant)   ║
║  (4B)  ║     ║               ║
╚════════╩═════╩═══════════════╝
```

| Tag    | Variant              | Payload               |
|--------|----------------------|-----------------------|
| `0x00` | `Signed<Challenge>`  | 157 bytes (see below) |
| `0x01` | `Signed<Response>`   | 140 bytes (see below) |
| `0x02` | `Rejection`          | 9 bytes (see below)   |

### Challenge (Tag 0x00)

Inner schema: `SUH\x00` (Subduction Handshake Challenge, version 0)

The inner `Signed<Challenge>` payload is self-contained with its own schema
header (covered by the Ed25519 signature):

```
╔════════╦══════════╦══════════╦═══════════╦═══════╦═══════════╗
║ Schema ║ IssuerVK ║ Audience ║ Timestamp ║ Nonce ║ Signature ║
║   4B   ║   32B    ║   33B    ║    8B     ║  16B  ║    64B    ║
╚════════╩══════════╩══════════╩═══════════╩═══════╩═══════════╝
```

| Field | Size | Description |
|-------|------|-------------|
| Schema | 4 bytes | `SUH\x00` |
| IssuerVK | 32 bytes | Ed25519 verifying key of the initiator |
| Audience | 33 bytes | `0x00` + PeerId (33B) or `0x01` + DiscoveryId (33B) |
| Timestamp | 8 bytes | Unix seconds (big-endian u64) |
| Nonce | 16 bytes | Random 128-bit value |
| Signature | 64 bytes | Ed25519 signature |

**Inner payload size:** 157 bytes / **Total on wire:** 162 bytes (5B envelope + 157B payload)

### Response (Tag 0x01)

Inner schema: `SUR\x00` (Subduction Response, version 0)

```
╔════════╦══════════╦═════════════════╦═════════════════╦═══════════╗
║ Schema ║ IssuerVK ║ ChallengeDigest ║ ServerTimestamp ║ Signature ║
║   4B   ║   32B    ║       32B       ║       8B        ║    64B    ║
╚════════╩══════════╩═════════════════╩═════════════════╩═══════════╝
```

| Field | Size | Description |
|-------|------|-------------|
| Schema | 4 bytes | `SUR\x00` |
| IssuerVK | 32 bytes | Ed25519 verifying key of the responder |
| ChallengeDigest | 32 bytes | BLAKE3 hash of the challenge bytes |
| ServerTimestamp | 8 bytes | Responder's current Unix seconds |
| Signature | 64 bytes | Ed25519 signature |

**Inner payload size:** 140 bytes / **Total on wire:** 145 bytes (5B envelope + 140B payload)

### Rejection (Tag 0x02)

Unsigned — no schema or signature. The payload follows directly after the
envelope tag byte:

```
╔════════╦═════════════════════╗
║ Reason ║   ServerTimestamp   ║
║   1B   ║         8B          ║
╚════════╩═════════════════════╝
```

| Field | Size | Description |
|-------|------|-------------|
| Reason | 1 byte | `0x00` ClockDrift, `0x01` InvalidAudience, `0x02` ReplayedNonce, `0x03` InvalidSignature |
| ServerTimestamp | 8 bytes | Responder's Unix seconds (informational only, unsigned) |

**Payload size:** 9 bytes / **Total on wire:** 14 bytes (5B envelope + 9B payload)

## Sync Message Formats

All sync messages use the envelope format with schema `SUM\x00`:

```
╔════════╦══════════╦═════╦════════════╗
║ Schema ║   Size   ║ Tag ║  Payload   ║
║   4B   ║    4B    ║ 1B  ║ (variable) ║
╚════════╩══════════╩═════╩════════════╝
```

### Message Tags

| Tag    | Message Type                   |
|--------|--------------------------------|
| `0x00` | LooseCommit                    |
| `0x01` | Fragment                       |
| `0x02` | _(retired: was BlobsRequest)_  |
| `0x03` | _(retired: was BlobsResponse)_ |
| `0x04` | BatchSyncRequest               |
| `0x05` | BatchSyncResponse              |
| `0x06` | RemoveSubscriptions            |
| `0x07` | DataRequestRejected            |
| `0x08` | HeadsUpdate                    |

Tags `0x02`/`0x03` once carried an explicit blob-pull request/response. That
mechanism was removed — blobs travel inline with their `LooseCommit` /
`Fragment` data messages during normal sync — and the tag values are left
unused so the remaining tags stay stable.

### LooseCommit Message (Tag 0x00)

```
╔═══════════════╦═════════════════════╦═════════╦══════════╗
║ SedimentreeId ║ Signed<LooseCommit> ║ BlobLen ║   Blob   ║
║      32B      ║       variable      ║ 1-9B    ║ variable ║
╚═══════════════╩═════════════════════╩═════════╩══════════╝
```

BlobLen is encoded as [`bijou64`](https://github.com/inkandswitch/bijou/blob/HEAD/specs/bijou64.md).

### Fragment Message (Tag 0x01)

```
╔═══════════════╦══════════════════╦═════════╦══════════╗
║ SedimentreeId ║ Signed<Fragment> ║ BlobLen ║   Blob   ║
║      32B      ║     variable     ║ 1-9B    ║ variable ║
╚═══════════════╩══════════════════╩═════════╩══════════╝
```

BlobLen is encoded as [`bijou64`](https://github.com/inkandswitch/bijou/blob/HEAD/specs/bijou64.md).

### BatchSyncRequest (Tag 0x04)

```
╔═══════════════╦═══════════╦════════╦══════╦═════════════════════╦════════════════════════════╗
║ SedimentreeId ║ RequestId ║ Subscr ║ Seed ║ CommitFPs + FragFPs ║       Fingerprints...      ║
║      32B      ║    40B    ║   1B   ║ 16B  ║       2B + 2B       ║ (CommitCnt + FragCnt) × 8B ║
╚═══════════════╩═══════════╩════════╩══════╩═════════════════════╩════════════════════════════╝
```

| Field | Size | Description |
|-------|------|-------------|
| SedimentreeId | 32 bytes | Document to sync |
| RequestId | 40 bytes | PeerId (32B) + nonce (8B) |
| Subscribe | 1 byte | `0x00` = false, `0x01` = true |
| Seed | 16 bytes | SipHash key (key0: 8B, key1: 8B) |
| CommitFPCount | 2 bytes | Number of commit fingerprints |
| FragFPCount | 2 bytes | Number of fragment fingerprints |
| CommitFPs | N × 8 bytes | Commit fingerprints (SipHash-2-4 output) |
| FragFPs | M × 8 bytes | Fragment fingerprints |

### BatchSyncResponse (Tag 0x05)

```
╔═══════════╦═══════════════╦═══════════╦════════════════╗
║ RequestId ║ SedimentreeId ║ ResultTag ║ Result Payload ║
║    40B    ║      32B      ║    1B     ║    variable    ║
╚═══════════╩═══════════════╩═══════════╩════════════════╝
```

**Result Tags:**
| Tag    | Result                   |
|--------|--------------------------|
| `0x00` | OK (includes `SyncDiff`) |
| `0x01` | NotFound                 |
| `0x02` | Unauthorized             |

**`SyncDiff` (for OK result):**

```
╔═══════════╦═════════╦════════════╦══════════╦═══════════════════════════════════════════════════════════════════╗
║ CommitCnt ║ FragCnt ║ ReqCommits ║ ReqFrags ║ MissingCommits + MissingFrags + RequestedCommitFPs + RequestedFragFPs ║
║    2B     ║   2B    ║     2B     ║    2B    ║                           variable                                ║
╚═══════════╩═════════╩════════════╩══════════╩═══════════════════════════════════════════════════════════════════╝
```

Each missing commit/fragment is: `Signed<T>` (variable) + BlobLen (`bijou64`) + Blob (variable)

Requested fingerprints are 8 bytes each.

### RemoveSubscriptions (Tag 0x06)

```
╔═══════╦════════════════════╗
║ Count ║ SedimentreeIds...  ║
║  2B   ║      N × 32B       ║
╚═══════╩════════════════════╝
```

### DataRequestRejected (Tag 0x07)

```
╔═══════════════╗
║ SedimentreeId ║
║      32B      ║
╚═══════════════╝
```

## Future Considerations

### Post-Quantum Migration

Ed25519 is not post-quantum secure. Migration options:

1. **Hybrid signatures** — Ed25519 + ML-DSA (future version)
2. **Protocol version bump** — Switch to pure post-quantum when practical

The version byte enables either approach without breaking existing deployments.

### Algorithm Agility

To keep the protocol simple and with a smaller security surface area, we avoid algorithmic agility.

## Implementation Notes

### Signer Abstraction

The `Signer` trait abstracts key management:

```rust
trait Signer<K: FutureKind> {
    fn sign(&self, message: &[u8]) -> K::Future<'_, Signature>;
    fn verifying_key(&self) -> VerifyingKey;
}
```

Implementations include:

- **MemorySigner** — In-memory keys for testing/development
- **WebCryptoSigner** — Browser WebCrypto API for Wasm
- **HSM signers** — Hardware security modules (future)

### Canonical Binary Codec

Signed payloads use a custom codec (not CBOR) to guarantee determinism:

- Fixed field order defined by `EncodeFields` implementation
- Big-endian integers (no smallest-encoding ambiguity)
- [`bijou64`](https://github.com/inkandswitch/bijou/blob/HEAD/specs/bijou64.md) for blob size fields (canonical by construction — bijective encoding eliminates overlong forms structurally)
- Sorted arrays with no duplicates
- No optional fields or default values

See [Serialization](#serialization) for the full specification.
