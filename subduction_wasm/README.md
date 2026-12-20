# Subduction Wasm bindings

> [!WARNING]
> This is an early release preview. It has a very unstable API. No guarantees are given. DO NOT use for production use cases at this time. USE AT YOUR OWN RISK.

## Plain-object API

`Subduction` is the only public library class. IDs, digests, and topics are
64-character hex strings; checkpoint prefixes are 24-character hex strings.
Input accepts either case, without `0x`; output is always lowercase. Blobs and
signed envelopes remain `Uint8Array`. Metadata, sync results, and stream events
are recursively plain objects and need no `.free()` calls.

```javascript
import {
  Subduction, createMemorySigner, createMemoryStorage,
} from "@automerge/subduction";

const node = new Subduction({
  signer: createMemorySigner(),
  storage: createMemoryStorage(),
});
try {
  await node.add(treeId, {
    commits: [{ head: commitHash, parents: parentHashes, blob: changeBytes }],
  });
  const results = await node.syncWithAllPeers(treeId, { subscribe: true });
  for (const [peerId, result] of Object.entries(results)) {
    console.log(peerId, result.success, result.stats);
  }
} finally {
  try { await node.close(); } finally { node.free(); }
}
```

Data arguments are synchronously decoded/copied into owned Rust values before
asynchronous work is scheduled. Callers may reuse or mutate their objects and
ordinary buffers once a method returns. Inputs are neither consumed nor detached;
freezing is optional. Shared-memory payloads are rejected. Outputs own independent
JS memory and remain usable after shutdown. Services (storage, signers, policies,
transports, callbacks, and cancellation signals) remain live interfaces.

### Managed outbound connections

Use `node.dial(dialer, options)` when the node should own connecting and
reconnecting. Supply a `connect(signal)` function that opens a fresh
structural `Transport` for one attempt. The node runs the handshake, registers
the authenticated peer, and optionally calls the dialer again using `retry`.
The dialer should honour cancellation and reject if it could not open the wire.

```javascript
const server = node.dial({
  // openTransport is supplied by the application, not by Subduction.
  connect: signal => openTransport(url, signal),
}, {
  audience: { serviceName: new URL(url).host },
  retry: { initialDelayMilliseconds: 250, maxDelayMilliseconds: 5_000 },
  attemptTimeoutMilliseconds: 10_000,
  settleAfterMilliseconds: 15_000,
});

const unsubscribe = server.subscribe(status => console.log(status));
// On a browser `online` event, for example:
server.retryNow();
// When the connection is no longer wanted:
unsubscribe();
await server.close();
```

`dial()` admits the attempt before returning. Submit any startup dials before
performing discovery-sensitive work. `settleAfterMilliseconds` caps how long this logical
connection counts as pending during startup or recovery, including
backoff; expiry does not stop retries. The status flag
`blocksLookupSettlement` reports whether the window is open.
A handle's `close()` waits for disconnects it owns; its attempt timeout does not
abandon transport cleanup. A custom transport must finish disconnecting.
If you already have an open transport, use `connectTransport()` or
`acceptTransport()` instead.

The node notices a dead wire when `recvBytes()` rejects or when the transport
calls the node's `onDisconnect` listener, so a custom transport must do at least
one. `onDisconnect` adds a listener: keep every listener, call each once, and
call one added after the loss right away. Return a new transport from each
`connect` call; returning one the node already holds closes the dial.

A discovery dial (`audience: { serviceName }`) pins the first peer it
authenticates. If the service later presents a different key, the dial closes
with `handshake rejected: InvalidAudience`; close it and dial again to accept
the new peer. The `rediscoverOnReconnect` option has been removed.

### Local writes

`add(id, { commits, fragments })` accepts raw records or built metadata with blobs and returns after local persistence. An empty batch is a no-op, but any key other than `commits` and `fragments` is rejected, so a record passed without its `{ commits: [record] }` wrapper fails instead of storing nothing.

`{ sync: "forward" }` schedules a best-effort push to existing authorized subscribers. Use an explicit sync to reach other peers or get per-peer results. A forwarded commit whose parent was written `localOnly` reaches subscribers without that parent; they hold two heads until an explicit sync fills the gap.

`commitDepth(head)` identifies fragment boundaries: a depth above zero marks one.

A rejected `add` is not proof that nothing was written. `close()` during a pending write rejects it with `SubductionClosedError` even if the records were already persisted, and a storage backend that is not transactional can persist part of a batch before failing. Adding the same records again is safe.

### Randomness

A node draws every random value it needs (handshake nonces, fingerprint seeds, request ids, hash keys) from one source, `crypto.getRandomValues` by default. On a runtime without Web Crypto, such as React Native without a polyfill, pass your own as the `entropySource` option: a function that fills the `Uint8Array` it is given, synchronously. Pass a seeded one to make a test reproducible. The node calls it once at construction to check it, and rejects a function that throws, returns a promise, or leaves the array zeroed.

### Watching document synchronization

`loadAndWatch(id, { signal })` replays local data, emits `storageChecked`, and
continues delivering stored items and peer-sync progress. Its `peerStates` event
is a **complete replacement snapshot**, initially emitted even with no peers.
Opening the watch starts the local scan. Peer rounds proceed even when the iterator
is not polled; a slow reader may skip intermediate peer-state transitions:

```typescript
for await (const event of node.loadAndWatch(treeId, { signal })) {
  if (event.type === "peerStates") {
    const peers = event.peers; // Replace the previous snapshot; no merging needed.
    const allSynced = peers.every(p => p.status.state === "synced");
    const finishedTrying = peers.every(p => p.status.state !== "syncing");
    console.log({ peers, allSynced, finishedTrying });
  }
  // Handle commit/fragment data, storageChecked, and rescanRequired as usual.
}
```

Each entry is `{ peerId, status: { state } }`, sorted by peer ID:

- `syncing`: an attempt remains pending and no current connection has synced.
- `synced`: a round completed accepted local processing, including an empty
  response or an explicit missing-document response.
- `unavailable`: no attempt remains pending or synced, and an attempt failed or
  was refused remotely.
- `excluded`: local document policy excluded every current connection.

Accepted data and any required recovery replay precede the snapshot that marks a
peer `synced`. Disconnects remove entries; reconnects start fresh sync attempts.
Multiple connections produce one entry per peer, and one synced current connection
covers that peer even if another connection is stalled. Later pushes do not restart a
sync attempt. Policy changes alone do not trigger new attempts.

Snapshots describe the loader's observations, not instantaneous network-wide
state or completion of upstream forwarding. An empty peer list makes both
predicates true; it does not establish document absence. There is no built-in
peer deadline: timeouts/cancellation and interpreting the document contents are
consumer responsibilities.

### Connection teardown

Use `await node.close()` to shut down. It stops admission and waits for teardown;
no preliminary `disconnectAll()` call is needed or supported. To remove links
to one peer while keeping the node usable, call `await node.disconnectFromPeer(peerId)`.

### Migration from wrapper classes

This is a breaking API change; there is no implicit legacy-wrapper conversion.

| Previously | Now |
| --- | --- |
| `PeerId`, `CommitId`, `SedimentreeId`, `Digest`, `Topic` constructors | Hex strings |
| `Checkpoint.fromBytes(bytes)` | 24-character hex prefix (`commitId.slice(0, 24)` for a valid hex ID) |
| `new MemoryStorage()` | `createMemoryStorage()` |
| `IndexedDbStorage.setup(indexedDB, name)` | `createIndexedDbStorage(indexedDB, name)` |
| `MemorySigner.generate()` / `.fromBytes(seed)` | `createMemorySigner()` / `createMemorySigner(seed)` |
| `WebCryptoSigner.setup()` | `createWebCryptoSigner()` |
| `new CommitInput(new LooseCommit(...), blob)` | `{ head, parents, blob }` |
| `new FragmentInput(new Fragment(...), blob)` | `{ head, boundary, checkpoints, blob }` |
| `storeCommit(id, head, parents, blob)` | `add(id, { commits: [{ head, parents, blob }] })` |
| `storeBuiltBatch(id, commits, fragments)` for ordinary publication | `add(id, { commits, fragments })` |
| Precomputed metadata publication | `add(id, { commits: [{ metadata, blob }], fragments: [...] })` |
| `addCommit`, `addFragment`, `addBatch`, `addBuiltBatch`, `addCommitsBatch`, `addFragmentsBatch`, `addSedimentree` | `add(id, batch, { sync: "forward" })` pushes to existing subscribers; call `syncWithPeer` / `syncWithAllPeers` to reach other peers or get per-peer results |
| `storeCommit`, `storeFragment`, `storeBatch`, `storeCommitsBatch`, `storeFragmentsBatch`, `storeSedimentree` | `add(id, batch)` (local only, the default) |
| `FragmentRequested` returned from `storeCommit` / `addCommit` | `commitDepth(head)`; a depth above zero marks a fragment boundary |
| Positional sync boolean/timeout | `{ subscribe, timeoutMilliseconds }` options |
| `PeerResultMap.getResult(peer)` / `.entries()` | `results[peer]` / `Object.entries(results)` |
| `Depth.value` | Numeric depth |
| Metadata wrappers | Records from `getCommits`, `getFragments`, or stored-update streams |
| `AuthenticatedTransport.setup(...)` then `addConnection(...)` | `node.connectTransport(transport, { expectedPeerId })` |
| Discovery transport setup | `connectTransport` / `acceptTransport` with `{ serviceName }` |

Custom storage implements the record-level `SedimentreeStorage` interface (declared in the generated typings): `saveRecords`, `loadRecords`, `loadAllRecords`, `deleteSedimentree` and `loadAllSedimentreeIds`, plus the optional `loadAllRecordMetas` and `containsSedimentreeId`. It mirrors the Rust `Storage` trait. Methods receive hex IDs and signed bytes: saves take `{ commits, fragments }` lists of `{ head, digest, signed, blob }` records, point loads take `{ commits, fragments }` lists of heads, and loads return `{ commits, fragments }` lists of `{ signed, blob }`, not classes.

A sedimentree exists exactly when it has a record: Subduction never calls `saveRecords` with both lists empty, and a failed save must not make the tree appear. Key records by `[tree, head, digest]`, using the `digest` Subduction passes. A head can have several records: keep every distinct one up to four per head, remember which was stored first, and return only that one from every load. Once `saveRecords` resolves, no later save may be persisted without it: a crash can lose recent saves, but never an earlier save while it keeps a later one. One IndexedDB readwrite transaction per call gives both, because IndexedDB runs transactions on the same stores one at a time, in order. Browsers do not promise that a resolved transaction is on disk. `loadAllRecordMetas` returns only the signed envelopes of the records `loadAllRecords` returns; hydration reads through it when present, so a store that keeps blobs apart can skip reading them.

The built-in IndexedDB backend (database version 2) upgrades a version-1 database in place on open: each record is rekeyed by its canonical digest, computed with the exported `commitRecordDigest` and `fragmentRecordDigest`, so unsynced local edits survive. If a stored record doesn't decode, the upgrade aborts and the database stays at version 1. Its returned structural object has `close()`; storage is caller-owned and is not closed by the node. Storage is trusted to preserve locally signed or previously verified envelopes. On reload Subduction checks encoding and blob agreement, but does not re-verify signatures. Storage callbacks are not an admission path for unverified network records.

Custom policies, remote-head observers, ephemeral callbacks, and frame handlers
also receive hex identifiers. `hashMetricOverride` now takes a commit ID string
and returns a numeric depth. Existing infallible Rust signer/metric trait contracts
still require a valid signature/public key and a nonthrowing valid depth metric;
this representation change does not make those traits fallible.

The detailed boundary design is in [POJO_API.md](../POJO_API.md). Synchronization,
authorization, and cancellation guarantees are unchanged. A storage backend that
is not transactional can persist part of a batch before reporting an error.

## Build package

From the repository root:

```sh
nix build .#subduction-js
```

This builds and tests the npm package, including the `/debug` variant, and writes
`result/subduction.tgz`. See [Releasing](../RELEASING.md#npm-packages)
for the tag-driven publishing workflow.

For an in-place development build of `subduction_wasm/dist/`, use
`nix develop` followed by `bodge subduction_wasm` instead.

## Run tests

Install dependencies:
```
pnpm install
```

Install Playwright's browser binaries:
```
pnpm run test:install
```

Run tests:
```
pnpm test
```

Rebuild and test the public package and its TypeScript declarations:

```sh
pnpm run test:pojo
```

This requires a Wasm-enabled Rust toolchain, wasm-bodge, esbuild, TypeScript, and a
`wasm-bindgen` CLI matching `Cargo.lock`. Override the Rust toolchain and bindgen
location using `CARGO_TOOLCHAIN` and `WASM_BINDGEN` if needed. The script rebuilds
`dist/`, typechecks a consumer against the emitted package declarations, and runs
Node tests against both release and debug wrappers. Browser tests use that same
built public wrapper and require a current `subduction_cli` (or `SUBDUCTION_CLI`).

View Playwright report:
```
pnpm run test:report
```

## Naming Conventions

`wasm-bindgen`-generated types ownership rules can be confusing and cumbersome, with different behavior depending on which side of the Wasm boundary your type was created from. To help keep this straight, we adopt the naming convention:

> [!NOTE]
> Internal Rust wrapper types are prefixed with `Wasm`.
> Types imported from JS are prefixed with `Js`.

These are implementation conventions, not public JavaScript construction
requirements. Private drivers may still use Wasm wrappers internally.

## Debugging with Chrome DevTools

Subduction's Wasm packages can ship a parallel `./debug` subpath export that preserves DWARF debug info, enabling source-level step-through in Chrome DevTools. This section applies to `@automerge/subduction` but is also valid for `@automerge/sedimentree` and `@automerge/automerge-subduction`.

### One-time Chrome setup

1. Install the _C/C++ DevTools Support (DWARF)_ extension from the Chrome Web Store. It handles reading DWARF sections from Wasm modules; wasm-bindgen output uses the same DWARF format the extension was built for.
2. In Chrome, visit `chrome://flags/#enable-webassembly-debugging` and enable the _WebAssembly Debugging: Enable DWARF support_ flag. Restart the browser.
3. Open DevTools on the page that loads your Wasm bundle, go to the gear icon → _Experiments_, and confirm _WebAssembly Debugging: Enable DWARF support_ is checked there too.

### Building the debug variant

From the workspace root:

```
bodge subduction_wasm          # one crate
bodge:all                      # all four _wasm crates
```

Both `bodge` and `bodge:all` pass `--debug-profile wasm-debug` to `wasm-bodge`, which runs a second `cargo build` under the `[profile.wasm-debug]` profile declared in the workspace `Cargo.toml`. The generated `dist/` tree contains both the release artifacts (under the usual paths) _and_ debug artifacts (prefixed with `debug-` under `esm/` / `cjs/`, plus `*-debug.wasm` standalone, plus `iife/debug.js`).

### Consuming the debug bundle

Your downstream app imports from the `./debug` subpath:

```javascript
import { init, /* ... */ } from "@automerge/subduction/debug";
```

For Chrome DevTools to locate DWARF symbols, it must fetch the Wasm binary at a URL it can read. This rules out the inline-base64 path. Use one of:

- **Bundler path (recommended)**: import `@automerge/subduction/debug` under a bundler (Vite/Webpack/Rollup). The `browser` condition resolves to `./dist/esm/debug-bundler.js`, which delegates Wasm loading to the bundler's native `.wasm` import — leaving the binary as a fetchable asset that DevTools can read DWARF from.
- **Manual fetch**: serve `./dist/subduction-debug.wasm` directly and call `initSync(bytes)` from `@automerge/subduction/slim` (bypassing auto-init).

### Source path resolution

DWARF embeds absolute paths from the compile host (e.g. `/home/expede/Documents/Code/subduction/subduction_core/src/…`). For step-through to work, DevTools needs to map those paths to files on disk. Two ways:

- _Preferred_: open DevTools on a page served from inside the Subduction checkout so the absolute DWARF paths resolve as-is.
- _Or_: in the C/C++ DevTools Support extension's options page, add a path substitution mapping the DWARF paths to your local checkout.

If DevTools shows "`<file>: file not found`" in the Sources panel, you need to set up the mapping.

### Tradeoffs baked into the profile

`[profile.wasm-debug]` (see the workspace `Cargo.toml` for the full annotated definition) inherits from `release` and tunes these knobs:

- `opt-level = 1` — most locals remain visible, line-stepping feels natural; optimized enough for interactive debugging.
- `lto = "thin"` — avoids the heavy cross-crate inlining of `lto = "fat"` that would collapse stack frames.
- `debug = "limited"` — keeps line tables, type info, and most locals, at ~½ the DWARF size of `debug = "full"`. Empirically subduction_wasm lands at ~29 MiB raw / ~6 MiB gzipped (versus ~3 MiB / 723 KiB for release).
- `debug-assertions = true` and `overflow-checks = true` — catch bugs the release build wouldn't trip on. Disable these on a branch if you're reproducing a release-only codepath.
- `strip = "none"` on the four `_wasm` crates specifically, overriding the release profile's `strip = "debuginfo"` (which would otherwise wipe the DWARF).
- Automerge and `sedimentree_core` are pinned to `opt-level = 2` to keep their hashing/iteration-heavy internals from crawling in the browser. If you need to step through _those_ crates' internals, comment out the corresponding `[profile.wasm-debug.package.*]` overrides in the workspace `Cargo.toml`.

### Verifying DWARF is present

```
wasm-tools objdump ./subduction_wasm/dist/subduction-debug.wasm | grep debug_
```

Should list `.debug_info`, `.debug_line`, `.debug_str`, `.debug_abbrev`, and friends. If those are missing, something stripped DWARF — most likely an accidental `wasm-opt` run, or a `strip = "debuginfo"` leaking through from the release profile overrides.
