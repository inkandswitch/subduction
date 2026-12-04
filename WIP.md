# WIP: Subduction on `automerge::next` (hashless)

Work in progress, so we can pick this up on another machine. Delete this file
before merging.

## Repos and branches

All three checkouts sit side by side (`~/subduction`, `~/automerge`, `~/automerge-repo`).
The relative paths below depend on that layout.

| Repo | Branch | State |
|---|---|---|
| `subduction` | `hashless` | **Rebased onto `origin/main`** (2026-12-04, `a25a562`) and force-pushed. Three commits on top of main: `automerge::next` move, `WIP` (this file), and `WIP: little C, partial fragments, benches`. Pre-rebase state kept locally as branch `hashless-backup-2026-12-04` (`5ad41ac`) plus a git stash of the then-uncommitted files. `automerge_subduction_ingest/benches/edits.json` (3 MB) is deliberately left untracked. |
| `automerge` (`github.com/automerge/automerge`) | `hashless` | Now carries a port of main's signing series (chunk type 4 = signatures, bundles renumbered to type 5; `with_actor` returns `Result`; `set_author`/`with_author` gone). |
| `automerge-repo` (`origin` = `pvh/automerge-repo`) | `hashless` (local, no upstream) | **Re-branched from `origin/repo-v3`** (`2fd62aad`), the active v3 line. Nothing ported onto it yet. The old adapter work is committed on local branch `hashless-v2` (`6616467c`, based on `subductionjs-rabbit-bump`); the LOCAL ONLY pnpm overrides are in `git stash` ("LOCAL ONLY pnpm overrides (hashless-v2)"). |

### Rebase notes (subduction, onto main's minimized tree store)

Upstream moved the resident-tree LRU behind `MinimizedTreeStore` (#397) and
made every storage write go through a mutation worker that merges the update
into the store, or **removes the tree on any delete or failure**. What changed
on our side to fit:

- `ingest.rs`: all `with_hydrated_ref` / `with_entry` calls became
  `read_cached`. `recv_batch_sync_response` minimizes inside the read so the
  dropped-commit index is current, and computes seen / range heads / dropped
  commits in one pass. `admit_fragments` and `insert_fragment_locally` take
  `Trees: MinimizedTreeStore`; the explicit in-RAM `add_fragment` is gone (the
  mutation worker merges it).
- `insert_sedimentree_locally` (shared by `store_built_batch` and
  `add_sedimentree`) now runs `admit_fragments` before `save_batch`.
- **New `Operation::Retire { commits, fragments }`** (`storage/mutation.rs`,
  `Destroyer::retire`): deletes records the resident tree already dropped, and
  merges an empty update instead of removing the tree. Without it, compaction's
  own deletes evicted the tree, the reload marked everything still covered as
  `Due`, and the next `compact` deleted it all, ignoring the 24 h window.
- `Subduction::compact` now returns `IoError` and plans via `read_cached`.
  With `NoopMinimizedTreeStore` every call loads fresh, so everything covered
  is due at once (consistent with the "marks live in memory" doc).
- wasm: upstream's "simplify JS API" moved the JS surface to `api.rs` +
  hand-written `api.d.ts`. `compact(id, retainMs?, nowMs?)` re-added there
  (`DEFAULT_COMPACT_RETAIN_MS` now in `api.rs`), delegating to `Node::compact`.
- `SubductionBuilder` lost its shard-count const generic; examples/tests use
  `SubductionBuilder::new()`.
- `automerge_subduction_ingest/benches/ingest.rs` does not compile (calls the
  removed `bundle_fragments`, and the crate has no criterion dep). It was
  already broken before the rebase.
- `subduction_redb_storage` bench `backends` and `subduction_cli` (libproc)
  don't build on macOS; both are upstream issues.

## Goal

Use only `automerge::next` (no audit mode) in Subduction, and test real
end-to-end sync between automerge-repo (JS, `hashless` branch) and a Rust
peer on `automerge::next`.

Rules agreed with Orion:
- Use `automerge::next` types only. Never use the crate-root `automerge::Automerge` / `AutoCommit` (the audit types).
- Don't call `get_changes()`; use `fragments_after()`. If change-level access is unavoidable, call `into_audit().get_changes()` explicitly.
- Get the change count from `next::Automerge::num_changes()` and fragment sizes from `next::Fragment::len()`.

## What's done in this repo

- `Cargo.toml`: `automerge = { version = "0.12.0", path = "../automerge/rust/automerge" }`.
  `Cargo.lock` therefore resolves automerge 0.12.0 and hexane 1.0.0-alpha.6 from
  disk. **This only builds with automerge checked out beside this repo; swap
  it for a released or git version before merging.**
- `automerge_subduction_ingest/src/lib.rs` (new): `IngestResult`,
  `ingest_automerge`, `ingest_fragments` (splits by `meta.level`: level 0 becomes
  `LooseCommit`, level 1+ becomes `Fragment`), and `parse_doc_id`.
- `automerge_subduction_ingest/src/main.rs`: uses the lib and `next::Automerge`.
  `change_count` (used only in printed stats) is `num_changes()`.
  `covered_count` is the sum of `Fragment::len()` over level-1+ fragments, which
  assumes those fragments never overlap.
- `automerge_subduction_ingest/tests/bundle_determinism.rs`: on `next`.
  The incremental-load test rebuilds the document from
  `fragments_after(&[], false)` + `load_incremental`. It used to replay
  `get_changes(&[])`, which fails intermittently on `next` with "needs change
  hashes that are only kept in audit mode", because which hashes get freed
  depends on the random actor ID.
- `automerge_subduction_ingest/examples/next_peer.rs` (new): a Rust Subduction
  peer. It connects over WebSocket, runs `sync_with_peer`, then `get_blobs`. It
  concatenates the blobs and loads them with a single `AutoCommit::load`, checks
  `--expect key=value`, writes `--put key=value` as **text objects**, and pushes
  `fragments_after(&before, false)` via `ingest_fragments` + `add_sedimentree`.
- Upstream API change already absorbed: `fragments_after(heads, partial)` gained
  the `partial` arg. We pass `false`, which re-sends a partly-covered fragment
  whole. `true` sends each change exactly once. It was feared to be slow because
  it may rebuild freed hashes, but in JS on a loaded 10k-change doc it measured
  ~1 ms for a normal save and ~11 ms for a cut deep inside a 1,255-change
  fragment. The JS adapter now uses `true`.
- At handoff `cargo fmt --check`, `cargo clippy --workspace --all-targets` and
  `cargo test --workspace` were clean, and `automerge_subduction_wasm` checked
  for `wasm32-unknown-unknown`.

## In the `WIP: little C, partial fragments, benches` commit

- Partial-fragment coverage and pruning (`sedimentree_core` fragment/minimize
  changes; new tests `fragment_depth.rs`, `partial_fragment_coverage.rs`,
  `subduction_websocket/tests/partial_fragment_pruning.rs`).
- **Replace-on-save:** `save_fragment` / `save_batch` remove a shallower stored
  fragment under the same head once the deeper one is written (memory: under
  the lock; redb: one transaction; fs: write + fsync new, then unlink old).
  `load_fragment(head)` returns the deeper record on memory and redb; fs still
  picks the lowest digest. `admit_fragments` no longer deletes. Shared
  conformance checks in `subduction_core/src/storage/conformance.rs`.
- `Subduction::compact(id, now, retain)` with a retention window; wasm
  `compact(id, retainMs?, nowMs?)`, default retention **24 hours**
  (`DEFAULT_COMPACT_RETAIN_MS` in `subduction_wasm/src/api.rs`).
  **Decided:** nothing calls compact on the Rust server. It keeps every
  record forever, so it always holds the full index and can send little C to
  any stuck peer. Only clients (the JS adapter) compact.
- Last full run: 813 tests passed across sedimentree_core, subduction_core,
  subduction_websocket, sedimentree_fs_storage and subduction_redb_storage;
  clippy clean on the changed crates.

## automerge-repo side

```sh
cd ~/automerge-repo && git switch hashless   # from origin/repo-v3, nothing ported yet
```

**`hashless` now starts from `origin/repo-v3`.** On that branch Subduction is
its own package (`packages/automerge-repo-subduction`: `index.ts`, `storage.ts`,
`session.ts`, `watch.ts`, `sync-policy.ts`) on top of a generic sedimentree
backend in `packages/automerge-repo/src/sedimentree/`. `source.ts` no longer
exists, and the comment at `automerge-repo-subduction/src/index.ts:779` says
"Repo owns compaction". So the adapter changes below (little C, split
known commits/fragments, compact with retention) must be **re-ported**, not
rebased. The old version is on local branch `hashless-v2` (`6616467c`) for
reference.

### Setup

1. `pnpm-workspace.yaml` `overrides:` has (marked LOCAL ONLY, do not commit):
   ```yaml
   "@automerge/automerge-subduction": link:../subduction/automerge_subduction_wasm
   "@automerge/automerge": link:../automerge/javascript
   ```
2. Build the Subduction wasm package. With Nix:
   `cd ~/subduction && nix develop -c bodge automerge_subduction_wasm`.
   Without Nix, `wasm-bodge` (in `~/.cargo/bin`) needs **wasm-bindgen-cli
   0.2.121** (it must match `Cargo.lock`; the global one is 0.2.127) and
   `esbuild` on `PATH`:
   ```sh
   cargo install wasm-bindgen-cli --version 0.2.121 --locked --root /tmp/wb121
   (mkdir -p /tmp/esb && cd /tmp/esb && npm i esbuild)
   export PATH=/tmp/wb121/bin:/tmp/esb/node_modules/.bin:$PATH
   cd ~/subduction && rm -rf automerge_subduction_wasm/dist && wasm-bodge build \
     --crate-path "$PWD/automerge_subduction_wasm" \
     --package-json "$PWD/automerge_subduction_wasm/package.json" \
     --out-dir "$PWD/automerge_subduction_wasm/dist" --debug-profile wasm-debug
   ```
3. Build JS automerge: `cd ~/automerge/javascript && npm run build`. This one
   uses wasm-bindgen **0.2.127**.
4. Install with pnpm 11. The flake only has 10.x, so use `npx -y pnpm@11.5.0 install`.
5. Tests:
   - Subduction tests: `npx -y pnpm@11.5.0 exec vitest run packages/automerge-repo/test/subduction`
   - Whole package: `npx -y pnpm@11.5.0 exec vitest run packages/automerge-repo`
     (last run: 776 passed, 8 skipped).
   - `RustNextPeer.test.ts` (full contents at the end of this file) runs
     `cargo run --example next_peer` in `../subduction` (override with
     `SUBDUCTION_DIR`). It timed out once in a full run that overlapped another
     vitest run, then passed 3 of 3 alone and in the next full run.

### Adapter changes done (`packages/automerge-repo/src/subduction/source.ts`)

- `getFragmentMetadata` calls ported to `getFragments(doc, { levels, bytes: false })`.
- **Little C is pushed.** Loose commits now come from
  `getFragments(doc, { after: lastSavedHeads, partial: true, bytes: false })`,
  keeping `level === 0`. When a save cuts into a fragment, each change past the
  cut comes out as a single level-0 piece, including the one at the fragment
  head (little C, same hash as big C). Whole fragments still come from
  `levels: { start: 1 }`.
- **`knownHashes` split** into `knownCommits` and `knownFragments`.
  `#handleDataFound` takes a `kind` from the `commit-saved` / `fragment-saved`
  event, and `#idKeyedBlobs` returns `KeyedBlob { kind, idHex, blob }`.
- **Compaction is `subduction.compact`.** The old `#compactAbsorbed` deleted
  every loose commit outside the level-0 view at once, which would delete little
  C right after it was saved and lose the index on reload. The
  `persistedCommitHashes` / `persistedFragmentHashes` sets are gone. New
  option `compactRetainMs` (Repo: `subductionCompactRetainMs`, default 24 h).
  `compactionDeleteConcurrency` / `subductionCompactionDeleteConcurrency` are
  still accepted but do nothing (`@deprecated`).
- **Encryption guard:** `#compact` is skipped while
  `entry.untransformedHashes` is non-empty, so a blob whose key arrives after
  the retention window is not deleted before it can be decrypted.
- `Repo.ts`: passes `subductionCompactRetainMs` through.
- New test `test/subduction/LittleC.test.ts`: saves after every change until a
  level-1 fragment forms, then checks that storage holds both a loose commit
  and a fragment under the fragment head, and that the covered loose commits
  survive compaction. It fails if the loose stream is switched back to
  `levels: 0`.

### Adapter work not started

- Do the full save on `StorageSubsystem`'s cadence.
- Load as a save plus all blobs through `loadIncremental`.
- A `Repo` option to run without the classic storage source.
- Pass the boundary with inbound data.
- One-time import of classic-only documents.
- Inbound commits with missing parents are dropped (`#flushInbound`, finding 3
  below). A little C arriving before its parents hits this.

## Findings

1. **npm `@automerge/automerge` 3.3.2 can't read `next` bundles.** `fragments_after`
   writes chunk type 4 (the new bundle format). 3.3.2's `loadIncremental` quietly
   ignores it: no error, no data. That is why the JS automerge override to
   `../automerge/javascript` is needed.
2. **Out-of-order loads in `next` mode.** `load_incremental` into an *empty*
   document takes chunks in any order. Into a non-empty one, a change whose
   dependencies are missing is dropped (Rust) or throws
   `change's deps should already be in the document` (JS, `auditMode: false`,
   which is the default). Audit mode queues it instead. The Rust peer avoids
   this by loading all pulled blobs in one call. Standalone JS repro (in the
   session scratchpad at handoff):
   ```js
   import * as A from "~/automerge/javascript/dist/mjs/entrypoints/fullfat_node.js"
   let src = A.init({ auditMode: false }), chunks = []
   for (let i = 0; i < 3; i++) { src = A.change(src, d => { d[`k${i}`] = i }); chunks.push(A.saveIncremental(src)) }
   let dst = A.load(chunks[0], { auditMode: false })
   A.loadIncremental(dst, chunks[2])   // throws in next mode; works with auditMode: true
   ```
3. **Resulting regression in automerge-repo with the local JS automerge:**
   "rapid sequential edits all arrive" (`Topology.test.ts`) fails every time,
   and 2–3 others fail some of the time ("resyncSubduction re-arms…", "emits
   subduction-remote-heads…", AdapterTopology "rapid sequential edits"). With
   npm 3.3.2 all 102 passed. Cause: `#flushInbound` in
   `packages/automerge-repo/src/subduction/source.ts` calls
   `Automerge.loadIncremental(doc, merged)`. When a live-synced commit arrives
   before its dependency, that throws, and the catch logs at debug level and
   **drops the batch**.
4. JS Automerge 3 writes plain strings as `Text` objects. A Rust scalar string
   would show up in JS as `ImmutableString`, which is why `next_peer` uses text
   objects.
5. The doc ID mapping matches: a base58check doc ID zero-padded to a 32-byte
   `SedimentreeId` on both sides.
6. **Encrypted blobs (`BlobInterceptor`), open items:**
   - `SubductionStorageBridge.loadBlobById` (the `loadBlob` callback handed to
     the interceptor) reads only loose-commit blobs (`blobs/` prefix), never
     `fragment-blobs/`, despite its doc comment. Once loose commits are
     compacted, an interceptor that loads a predecessor's blob gets `null`.
   - The interceptor now sees the same commit id twice with different
     plaintexts (little C, then big C). If the real interceptor derives a
     nonce or key from the commit id alone, that is a nonce-reuse hazard. The
     real interceptor (keyhive) is not in these repos, so this is unchecked.
   - `untransformedHashes` holds commit and fragment ids in one set; a
     successful transform of one record clears the guard for the other under
     the same head.

## Open questions / next steps

- Note on finding 3: with the current local automerge JS build the full
  automerge-repo suite passes, including `Topology.test.ts`. I have not
  checked whether the drop in `#flushInbound` is fixed or just not hit.
- Decide where out-of-order changes get handled: should `next` mode queue
  changes with missing dependencies like audit mode, or should automerge-repo
  buffer inbound blobs until their dependencies arrive? Then fix the
  regressions above.
- Replace the automerge path dependency before merging.
- automerge `load()` deferral: commit `11e31c95a` has it and the automerge
  working tree has an uncommitted back-out. One of them needs to win.
- Keying fragments by head + level: deferred; replace-on-save removed the
  main reason for it.
- Known gaps in the Rust side: fs `load_fragment` can return the shallower
  record after a crash mid-replace (heals on the next save); old peers
  advertising partial fragments look whole to new peers; a peer holding the
  whole fragment still requests an advertised shallower piece; received
  loose-filed fragments are refused, not converted; two non-nested fragments
  under one head on the JS bridge are untested; redb leaves a replaced
  record's external blob file on disk.
- Check whether `covered_count` can double-count (overlapping level-1+ fragments).
- Optionally upstream `RustNextPeer.test.ts` to automerge-repo (it needs cargo
  and the side-by-side layout, so probably as an opt-in test).

## `RustNextPeer.test.ts` (full contents)

```ts
import { describe, it, expect, afterEach } from "vitest"
import { once } from "events"
import { execFile } from "child_process"
import { promisify } from "util"
import path from "path"
import { WebSocketServer } from "ws"

import {
  Subduction,
  MemorySigner,
  MemoryStorage,
} from "@automerge/automerge-subduction"
import { Repo } from "../../src/Repo.js"
import { DummyStorageAdapter } from "../../src/helpers/DummyStorageAdapter.js"
import { type PeerId } from "../../src/types.js"
import { toSedimentreeId } from "../../src/subduction/helpers.js"
import { WebSocketTransport } from "../../src/subduction/websocket-transport.js"
import { awaitDoc } from "../helpers/awaitDoc.js"
import { waitFor } from "../helpers/waitFor.js"

// A Rust peer (subduction's `next_peer` example, built on automerge::next)
// pulls a document a JS Repo created, checks it, edits it, and pushes back.
const SUBDUCTION_DIR =
  process.env.SUBDUCTION_DIR ??
  path.resolve(__dirname, "../../../../../subduction")

const run = promisify(execFile)

async function runRustPeer(args: string[]) {
  // Async on purpose: the server lives in this process's event loop.
  return run(
    "cargo",
    [
      "run",
      "-q",
      "-p",
      "automerge_subduction_ingest",
      "--example",
      "next_peer",
      "--",
      ...args,
    ],
    { cwd: SUBDUCTION_DIR, timeout: 120_000 }
  )
}

async function startSubductionServer() {
  const subduction = new Subduction({
    signer: new MemorySigner(),
    storage: new MemoryStorage(),
  })
  const wss = new WebSocketServer({ port: 0 })
  await once(wss, "listening")
  const address = wss.address()
  if (typeof address === "string") throw new Error("unexpected address type")
  const serviceName = `localhost:${address.port}`

  wss.on("connection", ws => {
    subduction
      .acceptTransport(new WebSocketTransport(ws as any), serviceName)
      .catch(e => console.error("acceptTransport failed:", e))
  })

  return {
    url: `ws://localhost:${address.port}`,
    serviceName,
    subduction,
    async close() {
      await subduction.disconnectAll()
      await new Promise<void>((resolve, reject) =>
        wss.close(err => (err ? reject(err) : resolve()))
      )
    },
  }
}

describe("JS Repo ↔ Rust automerge::next peer via Subduction", () => {
  const cleanups: (() => Promise<void> | void)[] = []
  afterEach(async () => {
    for (const c of cleanups.splice(0).reverse()) await c()
  })

  it("Rust pulls the JS edit, and JS receives the Rust edit", async () => {
    const server = await startSubductionServer()
    cleanups.push(() => server.close())

    const repo = new Repo({
      peerId: "js-client" as PeerId,
      storage: new DummyStorageAdapter(),
      subductionWebsocketEndpoints: [server.url],
    })
    cleanups.push(() => repo.shutdown())

    const handle = repo.create<{ fromJs?: string; fromRust?: string }>()
    handle.change(d => {
      d.fromJs = "hello from js"
    })

    const sid = toSedimentreeId(handle.documentId)
    await waitFor(async () => {
      const blobs = await server.subduction.getBlobs(sid)
      expect(blobs?.length ?? 0).toBeGreaterThan(0)
    }, 10_000)

    const { stderr } = await runRustPeer([
      "--server",
      server.url,
      "--service-name",
      server.serviceName,
      "--doc-id",
      handle.url,
      "--expect",
      "fromJs=hello from js",
      "--put",
      "fromRust=hello from rust",
    ])
    expect(stderr).toContain("saw fromJs=hello from js")

    await awaitDoc(handle, h => h.doc()?.fromRust === "hello from rust", {
      timeout: 10_000,
    })
    expect(handle.doc()).toEqual({
      fromJs: "hello from js",
      fromRust: "hello from rust",
    })
  }, 180_000)
})
```
