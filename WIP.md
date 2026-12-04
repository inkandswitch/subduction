# WIP: Subduction on `automerge::next` (hashless)

Work in progress, so we can pick this up on another machine. Delete this file
before merging.

## Resume here (new machine)

Everything needed is pushed. Nothing important lives only on the old machine
except `automerge_subduction_ingest/benches/edits.json` (see below).

```sh
cd ~   # the three repos must sit side by side
git clone git@github.com:inkandswitch/subduction.git
git clone git@github.com:automerge/automerge-rs.git automerge
git clone git@github.com:pvh/automerge-repo.git
(cd subduction && git switch hashless)
(cd automerge && git switch hashless)
(cd automerge-repo && git switch hashless)   # also fetch hashless-v2 for reference
```

| Repo | Remote | Branch | State (2026-12-04) |
|---|---|---|---|
| `~/subduction` | `inkandswitch/subduction` | `hashless` | **Rebased onto `origin/main` (`a25a562`) and force-pushed.** Three commits on main: `automerge_subduction_ingest: move to automerge::next`, `WIP` (this file), `WIP: little C, partial fragments, benches`. 1308 tests pass (`cargo test --workspace --exclude subduction_cli`); clippy clean on changed crates and on `subduction_wasm` for wasm32. |
| `~/automerge` | `automerge/automerge-rs` | `hashless` | Pushed, at `242b9d8ed`, clean. Includes a port of main's **signing** series: chunk type 4 = signatures, bundles renumbered to **type 5**, `with_actor`/`set_actor` return `Result`, `set_author`/`with_author` removed (author fixed via `Config`, `fork_with_author`). Subduction depends on it by path (`../automerge/rust/automerge`). |
| `~/automerge-repo` | `pvh/automerge-repo` | `hashless` | Pushed. **= `origin/repo-v3` (`2fd62aad`) with nothing on top yet.** `repo-v3` is the branch to build on (Orion's call). |
| `~/automerge-repo` | `pvh/automerge-repo` | `hashless-v2` | Pushed, `6616467c`. The previous adapter work, on the old architecture (`subductionjs-rabbit-bump`); reference only. Contains `LittleC.test.ts` and `RustNextPeer.test.ts`. |

Old-machine-only leftovers (safe to ignore): subduction branch
`hashless-backup-2026-12-04` (`5ad41ac`, the pre-rebase state) and a stash of
the then-uncommitted files; automerge-repo stash "LOCAL ONLY pnpm overrides
(hashless-v2)" (contents are in "Setup" below).

`automerge_subduction_ingest/benches/edits.json` (3 MB, untracked on purpose)
is an editing trace (`[[pos, del, "char"], ...]`, ~260k single-character
edits; it looks like the automerge-perf LaTeX-paper trace, but its origin was
not recorded). Only the stale `benches/ingest.rs` uses it; copy it over by
hand if that bench is revived.

### Next task

Re-port the automerge-repo adapter changes onto `hashless` (= `repo-v3`).
On `repo-v3`, Subduction is its own package `packages/automerge-repo-subduction`
(`src/index.ts`, `storage.ts`, `session.ts`, `watch.ts`, `sync-policy.ts`) over
a generic sedimentree backend in `packages/automerge-repo/src/sedimentree/`
(`automerge/index.ts` turns Automerge into loose commits + fragments).
`source.ts` is gone, and `automerge-repo-subduction/src/index.ts:~779` says
"The returned fragment hint is ignored: Repo owns compaction". What to carry
over (see "Adapter changes done" below and `git show hashless-v2`):
1. **Little C**: loose commits from `getFragments(doc, { after: lastSavedHeads,
   partial: true, bytes: false })` filtered to `level === 0`; fragments from
   `levels: { start: 1 }`. The commit at a fragment head is stored both as a
   loose commit and as a fragment under the same hash.
2. Track known commits and known fragments separately (same hash can be both).
3. Compaction = `subduction.compact(id, retainMs?)` (JS API now in
   `subduction_wasm/src/api.rs` / `api.d.ts`), default retention 24 h, skipped
   while encrypted blobs are still untransformed. Never delete covered loose
   commits eagerly.
4. Port `LittleC.test.ts` and `RustNextPeer.test.ts`.
First find where `repo-v3` decides what to store and when it deletes
("Repo owns compaction"), then decide whether compaction stays in Repo or
calls `subduction.compact`.

### Context from the last session (not in code)

- **Decisions:** nothing calls compact on the Rust server (it keeps every
  record forever, so it can always send little C to a stuck peer); only JS
  clients compact, default retention 24 h. Work goes on branches of
  `subduction/main` and `automerge-repo/repo-v3`. Don't commit or push unless
  Orion asks.
- **Automerge signing (on automerge `origin/main`, 31 commits `39bee3803..29c70dae5`
  by Fintan Halpenny, already ported to automerge `hashless`):** signing
  documents are created with `Config::signing(author_pubkey)` / JS
  `{ signing: true, author }`. Local commits are drafts until
  `signing_requests()` → sign the 61-byte message
  (`b"automerge-change-signature-v1"` + hash) → `insert_signatures(...)`,
  which publishes every causally closed fragment whose proof is complete (only
  each actor's latest change in a fragment needs a signature; actor-predecessor
  deps cover the rest). Wire: chunk type 4 `Signatures` after each content
  chunk; `bundle_fragments`/`fragments` in signing mode export only
  canonical, proved fragments. Signing docs refuse the sync protocol, `fork_at`,
  arbitrary `bundle`, mixed-mode merge. **Implication for Subduction:** our
  partial (non-canonical, multi-change) pieces would not be admitted by a
  signing document; single-change pieces like little C would.
- **Encryption open items** are in Findings §6 below.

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
- Format with `cargo +nightly fmt --all` (rustfmt.toml uses nightly options).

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
- Last full run (after the rebase): 1308 passed, 0 failed, workspace minus
  `subduction_cli`. New test `compaction_keeps_the_window_of_later_ranges`
  guards the `Retire` fix.

## automerge-repo side

The sections below describe the **old** adapter on `hashless-v2`
(`packages/automerge-repo/src/subduction/source.ts`). The setup steps still
apply to `hashless`.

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
   - `RustNextPeer.test.ts` (on `hashless-v2`) runs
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
   writes the new bundle chunk (type 4 at the time; **type 5** since the signing
   port). 3.3.2's `loadIncremental` quietly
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
- The automerge-repo test counts above (776 passed) are from `hashless-v2`;
  nothing has been run on `repo-v3` yet.
