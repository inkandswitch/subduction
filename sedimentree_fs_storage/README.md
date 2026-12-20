# sedimentree_fs_storage

Filesystem-based storage backend for Sedimentree.

## Overview

This crate provides `FsStorage`, a content-addressed filesystem implementation of the `Storage` trait from `subduction_core`. Each record (a signed loose commit or fragment) is stored together with its blob, in a directory named after its causal identity (`CommitId`, or a fragment's head).

## Storage Layout

Trees are sharded one level deep by the first two bytes of the `SedimentreeId`:

```text
root/
└── trees/
    └── {id_prefix_hex}/                   ← bucket: first 2 bytes (4 hex chars)
        └── {id_remainder_hex}/            ← leaf: remaining 30 bytes (60 hex chars)
            ├── commits/
            │   └── {commit_id_hex}/
            │       ├── {digest_hex}.meta   ← Signed<LooseCommit> bytes
            │       └── {digest_hex}.blob   ← Blob bytes
            └── fragments/
                └── {fragment_head_hex}/
                    ├── {digest_hex}.meta   ← Signed<Fragment> bytes
                    └── {digest_hex}.blob   ← Blob bytes
```

## Usage

```rust
use future_form::Sendable;
use sedimentree_fs_storage::FsStorage;
use std::path::PathBuf;
use subduction_core::storage::traits::{Records, Storage};

let storage = FsStorage::new(PathBuf::from("./data"))?;

// Save commits and fragments; a tree exists once it has a record
Storage::<Sendable>::save_records(&storage, sedimentree_id, Records::new(commits, fragments)).await?;

// Load everything, or only the headers needed for hydration
let records = Storage::<Sendable>::load_all_records(&storage, sedimentree_id).await?;
let headers = Storage::<Sendable>::load_all_record_headers(&storage, sedimentree_id).await?;
```

## Features

- Content-addressed storage: files are named by the payload's content digest
- Crash-durable writes: temp files are fsynced before the rename, and the touched directories are fsynced after
- Batched saves: `save_records` fsyncs a batch in parallel, so the journal's group commit amortizes the cost
- Parallel, chunked reads for large trees
- Header-only loads (`load_all_record_headers`) that never read blob files
- Several payloads per head (up to `MAX_PAYLOADS_PER_HEAD`), with every load returning the first one stored: a `first` file in the head's directory names it once a second payload arrives
- In-memory cache of `SedimentreeId`s, rebuilt from the directory layout on open
- Implements both `Storage<Sendable>` and `Storage<Local>`

## License

MIT OR Apache-2.0
