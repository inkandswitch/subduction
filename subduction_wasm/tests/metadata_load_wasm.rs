//! Loading a tree's metadata through a JavaScript storage.
#![cfg(target_arch = "wasm32")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use js_sys::{Object, Reflect};
use sedimentree_core::{
    blob::{Blob, BlobMeta},
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use sedimentree_wasm::storage::JsStorage;
use std::collections::BTreeSet;
use subduction_core::subduction::batch::{AddOptions, Batch};
use subduction_wasm::{
    memory_signer::JsMemorySigner,
    subduction::{JsSubductionOptions, Node},
};
use wasm_bindgen::{JsCast, prelude::*};
use wasm_bindgen_futures::JsFuture;
use wasm_bindgen_test::wasm_bindgen_test;

#[wasm_bindgen(module = "/js/storage.js")]
extern "C" {
    #[wasm_bindgen(js_name = memoryStorage)]
    fn create_memory_storage() -> JsStorage;
}

#[wasm_bindgen(inline_js = r#"
export function countBlobLoads(storage) {
    storage.blobLoads = 0;
    // Every load that returns blobs; header loads (`loadAllRecordMetas`) don't count.
    for (const name of ['loadAllRecords', 'loadRecords']) {
        const load = storage[name].bind(storage);
        storage[name] = async (...args) => {
            storage.blobLoads++;
            return load(...args);
        };
    }
}
export function blobLoads(storage) { return storage.blobLoads; }
"#)]
extern "C" {
    #[wasm_bindgen(js_name = countBlobLoads)]
    fn count_blob_loads(storage: &JsValue);
    #[wasm_bindgen(js_name = blobLoads)]
    fn blob_loads(storage: &JsValue) -> u32;
}

fn node(seed: u8, storage: &JsValue) -> Node {
    let opts = Object::new();
    Reflect::set(&opts, &"storage".into(), storage).unwrap();
    Reflect::set(
        &opts,
        &"signer".into(),
        &JsMemorySigner::from_bytes(&[seed; 32]).unwrap().into(),
    )
    .unwrap();
    Node::new(opts.unchecked_ref::<JsSubductionOptions>()).unwrap()
}

#[wasm_bindgen_test]
async fn a_tree_loads_from_metadata_without_blobs() {
    let id = SedimentreeId::new([44; 32]);
    let storage = JsValue::from(create_memory_storage());
    count_blob_loads(&storage);

    let commit_blob = Blob::new(vec![1]);
    let commit = LooseCommit::new(
        id,
        CommitId::new([0xff; 32]),
        BTreeSet::new(),
        BlobMeta::new(&commit_blob),
    )
    .unwrap();
    let fragment_blob = Blob::new(vec![2]);
    let fragment = Fragment::from_parts(
        id,
        CommitId::new([0; 32]),
        BTreeSet::new(),
        BTreeSet::new(),
        BlobMeta::new(&fragment_blob),
    )
    .unwrap();
    let writer = node(1, &storage);
    writer
        .add(
            id,
            Batch::new(
                vec![(commit.clone(), commit_blob)],
                vec![(fragment.clone(), fragment_blob)],
            ),
            AddOptions::default(),
        )
        .await
        .unwrap();
    JsFuture::from(writer.close()).await.unwrap();

    let reader = node(2, &storage);
    assert_eq!(reader.get_commits(&id).await.unwrap(), Some(vec![commit]));
    assert_eq!(
        reader.get_fragments(&id).await.unwrap(),
        Some(vec![fragment])
    );
    assert_eq!(blob_loads(&storage), 0);
    JsFuture::from(reader.close()).await.unwrap();
}
