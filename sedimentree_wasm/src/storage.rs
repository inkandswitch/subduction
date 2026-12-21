//! Structural JavaScript storage interface. Identifiers are hex strings and
//! records contain signed envelope bytes plus blob bytes, never Wasm wrappers.

use crate::pojo as p;
use alloc::{
    string::{String, ToString},
    vec::Vec,
};
use future_form::{FutureForm, Local};
use futures::future::LocalBoxFuture;
use js_sys::{Array, Function, Promise, Uint8Array};
use sedimentree_core::{
    blob::{Blob, has_meta::HasBlobMeta},
    codec::{decode::DecodeFields, encode::EncodeFields, error::DecodeError, schema::Schema},
    collections::Set,
    crypto::digest::Digest,
    fragment::Fragment,
    id::SedimentreeId,
    loose_commit::{LooseCommit, id::CommitId},
};
use subduction_core::storage::traits::{
    RecordHeaders, Records, Storage, load_all_record_headers_via_full,
};
use subduction_crypto::{
    signed::Signed,
    verified_meta::{BlobMismatch, VerifiedMeta},
    verified_signature::VerifiedSignature,
};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::JsFuture;

#[wasm_bindgen]
extern "C" {
    /// Any object implementing `SedimentreeStorage`.
    #[wasm_bindgen(typescript_type = "SedimentreeStorage")]
    pub type JsStorage;
}

impl core::fmt::Debug for JsStorage {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_tuple("JsStorage").finish()
    }
}

impl JsStorage {
    /// Whether an optional method is present (any value but `undefined`).
    fn has_method(&self, name: &str) -> Result<bool, JsStorageError> {
        p::field(self.as_ref(), name)
            .map(|method| !method.is_undefined())
            .map_err(JsStorageError::JsError)
    }

    async fn call(&self, name: &str, args: &[JsValue]) -> Result<JsValue, JsStorageError> {
        let method = p::field(self.as_ref(), name).map_err(JsStorageError::JsError)?;
        let method: Function = method
            .dyn_into()
            .map_err(|_| JsStorageError::JsError(p::invalid(name, "expected a function")))?;
        let args: Array = args.iter().collect();
        let value = method
            .apply(self.as_ref(), &args)
            .map_err(JsStorageError::JsError)?;
        JsFuture::from(Promise::resolve(&value))
            .await
            .map_err(JsStorageError::JsError)
    }
}

fn id_value(id: SedimentreeId) -> JsValue {
    p::hex(id.as_bytes()).into()
}
fn head_value(id: CommitId) -> JsValue {
    p::hex(id.as_bytes()).into()
}

/// Reload an envelope that was signed locally or verified on network admission
/// before being persisted. This follows the core `Storage` contract: storage is
/// part of the trusted computing base, not an untrusted network input. A custom
/// backend must preserve those envelopes; arbitrary externally supplied records
/// must be signature-verified before entering this path.
///
/// We therefore skip *re-verifying* signatures (`try_from_trusted`), but still
/// decode the envelope and check that the separately stored blob's digest and
/// length match its signed metadata (`VerifiedMeta::new`). This catches mismatched
/// record/blob pairs, not malicious edits to both metadata and blob or signatures.
fn load_record<T: HasBlobMeta + Schema + EncodeFields + DecodeFields>(
    value: &JsValue,
) -> Result<VerifiedMeta<T>, JsStorageError> {
    let parse = || -> Result<_, JsValue> {
        p::record(value, "stored")?;
        Ok((
            p::bytes(&p::field(value, "signed")?, "stored.signed")?,
            p::bytes(&p::field(value, "blob")?, "stored.blob")?,
        ))
    };
    let (signed, blob) = parse().map_err(JsStorageError::JsError)?;
    let signed = Signed::<T>::try_decode(&signed)?;
    let verified = VerifiedSignature::try_from_trusted(signed)?;
    Ok(VerifiedMeta::new(verified, Blob::new(blob))?)
}

fn load_list<T: HasBlobMeta + Schema + EncodeFields + DecodeFields>(
    value: &JsValue,
    path: &str,
) -> Result<Vec<VerifiedMeta<T>>, JsStorageError> {
    p::array(value, path)
        .map_err(JsStorageError::JsError)?
        .iter()
        .map(load_record)
        .collect()
}

/// Parse a `LoadedRecords` value: `{ commits: StoredRecord[], fragments: StoredRecord[] }`.
fn parse_records(value: &JsValue, name: &str) -> Result<Records, JsStorageError> {
    p::record(value, name).map_err(JsStorageError::JsError)?;
    let commits = p::field(value, "commits").map_err(JsStorageError::JsError)?;
    let fragments = p::field(value, "fragments").map_err(JsStorageError::JsError)?;
    Ok(Records::new(
        load_list(&commits, "commits")?,
        load_list(&fragments, "fragments")?,
    ))
}

/// Decode payloads from signed envelopes alone. Like [`load_record`], this
/// trusts storage and does not re-verify signatures; with no blob there is no
/// blob agreement to check.
fn load_headers<T: Schema + EncodeFields + DecodeFields>(
    value: &JsValue,
    path: &str,
) -> Result<Vec<T>, JsStorageError> {
    p::array(value, path)
        .map_err(JsStorageError::JsError)?
        .iter()
        .map(|signed| {
            let signed = p::bytes(signed, path).map_err(JsStorageError::JsError)?;
            Ok(Signed::<T>::try_decode(&signed)?.try_decode_trusted_payload()?)
        })
        .collect()
}

fn record_inputs<T: HasBlobMeta + Schema + EncodeFields + DecodeFields, F: Fn(&T) -> CommitId>(
    records: &[VerifiedMeta<T>],
    head: F,
) -> JsValue {
    p::values(records.iter().map(|v| {
        p::object(&[
            ("head", head_value(head(v.payload()))),
            ("digest", p::hex(v.digest().as_bytes()).into()),
            ("signed", Uint8Array::from(v.signed().as_bytes()).into()),
            ("blob", Uint8Array::from(v.blob().as_slice()).into()),
        ])
    }))
}

fn heads_value(ids: Set<CommitId>) -> JsValue {
    p::values(ids.into_iter().map(head_value))
}

/// The canonical digest of a stored commit, as hex: the digest
/// `saveRecords` passes in each `RecordInput`, computed from its signed
/// envelope. For a storage migrating records saved without one.
///
/// # Errors
///
/// Returns a `SedimentreeStorageError` if `signed` is not a signed commit.
#[wasm_bindgen(js_name = commitRecordDigest)]
pub fn commit_record_digest(signed: &[u8]) -> Result<String, JsValue> {
    Ok(record_digest::<LooseCommit>(signed)?)
}

/// The canonical digest of a stored fragment, as hex. See
/// [`commit_record_digest`].
///
/// # Errors
///
/// Returns a `SedimentreeStorageError` if `signed` is not a signed fragment.
#[wasm_bindgen(js_name = fragmentRecordDigest)]
pub fn fragment_record_digest(signed: &[u8]) -> Result<String, JsValue> {
    Ok(record_digest::<Fragment>(signed)?)
}

fn record_digest<T: Schema + EncodeFields + DecodeFields>(
    signed: &[u8],
) -> Result<String, JsStorageError> {
    let payload = Signed::<T>::try_decode(signed)?.try_decode_trusted_payload()?;
    Ok(p::hex(Digest::hash(&payload).as_bytes()))
}

/// A `{ commits, fragments }` object.
fn kinds(commits: JsValue, fragments: JsValue) -> JsValue {
    p::object(&[("commits", commits), ("fragments", fragments)])
}

impl Storage<Local> for JsStorage {
    type Error = JsStorageError;

    fn save_records(
        &self,
        id: SedimentreeId,
        records: Records,
    ) -> LocalBoxFuture<'_, Result<(), Self::Error>> {
        Local::from_future(async move {
            if records.is_empty() {
                return Ok(());
            }
            let records = kinds(
                record_inputs(records.commits(), LooseCommit::head),
                record_inputs(records.fragments(), Fragment::head),
            );
            self.call("saveRecords", &[id_value(id), records]).await?;
            Ok(())
        })
    }

    fn load_records(
        &self,
        id: SedimentreeId,
        commits: Set<CommitId>,
        fragments: Set<CommitId>,
    ) -> LocalBoxFuture<'_, Result<Records, Self::Error>> {
        Local::from_future(async move {
            let value = self
                .call(
                    "loadRecords",
                    &[
                        id_value(id),
                        kinds(heads_value(commits), heads_value(fragments)),
                    ],
                )
                .await?;
            parse_records(&value, "loadRecords")
        })
    }

    fn load_all_records(
        &self,
        id: SedimentreeId,
    ) -> LocalBoxFuture<'_, Result<Records, Self::Error>> {
        Local::from_future(async move {
            let value = self.call("loadAllRecords", &[id_value(id)]).await?;
            parse_records(&value, "loadAllRecords")
        })
    }

    fn load_all_record_headers(
        &self,
        id: SedimentreeId,
    ) -> LocalBoxFuture<'_, Result<RecordHeaders, Self::Error>> {
        Local::from_future(async move {
            if !self.has_method("loadAllRecordMetas")? {
                return load_all_record_headers_via_full(self, id).await;
            }
            let value = self.call("loadAllRecordMetas", &[id_value(id)]).await?;
            p::record(&value, "loadAllRecordMetas").map_err(JsStorageError::JsError)?;
            let commits = p::field(&value, "commits").map_err(JsStorageError::JsError)?;
            let fragments = p::field(&value, "fragments").map_err(JsStorageError::JsError)?;
            Ok(RecordHeaders::new(
                load_headers(&commits, "commits[]")?,
                load_headers(&fragments, "fragments[]")?,
            ))
        })
    }

    fn delete_sedimentree(&self, id: SedimentreeId) -> LocalBoxFuture<'_, Result<(), Self::Error>> {
        Local::from_future(async move {
            self.call("deleteSedimentree", &[id_value(id)]).await?;
            Ok(())
        })
    }

    fn load_all_sedimentree_ids(
        &self,
    ) -> LocalBoxFuture<'_, Result<Set<SedimentreeId>, Self::Error>> {
        Local::from_future(async move {
            let value = self.call("loadAllSedimentreeIds", &[]).await?;
            p::array(&value, "ids")
                .map_err(JsStorageError::JsError)?
                .iter()
                .map(|v| p::tree(v, "ids[]").map_err(JsStorageError::JsError))
                .collect()
        })
    }

    fn contains_sedimentree_id(
        &self,
        id: SedimentreeId,
    ) -> LocalBoxFuture<'_, Result<bool, Self::Error>> {
        Local::from_future(async move {
            if !self.has_method("containsSedimentreeId")? {
                return Ok(self.load_all_sedimentree_ids().await?.contains(&id));
            }
            self.call("containsSedimentreeId", &[id_value(id)])
                .await?
                .as_bool()
                .ok_or_else(|| {
                    JsStorageError::JsError(p::invalid(
                        "containsSedimentreeId",
                        "expected a boolean",
                    ))
                })
        })
    }
}

/// Errors from a supplied storage implementation or its returned data.
#[derive(Debug, thiserror::Error)]
pub enum JsStorageError {
    /// A callback failed or returned an invalid value.
    #[error("JavaScript error: {0:?}")]
    JsError(JsValue),
    /// Signed envelope decoding failed.
    #[error(transparent)]
    Decode(#[from] DecodeError),
    /// The blob does not match its signed metadata.
    #[error(transparent)]
    BlobMismatch(#[from] BlobMismatch),
}

impl From<JsStorageError> for JsValue {
    fn from(error: JsStorageError) -> Self {
        let js = js_sys::Error::new(&error.to_string());
        js.set_name("SedimentreeStorageError");
        if let JsStorageError::JsError(cause) = error {
            let descriptor = js_sys::Object::new();
            js_sys::Reflect::set(&descriptor, &"value".into(), &cause).ok();
            js_sys::Reflect::set(&descriptor, &"writable".into(), &JsValue::TRUE).ok();
            js_sys::Reflect::set(&descriptor, &"configurable".into(), &JsValue::TRUE).ok();
            js_sys::Object::define_property(&js, &"cause".into(), &descriptor);
        }
        js.into()
    }
}
