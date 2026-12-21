//! A payload whose signature is valid AND whose blob matches the claimed metadata.

use future_form::FutureForm;
use sedimentree_core::{
    blob::{Blob, BlobMeta, has_meta::HasBlobMeta, verified::VerifiedBlobMeta},
    codec::{decode::DecodeFields, encode::EncodeFields, schema::Schema},
    crypto::digest::Digest,
};
use thiserror::Error;

use sedimentree_core::codec::error::DecodeError;

use crate::{
    signed::Signed, signer::Signer, verified_author::VerifiedAuthor,
    verified_signature::VerifiedSignature,
};

/// A commit or fragment whose signature is valid AND whose blob matches the claimed metadata.
///
/// This is a stronger witness than [`VerifiedSignature<T>`]:
/// - `VerifiedSignature<T>` proves the signature is valid
/// - `VerifiedMeta<T>` proves both signature validity AND blob integrity
///
/// # Usage
///
/// ```ignore
/// let verified_sig = signed_commit.try_verify(&sedimentree_id)?;
/// let verified_meta = VerifiedMeta::new(verified_sig, blob)?;
/// putter.save_commit(verified_meta).await?;
/// ```
///
/// The [`Putter`] only accepts `VerifiedMeta<T>`, ensuring blob integrity
/// is checked at compile time before storage.
///
/// [`Putter`]: subduction_core::storage::putter::Putter
#[derive(Clone, Debug)]
pub struct VerifiedMeta<T: Schema + EncodeFields + DecodeFields> {
    verified: VerifiedSignature<T>,
    blob: Blob,
}

/// The blob content doesn't match the claimed metadata.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Error)]
#[error("blob mismatch: claimed {claimed:?}, actual {actual:?}")]
pub struct BlobMismatch {
    /// The metadata claimed by the commit/fragment.
    pub claimed: BlobMeta,

    /// The actual metadata computed from the blob.
    pub actual: BlobMeta,
}

impl<T: HasBlobMeta + Schema + EncodeFields + DecodeFields> VerifiedMeta<T> {
    /// Create a `VerifiedMeta<T>` after verifying the blob matches the claimed metadata.
    ///
    /// # Errors
    ///
    /// Returns [`BlobMismatch`] if the blob's computed metadata doesn't match
    /// the metadata claimed by the payload.
    pub fn new(verified: VerifiedSignature<T>, blob: Blob) -> Result<Self, BlobMismatch> {
        Self::from_verified_blob(verified, VerifiedBlobMeta::new(blob))
    }

    /// Like [`new`](Self::new), for a blob whose metadata is already computed,
    /// so the blob is not hashed again.
    ///
    /// # Errors
    ///
    /// Returns [`BlobMismatch`] if the payload claims different metadata.
    pub fn from_verified_blob(
        verified: VerifiedSignature<T>,
        blob: VerifiedBlobMeta,
    ) -> Result<Self, BlobMismatch> {
        let (actual, blob) = blob.into_parts();
        let claimed = verified.payload().blob_meta();
        if actual != claimed {
            return Err(BlobMismatch { claimed, actual });
        }
        Ok(Self { verified, blob })
    }

    /// Returns a reference to the inner `VerifiedSignature<T>`.
    #[must_use]
    pub const fn verified_signature(&self) -> &VerifiedSignature<T> {
        &self.verified
    }

    /// Returns a reference to the verified blob.
    #[must_use]
    pub const fn blob(&self) -> &Blob {
        &self.blob
    }

    /// The record's canonical digest: the hash of its payload, not of the
    /// signed envelope.
    ///
    /// Storage keys records by it. The payload holds the head, parents and
    /// blob metadata, so the same content signed by two keys is one record,
    /// while a different blob under the same head is a different one.
    #[must_use]
    pub fn digest(&self) -> Digest<T> {
        Digest::hash(self.payload())
    }

    /// Returns a reference to the verified payload.
    #[must_use]
    pub const fn payload(&self) -> &T {
        self.verified.payload()
    }

    /// Returns the issuer's verifying key.
    #[must_use]
    pub const fn issuer(&self) -> ed25519_dalek::VerifyingKey {
        self.verified.issuer()
    }

    /// Extract the author identity as a [`VerifiedAuthor`] witness.
    ///
    /// Delegates to [`VerifiedSignature::verified_author`].
    #[must_use]
    pub const fn verified_author(&self) -> VerifiedAuthor {
        self.verified.verified_author()
    }

    /// Returns a reference to the original signed value.
    #[must_use]
    pub const fn signed(&self) -> &Signed<T> {
        self.verified.signed()
    }

    /// Consumes the `VerifiedMeta` and returns its parts.
    #[must_use]
    pub fn into_parts(self) -> (VerifiedSignature<T>, Blob) {
        (self.verified, self.blob)
    }

    /// Consumes the `VerifiedMeta` and returns all three parts.
    #[must_use]
    pub fn into_full_parts(self) -> (Signed<T>, T, Blob) {
        let (signed, payload) = self.verified.into_parts();
        (signed, payload, self.blob)
    }

    /// Seal a locally-created payload+blob, producing a verified meta.
    ///
    /// [`VerifiedBlobMeta`] guarantees that blob metadata matches by construction.
    /// Metadata construction is validated before signing.
    ///
    /// # Errors
    ///
    /// Returns `T::Error` if the arguments violate the payload's wire-format limits.
    ///
    /// # Arguments
    ///
    /// * `signer` - The signer to use
    /// * `args` - Type-specific arguments (besides `BlobMeta`)
    /// * `verified_blob` - The verified blob with its metadata
    ///
    /// # Example
    ///
    /// ```ignore
    /// let verified_blob = VerifiedBlobMeta::new(blob);
    /// let verified_meta = VerifiedMeta::<LooseCommit>::seal::<Sendable, _>(
    ///     &signer,
    ///     (tree_id, head, parents),
    ///     verified_blob,
    /// ).await?;
    /// ```
    pub async fn seal<Async: FutureForm, Sign: Signer<Async>>(
        signer: &Sign,
        args: T::Args,
        verified_blob: VerifiedBlobMeta,
    ) -> Result<Self, T::Error> {
        let (blob_meta, blob) = verified_blob.into_parts();
        let meta = T::from_args(args, blob_meta)?;
        let verified = Signed::seal::<Async, _>(signer, meta).await;
        Ok(Self { verified, blob })
    }

    /// Reconstruct from trusted storage without any verification.
    ///
    /// Use this only for data loaded from trusted storage that was
    /// previously verified (signature + blob match) before being stored.
    ///
    /// # Errors
    ///
    /// Returns [`DecodeError`] if the payload cannot be decoded.
    pub fn try_from_trusted(signed: Signed<T>, blob: Blob) -> Result<Self, DecodeError> {
        let verified = VerifiedSignature::try_from_trusted(signed)?;
        Ok(Self { verified, blob })
    }
}
