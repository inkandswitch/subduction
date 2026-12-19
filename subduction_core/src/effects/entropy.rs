//! The entropy capability.

use subduction_crypto::entropy::EntropySource;

/// Supplies the random bytes a node needs: handshake nonces, fingerprint
/// seeds, request ids, and hash keys.
///
/// Not generic over the future form, unlike the other capabilities: drawing
/// bytes is synchronous.
pub trait HasEntropySource {
    /// The entropy source.
    type EntropySource: EntropySource;
}
