//! Randomness as a capability.
//!
//! Code that needs random values (handshake nonces, signing keys, and in
//! `subduction_core` fingerprint seeds, request ids and hash keys) takes them
//! from an [`EntropySource`] it was given, and never calls the platform's random
//! number generator itself. That keeps the protocol free of ambient effects:
//! a test can replay a node from a seed, and a target without a `getrandom`
//! backend, such as bare metal, can pass in its own hardware RNG.
//!
//! | Source                       | Use                                              |
//! |------------------------------|--------------------------------------------------|
//! | [`OsEntropySource`]          | The platform's RNG, with the `getrandom` feature |
//! | `DeterministicEntropySource` | Reproducible bytes from a seed (`test_utils`)    |
//! | Your own type                | A hardware RNG, or any other secure source       |
//!
//! ```
//! # #[cfg(feature = "getrandom")] {
//! use subduction_crypto::entropy::{EntropySource, OsEntropySource};
//!
//! let key: [u8; 16] = OsEntropySource.bytes();
//! assert_ne!(key, OsEntropySource.bytes::<16>());
//! # }
//! ```
//!
//! A type whose values are random, such as a nonce or a document id,
//! implements [`FromEntropy`]. With the `getrandom` feature, every such type
//! also gets `random()` from `Random`, drawing from the platform's RNG:
//!
//! ```
//! use subduction_crypto::{
//!     entropy::{DeterministicEntropySource, FromEntropy},
//!     nonce::Nonce,
//! };
//!
//! let source = DeterministicEntropySource::new([7; 32]);
//! let nonce = Nonce::from_entropy(&source);
//! # #[cfg(feature = "getrandom")] {
//! use subduction_crypto::entropy::Random;
//! assert_ne!(Nonce::random(), nonce);
//! # }
//! ```

use alloc::{boxed::Box, sync::Arc};
#[cfg(any(test, feature = "test_utils"))]
use core::sync::atomic::{AtomicU64, Ordering};

use sedimentree_core::id::SedimentreeId;

/// A source of cryptographically secure random bytes.
///
/// Synchronous, because every source this targets is: the platform RNG,
/// `crypto.getRandomValues` in a browser, and hardware RNGs. A source that
/// can fail should panic, as [`OsEntropySource`] does; the node has no way to
/// carry on without randomness.
///
/// # Trust
///
/// Nothing checks the bytes an implementation returns. Handshake nonces,
/// generated signing keys, and the node's other random values are only as
/// unpredictable as the source: one that returns zeros gives every nonce the
/// same value and [`MemorySigner::generate_with`] the all-zero key. Use a
/// cryptographically secure source outside tests. (The Wasm bindings do probe
/// an `entropySource` function passed from JS, since a JS callback is easier to get
/// wrong, such as by returning a promise.)
///
/// [`MemorySigner::generate_with`]: crate::signer::memory::MemorySigner::generate_with
///
/// # Sharing
///
/// `&E`, [`Arc<E>`] and [`Box<E>`] are sources too, so one hardware RNG can
/// serve several nodes: `builder.entropy_source(Arc::clone(&rng))`.
#[diagnostic::on_unimplemented(
    message = "`{Self}` is not an entropy source",
    label = "needs a source of random bytes",
    note = "`OsEntropySource` is a source only with the `getrandom` feature; without it, pass your own to `.entropy_source(…)`"
)]
pub trait EntropySource {
    /// Fill `buf` with random bytes.
    fn fill(&self, buf: &mut [u8]);

    /// `N` random bytes.
    fn bytes<const N: usize>(&self) -> [u8; N] {
        let mut buf = [0; N];
        self.fill(&mut buf);
        buf
    }
}

impl<E: EntropySource> EntropySource for &E {
    fn fill(&self, buf: &mut [u8]) {
        (**self).fill(buf);
    }
}

impl<E: EntropySource> EntropySource for Arc<E> {
    fn fill(&self, buf: &mut [u8]) {
        (**self).fill(buf);
    }
}

impl<E: EntropySource> EntropySource for Box<E> {
    fn fill(&self, buf: &mut [u8]) {
        (**self).fill(buf);
    }
}

/// The platform's random number generator, through `getrandom`.
///
/// That is the OS RNG where there is an OS, `crypto.getRandomValues` in a
/// browser or worker, and the hardware RNG on ESP-IDF.
///
/// The type always exists, so it can be the default entropy of a node's
/// configuration, but it implements [`EntropySource`] only with the `getrandom`
/// feature. Without it, pass your own source.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OsEntropySource;

#[cfg(feature = "getrandom")]
impl EntropySource for OsEntropySource {
    /// # Panics
    ///
    /// Panics if the platform's random number generator is unavailable.
    #[allow(clippy::expect_used)]
    fn fill(&self, buf: &mut [u8]) {
        getrandom::getrandom(buf).expect("platform RNG unavailable");
    }
}

/// A type whose values are random: built from bytes drawn from a source.
///
/// Implement it for values that must be unpredictable or unique, such as
/// nonces and ids. `Random` then adds `random()`, from the platform's RNG.
pub trait FromEntropy {
    /// A value drawn from `source`.
    #[must_use]
    fn from_entropy<E: EntropySource>(source: &E) -> Self;
}

/// `random()` for every [`FromEntropy`] type, from the platform's RNG
/// ([`OsEntropySource`]). Code that runs in a node should draw from the
/// node's source with [`FromEntropy::from_entropy`] instead.
#[cfg(feature = "getrandom")]
pub trait Random: FromEntropy + Sized {
    /// A value drawn from the platform's RNG.
    ///
    /// # Panics
    ///
    /// Panics if the platform's random number generator is unavailable.
    #[must_use]
    fn random() -> Self {
        Self::from_entropy(&OsEntropySource)
    }
}

#[cfg(feature = "getrandom")]
impl<T: FromEntropy> Random for T {}

/// A fresh document id. Ids need to be unique rather than secret, but a
/// random 32-byte id is unique without coordination.
impl FromEntropy for SedimentreeId {
    fn from_entropy<E: EntropySource>(source: &E) -> Self {
        Self::new(source.bytes())
    }
}

/// Reproducible bytes from a seed, for tests.
///
/// Each 32-byte block is BLAKE3, keyed by the seed, over a block counter.
/// Clones share the counter, so they continue one stream instead of repeating
/// it. Not secure: anyone who knows the seed can predict every byte.
///
/// ```
/// use subduction_crypto::entropy::{DeterministicEntropySource, EntropySource};
///
/// let a = DeterministicEntropySource::new([7; 32]);
/// let b = DeterministicEntropySource::new([7; 32]);
/// assert_eq!(a.bytes::<48>(), b.bytes::<48>());
/// ```
#[cfg(any(test, feature = "test_utils"))]
#[derive(Debug, Clone)]
pub struct DeterministicEntropySource {
    key: [u8; 32],
    block: Arc<AtomicU64>,
}

#[cfg(any(test, feature = "test_utils"))]
impl DeterministicEntropySource {
    /// A stream of bytes determined by `seed`.
    #[must_use]
    pub fn new(seed: [u8; 32]) -> Self {
        Self {
            key: seed,
            block: Arc::new(AtomicU64::new(0)),
        }
    }
}

#[cfg(any(test, feature = "test_utils"))]
impl EntropySource for DeterministicEntropySource {
    fn fill(&self, buf: &mut [u8]) {
        for chunk in buf.chunks_mut(blake3::OUT_LEN) {
            let block = self.block.fetch_add(1, Ordering::Relaxed);
            let out = blake3::keyed_hash(&self.key, &block.to_le_bytes());
            for (byte, random) in chunk.iter_mut().zip(out.as_bytes()) {
                *byte = *random;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use alloc::{collections::BTreeSet, vec, vec::Vec};

    use super::*;

    /// The same seed and the same sequence of requests give the same bytes.
    #[test]
    fn prop_deterministic_entropy_replays_from_its_seed() {
        bolero::check!()
            .with_type::<([u8; 32], Vec<u8>)>()
            .for_each(|(seed, lens)| {
                let (a, b) = (
                    DeterministicEntropySource::new(*seed),
                    DeterministicEntropySource::new(*seed),
                );
                for &len in lens {
                    let (mut x, mut y) = (vec![0; usize::from(len)], vec![0; usize::from(len)]);
                    a.fill(&mut x);
                    b.fill(&mut y);
                    assert_eq!(x, y);
                }
            });
    }

    /// `&E`, `Arc<E>` and `Box<E>` draw from the wrapped source itself, so
    /// nodes sharing one source continue its stream rather than copy it.
    #[test]
    fn wrappers_draw_from_the_wrapped_source() {
        // Generic, so each call goes through the wrapper's own impl.
        fn draw<E: EntropySource>(source: E) -> [u8; 32] {
            source.bytes()
        }

        let expected = DeterministicEntropySource::new([8; 32]);
        let source = DeterministicEntropySource::new([8; 32]);
        assert_eq!(draw(&source), expected.bytes::<32>());
        assert_eq!(draw(Arc::new(source.clone())), expected.bytes::<32>());
        assert_eq!(draw(Box::new(source)), expected.bytes::<32>());
    }

    /// A `FromEntropy` value comes from the source it is given: the same seed
    /// gives the same id, and the next draw a new one. `Random` draws fresh
    /// values from the platform's RNG.
    #[test]
    fn from_entropy_draws_from_the_given_source() {
        let (a, b) = (
            DeterministicEntropySource::new([4; 32]),
            DeterministicEntropySource::new([4; 32]),
        );
        let first = SedimentreeId::from_entropy(&a);
        assert_eq!(first, SedimentreeId::from_entropy(&b));
        assert_ne!(first, SedimentreeId::from_entropy(&a));
        assert_ne!(SedimentreeId::random(), SedimentreeId::random());
    }

    /// Clones continue one stream: no block comes out twice.
    #[test]
    fn prop_clones_do_not_repeat_blocks() {
        bolero::check!()
            .with_type::<([u8; 32], u8)>()
            .for_each(|(seed, draws)| {
                let source = DeterministicEntropySource::new(*seed);
                let copy = source.clone();
                let mut seen = BTreeSet::new();
                for n in 0..*draws {
                    let block: [u8; 32] = if n % 2 == 0 {
                        source.bytes()
                    } else {
                        copy.bytes()
                    };
                    assert!(seen.insert(block), "a block repeated");
                }
            });
    }
}
