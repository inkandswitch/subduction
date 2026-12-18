//! Randomness as a capability.
//!
//! Code that needs random values (handshake nonces, signing keys, and in
//! `subduction_core` fingerprint seeds, request ids and hash keys) takes them
//! from an [`Entropy`] it was given, and never calls the platform's random
//! number generator itself. That keeps the protocol free of ambient effects:
//! a test can replay a node from a seed, and a target without a `getrandom`
//! backend, such as bare metal, can pass in its own hardware RNG.
//!
//! | Source                   | Use                                              |
//! |--------------------------|--------------------------------------------------|
//! | [`OsEntropy`]            | The platform's RNG, with the `getrandom` feature |
//! | [`DeterministicEntropy`] | Reproducible bytes from a seed, for tests only   |
//! | Your own type            | A hardware RNG, or any other secure source       |
//!
//! ```
//! # #[cfg(feature = "getrandom")] {
//! use subduction_crypto::entropy::{Entropy, OsEntropy};
//!
//! let key: [u8; 16] = OsEntropy.bytes();
//! assert_ne!(key, OsEntropy.bytes::<16>());
//! # }
//! ```

#[cfg(any(test, feature = "test_utils"))]
use alloc::sync::Arc;
#[cfg(any(test, feature = "test_utils"))]
use core::sync::atomic::{AtomicU64, Ordering};

/// A source of cryptographically secure random bytes.
///
/// Synchronous, because every source this targets is: the platform RNG,
/// `crypto.getRandomValues` in a browser, and hardware RNGs. A source that
/// can fail should panic, as [`OsEntropy`] does; the node has no way to
/// carry on without randomness.
pub trait Entropy {
    /// Fill `buf` with random bytes.
    fn fill(&self, buf: &mut [u8]);

    /// `N` random bytes.
    fn bytes<const N: usize>(&self) -> [u8; N] {
        let mut buf = [0; N];
        self.fill(&mut buf);
        buf
    }
}

/// The platform's random number generator, through `getrandom`.
///
/// That is the OS RNG where there is an OS, `crypto.getRandomValues` in a
/// browser or worker, and the hardware RNG on ESP-IDF.
///
/// The type always exists, so it can be the default entropy of a node's
/// configuration, but it implements [`Entropy`] only with the `getrandom`
/// feature. Without it, pass your own source.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct OsEntropy;

#[cfg(feature = "getrandom")]
impl Entropy for OsEntropy {
    /// # Panics
    ///
    /// Panics if the platform's random number generator is unavailable.
    #[allow(clippy::expect_used)]
    fn fill(&self, buf: &mut [u8]) {
        getrandom::getrandom(buf).expect("platform RNG unavailable");
    }
}

/// Reproducible bytes from a seed, for tests.
///
/// Each 32-byte block is BLAKE3, keyed by the seed, over a block counter.
/// Clones share the counter, so they continue one stream instead of repeating
/// it. Not secure: anyone who knows the seed can predict every byte.
///
/// ```
/// use subduction_crypto::entropy::{DeterministicEntropy, Entropy};
///
/// let a = DeterministicEntropy::new([7; 32]);
/// let b = DeterministicEntropy::new([7; 32]);
/// assert_eq!(a.bytes::<48>(), b.bytes::<48>());
/// ```
#[cfg(any(test, feature = "test_utils"))]
#[derive(Debug, Clone)]
pub struct DeterministicEntropy {
    key: [u8; 32],
    block: Arc<AtomicU64>,
}

#[cfg(any(test, feature = "test_utils"))]
impl DeterministicEntropy {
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
impl Entropy for DeterministicEntropy {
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
    use alloc::vec;

    use super::*;

    /// The same seed and the same sequence of requests give the same bytes.
    #[test]
    fn prop_deterministic_entropy_replays_from_its_seed() {
        bolero::check!()
            .with_type::<([u8; 32], alloc::vec::Vec<u8>)>()
            .for_each(|(seed, lens)| {
                let (a, b) = (
                    DeterministicEntropy::new(*seed),
                    DeterministicEntropy::new(*seed),
                );
                for &len in lens {
                    let (mut x, mut y) = (vec![0; usize::from(len)], vec![0; usize::from(len)]);
                    a.fill(&mut x);
                    b.fill(&mut y);
                    assert_eq!(x, y);
                }
            });
    }

    /// Clones continue one stream: no block comes out twice.
    #[test]
    fn prop_clones_do_not_repeat_blocks() {
        bolero::check!()
            .with_type::<([u8; 32], u8)>()
            .for_each(|(seed, draws)| {
                let source = DeterministicEntropy::new(*seed);
                let copy = source.clone();
                let mut seen = alloc::collections::BTreeSet::new();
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
