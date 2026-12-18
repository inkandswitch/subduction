//! A sharded concurrent map for reducing lock contention.
//!
//! This module provides [`ShardedMap`], a map that distributes entries across
//! `N` shards, each protected by its own mutex. This reduces contention compared
//! to a single global lock, especially under high concurrency.
//!
//! Shard selection uses SipHash-2-4 with a random key to prevent `DoS` attacks
//! where an adversary crafts keys that all hash to the same shard.

use alloc::{sync::Arc, vec::Vec};
use async_lock::Mutex;
use core::hash::{Hash, Hasher};
use sedimentree_core::collections::Map;
use siphasher::sip::SipHasher24;
use subduction_crypto::entropy::Entropy;
#[cfg(feature = "getrandom")]
use subduction_crypto::entropy::OsEntropy;

/// A sharded concurrent map with `N` independent shards.
///
/// Each shard contains a separate [`Map`] protected by its own [`Mutex`],
/// allowing concurrent access to different shards. Shard selection uses
/// SipHash-2-4 with a secret key for `DoS` resistance.
///
/// # Type Parameters
///
/// - `K`: The key type, must implement [`Hash`]
/// - `V`: The value type
/// - `N`: The number of shards (default: 256)
///
/// # Example
///
/// ```ignore
/// use subduction_core::sharded_map::ShardedMap;
///
/// // With a key from the platform's RNG (requires the `getrandom` feature)
/// let map: ShardedMap<SedimentreeId, Sedimentree> = ShardedMap::new();
///
/// // With explicit key (deterministic, for testing)
/// let map: ShardedMap<SedimentreeId, Sedimentree> = ShardedMap::with_key(0, 0);
/// ```
#[derive(Debug)]
pub struct ShardedMap<K: Hash + Ord, V, const N: usize = 256> {
    shards: [Arc<Mutex<Map<K, V>>>; N],

    /// Seed 0 for keyed hash.
    key0: u64,

    /// Seed 1 for keyed hash.
    key1: u64,
}

impl<K: Hash + Ord, V, const N: usize> ShardedMap<K, V, N> {
    /// Creates a new empty [`ShardedMap`] keyed from the platform's RNG
    /// ([`OsEntropy`](subduction_crypto::entropy::OsEntropy)).
    ///
    /// # Panics
    ///
    /// Panics if the platform's random number generator is unavailable.
    #[cfg(feature = "getrandom")]
    #[must_use]
    pub fn new() -> Self {
        Self::from_entropy(&OsEntropy)
    }

    /// Creates a new empty [`ShardedMap`] whose `SipHash` keys come from
    /// `entropy`.
    #[must_use]
    pub fn from_entropy<E: Entropy>(entropy: &E) -> Self {
        Self::with_key(
            u64::from_le_bytes(entropy.bytes()),
            u64::from_le_bytes(entropy.bytes()),
        )
    }

    /// Creates a new empty [`ShardedMap`] with the given `SipHash` keys.
    ///
    /// Use this constructor when you need deterministic behavior (e.g., testing)
    /// or when you want to persist and restore the key.
    #[must_use]
    pub fn with_key(key0: u64, key1: u64) -> Self {
        Self {
            shards: core::array::from_fn(|_| Arc::new(Mutex::new(Map::new()))),
            key0,
            key1,
        }
    }

    /// Returns the `SipHash` keys used for shard selection.
    ///
    /// Useful for persisting the key to restore deterministic behavior.
    #[must_use]
    pub const fn sip_keys(&self) -> (u64, u64) {
        (self.key0, self.key1)
    }

    /// Returns the shard index for the given key.
    ///
    /// # Note
    ///
    /// Uses [Lemire's "fast range" method][post] to map hash to $[0, N)$ without modulo bias.
    ///
    /// [post]: https://lemire.me/blog/2016/06/27/a-fast-alternative-to-the-modulo-reduction
    #[inline]
    fn shard_index(&self, key: &K) -> usize {
        let mut hasher = SipHasher24::new_with_keys(self.key0, self.key1);
        key.hash(&mut hasher);
        let hash = hasher.finish();

        #[allow(clippy::expect_used)]
        usize::try_from((u128::from(hash) * (N as u128)) >> 64).expect("N must stay in usize")
    }

    /// Returns a reference to the shard mutex at the given index, if valid.
    ///
    /// Returns `None` if `index >= N`.
    #[inline]
    #[must_use]
    pub fn shard_at(&self, index: usize) -> Option<&Mutex<Map<K, V>>> {
        if index < N {
            #[allow(clippy::indexing_slicing)] // checked above + no `get` on array to avoid nightly
            Some(&self.shards[index])
        } else {
            None
        }
    }

    /// Returns a reference to the shard mutex for the given key.
    ///
    /// This is useful for complex operations that need to hold the lock
    /// across multiple operations or async boundaries.
    ///
    /// # Example
    ///
    /// ```ignore
    /// let shard = map.get_shard_containing(&key);
    /// let mut guard = shard.lock().await;
    /// // Complex operations with the guard...
    /// ```
    #[inline]
    pub fn get_shard_containing(&self, key: &K) -> &Mutex<Map<K, V>> {
        self.shared_shard_containing(key)
    }

    /// The shard containing `key`, shared so it can be locked with an owned
    /// guard that does not borrow the map.
    #[inline]
    pub fn shared_shard_containing(&self, key: &K) -> &Arc<Mutex<Map<K, V>>> {
        #[allow(clippy::indexing_slicing)] // shard_index always returns valid index
        &self.shards[self.shard_index(key)]
    }

    /// Returns the number of shards.
    #[inline]
    #[must_use]
    pub const fn shard_count(&self) -> usize {
        N
    }

    /// Gets a cloned value for the given key, if it exists.
    pub async fn get_cloned(&self, key: &K) -> Option<V>
    where
        V: Clone,
    {
        self.get_shard_containing(key)
            .lock()
            .await
            .get(key)
            .cloned()
    }

    /// Returns `true` if the map contains the given key.
    pub async fn contains_key(&self, key: &K) -> bool {
        self.get_shard_containing(key)
            .lock()
            .await
            .contains_key(key)
    }

    /// Inserts a key-value pair into the map.
    ///
    /// Returns the previous value if the key was already present.
    pub async fn insert(&self, key: K, value: V) -> Option<V> {
        self.get_shard_containing(&key)
            .lock()
            .await
            .insert(key, value)
    }

    /// Removes a key from the map, returning the value if it was present.
    pub async fn remove(&self, key: &K) -> Option<V> {
        self.get_shard_containing(key).lock().await.remove(key)
    }

    /// Gets or inserts a default value for the given key.
    ///
    /// Returns a clone of the value (either existing or newly inserted).
    pub async fn entry_or_default(&self, key: K) -> V
    where
        V: Default + Clone,
    {
        self.get_shard_containing(&key)
            .lock()
            .await
            .entry(key)
            .or_default()
            .clone()
    }

    /// Gets or inserts a default value, then applies a function to it.
    ///
    /// This is useful for mutating the value in place without cloning.
    pub async fn with_entry_or_default<F: FnOnce(&mut V) -> R, R>(&self, key: K, f: F) -> R
    where
        V: Default,
    {
        let mut guard = self.get_shard_containing(&key).lock().await;
        let value = guard.entry(key).or_default();
        f(value)
    }

    /// Applies a function to a value if it exists.
    ///
    /// Returns `None` if the key doesn't exist, otherwise returns the result of `f`.
    pub async fn with_entry<F: FnOnce(&mut V) -> R, R>(&self, key: &K, f: F) -> Option<R> {
        let mut guard = self.get_shard_containing(key).lock().await;
        guard.get_mut(key).map(f)
    }

    /// Collects all keys from all shards.
    ///
    /// Note: This acquires each shard lock sequentially, releasing between shards.
    /// For very large maps, consider using [`shard_at`] for incremental processing.
    pub async fn into_keys(&self) -> Vec<K>
    where
        K: Clone,
    {
        let mut keys = Vec::new();
        for shard in &self.shards {
            keys.extend(shard.lock().await.keys().cloned());
        }
        keys
    }

    /// Collects all values from all shards.
    ///
    /// Note: This acquires each shard lock sequentially, releasing between shards.
    pub async fn into_values(&self) -> Vec<V>
    where
        V: Clone,
    {
        let mut values = Vec::new();
        for shard in &self.shards {
            values.extend(shard.lock().await.values().cloned());
        }
        values
    }

    /// Returns an iterator over shard indices.
    ///
    /// Useful for shard-by-shard iteration where you want explicit control
    /// over lock acquisition and release:
    ///
    /// ```ignore
    /// for idx in map.shard_indices() {
    ///     if let Some(shard) = map.shard_at(idx) {
    ///         let guard = shard.lock().await;
    ///         // Process shard, lock is released at end of scope
    ///     }
    /// }
    /// ```
    pub fn shard_indices(&self) -> impl Iterator<Item = usize> {
        0..N
    }

    /// Merges a value into the map using a merge function.
    ///
    /// If the key exists, calls `merge(existing, value)`.
    /// If the key doesn't exist, inserts the value directly.
    pub async fn merge_with<F: FnOnce(&mut V, V)>(&self, key: K, value: V, merge: F) {
        let mut guard = self.get_shard_containing(&key).lock().await;
        match guard.get_mut(&key) {
            Some(existing) => merge(existing, value),
            None => {
                guard.insert(key, value);
            }
        }
    }

    /// Returns the total number of entries across all shards.
    ///
    /// Note: This acquires each shard lock sequentially.
    pub async fn len(&self) -> usize {
        let mut total = 0;
        for shard in &self.shards {
            total += shard.lock().await.len();
        }
        total
    }

    /// Returns `true` if the map is empty.
    ///
    /// Note: This may acquire multiple shard locks.
    pub async fn is_empty(&self) -> bool {
        for shard in &self.shards {
            if !shard.lock().await.is_empty() {
                return false;
            }
        }
        true
    }

    /// Clears all entries from all shards.
    pub async fn clear(&self) {
        for shard in &self.shards {
            shard.lock().await.clear();
        }
    }
}

#[cfg(feature = "getrandom")]
impl<K: Hash + Ord, V, const N: usize> Default for ShardedMap<K, V, N> {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use alloc::{collections::BTreeSet, vec};
    use sedimentree_core::id::SedimentreeId;
    use testresult::TestResult;

    #[tokio::test]
    async fn test_basic_operations() {
        let map: ShardedMap<SedimentreeId, u32, 16> = ShardedMap::with_key(0, 0);

        let id1 = SedimentreeId::new([1; 32]);
        let id2 = SedimentreeId::new([2; 32]);

        // Insert
        assert!(map.insert(id1, 100).await.is_none());
        assert!(map.insert(id2, 200).await.is_none());

        // Get
        assert_eq!(map.get_cloned(&id1).await, Some(100));
        assert_eq!(map.get_cloned(&id2).await, Some(200));

        // Contains
        assert!(map.contains_key(&id1).await);
        assert!(!map.contains_key(&SedimentreeId::new([3; 32])).await);

        // Remove
        assert_eq!(map.remove(&id1).await, Some(100));
        assert!(map.get_cloned(&id1).await.is_none());

        // Length
        assert_eq!(map.len().await, 1);
    }

    #[cfg(all(test, feature = "std", feature = "bolero"))]
    mod proptests {
        use super::*;

        const N: usize = 16;

        /// `shard_index` is a deterministic, in-range function of the key:
        /// the same key always maps to the same shard `< N`, and equal keys
        /// are never split across shards (the invariant `get_shard_containing`
        /// relies on for correctness — a key must always find its own entry).
        ///
        /// The `< N` bound is a real regression guard, not a tautology: a
        /// bug that masked with the wrong width, used `as usize` truncation,
        /// or forgot the modulo would produce an out-of-range index and panic
        /// the indexing in `get_shard_containing`.
        #[test]
        fn prop_shard_index_is_deterministic_and_in_range() {
            bolero::check!()
                .with_arbitrary::<(u64, u64, [u8; 32])>()
                .for_each(|(key0, key1, id_bytes)| {
                    let map: ShardedMap<SedimentreeId, (), N> = ShardedMap::with_key(*key0, *key1);
                    let id = SedimentreeId::new(*id_bytes);

                    let first = map.shard_index(&id);
                    assert!(first < N, "shard index {first} out of range for N={N}");

                    // Deterministic: repeated lookups of the same key agree,
                    // and a freshly constructed map with the same keys agrees.
                    assert_eq!(first, map.shard_index(&id), "shard_index not deterministic");
                    let map2: ShardedMap<SedimentreeId, (), N> = ShardedMap::with_key(*key0, *key1);
                    assert_eq!(
                        first,
                        map2.shard_index(&id),
                        "shard_index differs across maps built with identical keys"
                    );

                    // Equal keys are never split across shards.
                    let id_eq = SedimentreeId::new(*id_bytes);
                    assert_eq!(
                        first,
                        map.shard_index(&id_eq),
                        "equal keys must map to the same shard"
                    );
                });
        }

        /// Over a large batch of distinct keys the hasher must spread them
        /// across more than one shard. This is the *real* property the
        /// original "uses multiple shards" test was reaching for: a
        /// degenerate `shard_index` that returned a constant (defeating the
        /// whole point of sharding) would collapse every key into one shard
        /// and fail here, whereas the old `!is_empty()` assertion could not
        /// detect that.
        ///
        /// With 64 distinct keys over 16 shards, all-collisions has
        /// probability `(1/16)^63`, so a single shard means a real bug, not
        /// bad luck.
        #[test]
        fn prop_distinct_keys_spread_across_shards() {
            bolero::check!()
                .with_arbitrary::<(u64, u64)>()
                .for_each(|(key0, key1)| {
                    let map: ShardedMap<SedimentreeId, (), N> = ShardedMap::with_key(*key0, *key1);

                    let mut shards_used = BTreeSet::new();
                    for n in 0..64u32 {
                        let mut bytes = [0u8; 32];
                        bytes[..4].copy_from_slice(&n.to_le_bytes());
                        shards_used.insert(map.shard_index(&SedimentreeId::new(bytes)));
                    }

                    assert!(
                        shards_used.len() > 1,
                        "64 distinct keys collapsed into a single shard ({shards_used:?}); \
                         shard_index is degenerate"
                    );
                });
        }
    }

    #[tokio::test]
    async fn test_with_entry_or_default() -> TestResult {
        let map: ShardedMap<SedimentreeId, Vec<u32>, 16> = ShardedMap::with_key(0, 0);
        let id = SedimentreeId::new([1; 32]);

        map.with_entry_or_default(id, |v| v.push(1)).await;
        map.with_entry_or_default(id, |v| v.push(2)).await;

        let value = map.get_cloned(&id).await.ok_or("should exist")?;
        assert_eq!(value, vec![1, 2]);

        Ok(())
    }

    #[tokio::test]
    async fn test_merge_with() {
        let map: ShardedMap<SedimentreeId, u32, 16> = ShardedMap::with_key(0, 0);
        let id = SedimentreeId::new([1; 32]);

        map.merge_with(id, 10, |existing, new| *existing += new)
            .await;
        assert_eq!(map.get_cloned(&id).await, Some(10));

        map.merge_with(id, 5, |existing, new| *existing += new)
            .await;
        assert_eq!(map.get_cloned(&id).await, Some(15));
    }
}
