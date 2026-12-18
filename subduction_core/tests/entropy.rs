//! A node draws its random bytes from the source it was built with.

use std::sync::Arc;

use future_form::Sendable;
use subduction_core::{
    connection::{
        message::SyncMessage,
        test_utils::{ChannelMockConnection, InstantTimeout, TokioSpawn},
    },
    policy::open::OpenPolicy,
    storage::memory::MemoryStorage,
    subduction::builder::SubductionBuilder,
};
use subduction_crypto::{
    entropy::{DeterministicEntropy, Entropy},
    signer::memory::MemorySigner,
};

/// `.entropy(…)` replaces the platform default: the node's source continues
/// the seeded stream, so its bytes match a fresh source with the same seed.
#[tokio::test]
async fn the_builder_threads_the_entropy_it_was_given() {
    const SEED: [u8; 32] = [3; 32];
    let (node, _handler, _listener, _manager) = SubductionBuilder::new()
        .signer(MemorySigner::from_bytes(&[1; 32]))
        .storage(MemoryStorage::new(), Arc::new(OpenPolicy))
        .spawner(TokioSpawn)
        .timer(InstantTimeout)
        .entropy(DeterministicEntropy::new(SEED))
        .build::<Sendable, ChannelMockConnection<SyncMessage>>();

    let expected = DeterministicEntropy::new(SEED);
    assert_eq!(node.entropy().bytes::<64>(), expected.bytes::<64>());
}
